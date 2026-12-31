//! The engine session behind a call.
//!
//! Every call gets a session of its own, which ends with the call: nothing
//! one caller says can reach another. Calls join one session only when the
//! host names it ([`SessionScope::Shared`], for conferences).

use async_trait::async_trait;
use dashmap::{mapref::entry::Entry, DashMap};
use remotemedia_core::manifest::Manifest;
use remotemedia_core::transport::session_control::SessionControl;
use remotemedia_core::transport::session_router::ClientOutputReceivers;
use remotemedia_core::transport::{
    Participant, ParticipantSessionHandle, PipelineExecutor, SessionHandle,
    SharedPipelineOutputReceivers, StreamSession, TransportData,
};
use remotemedia_core::{Error, Result};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::broadcast::error::TryRecvError;
use tokio::sync::{broadcast, mpsc};
use tracing::warn;

/// Which engine session a call runs in.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub enum SessionScope {
    /// A new session for this call alone, closed when the call ends.
    #[default]
    Private,
    /// The session with this key, created by the first call that names it.
    /// All its calls (and participants of other transports with the same
    /// key) hear the same outputs. The host closes it
    /// (`PipelineExecutor::close_shared_session`).
    Shared(String),
}

/// An opened session: the call's stream and the authority for its copies.
pub(crate) struct OpenedSession {
    pub stream: Box<dyn StreamSession>,
    pub copies: remotemedia_types::CopyContext,
}

/// Open the session of one call, for the caller as `participant`.
pub(crate) async fn open(
    executor: &PipelineExecutor,
    scope: &SessionScope,
    manifest: Arc<Manifest>,
    participant: Participant,
) -> Result<OpenedSession> {
    match scope {
        SessionScope::Private => {
            let mut session = executor.create_session(manifest).await?;
            let copies = session.transport_copy_context();
            let participant = session
                .join_participant(participant)
                .ok_or_else(|| Error::Execution("new session takes no input".into()))?;
            let outputs = session
                .take_output_receivers()
                .ok_or_else(|| Error::Execution("new session has no outputs".into()))?;
            Ok(OpenedSession {
                stream: Box::new(PrivateCallStream {
                    session_id: session.session_id.clone(),
                    session: Some(session),
                    participant: Some(participant),
                    outputs,
                    held: None,
                }),
                copies,
            })
        }
        SessionScope::Shared(key) => {
            let shared = executor
                .get_or_create_shared_session(key.clone(), manifest)
                .await?;
            Ok(OpenedSession {
                copies: shared.transport_copy_context().await,
                stream: Box::new(SharedCallStream {
                    participant: shared.participant_handle(participant),
                    outputs: shared.subscribe_outputs(),
                    held: None,
                    closed: false,
                }),
            })
        }
    }
}

/// The caller's stream of a session nobody else is in.
struct PrivateCallStream {
    session_id: String,
    /// Taken when the stream closes.
    session: Option<SessionHandle>,
    participant: Option<ParticipantSessionHandle>,
    outputs: ClientOutputReceivers,
    /// A data output waiting for the audio produced before it. Audio and
    /// data come over separate channels; an end mark (`speech_end`) must not
    /// overtake the speech it ends.
    held: Option<TransportData>,
}

#[async_trait]
impl StreamSession for PrivateCallStream {
    fn session_id(&self) -> &str {
        &self.session_id
    }

    async fn send_input(&mut self, data: TransportData) -> Result<()> {
        match &self.participant {
            Some(participant) => participant.send(data).await,
            None => Err(closed(&self.session_id)),
        }
    }

    async fn recv_output(&mut self) -> Result<Option<TransportData>> {
        if self.held.is_none() {
            let ClientOutputReceivers {
                audio_rx,
                video_rx,
                data_rx,
            } = &mut self.outputs;
            tokio::select! {
                Some(audio) = audio_rx.recv() => return Ok(Some(audio)),
                Some(video) = video_rx.recv() => return Ok(Some(video)),
                Some(data) = data_rx.recv() => self.held = Some(data),
                else => return Ok(None),
            }
        }
        if let Ok(audio) = self.outputs.audio_rx.try_recv() {
            return Ok(Some(audio));
        }
        Ok(self.held.take())
    }

    async fn close(&mut self) -> Result<()> {
        self.participant = None;
        if let Some(session) = self.session.take() {
            tokio::spawn(end_session(session));
        }
        Ok(())
    }

    fn is_active(&self) -> bool {
        self.session.as_ref().is_some_and(SessionHandle::is_active)
    }
}

impl Drop for PrivateCallStream {
    /// A call that never got to run its media still ends its session.
    fn drop(&mut self) {
        if let (Some(session), Ok(runtime)) =
            (self.session.take(), tokio::runtime::Handle::try_current())
        {
            runtime.spawn(end_session(session));
        }
    }
}

async fn end_session(mut session: SessionHandle) {
    let session_id = session.session_id.clone();
    let _ = session.close().await;
    match tokio::time::timeout(Duration::from_secs(30), session.wait()).await {
        Ok(Ok(())) => {}
        Ok(Err(error)) => warn!("session {session_id} ended with an error: {error}"),
        Err(_) => warn!("session {session_id} did not end within 30 s"),
    }
}

/// The caller's stream of a session shared with others.
struct SharedCallStream {
    participant: ParticipantSessionHandle,
    outputs: SharedPipelineOutputReceivers,
    /// As in [`PrivateCallStream`].
    held: Option<TransportData>,
    closed: bool,
}

#[async_trait]
impl StreamSession for SharedCallStream {
    fn session_id(&self) -> &str {
        self.participant.session_id()
    }

    async fn send_input(&mut self, data: TransportData) -> Result<()> {
        if self.closed {
            return Err(closed(self.session_id()));
        }
        self.participant.send(data).await
    }

    async fn recv_output(&mut self) -> Result<Option<TransportData>> {
        if self.held.is_none() {
            match self.outputs.recv_output().await? {
                Some(output) if output.data.data_type() != "audio" => self.held = Some(output),
                other => return Ok(other),
            }
        }
        loop {
            match self.outputs.audio_rx.try_recv() {
                Ok(audio) => return Ok(Some(audio)),
                Err(TryRecvError::Lagged(_)) => {}
                Err(TryRecvError::Empty | TryRecvError::Closed) => return Ok(self.held.take()),
            }
        }
    }

    async fn close(&mut self) -> Result<()> {
        if !std::mem::replace(&mut self.closed, true) {
            // The session goes on for the others without this caller.
            let _ = tokio::time::timeout(Duration::from_secs(1), self.participant.leave()).await;
        }
        Ok(())
    }

    fn is_active(&self) -> bool {
        !self.closed
    }
}

fn closed(session_id: &str) -> Error {
    Error::Execution(format!(
        "telephony participant stream for session {session_id} is closed"
    ))
}

/// Session-wide flush requests (`SessionControl::request_flush_audio`) by
/// session, fanned out to the session's calls: a session has one hook.
#[derive(Default)]
pub(crate) struct SessionFlushes {
    sessions: Arc<DashMap<String, broadcast::Sender<()>>>,
}

impl SessionFlushes {
    /// The requests of `control`'s session. The first call of a session
    /// installs the session's flush hook; every call of the session then
    /// receives each request.
    pub async fn subscribe(&self, control: &Arc<SessionControl>) -> broadcast::Receiver<()> {
        let session_id = control.session_id().to_string();
        let (flushes, receiver) = match self.sessions.entry(session_id.clone()) {
            Entry::Occupied(entry) => return entry.get().subscribe(),
            Entry::Vacant(entry) => {
                let (flushes, receiver) = broadcast::channel(8);
                entry.insert(flushes.clone());
                (flushes, receiver)
            }
        };
        let (hook, mut requests) = mpsc::channel(4);
        control.install_flush_audio_hook(hook).await;
        let sessions = Arc::clone(&self.sessions);
        tokio::spawn(async move {
            while requests.recv().await.is_some() {
                let _ = flushes.send(());
            }
            // The session ended, or another transport took its hook.
            sessions.remove_if(&session_id, |_, current| current.same_channel(&flushes));
        });
        receiver
    }
}
