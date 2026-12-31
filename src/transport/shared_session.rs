//! Shared pipeline sessions for multi-transport ingress.
//!
//! A shared session owns one core [`SessionHandle`] and exposes cloneable
//! participant ingress plus broadcast output subscriptions. Transport adapters
//! can use this to attach WebRTC, telephony, HTTP, gRPC, or FFI clients to the
//! same pipeline session without each transport creating its own router.

use crate::data::RuntimeData;
use crate::transport::data::Participant;
use crate::transport::executor::{ParticipantSessionHandle, SessionHandle, SessionInputSender};
use crate::transport::session_router::{ClientOutputReceivers, DEFAULT_ROUTER_OUTPUT_CAPACITY};
use crate::transport::StreamSession;
use crate::transport::TransportData;
use crate::{Error, Result};
use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, OnceLock, Weak};
use tokio::sync::{broadcast, mpsc, Mutex, RwLock};

#[cfg(test)]
#[path = "shared_session_copy_tests.rs"]
mod copy_tests;

/// The live shared sessions of an executor, by key.
pub(crate) type SharedSessions = RwLock<HashMap<String, Arc<SharedPipelineSession>>>;

/// Broadcast output receivers for one subscriber attached to a shared session.
pub struct SharedPipelineOutputReceivers {
    pub audio_rx: broadcast::Receiver<TransportData>,
    pub video_rx: broadcast::Receiver<TransportData>,
    pub data_rx: broadcast::Receiver<TransportData>,
    audio_open: bool,
    video_open: bool,
    data_open: bool,
}

impl SharedPipelineOutputReceivers {
    fn new(
        audio_rx: broadcast::Receiver<TransportData>,
        video_rx: broadcast::Receiver<TransportData>,
        data_rx: broadcast::Receiver<TransportData>,
    ) -> Self {
        Self {
            audio_rx,
            video_rx,
            data_rx,
            audio_open: true,
            video_open: true,
            data_open: true,
        }
    }

    /// Receive the next output across audio, video, and data channels.
    pub async fn recv_output(&mut self) -> Result<Option<TransportData>> {
        loop {
            if !self.audio_open && !self.video_open && !self.data_open {
                return Ok(None);
            }

            tokio::select! {
                result = self.audio_rx.recv(), if self.audio_open => {
                    match result {
                        Ok(data) => return Ok(Some(data)),
                        Err(broadcast::error::RecvError::Lagged(_)) => continue,
                        Err(broadcast::error::RecvError::Closed) => self.audio_open = false,
                    }
                }
                result = self.video_rx.recv(), if self.video_open => {
                    match result {
                        Ok(data) => return Ok(Some(data)),
                        Err(broadcast::error::RecvError::Lagged(_)) => continue,
                        Err(broadcast::error::RecvError::Closed) => self.video_open = false,
                    }
                }
                result = self.data_rx.recv(), if self.data_open => {
                    match result {
                        Ok(data) => return Ok(Some(data)),
                        Err(broadcast::error::RecvError::Lagged(_)) => continue,
                        Err(broadcast::error::RecvError::Closed) => self.data_open = false,
                    }
                }
            }
        }
    }

    /// Split into per-kind broadcast receivers for transports that already
    /// have optimized fanout/draining loops.
    pub fn split(
        self,
    ) -> (
        broadcast::Receiver<TransportData>,
        broadcast::Receiver<TransportData>,
        broadcast::Receiver<TransportData>,
    ) {
        (self.audio_rx, self.video_rx, self.data_rx)
    }
}

/// One core pipeline session shared by multiple transport clients.
pub struct SharedPipelineSession {
    key: String,
    session_id: String,
    input_sender: SessionInputSender,
    session_handle: Arc<Mutex<SessionHandle>>,
    audio_tx: broadcast::Sender<TransportData>,
    video_tx: broadcast::Sender<TransportData>,
    data_tx: broadcast::Sender<TransportData>,
    closed: AtomicBool,
    /// Where the session is found by its key, until it closes.
    listed_in: OnceLock<Weak<SharedSessions>>,
    /// [`Self::request_drain`] was called: when every output has been
    /// broadcast, a [`DRAINED_MARKER_KEY`] marker follows on each kind.
    drain_requested: Arc<AtomicBool>,
    /// The same, for a host that acts on the drain ([`Self::watch_drain`]).
    drain_watch: tokio::sync::watch::Sender<bool>,
}

/// StreamSession adapter for one participant joined to a shared pipeline.
pub struct SharedPipelineStreamSession {
    participant: ParticipantSessionHandle,
    outputs: SharedPipelineOutputReceivers,
    closed: bool,
}

impl SharedPipelineStreamSession {
    pub fn new(shared: &Arc<SharedPipelineSession>, participant: Participant) -> Self {
        Self {
            participant: shared.participant_handle(participant),
            outputs: shared.subscribe_outputs(),
            closed: false,
        }
    }
}

#[async_trait::async_trait]
impl StreamSession for SharedPipelineStreamSession {
    fn session_id(&self) -> &str {
        self.participant.session_id()
    }

    async fn send_input(&mut self, data: TransportData) -> Result<()> {
        if self.closed {
            return Err(Error::Execution(format!(
                "shared participant stream for session {} is closed",
                self.session_id()
            )));
        }
        self.participant.send(data).await
    }

    async fn recv_output(&mut self) -> Result<Option<TransportData>> {
        self.outputs.recv_output().await
    }

    async fn close(&mut self) -> Result<()> {
        self.closed = true;
        Ok(())
    }

    fn is_active(&self) -> bool {
        !self.closed
    }
}

impl SharedPipelineSession {
    /// Wrap a newly-created core session and start draining its outputs.
    pub fn new(key: impl Into<String>, mut session_handle: SessionHandle) -> Result<Arc<Self>> {
        let key = key.into();
        let session_id = session_handle.session_id.clone();
        let input_sender = session_handle.input_sender().ok_or_else(|| {
            Error::Execution("shared session input is already closed".to_string())
        })?;
        let receivers = session_handle.take_output_receivers().ok_or_else(|| {
            Error::Execution("shared session output receivers already taken".to_string())
        })?;

        let (audio_tx, _) = broadcast::channel(DEFAULT_ROUTER_OUTPUT_CAPACITY);
        let (video_tx, _) = broadcast::channel(DEFAULT_ROUTER_OUTPUT_CAPACITY);
        let (data_tx, _) = broadcast::channel(DEFAULT_ROUTER_OUTPUT_CAPACITY);

        let shared = Arc::new(Self {
            key,
            session_id,
            input_sender,
            session_handle: Arc::new(Mutex::new(session_handle)),
            audio_tx,
            video_tx,
            data_tx,
            closed: AtomicBool::new(false),
            listed_in: OnceLock::new(),
            drain_requested: Arc::new(AtomicBool::new(false)),
            drain_watch: tokio::sync::watch::channel(false).0,
        });

        shared.spawn_output_drainers(receivers);
        Ok(shared)
    }

    pub fn key(&self) -> &str {
        &self.key
    }

    pub fn session_id(&self) -> &str {
        &self.session_id
    }

    pub fn input_sender(&self) -> SessionInputSender {
        self.input_sender.clone()
    }

    /// Allocate directly against this shared session's ingress storage and budget.
    pub async fn output_allocator(&self) -> Arc<dyn remotemedia_types::OutputAllocator> {
        self.session_handle.lock().await.output_allocator()
    }

    /// Use the core session's transport authority for all attached participants.
    /// The returned context remains valid after this shared session is closed.
    pub async fn transport_copy_context(&self) -> remotemedia_types::CopyContext {
        self.session_handle.lock().await.transport_copy_context()
    }

    /// Retain the exact node materialization ledgers across participant close.
    pub async fn node_materialization_copies(&self) -> super::NodeMaterializationCopies {
        self.session_handle
            .lock()
            .await
            .node_materialization_copies()
    }

    pub fn participant_handle(&self, participant: Participant) -> ParticipantSessionHandle {
        ParticipantSessionHandle::new(self.input_sender(), participant)
    }

    pub fn subscribe_outputs(&self) -> SharedPipelineOutputReceivers {
        SharedPipelineOutputReceivers::new(
            self.audio_tx.subscribe(),
            self.video_tx.subscribe(),
            self.data_tx.subscribe(),
        )
    }

    pub async fn is_active(&self) -> bool {
        !self.closed.load(Ordering::Acquire) && self.session_handle.lock().await.is_active()
    }

    /// End the session's input for every participant and let the pipeline
    /// drain (openspec extend-ai-sdk-media-streaming, design D12). Every
    /// output still produced is broadcast; then each kind's subscribers
    /// receive one marker frame ([`is_drained_marker`]) and nothing more.
    pub async fn request_drain(&self) {
        self.drain_requested.store(true, Ordering::Release);
        self.drain_watch.send_replace(true);
        self.session_handle.lock().await.request_drain();
    }

    /// `true` once [`Self::request_drain`] was called. A host whose session
    /// is one partition of a larger pipeline watches it to end the streams
    /// it sends to the other partitions after their last frame.
    pub fn watch_drain(&self) -> tokio::sync::watch::Receiver<bool> {
        self.drain_watch.subscribe()
    }

    /// Be found in `sessions` until this session closes. The caller holds
    /// the lock of `sessions` and lists it there.
    pub(crate) fn set_listed_in(&self, sessions: &Arc<SharedSessions>) {
        let _ = self.listed_in.set(Arc::downgrade(sessions));
    }

    /// End the session for every participant. Its key is free afterwards:
    /// the next transport to use it gets a new session.
    pub async fn close(&self) -> Result<()> {
        if self.closed.swap(true, Ordering::AcqRel) {
            return Ok(());
        }
        if let Some(sessions) = self.listed_in.get().and_then(Weak::upgrade) {
            let mut sessions = sessions.write().await;
            // A session that ended by itself may have a successor by now.
            let listed = sessions.get(&self.key);
            if listed.is_some_and(|listed| std::ptr::eq(Arc::as_ptr(listed), self)) {
                sessions.remove(&self.key);
            }
        }
        self.session_handle.lock().await.close().await
    }

    fn spawn_output_drainers(self: &Arc<Self>, receivers: ClientOutputReceivers) {
        let ClientOutputReceivers {
            audio_rx,
            video_rx,
            data_rx,
        } = receivers;

        // The last drainer to see its kind end announces the drain on every
        // kind, so a subscriber that counts the markers knows each kind has
        // delivered everything before it.
        let remaining = Arc::new(AtomicUsize::new(3));
        let all = [
            self.audio_tx.clone(),
            self.video_tx.clone(),
            self.data_tx.clone(),
        ];
        for (rx, tx) in [
            (audio_rx, self.audio_tx.clone()),
            (video_rx, self.video_tx.clone()),
            (data_rx, self.data_tx.clone()),
        ] {
            Self::spawn_output_drainer(
                rx,
                tx,
                Arc::clone(&remaining),
                all.clone(),
                Arc::clone(&self.drain_requested),
            );
        }
    }

    fn spawn_output_drainer(
        mut rx: mpsc::Receiver<TransportData>,
        tx: broadcast::Sender<TransportData>,
        remaining: Arc<AtomicUsize>,
        all: [broadcast::Sender<TransportData>; 3],
        drain_requested: Arc<AtomicBool>,
    ) {
        tokio::spawn(async move {
            while let Some(mut output) = rx.recv().await {
                // Every subscriber clones on receive; promote once so those
                // clones share one sample allocation. Metadata carries the
                // output's participant attribution.
                output.data = output.data.into_shared();
                let _ = tx.send(output);
            }
            if remaining.fetch_sub(1, Ordering::AcqRel) == 1
                && drain_requested.load(Ordering::Acquire)
            {
                for tx in all {
                    let _ = tx.send(drained_marker());
                }
            }
        });
    }
}

/// Metadata key of the frame a drained shared session broadcasts once on each
/// output kind after its last output ([`SharedPipelineSession::request_drain`]).
pub const DRAINED_MARKER_KEY: &str = "remotemedia.drained";

/// The event a member receives when its session has drained.
pub const DRAINED_EVENT_TYPE: &str = "remotemedia.drained";

/// The marker frame: `{"type":"remotemedia.drained"}`, tagged with
/// [`DRAINED_MARKER_KEY`].
pub fn drained_marker() -> TransportData {
    TransportData::new(RuntimeData::Json(
        serde_json::json!({ "type": DRAINED_EVENT_TYPE }),
    ))
    .with_metadata(DRAINED_MARKER_KEY.to_string(), "1".to_string())
}

/// Whether `data` is the drain marker of [`drained_marker`].
pub fn is_drained_marker(data: &TransportData) -> bool {
    data.metadata.contains_key(DRAINED_MARKER_KEY)
}
