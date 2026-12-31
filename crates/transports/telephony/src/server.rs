//! A SIP server for running a phone service: it owns the signalling socket
//! and every call's transactions, and hands each new call to the host to
//! accept or refuse.
//!
//! ```no_run
//! # use remotemedia_telephony::*;
//! # use std::sync::Arc;
//! # async fn serve(
//! #     executor: Arc<remotemedia_core::transport::PipelineExecutor>,
//! #     manifest: Arc<remotemedia_core::manifest::Manifest>,
//! # ) -> Result<()> {
//! let server = SipServer::bind(TelephonyTransportConfig::default(), executor).await?;
//! while let Some(incoming) = server.next_call().await {
//!     let manifest = Arc::clone(&manifest);
//!     tokio::spawn(async move {
//!         let mut call = incoming.accept(AcceptOptions::new(manifest)).await?;
//!         while let Some(event) = call.next_event().await {
//!             println!("{event:?}");
//!         }
//!         Ok::<_, Error>(())
//!     });
//! }
//! # Ok(()) }
//! ```
//!
//! What it does by itself: `100 Trying` at once, repeated requests answered
//! with the response they already got, `200 OK` repeated until the caller's
//! ACK, CANCEL, BYE in both directions, hold and other changes by re-INVITE
//! or UPDATE, OPTIONS, and `503` when full or draining so that a carrier
//! tries the next server. SIP over UDP and TLS, RFC 3261, answering side
//! only; audio as RTP or, if the caller offers it, as SRTP.

use crate::access::{parse_ranges, AccessControl, EncryptionRules};
use crate::call::{
    ActiveCall, AnswerProof, Call, CallEncryption, CallEvent, CallInfo, EndCause, Moment,
};
use crate::call_stream::{self, SessionFlushes, SessionScope};
use crate::codec::CodecMap;
use crate::dtmf;
use crate::media_loop::{CallAudioSender, CallMedia, MediaEnd, MediaNotice, MediaUpdate};
use crate::metrics::CallCounters;
use crate::rtp::{RtpMediaSession, RtpOutboundMediaSession, RtpPortAllocator};
use crate::rtp_source::TrustedSources;
use crate::sdp::{parse_secure_audio_offer, LocalAudio, MediaDirection, SdpAudioOffer};
use crate::session::{metadata_keys, ParticipantRole};
use crate::sip_message::{self as sip, SipMessage, StartLine};
use crate::srtp::{MediaSecurity, SdesKey, Srtp, SrtpKeys, SrtpSuite};
use crate::tap::TapSender;
use crate::tls::{self, Connection, Received, TlsEndpoint};
use crate::{AudioCodec, Error, Result, TelephonyTransportConfig};
use ipnet::IpNet;
use remotemedia_core::manifest::Manifest;
use remotemedia_core::transport::data::participant;
use remotemedia_core::transport::{Participant, PipelineExecutor};
use std::collections::HashMap;
use std::hash::{Hash, Hasher};
use std::net::{IpAddr, SocketAddr};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, Instant, SystemTime};
use tokio::net::UdpSocket;
use tokio::sync::{mpsc, oneshot, watch};
use tracing::{debug, info, warn};

/// RFC 3261 timer T1: the first wait before a message is repeated.
const T1: Duration = Duration::from_millis(500);
/// Timer T2: the longest wait between repeats.
const T2: Duration = Duration::from_secs(4);
/// 64 x T1: how long a message is repeated, and a transaction remembered.
const TRANSACTION_TIME: Duration = Duration::from_secs(32);
/// How long a host may take to decide on a call before it is refused.
const DECISION_TIME: Duration = Duration::from_secs(180);
/// Transactions remembered; beyond it new requests are ignored.
const MAX_TRANSACTIONS: usize = 50_000;
/// Every RTP frame is 20 ms, whatever the caller prefers to send.
const FRAME: Duration = Duration::from_millis(20);
const FRAME_MS: u16 = 20;
const JITTER_DEPTH_PACKETS: usize = 4;
/// Payload type of keypad digits when we make the offer.
const OUR_TELEPHONE_EVENT: u8 = 101;
const OUR_OPUS: u8 = 111;
const ALLOW: &str = "INVITE, ACK, BYE, CANCEL, OPTIONS, UPDATE, INFO, NOTIFY";
/// How long a transfer may ring at its target.
const TRANSFER_TIME: Duration = Duration::from_secs(90);
/// The cause of a call that went on elsewhere.
const TRANSFERRED_CAUSE: &str = "transferred";
/// Why [`SipServer::shutdown`] ends calls.
const SHUTDOWN_CAUSE: &str = "server_shutdown";
const SERVER: &str = "RemoteMedia Telephony";

/// How to answer a call.
#[derive(Debug, Clone)]
pub struct AcceptOptions {
    /// The pipeline of this call.
    pub manifest: Arc<Manifest>,
    /// The host's id of the call, in the metadata of its frames and events.
    /// Random if not given.
    pub call_id: Option<String>,
    /// The engine session: a private one unless said otherwise.
    pub session: SessionScope,
    /// End the call this long after it was answered.
    pub max_duration: Option<Duration>,
    /// Provide both directions of the audio ([`ActiveCall::take_tap`]).
    pub tap: bool,
    /// Refuse the call unless it is encrypted (SIP over TLS and SRTP), also
    /// where the configuration does not ask for it: for hosts that know the
    /// trunk by the number called.
    pub require_encryption: bool,
}

impl AcceptOptions {
    /// A private session running `manifest`.
    pub fn new(manifest: Arc<Manifest>) -> Self {
        Self {
            manifest,
            call_id: None,
            session: SessionScope::Private,
            max_duration: None,
            tap: false,
            require_encryption: false,
        }
    }
}

/// A SIP server on one UDP address and, if configured, one for TLS. Clones are the same server; it stops
/// receiving when the last is dropped. Use [`Self::shutdown`] to end calls
/// properly first.
#[derive(Clone)]
pub struct SipServer {
    inner: Arc<Inner>,
    _running: Arc<StopOnDrop>,
}

struct StopOnDrop(watch::Sender<bool>);

impl Drop for StopOnDrop {
    fn drop(&mut self) {
        self.0.send_replace(true);
    }
}

struct Inner {
    config: TelephonyTransportConfig,
    executor: Arc<PipelineExecutor>,
    socket: UdpSocket,
    local_addr: SocketAddr,
    tls: Option<Arc<TlsEndpoint>>,
    encryption: EncryptionRules,
    access: AccessControl,
    trusted_ranges: Vec<IpNet>,
    rtp_ports: RtpPortAllocator,
    session_flushes: SessionFlushes,
    draining: AtomicBool,
    state: Mutex<State>,
    /// New calls for the host; taken away at shutdown.
    new_calls: Mutex<Option<mpsc::Sender<IncomingCall>>>,
    calls: tokio::sync::Mutex<mpsc::Receiver<IncomingCall>>,
}

#[derive(Default)]
struct State {
    /// Requests received, by transaction key.
    transactions: HashMap<String, Transaction>,
    /// Keys of the INVITEs that began a call, by Call-ID, caller tag and
    /// CSeq: the same one over another path is a loop.
    initial: HashMap<(String, String, u32), String>,
    /// Requests of ours awaiting a response, by branch.
    requests: HashMap<String, mpsc::UnboundedSender<u16>>,
    dialogs: HashMap<DialogId, Arc<Dialog>>,
}

/// How somebody is reached.
#[derive(Clone)]
enum Path {
    Udp(SocketAddr),
    Tls(Arc<Connection>),
}

impl Path {
    fn addr(&self) -> SocketAddr {
        match self {
            Self::Udp(addr) => *addr,
            Self::Tls(connection) => connection.peer,
        }
    }

    fn is_tls(&self) -> bool {
        matches!(self, Self::Tls(_))
    }
}

/// A request received and what it was answered with.
struct Transaction {
    destination: Path,
    /// The last response, sent again when the request is repeated.
    response: Option<Arc<str>>,
    /// When it is forgotten; `None` while undecided.
    expires: Option<Instant>,
    /// For the INVITE that begins a call.
    invite: Option<Arc<Invite>>,
}

/// An INVITE that begins a call, until it has its final response.
struct Invite {
    request: Request,
    /// Our tag of the dialog, the same in every response.
    local_tag: String,
    /// `None`: the caller wants us to offer.
    offer: Option<SdpAudioOffer>,
    agreed: Agreed,
    received: Instant,
    cancelled: watch::Sender<bool>,
    /// The caller acknowledged our refusal.
    acked: watch::Sender<bool>,
    /// The caller was told that it rings.
    rang: AtomicBool,
}

/// A received request with what is needed to answer it.
#[derive(Clone)]
struct Request {
    message: SipMessage,
    method: String,
    uri: String,
    peer: SocketAddr,
    /// Where responses go.
    destination: Path,
    /// The top Via as responses carry it.
    via: String,
    key: String,
}

/// The codec of a call and how it is numbered.
#[derive(Debug, Clone)]
struct Agreed {
    codec: AudioCodec,
    payload_type: u8,
    codec_map: CodecMap,
    telephone_event: Option<u8>,
    security: Security,
}

/// How the audio of a call is protected, as far as that is agreed.
#[derive(Debug, Clone)]
enum Security {
    Plain,
    /// Ours to choose from; the caller's comes with its answer.
    Offered(Vec<SdesKey>),
    Srtp(SrtpKeys),
}

impl Security {
    fn offer() -> Self {
        Self::Offered(
            (1..)
                .zip(SrtpSuite::ALL)
                .map(|(tag, suite)| SdesKey::generate(tag, suite))
                .collect(),
        )
    }

    /// What `theirs`, an answer to ours or an offer, makes of it. `None` if
    /// they do not fit: above all, what was encrypted never becomes plain.
    fn agree(current: Option<&Self>, theirs: &SdpAudioOffer, is_answer: bool) -> Option<Self> {
        let current = current.unwrap_or(&Self::Plain);
        if theirs.is_plain_rtp() {
            return matches!(current, Self::Plain).then_some(Self::Plain);
        }
        if !theirs.is_srtp() {
            return None;
        }
        let first = theirs.crypto.first()?;
        let (ours, theirs) = match current {
            Self::Offered(offered) if is_answer => {
                let chosen = |ours: &&SdesKey| ours.tag == first.tag && ours.suite == first.suite;
                (offered.iter().find(chosen)?.clone(), first)
            }
            Self::Srtp(keys) if is_answer => (
                keys.ours.clone(),
                (first.suite == keys.ours.suite).then_some(first)?,
            ),
            Self::Offered(_) => return None,
            Self::Plain if is_answer => return None,
            Self::Plain => (SdesKey::generate(first.tag, first.suite), first),
            // The same key again: ours stays too, and so does the count of
            // packets that belongs to them.
            Self::Srtp(keys) => match theirs.crypto.iter().find(|key| key.is_same(&keys.theirs)) {
                Some(same) => {
                    let mut ours = keys.ours.clone();
                    ours.tag = same.tag;
                    (ours, same)
                }
                None => (SdesKey::generate(first.tag, first.suite), first),
            },
        };
        Some(Self::Srtp(SrtpKeys {
            ours,
            theirs: theirs.clone(),
        }))
    }

    /// Our `a=crypto` lines.
    fn ours(&self) -> Vec<SdesKey> {
        match self {
            Self::Plain => Vec::new(),
            Self::Offered(keys) => keys.clone(),
            Self::Srtp(keys) => vec![keys.ours.clone()],
        }
    }

    fn keys(&self) -> Option<SrtpKeys> {
        match self {
            Self::Srtp(keys) => Some(keys.clone()),
            Self::Plain | Self::Offered(_) => None,
        }
    }

    fn media(&self) -> Result<MediaSecurity> {
        Ok(match self {
            Self::Plain => MediaSecurity::Plain,
            Self::Offered(_) => MediaSecurity::AwaitingKey,
            Self::Srtp(keys) => MediaSecurity::Srtp(Box::new(Srtp::new(keys.clone())?)),
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct DialogId {
    call_id: String,
    local_tag: String,
    remote_tag: String,
}

/// The signalling of an answered call.
struct Dialog {
    id: DialogId,
    /// Our address with our tag: `To` of the caller's requests.
    local: String,
    /// The caller's: `From` of its requests.
    remote: String,
    /// Host and port we are reached at.
    host: String,
    /// The Contact of our 200.
    contact: String,
    /// In that Contact and nowhere before it, so whoever sends requests
    /// there has our answer.
    token: String,
    /// The call came over TLS and is not for anybody else to see or change.
    tls: bool,
    /// Our tag was given out with a `180` already and proves nothing alone.
    rang: bool,
    call: Arc<Call>,
    state: Mutex<DialogState>,
}

struct DialogState {
    /// The caller's Contact.
    remote_target: String,
    route_set: Vec<String>,
    remote_cseq: u32,
    local_cseq: u32,
    /// Where the caller's last request came from.
    peer: Path,
    /// Our side of the media as last described.
    audio: LocalAudio,
    agreed: Agreed,
    on_hold: bool,
    /// An INVITE answered with 200 and not acknowledged yet.
    unacknowledged: Option<Unacknowledged>,
    transfer: Option<Transfer>,
}

/// A transfer under way.
struct Transfer {
    /// The caller's phone said it will dial.
    accepted: bool,
    /// What it reports about that, as SIP status codes.
    progress: mpsc::UnboundedSender<u16>,
}

struct Unacknowledged {
    cseq: u32,
    /// We made the offer; the ACK carries the answer.
    our_offer: bool,
    acked: watch::Sender<bool>,
}

impl SipServer {
    /// Bind the SIP address and start answering.
    pub async fn bind(
        config: TelephonyTransportConfig,
        executor: Arc<PipelineExecutor>,
    ) -> Result<Self> {
        config.validate()?;
        let socket = UdpSocket::bind(&config.sip_bind_address).await?;
        let local_addr = socket.local_addr()?;
        let (new_calls, calls) = mpsc::channel(config.max_active_calls as usize);
        let (stop, stopped) = watch::channel(false);
        let (received, connections) = mpsc::channel(256);
        let tls = match &config.tls {
            Some(tls) => Some(Arc::new(
                TlsEndpoint::bind(tls, received, stopped.clone()).await?,
            )),
            None => None,
        };
        let inner = Arc::new(Inner {
            access: AccessControl::new(&config),
            encryption: EncryptionRules::new(&config)?,
            trusted_ranges: parse_ranges(&config.trusted_media_peers)?,
            rtp_ports: RtpPortAllocator::new(config.rtp_port_start, config.rtp_port_end)?
                .with_bind_ip(local_addr.ip()),
            session_flushes: SessionFlushes::default(),
            config,
            executor,
            socket,
            local_addr,
            tls,
            draining: AtomicBool::new(false),
            state: Mutex::default(),
            new_calls: Mutex::new(Some(new_calls)),
            calls: tokio::sync::Mutex::new(calls),
        });
        if let Some(tls) = &inner.tls {
            let access = Arc::clone(&inner);
            let allowed = move |peer| access.access.allows(peer);
            tokio::spawn(Arc::clone(tls).accept_loop(allowed));
        }
        tokio::spawn(Arc::clone(&inner).receive_loop(connections, stopped));
        Ok(Self {
            inner,
            _running: Arc::new(StopOnDrop(stop)),
        })
    }

    /// The address SIP is received at.
    pub fn local_addr(&self) -> SocketAddr {
        self.inner.local_addr
    }

    /// The address SIP over TLS is received at.
    pub fn tls_addr(&self) -> Option<SocketAddr> {
        self.inner.tls.as_ref().map(|tls| tls.local_addr)
    }

    /// The next new call. It has been told `100 Trying`; decide in a task of
    /// its own so that the next one does not wait. `None` after
    /// [`Self::shutdown`].
    pub async fn next_call(&self) -> Option<IncomingCall> {
        self.inner.calls.lock().await.recv().await
    }

    /// Answer every call with this pipeline, in the session the
    /// configuration names, until [`Self::shutdown`].
    pub async fn answer_all(&self, manifest: Arc<Manifest>) {
        while let Some(incoming) = self.next_call().await {
            let options = AcceptOptions {
                session: self.inner.config.session_scope(),
                ..AcceptOptions::new(Arc::clone(&manifest))
            };
            tokio::spawn(async move {
                let sip_call_id = incoming.info().sip_call_id.clone();
                match incoming.accept(options).await {
                    Ok(mut call) => while call.next_event().await.is_some() {},
                    Err(Error::CallCancelled) => {}
                    Err(error) => warn!("call {sip_call_id} could not be answered: {error}"),
                }
            });
        }
    }

    /// Refuse new calls with `503`, and answer OPTIONS with it, so that
    /// carriers go elsewhere. Running calls go on.
    pub fn set_draining(&self, draining: bool) {
        self.inner.draining.store(draining, Ordering::Release);
    }

    /// Calls that are up or being decided on.
    pub fn active_calls(&self) -> usize {
        self.inner.state().active_calls()
    }

    /// Refuse new calls, hang up every running one with the cause
    /// `server_shutdown`, and wait at most `grace` for the goodbyes.
    pub async fn shutdown(&self, grace: Duration) {
        self.set_draining(true);
        // Undecided calls still in the queue are refused as they drop.
        self.inner
            .new_calls
            .lock()
            .ok()
            .and_then(|mut tx| tx.take());
        let mut calls = self.inner.calls.lock().await;
        while let Some(call) = calls.recv().await {
            drop(call);
        }
        drop(calls);
        let running: Vec<Arc<Call>> = self
            .inner
            .state()
            .dialogs
            .values()
            .map(|dialog| Arc::clone(&dialog.call))
            .collect();
        for call in &running {
            call.end(EndCause::Host(SHUTDOWN_CAUSE.into()));
        }
        let _ = tokio::time::timeout(grace, async {
            for call in &running {
                let _ = call.closed.subscribe().wait_for(|closed| *closed).await;
            }
        })
        .await;
    }
}

/// A new call, waiting for the host's decision. Dropped without one, it is
/// refused with `503`.
pub struct IncomingCall {
    inner: Arc<Inner>,
    invite: Arc<Invite>,
    info: CallInfo,
    decided: bool,
}

impl IncomingCall {
    /// What the INVITE said.
    pub fn info(&self) -> &CallInfo {
        &self.info
    }

    /// Tell the caller that it rings (`180`).
    pub async fn ringing(&self) {
        self.invite.rang.store(true, Ordering::Release);
        let response = self.inner.answer(
            &self.invite.request,
            180,
            &self.invite.local_tag,
            &[self.inner.contact_header(&self.invite.request)],
            None,
        );
        let undecided = self
            .inner
            .state()
            .transactions
            .get_mut(&self.invite.request.key)
            .filter(|transaction| transaction.expires.is_none())
            .map(|transaction| transaction.response = Some(Arc::clone(&response)));
        if undecided.is_some() {
            self.inner
                .send(&response, &self.invite.request.destination)
                .await;
        }
    }

    /// Resolves when the caller gives up before the call is answered.
    pub async fn cancelled(&self) {
        let _ = self
            .invite
            .cancelled
            .subscribe()
            .wait_for(|cancelled| *cancelled)
            .await;
    }

    /// Refuse the call with this status (300 to 699).
    pub async fn reject(self, status: u16) {
        self.reject_with(status, sip::reason_phrase(status), None)
            .await;
    }

    /// [`Self::reject`] with a reason text and a `Retry-After`.
    pub async fn reject_with(mut self, status: u16, reason: &str, retry_after_secs: Option<u32>) {
        self.decided = true;
        let status = if (300..700).contains(&status) {
            status
        } else {
            warn!("{status} cannot refuse a call, using 500");
            500
        };
        self.inner
            .refuse(&self.invite, status, reason, retry_after_secs)
            .await;
    }

    /// Answer the call: open its session, then send `200 OK` until the
    /// caller acknowledges it. Silence is sent from then on; speak when
    /// [`CallEvent::Answered`] (or `media_ready` on the session) says the
    /// caller hears it.
    ///
    /// Fails with [`Error::CallCancelled`] if the caller gave up meanwhile.
    /// With [`Error::EncryptionRequired`] it has been told `403` (SIP was not
    /// encrypted) or `488` (the audio), after any other error `503`.
    pub async fn accept(mut self, options: AcceptOptions) -> Result<ActiveCall> {
        self.decided = true;
        if options.require_encryption {
            let plain_media = matches!(self.invite.agreed.security, Security::Plain);
            let status = match self.info.encryption.signalling {
                false => Some(403),
                // Without an offer of the caller, ours will ask for SRTP.
                true if plain_media && self.invite.offer.is_some() => Some(488),
                true => None,
            };
            if let Some(status) = status {
                self.inner
                    .refuse(&self.invite, status, sip::reason_phrase(status), None)
                    .await;
                return Err(Error::EncryptionRequired);
            }
        }
        let mut cancelled = self.invite.cancelled.subscribe();
        // On a task of its own: a cancelled call must not stop the engine
        // half way through building a session. The session then ends as its
        // stream is dropped.
        let opening = tokio::spawn(Arc::clone(&self.inner).open_media(
            Arc::clone(&self.invite),
            self.info.clone(),
            options,
        ));
        let opened = tokio::select! {
            biased;
            _ = cancelled.wait_for(|cancelled| *cancelled) => return Err(Error::CallCancelled),
            opened = opening => opened
                .unwrap_or_else(|error| Err(Error::Session(format!("call setup failed: {error}")))),
        };
        match opened {
            Ok(opened) => self.inner.answer_call(&self.invite, opened).await,
            Err(error) => {
                self.inner
                    .refuse(&self.invite, 503, sip::reason_phrase(503), None)
                    .await;
                Err(error)
            }
        }
    }
}

impl Drop for IncomingCall {
    fn drop(&mut self) {
        if self.decided {
            return;
        }
        if let Ok(runtime) = tokio::runtime::Handle::try_current() {
            let (inner, invite) = (Arc::clone(&self.inner), Arc::clone(&self.invite));
            runtime.spawn(async move {
                inner
                    .refuse(&invite, 503, sip::reason_phrase(503), None)
                    .await;
            });
        }
    }
}

/// Everything of a call but its signalling.
struct OpenedCall {
    call: Arc<Call>,
    active: ActiveCall,
    media: CallMedia,
    notices: mpsc::UnboundedReceiver<MediaNotice>,
    audio: LocalAudio,
    agreed: Agreed,
    max_duration: Option<Duration>,
}

impl State {
    fn active_calls(&self) -> usize {
        let undecided = self
            .initial
            .values()
            .filter(|key| {
                self.transactions
                    .get(*key)
                    .is_some_and(|transaction| transaction.expires.is_none())
            })
            .count();
        let running = self
            .dialogs
            .values()
            .filter(|dialog| dialog.call.report.borrow().is_none())
            .count();
        undecided + running
    }
}

impl Inner {
    fn state(&self) -> MutexGuard<'_, State> {
        // Every change under the lock is complete in itself.
        self.state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    fn is_shut_down(&self) -> bool {
        self.new_calls.lock().map_or(true, |tx| tx.is_none())
    }

    async fn receive_loop(
        self: Arc<Self>,
        mut connections: mpsc::Receiver<Received>,
        mut stopped: watch::Receiver<bool>,
    ) {
        let mut buf = vec![0_u8; self.config.max_sip_datagram_bytes];
        let mut housekeeping = tokio::time::interval(Duration::from_secs(1));
        housekeeping.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            tokio::select! {
                _ = until(&mut stopped, |stopped| *stopped) => return,
                _ = housekeeping.tick() => self.forget_old_transactions().await,
                received = self.socket.recv_from(&mut buf) => match received {
                    Ok((len, peer)) => self.receive(&buf[..len], Path::Udp(peer)).await,
                    // A port-unreachable for something we sent.
                    Err(error) => debug!("SIP receive: {error}"),
                },
                Some((message, connection)) = connections.recv() => {
                    self.receive(&message, Path::Tls(connection)).await;
                }
            }
        }
    }

    async fn forget_old_transactions(self: &Arc<Self>) {
        self.access.forget_idle_peers();
        let now = Instant::now();
        let undecided: Vec<Arc<Invite>> = {
            let mut state = self.state();
            let State {
                transactions,
                initial,
                ..
            } = &mut *state;
            let before = transactions.len();
            transactions
                .retain(|_, transaction| transaction.expires.is_none_or(|expires| now < expires));
            if transactions.len() != before {
                initial.retain(|_, key| transactions.contains_key(key));
            }
            transactions
                .values()
                .filter(|transaction| transaction.expires.is_none())
                .filter_map(|transaction| transaction.invite.clone())
                .filter(|invite| now.duration_since(invite.received) > DECISION_TIME)
                .collect()
        };
        for invite in undecided {
            warn!(
                "call {} was not decided on in time",
                invite.request.message.call_id()
            );
            invite.cancelled.send_replace(true);
            self.refuse(&invite, 480, sip::reason_phrase(480), None)
                .await;
        }
    }

    async fn send(&self, message: &str, to: &Path) {
        match to {
            Path::Udp(addr) => {
                if let Err(error) = self.socket.send_to(message.as_bytes(), addr).await {
                    debug!("SIP send to {addr}: {error}");
                }
            }
            Path::Tls(connection) => {
                if !connection.send(message) {
                    debug!("the TLS connection of {} is closed", connection.peer);
                }
            }
        }
    }

    async fn receive(self: &Arc<Self>, datagram: &[u8], from: Path) {
        let peer = from.addr();
        if datagram.iter().all(u8::is_ascii_whitespace) {
            // A keep-alive (RFC 5626); the double one wants an echo.
            if datagram == b"\r\n\r\n" {
                self.send("\r\n", &from).await;
            }
            return;
        }
        let message = match SipMessage::parse(datagram) {
            Ok(message) => message,
            Err(error) => {
                debug!("ignored datagram from {peer}: {error}");
                return;
            }
        };
        let (method, uri) = match message.start.clone() {
            StartLine::Request { method, uri } => (method, uri),
            StartLine::Response { code } => {
                self.receive_response(&message, code);
                return;
            }
        };
        let (reply_to, via) = sip::response_route(message.top_via(), peer);
        let destination = match from {
            Path::Udp(_) => Path::Udp(reply_to),
            connection => connection,
        };
        let request = Request {
            key: transaction_key(&message, &method),
            message,
            method,
            uri,
            peer,
            destination,
            via,
        };
        if !self.access.allows(peer) {
            if request.method != "ACK" {
                let response = self.answer(&request, 403, &stateless_tag(&request), &[], None);
                self.send(&response, &request.destination).await;
            }
            return;
        }
        self.receive_request(request).await;
    }

    async fn receive_request(self: &Arc<Self>, request: Request) {
        match request.method.as_str() {
            "ACK" => return self.receive_ack(&request).await,
            "CANCEL" => return self.receive_cancel(&request).await,
            _ => {}
        }
        let known = {
            let state = self.state();
            if state.transactions.len() >= MAX_TRANSACTIONS {
                warn!("too many SIP transactions, request ignored");
                return;
            }
            state.transactions.get(&request.key).map(|transaction| {
                (
                    transaction.response.clone(),
                    transaction.destination.clone(),
                )
            })
        };
        if let Some((response, destination)) = known {
            // Repeated because our response was lost or is late.
            if let Some(response) = response {
                self.send(&response, &destination).await;
            }
            return;
        }

        if let Some(local_tag) = request.message.to_tag() {
            let id = DialogId {
                call_id: request.message.call_id().to_string(),
                local_tag: local_tag.to_string(),
                remote_tag: request.message.from_tag().to_string(),
            };
            let dialog = self.state().dialogs.get(&id).cloned();
            return match dialog {
                Some(dialog) => self.receive_in_dialog(&dialog, request).await,
                None => self.respond(&request, 481, &[], None).await,
            };
        }
        match request.method.as_str() {
            "INVITE" => self.receive_invite(request).await,
            "OPTIONS" => self.respond_options(&request).await,
            "BYE" | "UPDATE" | "INFO" | "PRACK" => self.respond(&request, 481, &[], None).await,
            _ => {
                let allow = [("Allow", ALLOW.to_string())];
                self.respond(&request, 405, &allow, None).await;
            }
        }
    }

    async fn respond_options(&self, request: &Request) {
        let status = if self.draining.load(Ordering::Acquire) {
            503
        } else {
            200
        };
        let headers = [
            ("Allow", ALLOW.to_string()),
            ("Accept", "application/sdp".to_string()),
        ];
        self.respond(request, status, &headers, None).await;
    }

    // ─── Responses ──────────────────────────────────────────────────────

    /// Write a response.
    fn answer(
        &self,
        request: &Request,
        status: u16,
        local_tag: &str,
        headers: &[(&str, String)],
        sdp: Option<&str>,
    ) -> Arc<str> {
        self.answer_with_reason(
            request,
            (status, sip::reason_phrase(status)),
            local_tag,
            headers,
            sdp,
        )
    }

    fn answer_with_reason(
        &self,
        request: &Request,
        (status, reason): (u16, &str),
        local_tag: &str,
        headers: &[(&str, String)],
        sdp: Option<&str>,
    ) -> Arc<str> {
        let message = &request.message;
        let mut out = format!(
            "SIP/2.0 {status} {}\r\nVia: {}\r\n",
            sip::one_line(reason),
            request.via
        );
        let mut line = |name: &str, value: &str| {
            out.push_str(name);
            out.push_str(": ");
            out.push_str(value);
            out.push_str("\r\n");
        };
        for via in message.list("via").iter().skip(1) {
            line("Via", via);
        }
        if request.method == "INVITE" && status < 300 {
            for route in message.list("record-route") {
                line("Record-Route", route);
            }
        }
        line("From", message.header("from").unwrap_or_default());
        let to = message.header("to").unwrap_or_default();
        if status == 100 || sip::tag(to).is_some() {
            line("To", to);
        } else {
            line("To", &format!("{to};tag={local_tag}"));
        }
        line("Call-ID", message.call_id());
        line("CSeq", message.header("cseq").unwrap_or_default());
        for (name, value) in headers {
            line(name, value);
        }
        line("Server", SERVER);
        match sdp {
            Some(sdp) => {
                line("Content-Type", "application/sdp");
                line("Content-Length", &sdp.len().to_string());
                out.push_str("\r\n");
                out.push_str(sdp);
            }
            None => out.push_str("Content-Length: 0\r\n\r\n"),
        }
        out.into()
    }

    /// Answer a request other than an INVITE, and remember the answer for
    /// when it is repeated.
    async fn respond(
        &self,
        request: &Request,
        status: u16,
        headers: &[(&str, String)],
        sdp: Option<&str>,
    ) {
        let response = self.answer(request, status, &stateless_tag(request), headers, sdp);
        self.state().transactions.insert(
            request.key.clone(),
            Transaction {
                destination: request.destination.clone(),
                response: Some(Arc::clone(&response)),
                expires: Some(Instant::now() + TRANSACTION_TIME),
                invite: None,
            },
        );
        self.send(&response, &request.destination).await;
    }

    /// The final response to a new call's INVITE. False if it already has
    /// one.
    fn decide(&self, invite: &Invite, response: &Arc<str>) -> bool {
        let mut state = self.state();
        let undecided = state
            .transactions
            .get_mut(&invite.request.key)
            .filter(|transaction| transaction.expires.is_none());
        let Some(transaction) = undecided else {
            return false;
        };
        transaction.response = Some(Arc::clone(response));
        transaction.expires = Some(Instant::now() + TRANSACTION_TIME);
        true
    }

    async fn refuse(
        self: &Arc<Self>,
        invite: &Arc<Invite>,
        status: u16,
        reason: &str,
        retry_after_secs: Option<u32>,
    ) {
        let retry_after = retry_after_secs.map(|secs| ("Retry-After", secs.to_string()));
        let response = self.answer_with_reason(
            &invite.request,
            (status, reason),
            &invite.local_tag,
            retry_after.as_slice(),
            None,
        );
        if !self.decide(invite, &response) {
            return;
        }
        info!(
            "call {} refused: {status}",
            invite.request.message.call_id()
        );
        self.send_refusal(invite, response).await;
    }

    /// Send a refusal until it is acknowledged, or once if it cannot be lost.
    async fn send_refusal(self: &Arc<Self>, invite: &Invite, response: Arc<str>) {
        let destination = invite.request.destination.clone();
        self.send(&response, &destination).await;
        if !destination.is_tls() {
            self.repeat_until(response, destination, invite.acked.subscribe(), || {});
        }
    }

    /// Repeat a final response to an INVITE until its ACK. `given_up` runs
    /// if none comes; nothing does if the call ends first.
    fn repeat_until(
        self: &Arc<Self>,
        response: Arc<str>,
        destination: Path,
        mut acked: watch::Receiver<bool>,
        given_up: impl FnOnce() + Send + 'static,
    ) {
        let inner = Arc::clone(self);
        tokio::spawn(async move {
            let give_up_at = Instant::now() + TRANSACTION_TIME;
            let mut wait = T1;
            loop {
                tokio::select! {
                    _ = until(&mut acked, |acked| *acked) => return,
                    _ = tokio::time::sleep(wait) => {}
                }
                if Instant::now() >= give_up_at {
                    return given_up();
                }
                inner.send(&response, &destination).await;
                wait = (wait * 2).min(T2);
            }
        });
    }

    // ─── New calls ──────────────────────────────────────────────────────

    async fn receive_invite(self: &Arc<Self>, request: Request) {
        let message = &request.message;
        let Some((cseq, "INVITE")) = message.cseq() else {
            return self.refuse_early(request, 400, &[]).await;
        };
        let initial = (
            message.call_id().to_string(),
            message.from_tag().to_string(),
            cseq,
        );
        let (looped, active) = {
            let state = self.state();
            (state.initial.contains_key(&initial), state.active_calls())
        };
        if looped {
            return self.refuse_early(request, 482, &[]).await;
        }
        if self.access.over_rate(request.peer.ip())
            || self.draining.load(Ordering::Acquire)
            || active >= self.config.max_active_calls as usize
        {
            return self.refuse_early(request, 503, &[]).await;
        }
        let encrypted = request.destination.is_tls();
        let must_encrypt = self.encryption.required(request.peer.ip());
        if !encrypted && (must_encrypt || sip::is_sips(&request.uri)) {
            warn!("call {} came without TLS", message.call_id());
            return self.refuse_early(request, 403, &[]).await;
        }
        let mut required = message.list("require");
        required.retain(|option| !option.eq_ignore_ascii_case("timer"));
        if !required.is_empty() {
            let unsupported = [("Unsupported", required.join(", "))];
            return self.refuse_early(request, 420, &unsupported).await;
        }
        let offer = match sdp_body(message).map(|sdp| sdp.map(|sdp| parse_secure_audio_offer(&sdp)))
        {
            Ok(None) => None,
            Ok(Some(Ok(offer))) => Some(offer),
            Ok(Some(Err(error))) => {
                warn!("call {}: {error}", message.call_id());
                return self.refuse_early(request, 488, &[]).await;
            }
            Err(status) => return self.refuse_early(request, status, &[]).await,
        };
        let agreed = match &offer {
            Some(offer) => self.agree(offer, None, false),
            None => Some(self.our_offer(must_encrypt)),
        };
        let Some(agreed) = agreed else {
            return self.refuse_early(request, 488, &[]).await;
        };
        if must_encrypt && matches!(agreed.security, Security::Plain) {
            warn!("call {} offers no SRTP", message.call_id());
            return self.refuse_early(request, 488, &[]).await;
        }

        let info = CallInfo {
            sip_call_id: message.call_id().to_string(),
            from: sip::user(sip::uri(message.header("from").unwrap_or_default())),
            to: sip::user(&request.uri),
            from_header: message.header("from").unwrap_or_default().to_string(),
            to_header: message.header("to").unwrap_or_default().to_string(),
            request_uri: request.uri.clone(),
            peer: request.peer,
            received_at: SystemTime::now(),
            encryption: CallEncryption {
                signalling: encrypted,
                media: !matches!(agreed.security, Security::Plain),
            },
            headers: message.headers.clone(),
        };
        let trying = self.answer(&request, 100, "", &[], None);
        let invite = self.remember_invite(request, offer, agreed, Some(Arc::clone(&trying)));
        self.state()
            .initial
            .insert(initial, invite.request.key.clone());
        self.send(&trying, &invite.request.destination).await;

        let call = IncomingCall {
            inner: Arc::clone(self),
            invite,
            info,
            decided: false,
        };
        let host = self.new_calls.lock().ok().and_then(|tx| tx.clone());
        // Without a host, or with one that does not keep up, the call drops
        // and is refused.
        if let Some(host) = host {
            let _ = host.try_send(call);
        }
    }

    fn remember_invite(
        &self,
        request: Request,
        offer: Option<SdpAudioOffer>,
        agreed: Agreed,
        response: Option<Arc<str>>,
    ) -> Arc<Invite> {
        let invite = Arc::new(Invite {
            local_tag: random_tag(),
            offer,
            agreed,
            received: Instant::now(),
            cancelled: watch::channel(false).0,
            acked: watch::channel(false).0,
            rang: AtomicBool::new(false),
            request,
        });
        self.state().transactions.insert(
            invite.request.key.clone(),
            Transaction {
                destination: invite.request.destination.clone(),
                response,
                expires: None,
                invite: Some(Arc::clone(&invite)),
            },
        );
        invite
    }

    /// Refuse an INVITE the host never hears of.
    async fn refuse_early(
        self: &Arc<Self>,
        request: Request,
        status: u16,
        headers: &[(&str, String)],
    ) {
        info!("INVITE from {} refused: {status}", request.peer);
        let invite = self.remember_invite(request, None, self.our_offer(false), None);
        let response = self.answer(&invite.request, status, &invite.local_tag, headers, None);
        if self.decide(&invite, &response) {
            self.send_refusal(&invite, response).await;
        }
    }

    async fn receive_cancel(self: &Arc<Self>, request: &Request) {
        // Same branch as the INVITE it cancels, which has its own key.
        let invite_key = transaction_key(&request.message, "INVITE");
        let invite = self
            .state()
            .transactions
            .get(&invite_key)
            .map(|transaction| transaction.invite.clone());
        let Some(invite) = invite else {
            return self.respond(request, 481, &[], None).await;
        };
        self.respond(request, 200, &[], None).await;
        // Answered already: the caller will see that and hang up.
        let Some(invite) = invite else { return };
        let response = self.answer(&invite.request, 487, &invite.local_tag, &[], None);
        if self.decide(&invite, &response) {
            info!("call {} cancelled", request.message.call_id());
            invite.cancelled.send_replace(true);
            self.send_refusal(&invite, response).await;
        }
    }

    // ─── Media agreement ────────────────────────────────────────────────

    /// The codec both sides have: `current` if a call runs and it is still
    /// offered, else the first of ours. A running call can only change to a
    /// codec of the same rate.
    fn agree(
        &self,
        offer: &SdpAudioOffer,
        current: Option<&Agreed>,
        is_answer: bool,
    ) -> Option<Agreed> {
        if offer.port == 0 {
            return None;
        }
        let security = Security::agree(current.map(|agreed| &agreed.security), offer, is_answer)?;
        let current = current.map(|agreed| agreed.codec);
        let ours = current
            .iter()
            .chain(self.config.codec_preferences.iter().filter(|codec| {
                current.is_none_or(|current| current.clock_rate_hz() == codec.clock_rate_hz())
            }));
        let (codec, payload_type) = ours.copied().find_map(|codec| {
            offer
                .payload_types
                .iter()
                .find(|payload_type| offer.rtpmap.get(payload_type) == Some(&codec))
                .map(|payload_type| (codec, *payload_type))
        })?;
        let mut codec_map = CodecMap::default();
        for payload_type in &offer.payload_types {
            if let Some(other) = offer.rtpmap.get(payload_type) {
                if other.clock_rate_hz() == codec.clock_rate_hz() {
                    codec_map.insert(*payload_type, *other).ok()?;
                }
            }
        }
        Some(Agreed {
            codec,
            payload_type,
            codec_map,
            telephone_event: offer.telephone_event(codec.clock_rate_hz()),
            security,
        })
    }

    /// What we offer when the caller leaves it to us: our G.711 codecs, or
    /// Opus if that is all there is.
    fn our_offer(&self, encrypted: bool) -> Agreed {
        let mut codec_map = CodecMap::default();
        let codecs = self.our_codecs();
        for (codec, payload_type) in &codecs {
            let _ = codec_map.insert(*payload_type, *codec);
        }
        let (codec, payload_type) = codecs[0];
        Agreed {
            codec,
            payload_type,
            codec_map,
            telephone_event: Some(OUR_TELEPHONE_EVENT),
            security: if encrypted {
                Security::offer()
            } else {
                Security::Plain
            },
        }
    }

    fn our_codecs(&self) -> Vec<(AudioCodec, u8)> {
        let g711: Vec<_> = self
            .config
            .codec_preferences
            .iter()
            .filter_map(|codec| match codec {
                AudioCodec::Pcmu => Some((*codec, 0)),
                AudioCodec::Pcma => Some((*codec, 8)),
                AudioCodec::Opus => None,
            })
            .collect();
        if g711.is_empty() {
            vec![(AudioCodec::Opus, OUR_OPUS)]
        } else {
            g711
        }
    }

    /// The address we are reached at from `peer` by what is bound to `bound`.
    fn own_ip(&self, bound: IpAddr, peer: SocketAddr) -> String {
        if let Some(address) = &self.config.advertised_media_address {
            return address.trim().to_string();
        }
        if !bound.is_unspecified() {
            return bound.to_string();
        }
        // The address the system would send from; nothing is sent.
        std::net::UdpSocket::bind(SocketAddr::new(bound, 0))
            .and_then(|socket| {
                socket.connect(peer)?;
                socket.local_addr()
            })
            .map_or_else(|_| "127.0.0.1".into(), |addr| addr.ip().to_string())
    }

    /// `host:port` of our Contact and Via.
    fn own_host(&self, peer: &Path) -> String {
        let bound = match (peer, &self.tls) {
            (Path::Tls(_), Some(tls)) => tls.local_addr,
            _ => self.local_addr,
        };
        let ip = self.own_ip(bound.ip(), peer.addr());
        let port = bound.port();
        if ip.contains(':') {
            format!("[{ip}]:{port}")
        } else {
            format!("{ip}:{port}")
        }
    }

    fn contact_header(&self, request: &Request) -> (&'static str, String) {
        ("Contact", self.contact("remotemedia", request))
    }

    /// Where the sender of `request` reaches us, in the way it did now.
    fn contact(&self, user: &str, request: &Request) -> String {
        let host = self.own_host(&request.destination);
        if sip::is_sips(&request.uri) {
            format!("<sips:{user}@{host}>")
        } else if request.destination.is_tls() {
            format!("<sip:{user}@{host};transport=tls>")
        } else {
            format!("<sip:{user}@{host}>")
        }
    }

    // ─── Answering ──────────────────────────────────────────────────────

    /// Prepare everything the call needs before it can be answered.
    async fn open_media(
        self: Arc<Self>,
        invite: Arc<Invite>,
        info: CallInfo,
        options: AcceptOptions,
    ) -> Result<OpenedCall> {
        let call_id = options
            .call_id
            .filter(|id| !id.is_empty())
            .unwrap_or_else(|| uuid::Uuid::new_v4().to_string());
        let leg_id = format!("{call_id}:caller");
        let role = ParticipantRole::User;

        let mut bound = None;
        for _ in 0..16 {
            let lease = self.rtp_ports.allocate()?;
            match UdpSocket::bind(lease.socket_addr()).await {
                Ok(socket) => {
                    bound = Some((lease, socket));
                    break;
                }
                // Another program has it.
                Err(error) => warn!("RTP port {}: {error}", lease.port()),
            }
        }
        let (rtp_port, rtp_socket) =
            bound.ok_or_else(|| Error::Rtp("no RTP port could be bound".into()))?;

        let participant = Participant::new(leg_id.clone(), role.as_participant_role())
            .with_track_id(leg_id.clone())
            .with_modality(participant::modality::AUDIO)
            .with_metadata(metadata_keys::CALL_ID, call_id.clone())
            .with_metadata(metadata_keys::LEG_ID, leg_id.clone())
            .with_metadata(metadata_keys::PARTICIPANT_ROLE, "user");
        let opened = call_stream::open(
            &self.executor,
            &options.session,
            options.manifest,
            participant,
        )
        .await
        .map_err(|error| Error::Pipeline(error.to_string()))?;

        let session_id = opened.stream.session_id().to_string();
        let control = self.executor.control_bus().get(&session_id);
        let (mut flush_requests, mut session_flushes) = (None, None);
        if let Some(control) = &control {
            let (hook, requests) = mpsc::channel(32);
            control.install_flush_audio_for_hook(hook);
            flush_requests = Some(requests);
            session_flushes = Some(self.session_flushes.subscribe(control).await);
        }

        let mut agreed = invite.agreed.clone();
        if options.require_encryption
            && invite.offer.is_none()
            && matches!(agreed.security, Security::Plain)
        {
            agreed.security = Security::offer();
        }
        let direction = invite
            .offer
            .as_ref()
            .map_or(MediaDirection::SendRecv, |offer| offer.direction.answer());
        let audio = LocalAudio {
            // The RTP ports are bound where SIP over UDP is.
            address: self.own_ip(self.local_addr.ip(), invite.request.peer),
            port: rtp_port.port(),
            session_id: u64::from(rand::random::<u32>()),
            version: 1,
            codecs: match &invite.offer {
                Some(_) => vec![(agreed.codec, agreed.payload_type)],
                None => self.our_codecs(),
            },
            telephone_event: agreed.telephone_event,
            direction,
            crypto: agreed.security.ours(),
        };
        let remote = invite.offer.as_ref().and_then(SdpAudioOffer::media_address);

        let counters: Arc<CallCounters> = Arc::default();
        let inbound = RtpMediaSession::new(
            call_id.clone(),
            leg_id.clone(),
            role,
            agreed.codec_map.clone(),
            JITTER_DEPTH_PACKETS,
        )
        .with_payload_types(agreed.payload_type, agreed.telephone_event)
        .with_copy_context(opened.copies.clone());
        let outbound = RtpOutboundMediaSession::new(
            agreed.codec,
            agreed.payload_type,
            rand::random(),
            // In the lower half, so that a receiver of SRTP that misses the
            // first packets does not miscount (RFC 3711, section 3.3.1).
            rand::random::<u16>() >> 1,
            rand::random(),
            FRAME_MS,
        )?
        .with_copy_context(opened.copies);
        let mut media = CallMedia::new(
            call_id.clone(),
            opened.stream,
            Arc::new(rtp_socket),
            remote.unwrap_or_else(|| SocketAddr::from(([0, 0, 0, 0], 0))),
            inbound,
            CallAudioSender::new(outbound, leg_id.clone(), control.clone()),
            FRAME,
        );
        media.continuous = true;
        media.security = agreed.security.media()?;
        media.media_timeout = Some(self.config.media_timeout_ms)
            .filter(|timeout| *timeout > 0)
            .map(|timeout| Duration::from_millis(timeout.into()));
        media.max_queued = Duration::from_millis(self.config.max_queued_audio_ms.into());
        media.trusted_sources = Some(TrustedSources {
            signalling: Some(invite.request.peer.ip()),
            ranges: self.trusted_ranges.clone(),
        });
        media.flush_requests = flush_requests;
        media.session_flushes = session_flushes;
        media.hold_rtp_port(rtp_port);
        media.counters = Arc::clone(&counters);
        let tap = options.tap.then(|| {
            let (sender, tap) =
                TapSender::new(agreed.codec.clock_rate_hz(), FRAME, Arc::clone(&counters));
            media.tap = Some(sender);
            tap
        });
        let (notice_tx, notices) = mpsc::unbounded_channel();
        media.notices = Some(notice_tx);
        let (update_tx, updates) = mpsc::unbounded_channel();
        media.updates = Some(updates);

        let (call, events) = Call::new(
            info, call_id, leg_id, session_id, control, counters, update_tx,
        );
        let active = ActiveCall {
            call: Arc::clone(&call),
            events,
            tap,
            ended: false,
        };
        Ok(OpenedCall {
            call,
            active,
            media,
            notices,
            audio,
            agreed,
            max_duration: options.max_duration,
        })
    }

    /// Send the 200 and start the call.
    async fn answer_call(
        self: &Arc<Self>,
        invite: &Arc<Invite>,
        opened: OpenedCall,
    ) -> Result<ActiveCall> {
        let OpenedCall {
            call,
            active,
            media,
            notices,
            audio,
            agreed,
            max_duration,
        } = opened;
        let request = &invite.request;
        let message = &request.message;
        let host = self.own_host(&request.destination);
        let token = random_tag();
        let contact = self.contact(&token, request);
        let mut headers = vec![("Contact", contact.clone()), ("Allow", ALLOW.to_string())];
        headers.extend(session_timer(message));
        let sdp = audio.describe(invite.offer.as_ref());
        let response = self.answer(request, 200, &invite.local_tag, &headers, Some(&sdp));

        let on_hold = invite
            .offer
            .as_ref()
            .is_some_and(|offer| !audio.direction.sends() || offer.media_address().is_none());
        let (acked_tx, acked) = watch::channel(false);
        let from = message.header("from").unwrap_or_default().to_string();
        let to = message.header("to").unwrap_or_default();
        let cseq = message.cseq().map_or(0, |(number, _)| number);
        let dialog = Arc::new(Dialog {
            id: DialogId {
                call_id: message.call_id().to_string(),
                local_tag: invite.local_tag.clone(),
                remote_tag: message.from_tag().to_string(),
            },
            local: format!("{to};tag={}", invite.local_tag),
            host,
            contact,
            token,
            tls: request.destination.is_tls(),
            rang: invite.rang.load(Ordering::Acquire),
            state: Mutex::new(DialogState {
                remote_target: sip::uri(message.header("contact").unwrap_or(&from)).to_string(),
                route_set: message
                    .list("record-route")
                    .into_iter()
                    .map(String::from)
                    .collect(),
                remote_cseq: cseq,
                local_cseq: 0,
                peer: match &request.destination {
                    Path::Udp(_) => Path::Udp(request.peer),
                    connection => connection.clone(),
                },
                audio,
                agreed: agreed.clone(),
                on_hold,
                unacknowledged: Some(Unacknowledged {
                    cseq,
                    our_offer: invite.offer.is_none(),
                    acked: acked_tx,
                }),
                transfer: None,
            }),
            remote: from,
            call: Arc::clone(&call),
        });
        // In the table before the 200 can be acknowledged, and not at all if
        // the caller cancelled first.
        self.state()
            .dialogs
            .insert(dialog.id.clone(), Arc::clone(&dialog));
        let _ = call.accepted.set(Moment::now());
        if !self.decide(invite, &response) {
            self.state().dialogs.remove(&dialog.id);
            return Err(Error::CallCancelled);
        }
        if self.is_shut_down() {
            call.end(EndCause::Host(SHUTDOWN_CAUSE.into()));
        }
        if on_hold {
            // Off to a start on hold: nothing is sent until taken back.
            let _ = call.updates.send(renegotiated(&agreed, None, false));
        }
        info!(
            "call {} answered, {:?}{}, RTP port {}",
            call.call_id,
            agreed.codec,
            match agreed.security {
                Security::Plain => "",
                _ => " encrypted",
            },
            media.local_rtp_addr.port()
        );
        self.send(&response, &request.destination).await;
        let unanswered = Arc::clone(&call);
        self.repeat_until(response, request.destination.clone(), acked, move || {
            unanswered.end(EndCause::NoAck);
        });
        let signalling = Arc::new(Signalling {
            inner: Arc::clone(self),
            dialog,
        });
        let _ = call.signalling.set(Arc::downgrade(&signalling));
        tokio::spawn(async move {
            let Signalling { inner, dialog } = &*signalling;
            Arc::clone(inner)
                .run_call(Arc::clone(dialog), media, notices, max_duration)
                .await;
        });
        Ok(active)
    }

    /// Run a call from its answer to the end of its signalling.
    async fn run_call(
        self: Arc<Self>,
        dialog: Arc<Dialog>,
        media: CallMedia,
        mut notices: mpsc::UnboundedReceiver<MediaNotice>,
        max_duration: Option<Duration>,
    ) {
        let call = &dialog.call;
        let give_up_ack_at = tokio::time::Instant::now() + TRANSACTION_TIME;
        let (stop, stopped) = oneshot::channel::<()>();
        let mut media = tokio::spawn(media.run(stopped));
        let mut media_running = true;
        let mut ending = call.ending.subscribe();
        let mut answered = call.answered.subscribe();
        let time_is_up = async {
            let Some(max_duration) = max_duration else {
                return std::future::pending().await;
            };
            until(&mut answered, Option::is_some).await;
            tokio::time::sleep(max_duration).await;
        };
        tokio::pin!(time_is_up);
        loop {
            tokio::select! {
                biased;
                _ = until(&mut ending, Option::is_some) => break,
                Some(notice) = notices.recv() => call.noticed(notice),
                _ = &mut time_is_up => call.end(EndCause::MaxDuration),
                ended = &mut media => {
                    media_running = false;
                    call.end(match ended {
                        Ok(MediaEnd::CallerSilent) => EndCause::MediaTimeout,
                        Ok(MediaEnd::PipelineEnded) => EndCause::PipelineEnded,
                        Ok(MediaEnd::SocketFailed) => EndCause::Failed("RTP socket failed".into()),
                        Ok(MediaEnd::Shutdown) => EndCause::Failed("media stopped".into()),
                        Err(error) => EndCause::Failed(format!("media failed: {error}")),
                    });
                    break;
                }
            }
        }

        drop(stop);
        if media_running
            && tokio::time::timeout(Duration::from_secs(2), &mut media)
                .await
                .is_err()
        {
            warn!("call {}: media did not stop, aborted", call.call_id);
            media.abort();
        }
        while let Ok(notice) = notices.try_recv() {
            call.noticed(notice);
        }
        if let Some(control) = &call.control {
            control.publish_media_lost(&call.leg_id, "telephony", &call.call_id);
        }
        let report = call.finish();
        info!(
            "call {} ended: {:?} after {:?}",
            call.call_id, report.cause, report.duration
        );

        if report.cause != EndCause::CallerHangup {
            // A BYE may only follow the ACK, or the end of waiting for it.
            if report.cause != EndCause::NoAck {
                let _ = tokio::time::timeout_at(give_up_ack_at, dialog.acknowledged()).await;
            }
            self.request(&dialog, "BYE", "").await;
        }
        dialog.state().unacknowledged = None;
        self.state().dialogs.remove(&dialog.id);
        call.closed.send_replace(true);
    }

    // ─── Requests in a call ─────────────────────────────────────────────

    async fn receive_ack(self: &Arc<Self>, request: &Request) {
        let message = &request.message;
        let refused = {
            let state = self.state();
            state
                .transactions
                .get(&request.key)
                .and_then(|transaction| transaction.invite.clone())
        };
        if let Some(invite) = refused {
            // Same branch: the ACK of a refusal.
            invite.acked.send_replace(true);
            return;
        }
        let id = DialogId {
            call_id: message.call_id().to_string(),
            local_tag: message.to_tag().unwrap_or_default().to_string(),
            remote_tag: message.from_tag().to_string(),
        };
        let Some(dialog) = self.state().dialogs.get(&id).cloned() else {
            return;
        };
        if dialog.tls && !request.destination.is_tls() {
            return;
        }
        let cseq = message.cseq().map_or(0, |(number, _)| number);
        let acknowledged = {
            let mut state = dialog.state();
            match &state.unacknowledged {
                Some(waiting) if waiting.cseq == cseq => state.unacknowledged.take(),
                _ => None,
            }
        };
        let Some(acknowledged) = acknowledged else {
            return;
        };
        acknowledged.acked.send_replace(true);
        dialog.call.answer_proven(AnswerProof::Ack, Instant::now());
        if acknowledged.our_offer {
            let answer = sdp_body(message)
                .ok()
                .flatten()
                .and_then(|sdp| parse_secure_audio_offer(&sdp).ok());
            match answer {
                Some(answer) if self.apply(&dialog, &answer, None).is_some() => {}
                _ => dialog
                    .call
                    .end(EndCause::Failed("no usable media in the answer".into())),
            }
        }
    }

    async fn receive_in_dialog(self: &Arc<Self>, dialog: &Arc<Dialog>, request: Request) {
        let message = &request.message;
        let Some((cseq, _)) = message.cseq() else {
            return self.respond(&request, 400, &[], None).await;
        };
        if dialog.tls && !request.destination.is_tls() {
            // Our answer might hold keys, and the caller would not ask so.
            return self.respond(&request, 403, &[], None).await;
        }
        let in_order = {
            let mut state = dialog.state();
            let in_order = cseq > state.remote_cseq;
            if in_order {
                state.remote_cseq = cseq;
                match &request.destination {
                    Path::Udp(_) => state.peer = Path::Udp(request.peer),
                    connection if dialog.tls => state.peer = connection.clone(),
                    // Our requests go on over UDP, where this port is none.
                    Path::Tls(_) => {}
                }
            }
            in_order
        };
        if !in_order {
            return self.respond(&request, 500, &[], None).await;
        }
        match request.method.as_str() {
            "BYE" => {
                // The caller's phone has gone over to the transfer's target.
                let transferred = dialog
                    .state()
                    .transfer
                    .as_ref()
                    .is_some_and(|transfer| transfer.accepted);
                let cause = if transferred {
                    EndCause::Host(TRANSFERRED_CAUSE.into())
                } else {
                    EndCause::CallerHangup
                };
                let proven = !dialog.rang || sip::uri(&request.uri).contains(&dialog.token);
                dialog.call.caller_hung_up(proven, cause);
                self.respond(&request, 200, &[], None).await;
            }
            "INVITE" | "UPDATE" => self.receive_change(dialog, request, cseq).await,
            "INFO" => {
                let content_type = message.header("content-type").unwrap_or_default();
                if let Some(digit) = dtmf::digit_from_info(content_type, &message.body) {
                    dialog.call.digit(digit, true);
                }
                self.respond(&request, 200, &[], None).await;
            }
            "OPTIONS" => self.respond_options(&request).await,
            "NOTIFY" => {
                let status = match dialog.state().transfer.as_ref() {
                    Some(transfer) => {
                        if let Some(code) = transfer_progress(message) {
                            let _ = transfer.progress.send(code);
                        }
                        200
                    }
                    None => 481,
                };
                self.respond(&request, status, &[], None).await;
            }
            _ => {
                let allow = [("Allow", ALLOW.to_string())];
                self.respond(&request, 405, &allow, None).await;
            }
        }
    }

    /// A re-INVITE or UPDATE: hold, another address, or just a sign of life.
    async fn receive_change(self: &Arc<Self>, dialog: &Arc<Dialog>, request: Request, cseq: u32) {
        let is_invite = request.method == "INVITE";
        if dialog.state().unacknowledged.is_some() && is_invite {
            let retry = [("Retry-After", "2".to_string())];
            return self.respond(&request, 500, &retry, None).await;
        }
        let offer = match sdp_body(&request.message) {
            Ok(None) => None,
            Ok(Some(sdp)) => match parse_secure_audio_offer(&sdp) {
                Ok(offer) => Some(offer),
                Err(_) => return self.respond(&request, 488, &[], None).await,
            },
            Err(status) => return self.respond(&request, status, &[], None).await,
        };
        let sdp = match &offer {
            Some(offer) => match self.apply(dialog, offer, Some(offer)) {
                Some(sdp) => Some(sdp),
                None => return self.respond(&request, 488, &[], None).await,
            },
            // Without an offer an INVITE asks for ours; an UPDATE is only a
            // refresh.
            None => is_invite.then(|| {
                let state = &mut *dialog.state();
                state.audio.version += 1;
                state.audio.direction = MediaDirection::SendRecv;
                state.audio.describe(None)
            }),
        };
        if let Some(target) = request.message.header("contact") {
            dialog.state().remote_target = sip::uri(target).to_string();
        }
        let mut headers = vec![
            ("Contact", dialog.contact.clone()),
            ("Allow", ALLOW.to_string()),
        ];
        headers.extend(session_timer(&request.message));
        if !is_invite {
            return self.respond(&request, 200, &headers, sdp.as_deref()).await;
        }
        let (acked_tx, acked) = watch::channel(false);
        dialog.state().unacknowledged = Some(Unacknowledged {
            cseq,
            our_offer: offer.is_none(),
            acked: acked_tx,
        });
        let response = self.answer(&request, 200, "", &headers, sdp.as_deref());
        self.respond(&request, 200, &headers, sdp.as_deref()).await;
        let call = Arc::clone(&dialog.call);
        self.repeat_until(response, request.destination.clone(), acked, move || {
            call.end(EndCause::Failed("a change was not acknowledged".into()));
        });
    }

    /// Follow what the caller says about its media. Returns our description:
    /// the answer to `offer`, if it was one. `None` if it cannot be met.
    fn apply(
        &self,
        dialog: &Dialog,
        theirs: &SdpAudioOffer,
        offer: Option<&SdpAudioOffer>,
    ) -> Option<String> {
        let mut state = dialog.state();
        let agreed = self.agree(theirs, Some(&state.agreed), offer.is_none())?;
        let remote = theirs.media_address();
        let direction = match theirs.direction.answer() {
            // `c=0.0.0.0` is the old way to say hold.
            MediaDirection::SendRecv if remote.is_none() => MediaDirection::RecvOnly,
            direction => direction,
        };
        let send = direction.sends() && remote.is_some();
        let audio = LocalAudio {
            codecs: vec![(agreed.codec, agreed.payload_type)],
            telephone_event: agreed.telephone_event,
            direction,
            crypto: agreed.security.ours(),
            ..state.audio.clone()
        };
        if audio != state.audio {
            state.audio = audio;
            state.audio.version += 1;
        }
        let _ = dialog
            .call
            .updates
            .send(renegotiated(&agreed, remote, send));
        state.agreed = agreed;
        if state.on_hold == send {
            state.on_hold = !send;
            dialog.call.publish(CallEvent::Hold {
                on: !send,
                at: SystemTime::now(),
            });
        }
        Some(state.audio.describe(offer))
    }

    // ─── Requests of ours ───────────────────────────────────────────────

    fn receive_response(&self, message: &SipMessage, code: u16) {
        let branch = sip::param(message.top_via(), "branch").unwrap_or_default();
        if let Some(waiting) = self.state().requests.get(branch) {
            let _ = waiting.send(code);
        }
    }

    /// Send a request in the call and repeat it until its final response,
    /// whose status is returned; `None` if none came.
    async fn request(&self, dialog: &Dialog, method: &str, headers: &str) -> Option<u16> {
        let branch = format!("z9hG4bK{}", uuid::Uuid::new_v4().simple());
        let (message, next_hop, peer) = dialog.write_request(method, headers, &branch);
        let (responses, mut waiting) = mpsc::unbounded_channel();
        self.state().requests.insert(branch.clone(), responses);
        let status = match peer {
            Path::Udp(peer) => {
                self.request_over_udp(&message, &next_hop, peer, &mut waiting)
                    .await
            }
            Path::Tls(connection) => {
                self.request_over_tls(dialog, &message, &next_hop, connection, &mut waiting)
                    .await
            }
        };
        self.state().requests.remove(&branch);
        match status {
            Some(200..=299 | 481) => {}
            Some(status) => debug!("{method} of call {} got {status}", dialog.call.call_id),
            None => warn!(
                "{method} of call {} was never answered",
                dialog.call.call_id
            ),
        }
        status
    }
}

/// Statuses of the responses to a request of ours.
type Responses = mpsc::UnboundedReceiver<u16>;

impl Inner {
    async fn request_over_udp(
        &self,
        message: &str,
        next_hop: &str,
        peer: SocketAddr,
        waiting: &mut Responses,
    ) -> Option<u16> {
        let destination = next_hop_addr(next_hop, 5060, peer).await.unwrap_or(peer);
        let give_up_at = tokio::time::Instant::now() + TRANSACTION_TIME;
        let (mut wait, mut sent) = (T1, 0);
        loop {
            self.send(message, &Path::Udp(destination)).await;
            sent += 1;
            if sent > 3 && peer != destination {
                // Nobody there: also try where the caller's requests come from.
                self.send(message, &Path::Udp(peer)).await;
            }
            let again_at = (tokio::time::Instant::now() + wait).min(give_up_at);
            let status = loop {
                match tokio::time::timeout_at(again_at, waiting.recv()).await {
                    Ok(Some(status)) if status >= 200 => break Some(status),
                    // Heard: no hurry any more.
                    Ok(Some(_)) => wait = T2,
                    Ok(None) | Err(_) => break None,
                }
            };
            if status.is_some() || tokio::time::Instant::now() >= give_up_at {
                return status;
            }
            wait = (wait * 2).min(T2);
        }
    }

    /// Over the caller's connection, or a new one if that is gone or does
    /// not answer.
    async fn request_over_tls(
        &self,
        dialog: &Dialog,
        message: &str,
        next_hop: &str,
        connection: Arc<Connection>,
        waiting: &mut Responses,
    ) -> Option<u16> {
        if connection.send(message) {
            let status = tokio::select! {
                biased;
                status = final_status(waiting) => status,
                () = connection.closed() => None,
                () = tokio::time::sleep(TRANSACTION_TIME / 2) => None,
            };
            if status.is_some() {
                return status;
            }
        }
        let tls = self.tls.as_ref()?;
        let (host, port) = sip::host_port(next_hop, tls::DEFAULT_PORT)?;
        let peer = SocketAddr::new(connection.peer.ip(), port);
        let to = next_hop_addr(next_hop, port, peer).await?;
        let connection = match tls.connect(to, &host).await {
            Ok(connection) => connection,
            Err(error) => {
                warn!("call {}: {error}", dialog.call.call_id);
                return None;
            }
        };
        dialog.state().peer = Path::Tls(Arc::clone(&connection));
        connection.send(message);
        tokio::time::timeout(TRANSACTION_TIME, final_status(waiting))
            .await
            .ok()
            .flatten()
    }
}

/// The final status among the responses to a request.
async fn final_status(responses: &mut Responses) -> Option<u16> {
    while let Some(status) = responses.recv().await {
        if status >= 200 {
            return Some(status);
        }
    }
    None
}

/// The signalling of an answered call, for its handles.
pub(crate) struct Signalling {
    inner: Arc<Inner>,
    dialog: Arc<Dialog>,
}

impl Signalling {
    /// See [`crate::CallHandle::transfer`].
    pub async fn transfer(&self, target: &str) -> Result<()> {
        let dialog = &self.dialog;
        let scheme = target.split_once(':').map(|(scheme, _)| scheme);
        let valid = matches!(scheme, Some("sip" | "sips" | "tel"))
            && target.len() > 4
            && !target
                .chars()
                .any(|c| c.is_control() || c.is_whitespace() || matches!(c, '<' | '>' | '"'));
        if !valid {
            return Err(Error::Sip(format!("{target:?} is not a SIP or tel URI")));
        }
        dialog.acknowledged().await;
        let (progress, mut reports) = mpsc::unbounded_channel();
        {
            let mut state = dialog.state();
            if state.transfer.is_some() {
                return Err(Error::Session("a transfer is under way already".into()));
            }
            state.transfer = Some(Transfer {
                accepted: false,
                progress,
            });
        }
        // Also when the host stops waiting.
        let _done = OnDrop(|| dialog.state().transfer = None);

        info!("call {}: transfer", dialog.call.call_id);
        let headers = format!(
            "Contact: {}\r\nRefer-To: <{target}>\r\nReferred-By: <{}>\r\n",
            dialog.contact,
            sip::uri(&dialog.local),
        );
        match self.inner.request(dialog, "REFER", &headers).await {
            Some(200..=299) => {}
            Some(status) => return Err(Error::TransferFailed(status)),
            None => return Err(Error::TransferFailed(408)),
        }
        if let Some(transfer) = &mut dialog.state().transfer {
            transfer.accepted = true;
        }
        let mut ending = dialog.call.ending.subscribe();
        let answered = async {
            while let Some(status) = reports.recv().await {
                if status >= 200 {
                    return status;
                }
            }
            408
        };
        let status = tokio::select! {
            status = tokio::time::timeout(TRANSFER_TIME, answered) => status.unwrap_or(408),
            _ = until(&mut ending, Option::is_some) => {
                let transferred = EndCause::Host(TRANSFERRED_CAUSE.into());
                return match &*dialog.call.ending.borrow() {
                    Some((cause, _)) if *cause == transferred => Ok(()),
                    _ => Err(Error::Session("the call ended before its transfer".into())),
                };
            }
        };
        if !(200..300).contains(&status) {
            return Err(Error::TransferFailed(status));
        }
        dialog.call.end(EndCause::Host(TRANSFERRED_CAUSE.into()));
        Ok(())
    }
}

/// Runs its function at the end of the scope.
struct OnDrop<F: FnMut()>(F);

impl<F: FnMut()> Drop for OnDrop<F> {
    fn drop(&mut self) {
        (self.0)();
    }
}

/// What a NOTIFY says about a transfer: the status line in its body, or its
/// end without one.
fn transfer_progress(notify: &SipMessage) -> Option<u16> {
    let status = notify
        .body
        .trim_start()
        .strip_prefix("SIP/2.0 ")
        .and_then(|rest| rest.get(..3)?.parse().ok());
    let over = notify
        .header("subscription-state")
        .is_some_and(|state| state.trim_start().starts_with("terminated"));
    match status {
        Some(status) if status >= 200 || !over => Some(status),
        _ => over.then_some(408),
    }
}

impl Dialog {
    fn state(&self) -> MutexGuard<'_, DialogState> {
        self.state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    /// Wait until the caller has acknowledged our last 200.
    async fn acknowledged(&self) {
        let acked = self
            .state()
            .unacknowledged
            .as_ref()
            .map(|waiting| waiting.acked.subscribe());
        if let Some(mut acked) = acked {
            until(&mut acked, |acked| *acked).await;
        }
    }

    /// A request in this call, the URI it is to be sent to, and the caller's
    /// last known address.
    fn write_request(&self, method: &str, headers: &str, branch: &str) -> (String, String, Path) {
        let mut state = self.state();
        state.local_cseq += 1;
        let mut routes = state.route_set.clone();
        let mut uri = state.remote_target.clone();
        let mut next_hop = uri.clone();
        if let Some(first) = routes.first().map(|route| sip::uri(route).to_string()) {
            next_hop.clone_from(&first);
            if sip::uri_param(&first, "lr").is_none() {
                // A strict router (RFC 2543) takes the request URI's place.
                routes.remove(0);
                routes.push(format!("<{uri}>"));
                uri = first;
            }
        }
        let mut message = format!(
            "{method} {uri} SIP/2.0\r\n\
             Via: SIP/2.0/{} {};branch={branch};rport\r\n\
             Max-Forwards: 70\r\n",
            if self.tls { "TLS" } else { "UDP" },
            self.host
        );
        for route in &routes {
            message.push_str(&format!("Route: {route}\r\n"));
        }
        message.push_str(&format!(
            "From: {}\r\nTo: {}\r\nCall-ID: {}\r\nCSeq: {} {method}\r\n\
             User-Agent: {SERVER}\r\n{headers}Content-Length: 0\r\n\r\n",
            self.local, self.remote, self.id.call_id, state.local_cseq
        ));
        (message, next_hop, state.peer.clone())
    }
}

/// Wait for a value, or for its sender to be gone: whoever would have changed
/// it has finished.
async fn until<T>(value: &mut watch::Receiver<T>, wanted: impl FnMut(&T) -> bool) {
    let _ = value.wait_for(wanted).await;
}

fn renegotiated(agreed: &Agreed, remote: Option<SocketAddr>, send: bool) -> MediaUpdate {
    MediaUpdate::Renegotiated {
        remote,
        codec: agreed.codec,
        payload_type: agreed.payload_type,
        codec_map: agreed.codec_map.clone(),
        telephone_event: agreed.telephone_event,
        srtp: agreed.security.keys(),
        send,
    }
}

/// Agree to the caller refreshing the call from time to time (RFC 4028), if
/// it wants to. One that is gone is noticed by its missing audio.
fn session_timer(message: &SipMessage) -> Vec<(&'static str, String)> {
    let supported =
        message.has_option("supported", "timer") || message.has_option("require", "timer");
    match message.header("session-expires") {
        Some(expires) if supported => {
            let interval = expires.split(';').next().unwrap_or_default().trim();
            vec![
                ("Require", "timer".to_string()),
                ("Session-Expires", format!("{interval};refresher=uac")),
            ]
        }
        _ => Vec::new(),
    }
}

fn random_tag() -> String {
    format!("{:016x}", rand::random::<u64>())
}

/// A tag for responses outside any call, the same each time the request is
/// repeated.
fn stateless_tag(request: &Request) -> String {
    let mut hasher = std::collections::hash_map::DefaultHasher::new();
    request.key.hash(&mut hasher);
    format!("{:016x}", hasher.finish())
}

/// What makes two requests the same transaction (RFC 3261, section 17.2.3).
/// The ACK of a refusal belongs to its INVITE.
fn transaction_key(message: &SipMessage, method: &str) -> String {
    let method = if method == "ACK" { "INVITE" } else { method };
    let via = message.top_via();
    let sent_by = sip::via_sent_by(via).map_or(String::new(), |(host, port)| {
        format!("{}:{port}", host.to_ascii_lowercase())
    });
    match sip::param(via, "branch") {
        Some(branch) if branch.starts_with("z9hG4bK") => format!("{branch} {sent_by} {method}"),
        // An RFC 2543 sender does not number its transactions.
        _ => format!(
            "{} {} {} {sent_by} {method}",
            message.call_id(),
            message.from_tag(),
            message.cseq().map_or(0, |(number, _)| number),
        ),
    }
}

/// The SDP of a message, also inside a multipart body; `Err` with the status
/// to refuse a body that has none.
fn sdp_body(message: &SipMessage) -> std::result::Result<Option<String>, u16> {
    if message.body.trim().is_empty() {
        return Ok(None);
    }
    let content_type = message.header("content-type").unwrap_or("application/sdp");
    let kind = content_type
        .split(';')
        .next()
        .unwrap_or_default()
        .trim()
        .to_ascii_lowercase();
    if kind == "application/sdp" {
        return Ok(Some(message.body.clone()));
    }
    if !kind.starts_with("multipart/") {
        return Err(415);
    }
    let boundary = sip::param(content_type, "boundary").ok_or(400_u16)?;
    message
        .body
        .split(&format!("--{boundary}"))
        .filter_map(|part| part.trim_start().split_once("\r\n\r\n"))
        .find(|(headers, _)| headers.to_ascii_lowercase().contains("application/sdp"))
        .map(|(_, sdp)| Some(sdp.to_string()))
        .ok_or(415)
}

/// Where to send a request for `uri`; `peer` is where the caller's come from.
async fn next_hop_addr(uri: &str, default_port: u16, peer: SocketAddr) -> Option<SocketAddr> {
    let (host, port) = sip::host_port(uri, default_port)?;
    let addr = match host.parse::<IpAddr>() {
        Ok(ip) => Some(SocketAddr::new(ip, port)).filter(|_| !ip.is_unspecified()),
        Err(_) => {
            let lookup = tokio::net::lookup_host((host.as_str(), port));
            let found = tokio::time::timeout(Duration::from_secs(2), lookup)
                .await
                .ok()?
                .ok()?;
            nearest(found, peer.ip())
        }
    }?;
    // The caller may have named an address behind its NAT.
    let unreachable = is_private(addr.ip()) && !is_private(peer.ip());
    Some(if unreachable { peer } else { addr })
}

/// Of the addresses of a name, the one the caller uses, or else one of the
/// same family: a socket for IPv4 cannot send to IPv6, and the caller may not
/// listen on both.
fn nearest(addrs: impl Iterator<Item = SocketAddr>, peer: IpAddr) -> Option<SocketAddr> {
    addrs.min_by_key(|addr| (addr.ip() != peer, addr.is_ipv4() != peer.is_ipv4()))
}

fn is_private(ip: IpAddr) -> bool {
    match ip {
        IpAddr::V4(ip) => {
            // 100.64.0.0/10 is what carriers put their own NATs on.
            let [a, b, ..] = ip.octets();
            ip.is_private()
                || ip.is_loopback()
                || ip.is_link_local()
                || (a == 100 && b & 0xc0 == 64)
        }
        IpAddr::V6(ip) => ip.is_loopback() || (ip.segments()[0] & 0xfe00) == 0xfc00,
    }
}

#[cfg(test)]
mod tests {
    use super::nearest;

    #[test]
    fn a_name_with_several_addresses_leads_to_the_one_the_caller_uses() {
        let pick = |addrs: &[&str], peer: &str| {
            let addrs = addrs.iter().map(|addr| addr.parse().unwrap());
            nearest(addrs, peer.parse().unwrap()).map(|addr| addr.to_string())
        };
        let both = ["[2001:db8::1]:5061", "192.0.2.1:5061", "192.0.2.2:5061"];
        for (peer, expected) in [
            ("192.0.2.2", "192.0.2.2:5061"),
            // Calls from one address, is called on another.
            ("198.51.100.1", "192.0.2.1:5061"),
            ("2001:db8::9", "[2001:db8::1]:5061"),
        ] {
            assert_eq!(pick(&both, peer).as_deref(), Some(expected));
        }
        assert_eq!(pick(&both[..1], "192.0.2.1").as_deref(), Some(both[0]));
        assert_eq!(pick(&[], "192.0.2.1"), None);
    }
}
