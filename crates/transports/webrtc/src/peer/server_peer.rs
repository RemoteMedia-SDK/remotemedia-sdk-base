//! Server-side WebRTC peer with pipeline integration
//!
//! ServerPeer represents a server-side WebRTC peer connection that automatically
//! routes media through a RemoteMedia pipeline. Created when clients announce
//! via gRPC signaling.
//!
//! ## Multi-Track Streaming (Spec 013)
//!
//! ServerPeer supports dynamic multi-track streaming via TrackRegistry and FrameRouter:
//! - Tracks are created lazily when first frame with new stream_id arrives
//! - Frames are routed to appropriate tracks based on stream_id field
//! - Backward compatible: frames without stream_id use default track

// Phase 4 (US2) server peer infrastructure
#![allow(dead_code)]
use super::data_outlet::{offers_data_channel, DataOutlet};
use crate::media::{
    extract_stream_id,
    tracks::{AudioTrack, VideoTrack},
    TrackRegistry, DEFAULT_STREAM_ID,
};
#[cfg(feature = "ws-signaling")]
use crate::signaling::{current_timestamp_ns, WebRtcEventBridge};
use crate::{config::WebRtcTransportConfig, peer::PeerConnection, Error, Result};
use remotemedia_core::{
    data::RuntimeData,
    manifest::Manifest,
    transport::{
        data::participant,
        session_control::SessionControl,
        turn_audio::{FlushTarget, TurnTag},
        Participant, ParticipantSessionHandle, PipelineSessionHost, SharedPipelineOutputReceivers,
        SharedPipelineSession as CoreSharedPipelineSession, TransportData,
    },
};
use std::collections::HashMap;
use std::sync::Arc;
use tokio::sync::{broadcast, mpsc, Mutex as TokioMutex, RwLock};
use tracing::{debug, error, info, trace, warn};
use webrtc::data_channel::RTCDataChannel;
use webrtc::peer_connection::sdp::session_description::RTCSessionDescription;
use webrtc::rtp_transceiver::rtp_sender::RTCRtpSender;

fn participant_metadata(
    peer_id: &str,
    track_id: impl Into<String>,
    modality: &'static str,
) -> HashMap<String, String> {
    HashMap::from([
        (participant::ID.to_string(), peer_id.to_string()),
        (
            participant::ROLE.to_string(),
            participant::role::CLIENT.to_string(),
        ),
        (participant::TRACK_ID.to_string(), track_id.into()),
        (participant::MODALITY.to_string(), modality.to_string()),
    ])
}

/// Fan-out dispatcher that routes session outputs to per-track consumer
/// tasks instead of awaiting each `track.send()` inline.
///
/// **Why this exists.** The session emits Audio + Video + Json outputs
/// for multiple stream_ids on a single `recv_output()` channel. Awaiting
/// each `send_to_webrtc()` inline serialises every output: a slow video
/// encode for stream A blocks audio for stream A *and* anything for
/// stream B *and* the data channel. In observed runs this introduced
/// 50+ s gaps between audio2face emitting TTS audio and the browser
/// receiving it.
///
/// **What we do instead.** Each `(media kind, stream_id)` pair gets its
/// own bounded mpsc + a dedicated consumer task. Order *within* a stream
/// is preserved (single consumer pops in order); independent streams /
/// kinds run concurrently. The drainer's only blocking op per output is
/// a bounded `mpsc::send` to the right shard, which fills only when that
/// specific shard is itself overloaded.
///
/// Json/Text envelopes still go through the data channel inline because
/// they're low-rate and don't have parallelism to extract.
struct PerTrackDispatcher {
    copies: remotemedia_types::CopyContext,
    audio_txs: TokioMutex<HashMap<String, mpsc::Sender<TransportData>>>,
    video_txs: TokioMutex<HashMap<String, mpsc::Sender<TransportData>>>,
    track_registry: Arc<TrackRegistry<AudioTrack, VideoTrack>>,
    data: Arc<DataOutlet>,
    peer_id: String,
    /// The peer was admitted for the AI SDK realtime hook over WebRTC
    /// (`rm.realtime` with `transport: "webrtc"`): its data channel carries
    /// the hook's `{ v: 1, rt }` frames and no D6 UI frames (design D13).
    realtime_hook: bool,
    /// The member asked for audio as data (`receive.audio: "data"`): every
    /// audio output goes to its data channel as a lossless `DataBuffer`,
    /// sent inline, not to an RTP track (openspec
    /// extend-ai-sdk-media-streaming, design D12).
    audio_as_data: bool,
    /// Total video frames dropped across all streams for this peer due to a
    /// full per-stream shard. Incremented on `try_send` Full; sampled by the
    /// rate-limited drop log so we don't spam when the encoder is steadily
    /// behind.
    video_dropped: std::sync::atomic::AtomicU64,
}

/// Audio shard depth. Audio gaps from dropped frames are immediately
/// audible (clicks, glitches), so audio uses a deep buffer + blocking
/// send: backpressure propagates upstream and we never drop. At 50 Hz
/// this is ~5 s of headroom.
const PER_TRACK_SHARD_CAPACITY: usize = 256;

/// Video shard depth. Kept tiny on purpose: a deep video queue hides
/// latency behind a buffer the *user sees* as lag. At 30 fps this is
/// ~133 ms of backlog before drops kick in — small enough that the
/// queue stays fresh, large enough to absorb a brief encoder hiccup.
/// When full, the dispatcher drops the incoming frame (drop-newest)
/// rather than blocking, since for live video the next captured frame
/// is more useful than waiting for a stale one to clear.
const PER_TRACK_VIDEO_SHARD_CAPACITY: usize = 4;

impl PerTrackDispatcher {
    fn new(
        track_registry: Arc<TrackRegistry<AudioTrack, VideoTrack>>,
        data: Arc<DataOutlet>,
        peer_id: String,
        copies: remotemedia_types::CopyContext,
        realtime_hook: bool,
        audio_as_data: bool,
    ) -> Arc<Self> {
        Arc::new(Self {
            copies,
            realtime_hook,
            audio_as_data,
            audio_txs: TokioMutex::new(HashMap::new()),
            video_txs: TokioMutex::new(HashMap::new()),
            track_registry,
            data,
            peer_id,
            video_dropped: std::sync::atomic::AtomicU64::new(0),
        })
    }

    /// Route one TransportData to the appropriate per-track shard.
    /// Awaits only on the shard's bounded mpsc send (fast unless that
    /// shard is overwhelmed). Json/Text go inline through the data
    /// channel.
    async fn dispatch(self: &Arc<Self>, transport_data: TransportData) {
        if self.audio_as_data && matches!(transport_data.data, RuntimeData::Audio { .. }) {
            if let Err(e) = self.send_data(&transport_data).await {
                error!(
                    "data channel audio send failed (peer {}): {}",
                    self.peer_id, e
                );
            }
            return;
        }
        let stream_id = extract_stream_id(&transport_data.data)
            .unwrap_or(DEFAULT_STREAM_ID)
            .to_string();
        match &transport_data.data {
            RuntimeData::Audio {
                samples,
                sample_rate,
                ..
            } => {
                // DIAG: per-chunk arrival timestamp at the per-peer
                // dispatch entry. Compared against the LFM2 plugin's
                // `[audio] first audio emitted` log + the audio
                // consumer's `consumer RECV` line, this triangulates
                // where streaming stalls in the
                //   plugin → IPC → router → peer-dispatch → consumer
                //         → audio_sender ring buffer → Opus encoder
                // chain. INFO-level so we don't need an env var to
                // capture during a real session.
                let samples_len = samples.len();
                let sr = *sample_rate;
                info!(
                    "dispatch RECV audio: stream='{}' samples={} sr={} peer={}",
                    stream_id, samples_len, sr, self.peer_id
                );
                let pre_send = std::time::Instant::now();
                let tx = self.get_or_spawn_audio(&stream_id).await;
                let send_res = tx.send(transport_data).await;
                let send_ms = pre_send.elapsed().as_millis();
                if send_res.is_err() {
                    warn!(
                        "audio dispatch closed for stream '{}' (peer {})",
                        stream_id, self.peer_id
                    );
                } else if send_ms > 50 {
                    // Per-stream shard backpressure — diagnostic-worthy
                    // because it indicates the per-stream consumer (audio
                    // encoder + ring-buffer sender) is the bottleneck, not
                    // anything upstream.
                    info!(
                        "audio dispatch slow: stream='{}' send_wait={}ms (per-stream shard full)",
                        stream_id, send_ms
                    );
                }
            }
            RuntimeData::Video { .. } => {
                // Drop-newest semantics: the per-stream video shard is
                // tiny (~4 frames) and `try_send` lets us drop the
                // incoming frame instead of blocking when the encoder
                // can't keep up. Dropping the *new* frame (rather than
                // an old one already in the queue) is cheap to
                // implement; the encoder still makes forward progress
                // and the next captured frame supersedes this one
                // anyway. Backpressure that propagates all the way
                // upstream just shifts the lag into a different buffer
                // — and that lag is what the user perceives as latency.
                let tx = self.get_or_spawn_video(&stream_id).await;
                match tx.try_send(transport_data) {
                    Ok(()) => {}
                    Err(mpsc::error::TrySendError::Full(_)) => {
                        let total = self
                            .video_dropped
                            .fetch_add(1, std::sync::atomic::Ordering::Relaxed)
                            + 1;
                        // Log at the start of a drop run and then every
                        // ~30 frames (~1 s at 30 fps) so we can see the
                        // sustained drop rate without spamming.
                        if total == 1 || total % 30 == 0 {
                            warn!(
                                "video shard full for stream '{}' (peer {}): dropped {} frames total — encoder slower than source",
                                stream_id, self.peer_id, total
                            );
                        }
                    }
                    Err(mpsc::error::TrySendError::Closed(_)) => {
                        warn!(
                            "video dispatch closed for stream '{}' (peer {})",
                            stream_id, self.peer_id
                        );
                    }
                }
            }
            RuntimeData::Json(value)
                if value.get("kind").and_then(|v| v.as_str()) == Some("speech_end") =>
            {
                // Enqueue behind the preceding audio in each per-track shard.
                // Only then may the encoder pad the last partial codec frame.
                let senders: Vec<_> = {
                    let shards = self.audio_txs.lock().await;
                    if let Some(id) = extract_stream_id(&transport_data.data) {
                        shards.get(id).cloned().into_iter().collect()
                    } else {
                        shards.values().cloned().collect()
                    }
                };
                for tx in senders {
                    if tx.send(transport_data.clone()).await.is_err() {
                        warn!(
                            "audio shard closed before speech_end (peer {})",
                            self.peer_id
                        );
                    }
                }
                if let Err(e) = self.send_data(&transport_data).await {
                    error!("data channel send failed (peer {}): {}", self.peer_id, e);
                }
            }
            RuntimeData::Json(value)
                if self.realtime_hook
                    && remotemedia_core::nodes::realtime_events::is_ui_frame(value) =>
            {
                trace!("UI frame not sent to realtime-hook peer {}", self.peer_id);
            }
            RuntimeData::Json(_) | RuntimeData::Text(_) => {
                if let Err(e) = self.send_data(&transport_data).await {
                    error!("data channel send failed (peer {}): {}", self.peer_id, e);
                }
            }
            _ => {
                trace!(
                    "ignoring unsupported RuntimeData variant for peer {}",
                    self.peer_id
                );
            }
        }
    }

    async fn flush_audio_tracks(&self) -> usize {
        let mut dropped = 0;
        for stream_id in self.track_registry.audio_stream_ids().await {
            if let Some(track) = self.track_registry.get_audio_track(&stream_id).await {
                dropped += track.flush_send_buffer().await;
            }
        }
        dropped
    }

    /// Drop the queued audio of one turn on this peer's audio tracks
    /// (`AudioTrack::flush_turn`).
    async fn flush_audio_turn(&self, turn_id: &str, drop_rest: bool) -> usize {
        let mut dropped = 0;
        for stream_id in self.track_registry.audio_stream_ids().await {
            if let Some(track) = self.track_registry.get_audio_track(&stream_id).await {
                dropped += track.flush_turn(turn_id, drop_rest).await;
            }
        }
        dropped
    }

    async fn get_or_spawn_audio(self: &Arc<Self>, stream_id: &str) -> mpsc::Sender<TransportData> {
        let mut map = self.audio_txs.lock().await;
        if let Some(tx) = map.get(stream_id) {
            return tx.clone();
        }
        let (tx, mut rx) = mpsc::channel::<TransportData>(PER_TRACK_SHARD_CAPACITY);
        let stream = stream_id.to_string();
        let registry = self.track_registry.clone();
        let peer = self.peer_id.clone();
        let copies = self.copies.clone();
        tokio::spawn(async move {
            let mut first = true;
            let mut chunk_idx: u64 = 0;
            while let Some(td) = rx.recv().await {
                if matches!(&td.data, RuntimeData::Json(v) if v.get("kind").and_then(|k| k.as_str()) == Some("speech_end"))
                {
                    if let Some(track) = registry.get_audio_track(&stream).await {
                        // A `speech_end` of a turn's text chunk carries its tag.
                        let tag = TurnTag::from_metadata(&td.metadata);
                        if let Err(e) = track.finish_audio_tagged(tag).await {
                            warn!(
                                "audio speech_end flush failed for '{}' (peer {}): {}",
                                stream, peer, e
                            );
                        }
                    }
                    continue;
                }
                // The turn and text chunk this audio renders, as the router
                // carried them from the text (`participant.turn_id`).
                let turn_tag = TurnTag::from_metadata(&td.metadata);
                let RuntimeData::Audio {
                    samples,
                    sample_rate,
                    ..
                } = td.data
                else {
                    continue;
                };
                let n = samples.len();
                let Some(track) = registry.get_audio_track(&stream).await else {
                    warn!(
                        "no audio track for stream '{}' (peer {}); dropping {} samples",
                        stream, peer, n
                    );
                    continue;
                };
                chunk_idx += 1;
                // DIAG: per-chunk arrival at the consumer task —
                // sibling of `dispatch RECV audio`. If `dispatch RECV`
                // and `consumer RECV` interleave in real time but
                // `FIRST send_audio` is delayed, the buffer between
                // them (per-track shard, default cap=256) is what's
                // absorbing the reply.
                info!(
                    "consumer RECV audio #{}: stream='{}' samples={} sr={}",
                    chunk_idx, stream, n, sample_rate
                );
                let send_start = std::time::Instant::now();
                if first {
                    info!(
                        "audio consumer FIRST send_audio: stream='{}' samples={} sr={}",
                        stream, n, sample_rate
                    );
                    first = false;
                }
                let res = track
                    .send_audio_tagged(samples.into_shared(), sample_rate, &copies, turn_tag)
                    .await;
                let send_ms = send_start.elapsed().as_millis();
                if let Err(e) = res {
                    warn!(
                        "audio send failed for stream '{}' (peer {}): {}",
                        stream, peer, e
                    );
                } else if send_ms > 100 {
                    info!(
                        "audio consumer slow send_audio: stream='{}' samples={} took={}ms",
                        stream, n, send_ms
                    );
                }
                registry.record_audio_frame(&stream).await;
            }
            debug!(
                "audio consumer ended for stream '{}' (peer {})",
                stream, peer
            );
        });
        map.insert(stream_id.to_string(), tx.clone());
        tx
    }

    async fn get_or_spawn_video(self: &Arc<Self>, stream_id: &str) -> mpsc::Sender<TransportData> {
        let mut map = self.video_txs.lock().await;
        if let Some(tx) = map.get(stream_id) {
            return tx.clone();
        }
        let (tx, mut rx) = mpsc::channel::<TransportData>(PER_TRACK_VIDEO_SHARD_CAPACITY);
        let stream = stream_id.to_string();
        let registry = self.track_registry.clone();
        let peer = self.peer_id.clone();
        let copies = self.copies.clone();
        tokio::spawn(async move {
            while let Some(td) = rx.recv().await {
                let Some(track) = registry.get_video_track(&stream).await else {
                    warn!(
                        "no video track for stream '{}' (peer {}); dropping frame",
                        stream, peer
                    );
                    continue;
                };
                if let Err(e) = track
                    .send_video_runtime_data_with_context(td.data, &copies)
                    .await
                {
                    warn!(
                        "video send failed for stream '{}' (peer {}): {}",
                        stream, peer, e
                    );
                }
                registry.record_video_frame(&stream).await;
            }
            debug!(
                "video consumer ended for stream '{}' (peer {})",
                stream, peer
            );
        });
        map.insert(stream_id.to_string(), tx.clone());
        tx
    }

    /// Send a Json/Text output as a `DataBuffer` whose `metadata` carries the
    /// output's attribution (`participant.*`).
    async fn send_data(&self, transport_data: &TransportData) -> Result<()> {
        self.data
            .send(|| {
                crate::adapters::encode_transport_data_with_context(transport_data, &self.copies)
                    .map(bytes::Bytes::from)
                    .map_err(|e| Error::Other(e.into()))
            })
            .await
    }
}

/// One message from a member's connection to its input forwarder.
enum PeerInput {
    /// A value for the session.
    Data(TransportData),
    /// The member's input is over (openspec extend-ai-sdk-media-streaming,
    /// design D12).
    EndOfInput,
}

#[derive(Clone)]
struct PeerOutputTarget {
    dispatcher: Arc<PerTrackDispatcher>,
    #[cfg(feature = "ws-signaling")]
    event_tx: Option<mpsc::Sender<WebRtcEventBridge>>,
}

/// Shared core pipeline session for multiple WebRTC peers.
///
/// One instance owns the `SessionHandle` and drains its output receivers.
/// Peers register their own output dispatchers; every pipeline output is
/// fanned out to registered peers while all peer inputs share one core router.
pub struct SharedPipelineSession {
    core: Arc<CoreSharedPipelineSession>,
    #[cfg(feature = "ws-signaling")]
    observer_copies: remotemedia_types::CopyContext,
    output_targets: Arc<RwLock<HashMap<String, PeerOutputTarget>>>,
    close_when_empty: bool,
    /// Peers admitted for the AI SDK realtime hook over WebRTC, named before
    /// they attach ([`Self::set_realtime_hook_peer`]).
    realtime_hook_peers: std::sync::Mutex<std::collections::HashSet<String>>,
    /// Peers that receive audio as data ([`Self::set_audio_as_data_peer`]).
    audio_as_data_peers: std::sync::Mutex<std::collections::HashSet<String>>,
    /// A member's end of input drains the session once every attached
    /// member has ended its input ([`Self::set_drain_on_end_input`]).
    drain_on_end_input: std::sync::atomic::AtomicBool,
    /// Members whose input is over.
    ended_inputs: std::sync::Mutex<std::collections::HashSet<String>>,
    /// The manifest the session runs, when its host named it
    /// ([`Self::set_manifest`]); the media plan of its members is read from it.
    manifest: std::sync::RwLock<Option<Arc<Manifest>>>,
}

impl SharedPipelineSession {
    pub async fn new(
        core: Arc<CoreSharedPipelineSession>,
        control: Option<Arc<SessionControl>>,
        close_when_empty: bool,
    ) -> Result<Arc<Self>> {
        let session_id = core.session_id().to_string();
        let receivers = core.subscribe_outputs();
        #[cfg(feature = "ws-signaling")]
        let observer_copies = core.transport_copy_context().await;
        let shared = Arc::new(Self {
            core,
            #[cfg(feature = "ws-signaling")]
            observer_copies,
            output_targets: Arc::new(RwLock::new(HashMap::new())),
            close_when_empty,
            realtime_hook_peers: std::sync::Mutex::new(std::collections::HashSet::new()),
            audio_as_data_peers: std::sync::Mutex::new(std::collections::HashSet::new()),
            drain_on_end_input: std::sync::atomic::AtomicBool::new(false),
            ended_inputs: std::sync::Mutex::new(std::collections::HashSet::new()),
            manifest: std::sync::RwLock::new(None),
        });

        shared.spawn_output_drainers(receivers);

        if let Some(ctrl) = control {
            let (flush_tx, mut flush_rx) = tokio::sync::mpsc::channel::<()>(4);
            ctrl.install_flush_audio_hook(flush_tx).await;
            let output_targets = Arc::clone(&shared.output_targets);
            tokio::spawn(async move {
                while flush_rx.recv().await.is_some() {
                    let targets: Vec<PeerOutputTarget> =
                        output_targets.read().await.values().cloned().collect();
                    let mut dropped = 0usize;
                    for target in targets {
                        dropped += target.dispatcher.flush_audio_tracks().await;
                    }
                    if dropped > 0 {
                        tracing::debug!(
                            "[shared_pipeline_session] session {} flushed {} queued audio frames",
                            session_id,
                            dropped
                        );
                    }
                }
            });

            // Targeted flush (openspec: add-ai-sdk-voice-library, D11): only
            // the named peers' tracks, only frames of the named turn.
            let (flush_tx, mut flush_rx) = tokio::sync::mpsc::channel::<FlushTarget>(32);
            ctrl.install_flush_audio_for_hook(flush_tx);
            let output_targets = Arc::clone(&shared.output_targets);
            let session_id = shared.session_id().to_string();
            tokio::spawn(async move {
                while let Some(target) = flush_rx.recv().await {
                    let targets: Vec<PeerOutputTarget> = output_targets
                        .read()
                        .await
                        .iter()
                        .filter(|(peer_id, _)| {
                            target.members.is_empty() || target.members.contains(peer_id)
                        })
                        .map(|(_, target)| target.clone())
                        .collect();
                    let mut dropped = 0usize;
                    for peer in targets {
                        dropped += peer
                            .dispatcher
                            .flush_audio_turn(&target.turn_id, target.drop_rest)
                            .await;
                    }
                    tracing::debug!(
                        "[shared_pipeline_session] session {} flushed {} queued frames of turn {} for {:?}",
                        session_id,
                        dropped,
                        target.turn_id,
                        target.members
                    );
                }
            });
        }

        Ok(shared)
    }

    pub fn session_id(&self) -> &str {
        self.core.session_id()
    }

    pub fn input_sender(&self) -> remotemedia_core::transport::SessionInputSender {
        self.core.input_sender()
    }

    pub fn participant_handle(&self, participant: Participant) -> ParticipantSessionHandle {
        self.core.participant_handle(participant)
    }

    pub async fn is_active(&self) -> bool {
        self.core.is_active().await
    }

    /// Whether the session was told to drain ([`Self::end_input`]). One that
    /// is no longer active then ended because its input did, and its members
    /// may still be receiving its last outputs.
    pub fn drain_requested(&self) -> bool {
        *self.core.watch_drain().borrow()
    }

    /// The session's outputs, for a host that delivers them itself.
    /// Addressing (`participant.to`) is the subscriber's to apply.
    pub fn subscribe_outputs(&self) -> SharedPipelineOutputReceivers {
        self.core.subscribe_outputs()
    }

    /// Say, before [`Self::attach_peer`], whether `peer_id` was admitted for
    /// the AI SDK realtime hook over WebRTC. Such a peer's data channel
    /// carries no D6 UI frames (design D13).
    pub fn set_realtime_hook_peer(&self, peer_id: &str, realtime_hook: bool) {
        let mut peers = self
            .realtime_hook_peers
            .lock()
            .expect("realtime hook peers lock");
        if realtime_hook {
            peers.insert(peer_id.to_string());
        } else {
            peers.remove(peer_id);
        }
    }

    /// Whether `peer_id` receives audio outputs on its data channel
    /// (`receive.audio: "data"` in its offer). Call before it attaches.
    pub fn set_audio_as_data_peer(&self, peer_id: &str, audio_as_data: bool) {
        let mut peers = self
            .audio_as_data_peers
            .lock()
            .expect("audio as data peers lock");
        if audio_as_data {
            peers.insert(peer_id.to_string());
        } else {
            peers.remove(peer_id);
        }
    }

    /// Let members end the session's input: once every attached member has
    /// sent its end of input, the session drains, every remaining output is
    /// delivered, then a `remotemedia.drained` event (openspec
    /// extend-ai-sdk-media-streaming, design D12). Off by default: a
    /// person's input never ends.
    pub fn set_drain_on_end_input(&self, drain: bool) {
        self.drain_on_end_input
            .store(drain, std::sync::atomic::Ordering::Release);
    }

    /// Name the manifest this session runs, for its members' media plans.
    pub fn set_manifest(&self, manifest: Arc<Manifest>) {
        *self.manifest.write().expect("room manifest lock") = Some(manifest);
    }

    /// The manifest this session runs, when its host named it.
    pub fn manifest(&self) -> Option<Arc<Manifest>> {
        self.manifest.read().expect("room manifest lock").clone()
    }

    /// `peer_id` has no more input. Drains the session when it allows it and
    /// every attached member's input is over; otherwise only noted.
    pub async fn end_input(&self, peer_id: &str) {
        if !self
            .drain_on_end_input
            .load(std::sync::atomic::Ordering::Acquire)
        {
            debug!(
                "end of input from peer {} ignored: session {} does not drain on it",
                peer_id,
                self.session_id()
            );
            return;
        }
        let all_ended = {
            let targets = self.output_targets.read().await;
            let mut ended = self.ended_inputs.lock().expect("ended inputs lock");
            ended.insert(peer_id.to_string());
            targets.keys().all(|peer| ended.contains(peer))
        };
        if all_ended {
            info!(
                "every member of session {} ended its input; draining",
                self.session_id()
            );
            self.core.request_drain().await;
        }
    }

    pub async fn attach_peer(
        &self,
        peer_id: String,
        track_registry: Arc<TrackRegistry<AudioTrack, VideoTrack>>,
        data_channel: Arc<RwLock<Option<Arc<RTCDataChannel>>>>,
        #[cfg(feature = "ws-signaling")] event_tx: Option<mpsc::Sender<WebRtcEventBridge>>,
    ) {
        self.attach_peer_with_outlet(
            peer_id,
            track_registry,
            Arc::new(DataOutlet::new(data_channel)),
            #[cfg(feature = "ws-signaling")]
            event_tx,
        )
        .await;
    }

    async fn attach_peer_with_outlet(
        &self,
        peer_id: String,
        track_registry: Arc<TrackRegistry<AudioTrack, VideoTrack>>,
        data: Arc<DataOutlet>,
        #[cfg(feature = "ws-signaling")] event_tx: Option<mpsc::Sender<WebRtcEventBridge>>,
    ) {
        let copies = self.core.transport_copy_context().await;
        let realtime_hook = self
            .realtime_hook_peers
            .lock()
            .expect("realtime hook peers lock")
            .contains(&peer_id);
        let audio_as_data = self
            .audio_as_data_peers
            .lock()
            .expect("audio as data peers lock")
            .contains(&peer_id);
        let dispatcher = PerTrackDispatcher::new(
            track_registry,
            data,
            peer_id.clone(),
            copies,
            realtime_hook,
            audio_as_data,
        );
        self.output_targets.write().await.insert(
            peer_id,
            PeerOutputTarget {
                dispatcher,
                #[cfg(feature = "ws-signaling")]
                event_tx,
            },
        );
    }

    pub async fn detach_peer(&self, peer_id: &str) {
        let should_close = {
            let mut targets = self.output_targets.write().await;
            targets.remove(peer_id);
            self.close_when_empty && targets.is_empty()
        };

        if should_close {
            if let Err(e) = self.close().await {
                warn!(
                    "Error closing shared pipeline session {} after last peer detached: {}",
                    self.session_id(),
                    e
                );
            }
        }
    }

    pub async fn close(&self) -> Result<()> {
        self.core.close().await.map_err(|e| {
            Error::InternalError(format!("Failed to close shared pipeline session: {e}"))
        })
    }

    fn spawn_output_drainers(self: &Arc<Self>, receivers: SharedPipelineOutputReceivers) {
        let (audio_rx, video_rx, data_rx) = receivers.split();
        // The core session sends one drain marker on each kind after its last
        // output; the drainer that sees the third one tells the members.
        let markers = Arc::new(std::sync::atomic::AtomicUsize::new(3));

        self.spawn_output_drainer(audio_rx, "audio", Arc::clone(&markers));
        self.spawn_output_drainer(video_rx, "video", Arc::clone(&markers));
        self.spawn_output_drainer(data_rx, "data", markers);
    }

    fn spawn_output_drainer(
        self: &Arc<Self>,
        mut rx: broadcast::Receiver<TransportData>,
        kind: &'static str,
        markers: Arc<std::sync::atomic::AtomicUsize>,
    ) {
        let output_targets = Arc::clone(&self.output_targets);
        let session_id = self.session_id().to_string();
        #[cfg(feature = "ws-signaling")]
        let observer_copies = self.observer_copies.clone();
        tokio::spawn(async move {
            loop {
                let mut transport_data = match rx.recv().await {
                    Ok(data) => data,
                    Err(broadcast::error::RecvError::Lagged(_)) => continue,
                    Err(broadcast::error::RecvError::Closed) => break,
                };
                if remotemedia_core::transport::shared_session::is_drained_marker(&transport_data) {
                    if markers.fetch_sub(1, std::sync::atomic::Ordering::AcqRel) == 1 {
                        let targets: Vec<PeerOutputTarget> =
                            output_targets.read().await.values().cloned().collect();
                        info!(
                            "session {} drained; telling {} member(s)",
                            session_id,
                            targets.len()
                        );
                        for target in targets {
                            target.dispatcher.dispatch(transport_data.clone()).await;
                        }
                    }
                    continue;
                }
                // Promote legacy Vec audio once before any per-peer clone.
                transport_data.data = transport_data.data.into_shared();
                let targets: Vec<PeerOutputTarget> =
                    output_targets.read().await.values().cloned().collect();
                if targets.is_empty() {
                    trace!(
                        "dropping {} output for shared session {}: no attached WebRTC peers",
                        kind,
                        session_id
                    );
                    continue;
                }

                // An addressed output (`participant.to`) goes to the peers it
                // names; any other output goes to every peer. The frame itself
                // is shared: addressing costs no copy.
                let recipients = participant::recipients(&transport_data.metadata)
                    .map(|to| to.into_iter().map(str::to_string).collect::<Vec<_>>());
                for target in targets {
                    if let Some(to) = &recipients {
                        if !to.iter().any(|id| id == &target.dispatcher.peer_id) {
                            continue;
                        }
                    }
                    #[cfg(feature = "ws-signaling")]
                    if let Some(ref tx) = target.event_tx {
                        let event = WebRtcEventBridge::pipeline_output_with_context(
                            target.dispatcher.peer_id.clone(),
                            transport_data.data.clone(),
                            current_timestamp_ns(),
                            &observer_copies,
                        );
                        if let Err(e) = tx.try_send(event) {
                            trace!(
                                "ws pipeline_output event dropped (peer {}, kind {}): {}",
                                target.dispatcher.peer_id,
                                kind,
                                e
                            );
                        }
                    }

                    target.dispatcher.dispatch(transport_data.clone()).await;
                }
            }

            debug!(
                "{} drainer ended for shared session {} (channel closed)",
                kind, session_id
            );
        });
    }
}

/// How long a client that offers again waits for its earlier peer to leave.
const LEAVE_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(5);

/// Server-side WebRTC peer with pipeline integration
///
/// Automatically created when a client announces via gRPC signaling.
/// Handles bidirectional media routing: client ↔ WebRTC ↔ pipeline ↔ WebRTC ↔ client
///
/// ## Multi-Track Support (Spec 013)
///
/// The ServerPeer now supports dynamic multi-track streaming:
/// - Uses `TrackRegistry` to manage multiple audio/video tracks per peer
/// - Routes frames based on `stream_id` field in RuntimeData
/// - Auto-creates tracks on first frame with new stream_id
/// - Maintains backward compatibility via DEFAULT_STREAM_ID fallback
pub struct ServerPeer {
    /// Unique identifier for the remote client
    peer_id: String,

    /// WebRTC peer connection
    peer_connection: Arc<PeerConnection>,

    /// Pipeline runner
    executor: Arc<dyn PipelineSessionHost>,

    /// Pipeline manifest
    manifest: Arc<Manifest>,

    /// Track registry for multi-track support (Spec 013)
    track_registry: Arc<TrackRegistry<AudioTrack, VideoTrack>>,

    /// Optional event sender for FFI integration
    #[cfg(feature = "ws-signaling")]
    event_tx: Option<mpsc::Sender<WebRtcEventBridge>>,

    /// Shutdown signal
    shutdown_tx: mpsc::Sender<()>,
    shutdown_rx: Arc<RwLock<Option<mpsc::Receiver<()>>>>,

    /// The task that takes the peer out of its session once it is shut down.
    leaving: std::sync::Mutex<Option<tokio::task::JoinHandle<()>>>,

    /// Pipeline session id for this peer. Populated by `handle_offer`.
    /// Transport-level control handlers read this to look up the
    /// per-session `SessionControl` on the executor's `SessionControlBus`.
    session_id: Arc<RwLock<Option<String>>>,

    /// Retained RTP senders for every track registered on this peer.
    /// Stored to keep `Arc<RTCRtpSender>` alive for the duration of the
    /// peer (avoids any reliance on webrtc-rs's internal retention).
    track_senders: Arc<RwLock<Vec<Arc<webrtc::rtp_transceiver::rtp_sender::RTCRtpSender>>>>,

    /// How this peer's `remotemedia-control` data channel is treated. Set
    /// before the offer is handled.
    control_policy: Arc<std::sync::RwLock<crate::control::ControlChannelPolicy>>,

    /// The peer's display name, when the host that admitted it gave one.
    display_name: Arc<std::sync::RwLock<Option<String>>>,

    /// Extra `participant.*` attribution the host that admitted the peer
    /// gave it (`participant.metadata.<key>`).
    participant_metadata: Arc<std::sync::RwLock<HashMap<String, String>>>,

    /// Planned outputs the last answer carried, with their `mid`s, for the
    /// `peer.offer` result (openspec: extend-ai-sdk-media-streaming, D1).
    answered_media: Arc<RwLock<Vec<crate::peer::scanner::AnsweredMedia>>>,

    /// Outbound video tracks by stream id, for the `video_frames_unreceived`
    /// count.
    video_outputs: Arc<RwLock<Vec<(String, Arc<VideoTrack>)>>>,

    /// The video outputs the member asked to receive (`receive.video` of
    /// `peer.offer`), in its order. `None`: every planned video output.
    video_receive: Arc<std::sync::RwLock<Option<Vec<String>>>>,

    /// The member asked for audio as data (`receive.audio: "data"` of
    /// `peer.offer`): no audio track is negotiated, and audio outputs go to
    /// its data channel.
    audio_as_data: Arc<std::sync::atomic::AtomicBool>,
}

impl ServerPeer {
    /// Planned outputs the last answer carried: `(mid, kind, stream)` for
    /// each. A planned output the offer gave no section for is absent.
    pub async fn answered_media(&self) -> Vec<crate::peer::scanner::AnsweredMedia> {
        self.answered_media.read().await.clone()
    }

    /// Video frames dropped before encoding because this member does not
    /// receive the track (`video_frames_unreceived`), summed over tracks.
    pub async fn video_frames_unreceived(&self) -> u64 {
        self.video_outputs
            .read()
            .await
            .iter()
            .map(|(_, track)| track.frames_unreceived())
            .sum()
    }

    /// Outbound video tracks by stream id.
    pub async fn video_output_tracks(&self) -> Vec<(String, Arc<VideoTrack>)> {
        self.video_outputs.read().await.clone()
    }

    /// Restrict the video outputs this member receives to `streams`, in
    /// that order (`peer.offer`'s `receive.video`). Call before the offer is
    /// handled. Offer sections are matched to outputs by kind, in the order
    /// tracks are registered, so the requested outputs are registered first;
    /// an output that is not requested is never reported in the answer's
    /// `media` and never encoded. `None` receives every planned output.
    /// `receive.audio` of `peer.offer`: `true` for `"data"`.
    pub fn set_audio_as_data(&self, audio_as_data: bool) {
        self.audio_as_data
            .store(audio_as_data, std::sync::atomic::Ordering::Release);
    }

    pub fn set_video_receive(&self, streams: Option<Vec<String>>) {
        *self.video_receive.write().expect("video receive lock") = streams;
    }

    /// How this peer's `remotemedia-control` data channel is treated: open to
    /// the whole bus (the default), refused, or bound to the peer's own
    /// session with a member's access. Call before handling the offer.
    pub fn set_control_policy(&self, policy: crate::control::ControlChannelPolicy) {
        *self.control_policy.write().expect("control policy lock") = policy;
    }

    /// The display name the peer joins its session with. Call before
    /// handling the offer.
    pub fn set_display_name(&self, display_name: Option<String>) {
        *self.display_name.write().expect("display name lock") = display_name;
    }

    /// Attribution the peer's input carries besides its id, role and display
    /// name: each `(key, value)` is stamped on every frame the peer sends
    /// into a shared session, under the key as given (use
    /// `participant.metadata.<name>` so the router carries it to the outputs
    /// produced from that input). Call before handling the offer.
    pub fn set_participant_metadata(&self, metadata: HashMap<String, String>) {
        *self
            .participant_metadata
            .write()
            .expect("participant metadata lock") = metadata;
    }

    /// Create a new server peer without event forwarding
    ///
    /// # Arguments
    ///
    /// * `peer_id` - Unique identifier for the remote client
    /// * `config` - WebRTC transport configuration (STUN/TURN servers, etc.)
    /// * `runner` - Pipeline runner for media processing
    /// * `manifest` - Pipeline manifest (defines processing graph)
    ///
    /// # Returns
    ///
    /// ServerPeer ready to accept offers and stream media through pipeline
    pub async fn new(
        peer_id: String,
        config: &WebRtcTransportConfig,
        executor: Arc<dyn PipelineSessionHost>,
        manifest: Arc<Manifest>,
    ) -> Result<Self> {
        info!("Creating server peer: {}", peer_id);

        // Create WebRTC peer connection
        let peer_connection = Arc::new(PeerConnection::new(peer_id.clone(), config).await?);

        // Create track registry for multi-track support (Spec 013)
        let track_registry = Arc::new(TrackRegistry::new(peer_id.clone()));

        // Create shutdown channel
        let (shutdown_tx, shutdown_rx) = mpsc::channel(1);

        Ok(Self {
            peer_id,
            peer_connection,
            executor,
            manifest,
            track_registry,
            #[cfg(feature = "ws-signaling")]
            event_tx: None,
            shutdown_tx,
            shutdown_rx: Arc::new(RwLock::new(Some(shutdown_rx))),
            leaving: Default::default(),
            session_id: Arc::new(RwLock::new(None)),
            track_senders: Arc::new(RwLock::new(Vec::new())),
            control_policy: Default::default(),
            display_name: Default::default(),
            participant_metadata: Default::default(),
            answered_media: Default::default(),
            video_outputs: Default::default(),
            video_receive: Default::default(),
            audio_as_data: Default::default(),
        })
    }

    /// Create a new server peer with optional event forwarding
    ///
    /// # Arguments
    ///
    /// * `peer_id` - Unique identifier for the remote client
    /// * `config` - WebRTC transport configuration (STUN/TURN servers, etc.)
    /// * `runner` - Pipeline runner for media processing
    /// * `manifest` - Pipeline manifest (defines processing graph)
    /// * `event_tx` - Optional event sender for FFI integration (only with ws-signaling feature)
    ///
    /// # Returns
    ///
    /// ServerPeer ready to accept offers and stream media through pipeline
    #[cfg(feature = "ws-signaling")]
    pub async fn new_with_events(
        peer_id: String,
        config: &WebRtcTransportConfig,
        executor: Arc<dyn PipelineSessionHost>,
        manifest: Arc<Manifest>,
        event_tx: Option<mpsc::Sender<WebRtcEventBridge>>,
    ) -> Result<Self> {
        info!("Creating server peer: {}", peer_id);

        // Create WebRTC peer connection
        let peer_connection = Arc::new(PeerConnection::new(peer_id.clone(), config).await?);

        // Create track registry for multi-track support (Spec 013)
        let track_registry = Arc::new(TrackRegistry::new(peer_id.clone()));

        // Create shutdown channel
        let (shutdown_tx, shutdown_rx) = mpsc::channel(1);

        Ok(Self {
            peer_id,
            peer_connection,
            executor,
            manifest,
            track_registry,
            event_tx,
            shutdown_tx,
            shutdown_rx: Arc::new(RwLock::new(Some(shutdown_rx))),
            leaving: Default::default(),
            session_id: Arc::new(RwLock::new(None)),
            track_senders: Arc::new(RwLock::new(Vec::new())),
            control_policy: Default::default(),
            display_name: Default::default(),
            participant_metadata: Default::default(),
            answered_media: Default::default(),
            video_outputs: Default::default(),
            video_receive: Default::default(),
            audio_as_data: Default::default(),
        })
    }

    /// Session id assigned by `PipelineExecutor::create_session` when this
    /// peer handled its first offer. `None` before the offer is processed
    /// — callers racing the initial SDP exchange should retry.
    pub async fn session_id(&self) -> Option<String> {
        self.session_id.read().await.clone()
    }

    /// Drain every registered audio track's send ring buffer.
    ///
    /// Called from the control plane on barge-in so the user
    /// doesn't have to wait for ~10 s of already-queued TTS to
    /// play out before the assistant actually stops. Returns the
    /// total number of frames dropped across all tracks.
    pub async fn flush_audio_tracks(&self) -> usize {
        let mut dropped = 0;
        for stream_id in self.track_registry.audio_stream_ids().await {
            if let Some(track) = self.track_registry.get_audio_track(&stream_id).await {
                dropped += track.flush_send_buffer().await;
            }
        }
        dropped
    }

    /// Drop the queued audio of one turn on this peer's audio tracks,
    /// leaving other turns queued. With `drop_rest` the peer's tracks also
    /// refuse the turn's later audio. See [`AudioTrack::flush_turn`].
    pub async fn flush_audio_turn(&self, turn_id: &str, drop_rest: bool) -> usize {
        let mut dropped = 0;
        for stream_id in self.track_registry.audio_stream_ids().await {
            if let Some(track) = self.track_registry.get_audio_track(&stream_id).await {
                dropped += track.flush_turn(turn_id, drop_rest).await;
            }
        }
        dropped
    }

    /// Publish `media_ready` for this peer on the session bus once it is
    /// connected and its outbound audio is bound, `media_lost` when the
    /// connection ends, and `media_ready` again if it comes back
    /// (openspec: add-ai-sdk-voice-library, task 2.1).
    ///
    /// The connection state is polled: webrtc-rs keeps one state-change
    /// handler per connection and the signalling layers install their own.
    fn spawn_media_ready_monitor(
        &self,
        control: Arc<SessionControl>,
        audio_senders: Vec<Arc<webrtc::rtp_transceiver::rtp_sender::RTCRtpSender>>,
    ) {
        use webrtc::peer_connection::peer_connection_state::RTCPeerConnectionState as State;
        let member = self.peer_id.clone();
        let connection = self.peer_connection.connection_id().to_string();
        let rtc = Arc::clone(self.peer_connection.peer_connection());
        // Bound: every outbound audio track's RTP sender has started.
        let bound = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let has_audio = !audio_senders.is_empty();
        let binding = {
            let bound = Arc::clone(&bound);
            tokio::spawn(async move {
                for sender in &audio_senders {
                    sender.wait_for_send().await;
                }
                bound.store(has_audio, std::sync::atomic::Ordering::Release);
            })
        };
        tokio::spawn(async move {
            let mut gate = super::media_ready::MediaReadyGate::default();
            let mut ever_connected = false;
            loop {
                let state = rtc.connection_state();
                let connected = state == State::Connected;
                ever_connected |= connected;
                let audio_bound = bound.load(std::sync::atomic::Ordering::Acquire);
                match gate.observe(connected, audio_bound) {
                    Some(super::media_ready::MediaChange::Ready) => {
                        info!("media_ready: peer {} (connection {})", member, connection);
                        control.publish_media_ready(&member, "webrtc", &connection);
                    }
                    Some(super::media_ready::MediaChange::Lost) => {
                        info!("media_lost: peer {} (connection {})", member, connection);
                        control.publish_media_lost(&member, "webrtc", &connection);
                    }
                    None => {}
                }
                // A closed connection never comes back; a failed one does
                // only through an ICE restart, which this loop still sees.
                if state == State::Closed || (state == State::Failed && !ever_connected) {
                    break;
                }
                tokio::time::sleep(std::time::Duration::from_millis(50)).await;
            }
            binding.abort();
        });
    }

    /// Handle incoming SDP offer from client
    ///
    /// Processes the offer, creates a pipeline session, sets up media routing,
    /// and generates a real SDP answer.
    ///
    /// # Arguments
    ///
    /// * `offer_sdp` - SDP offer string from client
    ///
    /// # Returns
    ///
    /// SDP answer string to send back to client
    pub async fn handle_offer(&self, offer_sdp: String) -> Result<String> {
        info!("ServerPeer {} handling offer", self.peer_id);

        // Not one the executor finds by key: nobody joins it, and a client
        // that comes back must not get the session its earlier peer still
        // has to close.
        let session = self
            .executor
            .create_session(Arc::clone(&self.manifest))
            .await
            .and_then(|session| {
                CoreSharedPipelineSession::new(format!("webrtc:{}", self.peer_id), session)
            })
            .map_err(|e| {
                Error::InternalError(format!("Failed to create pipeline session: {}", e))
            })?;
        let control = self.executor.control_bus().get(session.session_id());
        let session = SharedPipelineSession::new(session, control, true).await?;

        let answered = self
            .handle_offer_with_shared_session(offer_sdp, Arc::clone(&session))
            .await;
        if answered.is_err() {
            if let Err(e) = session.close().await {
                warn!("Error closing the session of peer {}: {e}", self.peer_id);
            }
        }
        answered
    }

    /// Handle incoming SDP offer using an existing shared pipeline session.
    /// A peer whose offer fails is out of the session when this returns, so
    /// that a client can offer again at once, as the same peer.
    pub async fn handle_offer_with_shared_session(
        &self,
        offer_sdp: String,
        shared_session: Arc<SharedPipelineSession>,
    ) -> Result<String> {
        // A peer answers one offer. Another one fails, and it stays.
        let first = self.shutdown_rx.read().await.is_some();
        let answered = self.answer_in_session(offer_sdp, shared_session).await;
        let entered = first && self.shutdown_rx.read().await.is_none();
        if entered && answered.is_err() {
            let _ = self.shutdown_tx.send(()).await;
            self.has_left().await;
        }
        answered
    }

    async fn answer_in_session(
        &self,
        offer_sdp: String,
        shared_session: Arc<SharedPipelineSession>,
    ) -> Result<String> {
        info!(
            "ServerPeer {} handling offer on shared session {}",
            self.peer_id,
            shared_session.session_id()
        );

        // Surface the session id on this peer so transport-level control
        // plane handlers (control.* JSON-RPC) can look up the matching
        // SessionControl on the executor's SessionControlBus.
        *self.session_id.write().await = Some(shared_session.session_id().to_string());

        info!(
            "Using pipeline session {} for peer {}",
            shared_session.session_id(),
            self.peer_id
        );

        // Phase 5.1/5.2 (Option C): hand SessionControl to this peer's
        // TrackRegistry so registered tracks publish media_clock on the
        // shared pipeline session bus at `<medium>:<stream_id>`.
        let session_control = self.executor.control_bus().get(shared_session.session_id());
        if let Some(ctrl) = &session_control {
            // Discovery metadata (openspec: add-live-pipeline-observer).
            ctrl.set_transport_info("webrtc", Some(self.peer_id.clone()));
            self.track_registry
                .attach_session_control(Arc::clone(ctrl))
                .await;
        }
        // RTP senders of this peer's outbound audio, for `media_ready`.
        let mut audio_rtp_senders = Vec::new();

        // Scan the manifest for outbound media streams. Pre-registering
        // tracks before set_remote_description guarantees the answer SDP
        // carries one m-line per track — no later renegotiation needed.
        // See spec 2026-04-29-webrtc-multi-track-video-design.
        // Back-compat: if no node declared an audio output (e.g. the
        // simpler LFM2 example whose audio node has no schema declaring
        // it produces Audio), the plan still carries a single default
        // audio track. The pipeline emits Audio with stream_id: None and
        // extract_stream_id then resolves to DEFAULT_STREAM_ID. The same
        // plan is what `peer.announce` sends the client.
        let plan_manifest = shared_session
            .manifest()
            .unwrap_or_else(|| Arc::clone(&self.manifest));
        let plan =
            crate::peer::scanner::session_media_plan(self.executor.as_ref(), &plan_manifest).await;
        info!(
            "Media plan for peer {}: {} audio, {} video",
            self.peer_id,
            plan.audio_outputs.len(),
            plan.video_outputs.len()
        );

        let audio_as_data = self
            .audio_as_data
            .load(std::sync::atomic::Ordering::Acquire);
        let audio_specs = if audio_as_data {
            Vec::new()
        } else {
            plan.audio_outputs.clone()
        };
        let video_receive = self
            .video_receive
            .read()
            .expect("video receive lock")
            .clone();
        let video_specs = order_video_outputs(&plan.video_outputs, video_receive.as_deref());
        // Each planned output's RTP sender, to read its `mid` once answered.
        let mut planned_senders: Vec<PlannedSender> = Vec::new();
        let mut video_tracks: Vec<(String, Arc<VideoTrack>, Arc<RTCRtpSender>)> = Vec::new();

        for spec in &audio_specs {
            // Opus on the wire is always 48 kHz mono — RTCRtpCodecCapability
            // hardcodes clock_rate=48000 in PeerConnection, and the SAME
            // AudioTrack instance is reused as the inbound Opus DECODER
            // (see `on_track` handler below), which also expects 48 kHz.
            // The pipeline does its own resampling on either side, so
            // `spec.sample_rate` is informational only — never propagate
            // it into the codec config.
            let cfg = crate::media::audio::AudioEncoderConfig {
                sample_rate: 48_000,
                channels: 1,
                bitrate: 64_000,
                complexity: 10,
                ..Default::default()
            };

            // Single-track default path uses the legacy add_audio_track
            // (which retains the sender internally on PeerConnection),
            // matching prior behaviour for the LFM2 example.
            if audio_specs.len() == 1 && spec.stream_id == DEFAULT_STREAM_ID {
                self.peer_connection
                    .add_audio_track(cfg)
                    .await
                    .map_err(|e| Error::InternalError(format!("add_audio_track: {}", e)))?;
                let track = self.peer_connection.audio_track().await.ok_or_else(|| {
                    Error::InternalError("audio_track missing after add_audio_track".into())
                })?;
                if let Some(sender) = self.peer_connection.audio_rtp_sender().await {
                    planned_senders.push((
                        crate::peer::scanner::MediaKind::Audio,
                        spec.stream_id.clone(),
                        Arc::clone(&sender),
                    ));
                    audio_rtp_senders.push(sender);
                }
                if let Some(ctrl) = &session_control {
                    track
                        .set_release_reporter(crate::media::audio_sender::ReleaseReporter::session(
                            Arc::clone(ctrl),
                            &self.peer_id,
                            &spec.stream_id,
                        ))
                        .await;
                }
                self.track_registry
                    .register_audio_track(&spec.stream_id, track)
                    .await
                    .map_err(|e| Error::InternalError(format!("register_audio_track: {}", e)))?;
            } else {
                let (track, sender) = self
                    .peer_connection
                    .add_audio_track_with_stream_id(&spec.stream_id, cfg)
                    .await
                    .map_err(|e| {
                        Error::InternalError(format!(
                            "add_audio_track_with_stream_id({}): {}",
                            spec.stream_id, e
                        ))
                    })?;
                audio_rtp_senders.push(Arc::clone(&sender));
                planned_senders.push((
                    crate::peer::scanner::MediaKind::Audio,
                    spec.stream_id.clone(),
                    Arc::clone(&sender),
                ));
                self.track_senders.write().await.push(sender);
                if let Some(ctrl) = &session_control {
                    track
                        .set_release_reporter(crate::media::audio_sender::ReleaseReporter::session(
                            Arc::clone(ctrl),
                            &self.peer_id,
                            &spec.stream_id,
                        ))
                        .await;
                }
                self.track_registry
                    .register_audio_track(&spec.stream_id, track)
                    .await
                    .map_err(|e| Error::InternalError(format!("register_audio_track: {}", e)))?;
            }
            info!(
                "Registered audio track '{}' for peer {} ({}Hz, {}ch)",
                spec.stream_id, self.peer_id, spec.sample_rate, spec.channels
            );
        }

        for spec in &video_specs {
            let cfg = crate::media::video::VideoEncoderConfig {
                width: spec.width,
                height: spec.height,
                framerate: spec.framerate,
                bitrate: 2_000_000,
                keyframe_interval: 60,
            };
            let (track, sender) = self
                .peer_connection
                .add_video_track_with_stream_id(&spec.stream_id, cfg)
                .await
                .map_err(|e| {
                    Error::InternalError(format!(
                        "add_video_track_with_stream_id({}): {}",
                        spec.stream_id, e
                    ))
                })?;
            planned_senders.push((
                crate::peer::scanner::MediaKind::Video,
                spec.stream_id.clone(),
                Arc::clone(&sender),
            ));
            video_tracks.push((
                spec.stream_id.clone(),
                Arc::clone(&track),
                Arc::clone(&sender),
            ));
            self.track_senders.write().await.push(sender);
            self.track_registry
                .register_video_track(&spec.stream_id, track)
                .await
                .map_err(|e| Error::InternalError(format!("register_video_track: {}", e)))?;
            info!(
                "Registered video track '{}' for peer {} ({}x{} @ {}fps)",
                spec.stream_id, self.peer_id, spec.width, spec.height, spec.framerate
            );
        }

        // Set up bidirectional media routing and data channel (this will set up the data channel handler)
        let data = Arc::new(if offers_data_channel(&offer_sdp) {
            DataOutlet::awaiting_channel()
        } else {
            DataOutlet::new(Default::default())
        });
        self.setup_media_routing_and_data_channel(shared_session, data)
            .await?;

        // Now set remote description (offer) - data channel handler is already registered
        let offer = RTCSessionDescription::offer(offer_sdp)
            .map_err(|e| Error::WebRtcError(format!("Invalid offer SDP: {}", e)))?;

        self.peer_connection
            .peer_connection()
            .set_remote_description(offer)
            .await
            .map_err(|e| Error::WebRtcError(format!("Failed to set remote description: {}", e)))?;

        // Create answer
        let answer = self
            .peer_connection
            .peer_connection()
            .create_answer(None)
            .await
            .map_err(|e| Error::WebRtcError(format!("Failed to create answer: {}", e)))?;

        // Set local description (answer)
        self.peer_connection
            .peer_connection()
            .set_local_description(answer.clone())
            .await
            .map_err(|e| Error::WebRtcError(format!("Failed to set local description: {}", e)))?;

        info!("Generated SDP answer for peer {}", self.peer_id);

        // Which planned outputs the answer carries, and on which `mid`. A
        // video output the member did not ask for is not received, even when
        // a section of its own (a camera's) was matched to it.
        let mut answered =
            answered_outputs(self.peer_connection.peer_connection(), &planned_senders).await;
        if let Some(wanted) = &video_receive {
            answered.retain(|m| {
                m.kind != crate::peer::scanner::MediaKind::Video || wanted.contains(&m.stream)
            });
        }
        info!(
            "Peer {} receives {} of {} planned outputs",
            self.peer_id,
            answered.len(),
            planned_senders.len()
        );

        // Video nobody receives is not encoded; video that is received
        // starts with a keyframe and gets another on picture loss.
        for (stream_id, track, sender) in &video_tracks {
            let receiving = answered.iter().any(|m| {
                m.kind == crate::peer::scanner::MediaKind::Video && &m.stream == stream_id
            });
            track.set_receiving(receiving);
            if receiving {
                spawn_picture_loss_reader(Arc::clone(sender), Arc::clone(track), stream_id.clone());
            } else {
                info!(
                    "Video stream '{}' is not received by peer {}; its frames are not encoded",
                    stream_id, self.peer_id
                );
            }
        }
        *self.video_outputs.write().await = video_tracks
            .iter()
            .map(|(id, track, _)| (id.clone(), Arc::clone(track)))
            .collect();
        *self.answered_media.write().await = answered;

        // Tell the session when this member can hear output.
        if let Some(ctrl) = session_control {
            self.spawn_media_ready_monitor(ctrl, audio_rtp_senders);
        }

        Ok(answer.sdp)
    }

    /// Set up bidirectional media routing and data channel
    ///
    /// - Incoming: WebRTC tracks + data channel → RuntimeData → pipeline input
    /// - Outgoing: pipeline output → RuntimeData → WebRTC tracks + data channel
    async fn setup_media_routing_and_data_channel(
        &self,
        shared_session: Arc<SharedPipelineSession>,
        data: Arc<DataOutlet>,
    ) -> Result<()> {
        info!(
            "Setting up media routing and data channel for peer {}",
            self.peer_id
        );

        // Create channel for data channel messages to pipeline
        let (dc_input_tx, mut dc_input_rx) = mpsc::channel::<PeerInput>(32);

        // Clone dc_input_tx before moving into closures
        let dc_input_tx_for_dc = dc_input_tx.clone();
        let dc_input_tx_for_track = dc_input_tx.clone();
        let copies_for_dc = shared_session.core.transport_copy_context().await;
        let allocator_for_track = shared_session.core.output_allocator().await;

        // Clone event_tx for closures (FFI event forwarding)
        #[cfg(feature = "ws-signaling")]
        let event_tx_for_dc = self.event_tx.clone();
        #[cfg(feature = "ws-signaling")]
        let event_tx_for_output = self.event_tx.clone();

        // Where this peer's data-channel outputs go
        let data_for_dc = Arc::clone(&data);

        // Set up data channel handler
        let peer_id_for_dc = self.peer_id.clone();
        #[cfg(feature = "ws-signaling")]
        let event_tx_for_dc_clone = event_tx_for_dc.clone();
        // Control-bus handler is feature-gated on `grpc-signaling` because the
        // prost-generated ControlFrame/ControlEvent types live under that feature.
        #[cfg(feature = "grpc-signaling")]
        let control_bus_for_dc = self.executor.control_bus();
        #[cfg(feature = "grpc-signaling")]
        let control_policy_for_dc = Arc::clone(&self.control_policy);
        #[cfg(feature = "grpc-signaling")]
        let control_session_for_dc = shared_session.session_id().to_string();
        self.peer_connection
            .peer_connection()
            .on_data_channel(Box::new(move |data_channel| {
                let peer_id = peer_id_for_dc.clone();
                let dc_input_tx = dc_input_tx_for_dc.clone();
                let copies = copies_for_dc.clone();
                let data = Arc::clone(&data_for_dc);
                #[cfg(feature = "ws-signaling")]
                let event_tx = event_tx_for_dc_clone.clone();
                #[cfg(feature = "grpc-signaling")]
                let control_bus = Arc::clone(&control_bus_for_dc);
                #[cfg(feature = "grpc-signaling")]
                let control_policy = control_policy_for_dc
                    .read()
                    .expect("control policy lock")
                    .clone();
                #[cfg(feature = "grpc-signaling")]
                let control_session = control_session_for_dc.clone();

                Box::pin(async move {
                    info!("Data channel opened: label={}, id={:?} for peer {}",
                        data_channel.label(), data_channel.id(), peer_id);

                    // Route the "remotemedia-control" data channel to the
                    // Session Control Bus instead of the data plane.
                    #[cfg(feature = "grpc-signaling")]
                    if data_channel.label() == crate::control::CONTROL_CHANNEL_LABEL {
                        use crate::control::ControlChannelPolicy;
                        match control_policy {
                            ControlChannelPolicy::Open => {
                                info!("Data channel '{}' routed to Session Control Bus (peer {})",
                                    data_channel.label(), peer_id);
                                crate::control::attach_control_channel(
                                    Arc::clone(&data_channel),
                                    control_bus,
                                )
                                .await;
                            }
                            ControlChannelPolicy::Bound(binding) => {
                                match control_bus.get(&control_session) {
                                    Some(ctrl) => {
                                        info!("Data channel '{}' bound to session {} for member {}",
                                            data_channel.label(), control_session, binding.member);
                                        crate::control::attach_bound_control_channel(
                                            Arc::clone(&data_channel),
                                            ctrl,
                                            binding,
                                        )
                                        .await;
                                    }
                                    None => {
                                        warn!("Control channel of peer {} refused: session {} has no control",
                                            peer_id, control_session);
                                        crate::control::refuse_control_channel(
                                            Arc::clone(&data_channel),
                                            "this session has no control",
                                        )
                                        .await;
                                    }
                                }
                            }
                            ControlChannelPolicy::Refused => {
                                warn!("Control channel of peer {} refused: it has no control grant", peer_id);
                                crate::control::refuse_control_channel(
                                    Arc::clone(&data_channel),
                                    "not granted: this member has no control grant",
                                )
                                .await;
                            }
                        }
                        return;
                    }

                    // Route output to the channel once it can carry it: it
                    // opens after this handler returns. Weak, because the
                    // channel owns the handler.
                    let opened = Arc::downgrade(&data_channel);
                    let peer_id_for_open = peer_id.clone();
                    data_channel.on_open(Box::new(move || {
                        Box::pin(async move {
                            if let Some(channel) = opened.upgrade() {
                                data.opened(channel).await;
                                info!("Routing output to the data channel (peer {})", peer_id_for_open);
                            }
                        })
                    }));

                    // Clone data_channel for the message handler
                    let dc_for_handler = Arc::clone(&data_channel);

                    // Reassembler for data channel chunks
                    let reassembler = Arc::new(tokio::sync::Mutex::new(crate::channels::DataChannelReassembler::new()));

                    // Set up message handler - expects DataChannelMessage protobuf envelope
                    #[cfg(feature = "ws-signaling")]
                    let event_tx_for_msg = event_tx.clone();
                    dc_for_handler.on_message(Box::new(move |msg| {
                        let peer_id = peer_id.clone();
                        let dc_input_tx = dc_input_tx.clone();
                        let copies = copies.clone();
                        #[cfg(feature = "ws-signaling")]
                        let event_tx = event_tx_for_msg.clone();
                        let reassembler = Arc::clone(&reassembler);

                        Box::pin(async move {
                            info!("Received data channel message: {} bytes from peer {}", msg.data.len(), peer_id);

                            // Emit raw data received event for FFI integration
                            #[cfg(feature = "ws-signaling")]
                            if let Some(ref tx) = event_tx {
                                let event = WebRtcEventBridge::data_received_with_context(
                                    peer_id.clone(),
                                    remotemedia_types::SharedBytes::from_owner(msg.data.clone()),
                                    current_timestamp_ns(),
                                    &copies,
                                );
                                if let Err(e) = tx.send(event).await {
                                    warn!("Failed to emit data_received event: {}", e);
                                }
                            }

                            // Drop the reassembly lock before awaiting pipeline backpressure.
                            let decoded = {
                                let mut pending = reassembler.lock().await;
                                super::data_channel_ingress::decode_member_input(
                                    msg.data,
                                    &mut pending,
                                    &copies,
                                )
                            };
                            match decoded {
                                // In order with the data before it: the
                                // forwarder handles it after that data has
                                // entered the session.
                                Ok(Some(super::data_channel_ingress::PipelineIngress::EndOfInput)) => {
                                    if let Err(e) = dc_input_tx.send(PeerInput::EndOfInput).await {
                                        error!("Failed to forward end of input of peer {}: {}", peer_id, e);
                                    }
                                }
                                Ok(Some(super::data_channel_ingress::PipelineIngress::Data(runtime_data))) => {
                                    let transport_data = remotemedia_core::transport::TransportData {
                                        data: runtime_data,
                                        sequence: None,
                                        metadata: participant_metadata(
                                            &peer_id,
                                            format!("{}:data", peer_id),
                                            participant::modality::CONTROL,
                                        ),
                                    };
                                    if let Err(e) = dc_input_tx.send(PeerInput::Data(transport_data)).await {
                                        error!("Failed to forward data channel message to pipeline: {}", e);
                                    }
                                }
                                Ok(None) => {}
                                Err(e) => error!("Failed to decode pipeline data from peer {}: {}", peer_id, e),
                            }
                        })
                    }));
                })
            }));

        // Set up incoming track handlers (audio from client microphone)
        let peer_id_for_track = self.peer_id.clone();
        // The connection owns this handler: an `Arc` in it would keep the
        // connection, its sockets and its threads for good.
        let peer_connection_for_track = Arc::downgrade(&self.peer_connection);

        self.peer_connection.on_track(move |track, _receiver, _transceiver| {
                let peer_id = peer_id_for_track.clone();
                let dc_input_tx = dc_input_tx_for_track.clone();
                let peer_connection = peer_connection_for_track.clone();
                let output_allocator = allocator_for_track.clone();

                Box::pin(async move {
                    info!("Remote track added for peer {}: kind={}", peer_id, track.kind());

                    // A member's video track (a camera, a shared screen)
                    // reaches the pipeline as encoded frames; a node that
                    // wants pixels decodes them (`VideoDecoder`).
                    #[cfg(feature = "ws-signaling")]
                    if track.kind() == webrtc::rtp_transceiver::rtp_codec::RTPCodecType::Video {
                        info!("Starting video reception task for peer {}", peer_id);
                        tokio::spawn(receive_member_video(track, peer_id, dc_input_tx));
                        return;
                    }
                    if track.kind() != webrtc::rtp_transceiver::rtp_codec::RTPCodecType::Audio {
                        info!("Ignoring non-media track for peer {}", peer_id);
                        return;
                    }

                    info!("Starting audio reception task for peer {}", peer_id);

                    // The decoder is all the task needs of the connection.
                    let Some(peer_connection) = peer_connection.upgrade() else {
                        debug!("Peer {} left before its track was read", peer_id);
                        return;
                    };
                    let Some(audio_track) = peer_connection.audio_track().await else {
                        error!("No audio track available for decoding for peer {}", peer_id);
                        return;
                    };

                    // Spawn task to continuously read RTP packets and decode audio
                    tokio::spawn(async move {
                        // Track consecutive read errors so a genuinely
                        // closed track terminates the loop eventually,
                        // but one transient RTP hiccup (e.g. a stray
                        // RTCP BYE while the remote reassigns SSRCs
                        // during a long outbound TTS burst) doesn't
                        // kill mic reception for the rest of the
                        // session. Before this, a single read_rtp Err
                        // broke the loop silently at `debug!` level,
                        // stalling the whole pipeline after turn 1.
                        let mut consecutive_errors: u32 = 0;
                        const MAX_CONSECUTIVE_ERRORS: u32 = 50;

                        loop {
                            // Read RTP packet
                            let (rtp_packet, _) = match track.read_rtp().await {
                                Ok(packet) => {
                                    consecutive_errors = 0;
                                    packet
                                }
                                Err(e) => {
                                    consecutive_errors += 1;
                                    // Surface this at warn level so
                                    // operators can see when the
                                    // reception stream is degrading.
                                    // Only break once we've hit a run
                                    // of errors that looks like an
                                    // actual close.
                                    warn!(
                                        "RTP read error for peer {} ({}/{}): {}",
                                        peer_id,
                                        consecutive_errors,
                                        MAX_CONSECUTIVE_ERRORS,
                                        e,
                                    );
                                    if consecutive_errors >= MAX_CONSECUTIVE_ERRORS {
                                        warn!(
                                            "RTP reception for peer {} ending after {} consecutive errors",
                                            peer_id, consecutive_errors,
                                        );
                                        break;
                                    }
                                    // Brief backoff so we don't
                                    // tight-loop on a persistent error.
                                    tokio::time::sleep(
                                        tokio::time::Duration::from_millis(20),
                                    )
                                    .await;
                                    continue;
                                }
                            };

                            // Decode Opus payload to audio samples
                            match audio_track.on_rtp_packet_with_allocator(
                                &rtp_packet.payload, output_allocator.as_ref(),
                            ).await {
                                Ok(samples) => {
                                    // Diagnostic: every ~50 packets (~1s at 50Hz),
                                    // log RMS + peak so we can confirm whether mic
                                    // RTP is carrying real audio or silence. RTP
                                    // payload size + decoded length are also useful
                                    // — short payloads (<10 B) are likely Opus DTX
                                    // (comfort-noise) frames, which the encoder
                                    // emits when it thinks the mic is silent.
                                    use std::sync::atomic::{AtomicU64, Ordering};
                                    static LOG_COUNTER: AtomicU64 = AtomicU64::new(0);
                                    let n = LOG_COUNTER.fetch_add(1, Ordering::Relaxed);
                                    if n % 50 == 0 {
                                        let len = samples.len();
                                        let mut peak: f32 = 0.0;
                                        let mut sumsq: f64 = 0.0;
                                        for s in samples.as_slice() {
                                            let a = s.abs();
                                            if a > peak { peak = a; }
                                            sumsq += (*s as f64) * (*s as f64);
                                        }
                                        let rms = if len > 0 {
                                            (sumsq / len as f64).sqrt()
                                        } else { 0.0 };
                                        debug!(
                                            "[mic-decode] peer={} rtp_payload_bytes={} decoded_samples={} peak={:.4e} rms={:.4e}",
                                            peer_id, rtp_packet.payload.len(), len, peak, rms
                                        );
                                    } else {
                                        trace!("Decoded {} audio samples from peer {}", samples.len(), peer_id);
                                    }

                                    // Send decoded audio to pipeline
                                    let transport_data = TransportData {
                                        data: RuntimeData::Audio {
                                            samples: samples.into(),
                                            sample_rate: 48000, // Opus always decodes to 48kHz
                                            channels: 1,
                                            stream_id: Some(format!("{}:audio", peer_id)),
                                            timestamp_us: Some(0),
                                            arrival_ts_us: None,
                                            metadata: None,
                                        },
                                        sequence: None,
                                        metadata: participant_metadata(
                                            &peer_id,
                                            format!("{}:audio", peer_id),
                                            participant::modality::AUDIO,
                                        ),
                                    };

                                    if let Err(e) = dc_input_tx.send(PeerInput::Data(transport_data)).await {
                                        debug!("Audio reception ended for peer {}: {}", peer_id, e);
                                        break;
                                    }
                                }
                                Err(e) => {
                                    warn!("Failed to decode audio packet for peer {}: {}", peer_id, e);
                                    // Continue processing next packets
                                }
                            }
                        }

                        warn!("Audio reception task ended for peer {}", peer_id);
                    });
                })
            }).await;

        // Spawn task to handle bidirectional routing
        let peer_id = self.peer_id.clone();
        let _peer_connection = Arc::clone(&self.peer_connection);
        let track_registry = Arc::clone(&self.track_registry);
        #[cfg(feature = "ws-signaling")]
        let event_tx_for_output = event_tx_for_output;
        let mut shutdown_rx =
            self.shutdown_rx.write().await.take().ok_or_else(|| {
                Error::InternalError("Shutdown receiver already taken".to_string())
            })?;

        // Split input forwarding and output draining into independent
        // tasks. Before this, a single `select! { biased; .. }` coupled
        // them: if the router's input channel was full (bursty mic
        // during a slow model response), the select! blocked inside
        // the input arm, which prevented the output arm from draining
        // the router's output channel, which in turn prevented the
        // router from making progress on the next input — classic
        // bounded-channel ring deadlock. Separate tasks = each side
        // has its own backpressure path.

        // Input forwarder: dc_input_rx -> shared session input.
        let mut participant = Participant::new(peer_id.clone(), participant::role::CLIENT)
            .with_track_id(format!("{peer_id}:webrtc"))
            .with_modality(participant::modality::CONTROL);
        if let Some(name) = self.display_name.read().expect("display name lock").clone() {
            participant = participant.with_display_name(name);
        }
        for (key, value) in self
            .participant_metadata
            .read()
            .expect("participant metadata lock")
            .iter()
        {
            participant = participant.with_metadata(key.clone(), value.clone());
        }
        let participant_session = shared_session.participant_handle(participant);
        let participant_for_leave = participant_session.clone();
        let peer_id_for_input = peer_id.clone();
        let shared_session_for_input = Arc::clone(&shared_session);
        tokio::spawn(async move {
            while let Some(input) = dc_input_rx.recv().await {
                let transport_data = match input {
                    PeerInput::Data(transport_data) => transport_data,
                    PeerInput::EndOfInput => {
                        // Everything the member sent before it has entered
                        // the session (each send above waits for it).
                        shared_session_for_input.end_input(&peer_id_for_input).await;
                        continue;
                    }
                };
                trace!("Forwarding data for peer {} to session", peer_id_for_input);
                if let Err(e) = participant_session.send(transport_data).await {
                    debug!(
                        "Input forwarder ended for peer {}: {}",
                        peer_id_for_input, e
                    );
                    break;
                }
            }
            debug!("Input forwarder task ended for peer {}", peer_id_for_input);
        });

        let realtime_hook = self
            .participant_metadata
            .read()
            .expect("participant metadata lock")
            .get(remotemedia_core::nodes::realtime_events::ADMISSION_FIELD)
            .is_some_and(|admission| {
                remotemedia_core::nodes::realtime_events::admission_is_webrtc(admission)
            });
        shared_session.set_realtime_hook_peer(&peer_id, realtime_hook);
        shared_session.set_audio_as_data_peer(
            &peer_id,
            self.audio_as_data
                .load(std::sync::atomic::Ordering::Acquire),
        );
        shared_session
            .attach_peer_with_outlet(
                peer_id.clone(),
                track_registry,
                data,
                #[cfg(feature = "ws-signaling")]
                event_tx_for_output,
            )
            .await;

        // Shutdown handler: when the peer disconnects, detach only this peer
        // from the shared session. The shared session owner continues running
        // while other peers remain connected.
        let shared_session_for_shutdown = Arc::clone(&shared_session);
        let leaving = tokio::spawn(async move {
            let _ = shutdown_rx.recv().await;
            info!("Shutting down media routing for peer {}", peer_id);
            // The peer leaves the session: its per-participant node
            // instances drain and stop (openspec: add-multi-participant-sessions).
            if let Err(e) = participant_for_leave.leave().await {
                debug!("peer {} leave after session end: {}", peer_id, e);
            }
            shared_session_for_shutdown.detach_peer(&peer_id).await;
            info!("Media routing task ended for peer {}", peer_id);
        });
        *self.leaving.lock().expect("leaving lock") = Some(leaving);

        Ok(())
    }

    /// Handle incoming ICE candidate from client
    pub async fn handle_ice_candidate(
        &self,
        candidate: String,
        sdp_mid: Option<String>,
        sdp_mline_index: Option<u16>,
    ) -> Result<()> {
        use webrtc::ice_transport::ice_candidate::RTCIceCandidateInit;

        info!("ServerPeer {} adding ICE candidate", self.peer_id);

        debug!(
            "ICE candidate: candidate={}, sdp_mid={:?}, sdp_mline_index={:?}",
            candidate, sdp_mid, sdp_mline_index
        );

        // A candidate of an m-section that BUNDLE folded into another one is
        // for a transport the browser closes once it has the answer (Chrome
        // gathers one per m-section unless its bundle policy is max-bundle).
        // Checking it reaches a closed port; on Windows the ICMP reply makes
        // the next `recv_from` on our socket fail (WSAECONNRESET), and the ICE
        // agent's receive loop of that local candidate ends for good, so the
        // connection never completes. The bundle's own candidates are enough.
        if let Some(remote) = self
            .peer_connection
            .peer_connection()
            .remote_description()
            .await
        {
            if bundled_away(&remote.sdp, sdp_mid.as_deref(), sdp_mline_index) {
                debug!(
                    "ServerPeer {} ignoring ICE candidate of a bundled-away m-section (mid={:?}, index={:?})",
                    self.peer_id, sdp_mid, sdp_mline_index
                );
                return Ok(());
            }
        }

        // Create ICE candidate init
        let ice_candidate_init = RTCIceCandidateInit {
            candidate: candidate.clone(),
            sdp_mid,
            sdp_mline_index,
            username_fragment: None,
        };

        // Add ICE candidate to peer connection
        self.peer_connection
            .peer_connection()
            .add_ice_candidate(ice_candidate_init)
            .await
            .map_err(|e| Error::WebRtcError(format!("Failed to add ICE candidate: {}", e)))?;

        info!("ICE candidate added successfully for peer {}", self.peer_id);

        Ok(())
    }

    /// Get the peer ID
    pub fn peer_id(&self) -> &str {
        &self.peer_id
    }

    /// Get the underlying peer connection
    pub fn peer_connection(&self) -> &Arc<PeerConnection> {
        &self.peer_connection
    }

    /// Get the track registry for multi-track management (Spec 013)
    ///
    /// The registry allows external code to:
    /// - Query registered tracks by stream_id
    /// - Register new tracks dynamically
    /// - Monitor track activity
    pub fn track_registry(&self) -> &Arc<TrackRegistry<AudioTrack, VideoTrack>> {
        &self.track_registry
    }

    /// Get the number of registered audio tracks
    pub async fn audio_track_count(&self) -> usize {
        self.track_registry.audio_track_count().await
    }

    /// Get the number of registered video tracks
    pub async fn video_track_count(&self) -> usize {
        self.track_registry.video_track_count().await
    }

    /// Get all registered audio stream IDs
    pub async fn audio_stream_ids(&self) -> Vec<String> {
        self.track_registry.audio_stream_ids().await
    }

    /// Get all registered video stream IDs
    pub async fn video_stream_ids(&self) -> Vec<String> {
        self.track_registry.video_stream_ids().await
    }

    /// Shutdown the server peer
    ///
    /// Closes the pipeline session and WebRTC connection
    pub async fn shutdown(&self) -> Result<()> {
        info!("Shutting down server peer: {}", self.peer_id);

        // Signal shutdown to media routing task
        let _ = self.shutdown_tx.send(()).await;

        // Note: Pipeline session is owned by the media routing task
        // and will be cleaned up when that task ends

        // Close WebRTC connection
        if let Err(e) = self.peer_connection.close().await {
            warn!("Error closing peer connection for {}: {}", self.peer_id, e);
        }

        info!("Server peer {} shut down", self.peer_id);

        Ok(())
    }

    /// Shut down a peer that the same client replaces, and wait until it is
    /// out of its session: the next one may join it under the same id.
    pub(crate) async fn shutdown_replaced(&self) -> Result<()> {
        let shut_down = self.shutdown().await;
        self.has_left().await;
        shut_down
    }

    /// Wait until the peer, which was told to, has left its session. A
    /// pipeline that is stuck takes no notice of it: then not for long.
    async fn has_left(&self) {
        let leaving = self.leaving.lock().expect("leaving lock").take();
        if let Some(leaving) = leaving {
            if tokio::time::timeout(LEAVE_TIMEOUT, leaving).await.is_err() {
                warn!("Peer {} is still leaving its session", self.peer_id);
            }
        }
    }
}

impl Drop for ServerPeer {
    fn drop(&mut self) {
        debug!("ServerPeer {} dropped", self.peer_id);
    }
}

/// Video outputs in registration order: the requested ones first, in the
/// order asked for, then the rest in plan order. Unknown ids are ignored.
pub(crate) fn order_video_outputs(
    planned: &[crate::peer::scanner::VideoStreamSpec],
    wanted: Option<&[String]>,
) -> Vec<crate::peer::scanner::VideoStreamSpec> {
    let Some(wanted) = wanted else {
        return planned.to_vec();
    };
    let mut ordered: Vec<_> = wanted
        .iter()
        .filter_map(|id| planned.iter().find(|spec| &spec.stream_id == id).cloned())
        .collect();
    for spec in planned {
        if !wanted.contains(&spec.stream_id) {
            ordered.push(spec.clone());
        }
    }
    ordered
}

/// Read a member's video track and send each frame to the pipeline as an
/// encoded [`RuntimeData::Video`] on stream `<peer>:video`, attributed to
/// the member. Frames are reassembled from RTP, not decoded: the size comes
/// from the keyframes that carry it and is repeated on the frames between.
#[cfg(feature = "ws-signaling")]
async fn receive_member_video(
    track: Arc<webrtc::track::track_remote::TrackRemote>,
    peer_id: String,
    input: mpsc::Sender<PeerInput>,
) {
    use crate::peer_client::{AssembledCodec, FrameAssembler};
    use remotemedia_core::data::video::{PixelFormat, VideoCodec};

    let mime = track.codec().capability.mime_type;
    let mut frames = FrameAssembler::new(&mime);
    let codec = match frames.codec() {
        AssembledCodec::H264 => VideoCodec::H264,
        AssembledCodec::Vp8 => VideoCodec::Vp8,
        AssembledCodec::Other => {
            warn!("Video track of peer {} uses {}, which is not ingested", peer_id, mime);
            return;
        }
    };
    let stream = format!("{peer_id}:video");
    let (mut size, mut number) = ((0u32, 0u32), 0u64);
    while let Ok((packet, _)) = track.read_rtp().await {
        let Some(frame) = frames.push(&packet) else { continue };
        if let Some(dimensions) = frame.dimensions {
            size = dimensions;
        }
        let transport_data = TransportData {
            data: RuntimeData::Video {
                pixel_data: frame.data.to_vec().into(),
                width: size.0,
                height: size.1,
                format: PixelFormat::Encoded,
                codec: Some(codec),
                frame_number: number,
                // RTP video clock: 90 kHz.
                timestamp_us: u64::from(frame.rtp_timestamp) * 100 / 9,
                is_keyframe: frame.keyframe,
                stream_id: Some(stream.clone()),
                arrival_ts_us: None,
            },
            sequence: None,
            metadata: participant_metadata(&peer_id, stream.clone(), participant::modality::VIDEO),
        };
        number += 1;
        if input.send(PeerInput::Data(transport_data)).await.is_err() {
            break;
        }
    }
    debug!("Video reception ended for peer {}", peer_id);
}

/// `receive.video` of `peer.offer` params: a list of stream ids, or `false`
/// for none. `true` or absent: every planned video output (`None`).
/// `receive.audio` of `peer.offer`: `true` for `"data"` (audio outputs on
/// the data channel, lossless), `false` for `"rtp"` or nothing.
pub fn audio_as_data_from_params(params: &serde_json::Value) -> bool {
    params
        .get("receive")
        .and_then(|r| r.get("audio"))
        .and_then(|a| a.as_str())
        == Some("data")
}

/// Largest message sent on a data channel in one piece; a larger frame is
/// split into `DataChannelMessage` chunks that the receiver reassembles.
pub const DATA_CHANNEL_FRAME_LIMIT: usize = 60 * 1024;

/// Send one encoded frame, split into chunks above
/// [`DATA_CHANNEL_FRAME_LIMIT`].
pub(crate) async fn send_framed(dc: &Arc<RTCDataChannel>, frame: bytes::Bytes) -> Result<()> {
    if frame.len() <= DATA_CHANNEL_FRAME_LIMIT {
        return dc
            .send(&frame)
            .await
            .map(|_| ())
            .map_err(|e| Error::WebRtcError(format!("Data channel send failed: {}", e)));
    }
    let message_id = uuid::Uuid::new_v4().simple().to_string();
    // Leave room for the envelope around each chunk.
    let splitter = crate::channels::DataChannelSplitter::with_max_chunk_size(
        "frame",
        message_id,
        DATA_CHANNEL_FRAME_LIMIT - 1024,
    );
    for chunk in splitter.split_owned(frame)? {
        let encoded = crate::channels::DataChannelMessage::chunk(chunk)
            .encode()
            .map_err(|e| Error::Other(e.into()))?;
        dc.send(&bytes::Bytes::from(encoded))
            .await
            .map_err(|e| Error::WebRtcError(format!("Data channel send failed: {}", e)))?;
    }
    Ok(())
}

pub fn video_receive_from_params(params: &serde_json::Value) -> Option<Vec<String>> {
    match params.get("receive").and_then(|r| r.get("video")) {
        Some(serde_json::Value::Bool(false)) => Some(Vec::new()),
        Some(serde_json::Value::Array(ids)) => Some(
            ids.iter()
                .filter_map(|id| id.as_str().map(str::to_string))
                .collect(),
        ),
        _ => None,
    }
}

/// A planned output's kind, stream id and RTP sender.
pub(crate) type PlannedSender = (crate::peer::scanner::MediaKind, String, Arc<RTCRtpSender>);

/// The planned outputs an answer carries: for each planned sender whose
/// transceiver was given a `mid` and a direction that sends, its `mid`,
/// kind and stream id. In planned order.
pub(crate) async fn answered_outputs(
    pc: &Arc<webrtc::peer_connection::RTCPeerConnection>,
    planned: &[PlannedSender],
) -> Vec<crate::peer::scanner::AnsweredMedia> {
    use webrtc::rtp_transceiver::rtp_transceiver_direction::RTCRtpTransceiverDirection as Dir;
    let transceivers = pc.get_transceivers().await;
    let mut by_sender = Vec::with_capacity(transceivers.len());
    for t in &transceivers {
        let sender = t.sender().await;
        let current = t.current_direction();
        let direction = if current == Dir::Unspecified {
            t.direction()
        } else {
            current
        };
        by_sender.push((sender, t.mid().map(|m| m.to_string()), direction));
    }
    let mut out = Vec::new();
    for (kind, stream, sender) in planned {
        let Some((_, mid, direction)) = by_sender.iter().find(|(s, _, _)| Arc::ptr_eq(s, sender))
        else {
            continue;
        };
        let Some(mid) = mid.clone() else { continue };
        if !matches!(direction, Dir::Sendrecv | Dir::Sendonly) {
            continue;
        }
        out.push(crate::peer::scanner::AnsweredMedia {
            mid,
            kind: *kind,
            stream: stream.clone(),
        });
    }
    out
}

/// Read RTCP from a video sender for as long as it lives, and request a
/// keyframe on Picture Loss Indication or Full Intra Request. Reading also
/// keeps the interceptors (NACK) fed.
pub(crate) fn spawn_picture_loss_reader(
    sender: Arc<RTCRtpSender>,
    track: Arc<VideoTrack>,
    stream_id: String,
) {
    tokio::spawn(async move {
        while let Ok((packets, _)) = sender.read_rtcp().await {
            if packets.iter().any(|p| is_picture_loss(p.as_ref())) {
                debug!(
                    "Picture loss on video stream '{}'; forcing a keyframe",
                    stream_id
                );
                track.request_keyframe();
            }
        }
    });
}

/// Whether an RTCP packet asks for a new keyframe (PLI or FIR).
pub(crate) fn is_picture_loss(packet: &(dyn webrtc::rtcp::packet::Packet + Send + Sync)) -> bool {
    use webrtc::rtcp::payload_feedbacks::full_intra_request::FullIntraRequest;
    use webrtc::rtcp::payload_feedbacks::picture_loss_indication::PictureLossIndication;
    let any = packet.as_any();
    any.downcast_ref::<PictureLossIndication>().is_some()
        || any.downcast_ref::<FullIntraRequest>().is_some()
}

#[cfg(test)]
#[path = "audio_dispatch_tests.rs"]
mod audio_dispatch_tests;

#[cfg(test)]
#[path = "turn_flush_tests.rs"]
mod turn_flush_tests;

#[cfg(test)]
#[path = "media_ready_tests.rs"]
mod media_ready_tests;

#[cfg(all(test, feature = "ws-signaling"))]
#[path = "release_tests.rs"]
mod release_tests;

#[cfg(all(test, feature = "video"))]
#[path = "video_dispatch_tests.rs"]
mod video_dispatch_tests;

#[cfg(all(test, feature = "video"))]
#[path = "media_plan_tests.rs"]
mod media_plan_tests;

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn test_server_peer_creation() {
        // This is a placeholder test
        // Real tests would require mock WebRTC and pipeline components
        assert!(true);
    }
}

/// Whether a remote ICE candidate belongs to an m-section that the session
/// description bundles into another one: its mid is in the `BUNDLE` group and
/// is not the group's first. A candidate without a mid is placed by its
/// m-line index. Without a `BUNDLE` group nothing is bundled away.
pub(crate) fn bundled_away(sdp: &str, sdp_mid: Option<&str>, sdp_mline_index: Option<u16>) -> bool {
    let Some(group) = sdp
        .lines()
        .find_map(|line| line.trim().strip_prefix("a=group:BUNDLE"))
    else {
        return false;
    };
    let mut mids = group.split_whitespace();
    let Some(first) = mids.next() else {
        return false;
    };
    let rest: Vec<&str> = mids.collect();
    let mid = match sdp_mid.filter(|mid| !mid.is_empty()) {
        Some(mid) => Some(mid),
        // The mid of the m-section at that index.
        None => sdp_mline_index.and_then(|index| {
            let mut section: i64 = -1;
            sdp.lines().map(str::trim).find_map(|line| {
                if line.starts_with("m=") {
                    section += 1;
                    None
                } else if section == i64::from(index) {
                    line.strip_prefix("a=mid:")
                } else {
                    None
                }
            })
        }),
    };
    matches!(mid, Some(mid) if mid != first && rest.contains(&mid))
}

#[cfg(test)]
mod bundled_away_tests {
    use super::bundled_away;

    const OFFER: &str = "v=0
a=group:BUNDLE 0 1
m=audio 9 UDP/TLS/RTP/SAVPF 111
a=mid:0
m=application 9 UDP/DTLS/SCTP webrtc-datachannel
a=mid:1
";

    #[test]
    fn only_candidates_of_the_first_bundled_section_are_kept() {
        assert!(!bundled_away(OFFER, Some("0"), Some(0)));
        assert!(bundled_away(OFFER, Some("1"), Some(1)));
        // Without a mid, the m-line index decides.
        assert!(!bundled_away(OFFER, None, Some(0)));
        assert!(!bundled_away(OFFER, Some(""), Some(0)));
        assert!(bundled_away(OFFER, None, Some(1)));
        assert!(bundled_away(OFFER, Some(""), Some(1)));
        // Nothing to place it by: kept.
        assert!(!bundled_away(OFFER, None, None));
        // A mid the group does not name: kept.
        assert!(!bundled_away(OFFER, Some("2"), Some(2)));
    }

    #[test]
    fn nothing_is_bundled_away_without_a_bundle_group() {
        let sdp = OFFER.replace(
            "a=group:BUNDLE 0 1
",
            "",
        );
        assert!(!bundled_away(&sdp, Some("1"), Some(1)));
        assert!(!bundled_away("", Some("1"), Some(1)));
    }
}
