//! Session-level Async Router for Pipeline Streaming
//!
//! This module provides a graph-aware routing layer that processes data through
//! multi-node pipelines with proper topological ordering, fan-in/fan-out support,
//! and cycle detection.
//!
//! # Architecture
//!
//! The SessionRouter sits between transport implementations and the node execution
//! layer. It:
//!
//! 1. Builds a `PipelineGraph` at session creation (validates connections, detects cycles)
//! 2. Executes nodes in topological order
//! 3. Routes data between nodes based on manifest connections
//! 4. Sends outputs from terminal nodes (sinks) to the client
//!
//! # Usage
//!
//! Transport implementations should use `SessionRouter` instead of implementing
//! their own routing logic:
//!
//! ```ignore
//! use remotemedia_sdk_base::transport::SessionRouter;
//!
//! let router = SessionRouter::new(
//!     session_id,
//!     manifest,
//!     streaming_registry,
//!     output_tx,
//! )?;
//!
//! // Start the router (runs until shutdown)
//! let handle = router.start();
//!
//! // Feed data through the pipeline
//! router.send_input(input_data).await?;
//! ```

mod snapshot_bindings;
use snapshot_bindings::SnapshotBindings;
mod tasks;
use tasks::TaskGroup;
mod children;
use children::Children;
mod back_links;
use back_links::BackLinks;
pub(crate) use back_links::{fed_back, Trip, Trips};
mod call_cancel;
mod input_queue;
mod partition;
use input_queue::InputQueue;
pub(crate) use partition::ParticipantEvent;
#[cfg(test)]
mod cancellation_tests;
#[cfg(test)]
mod children_tests;
#[cfg(test)]
mod hosted_turn_tests;
#[cfg(test)]
mod routing_identity_tests;
#[cfg(test)]
mod source_completion_tests;
#[cfg(test)]
mod source_drain_tests;
#[cfg(test)]
mod stop_race_tests;
#[cfg(test)]
mod task_failure_tests;

use crate::capabilities::ResolutionContext;
use crate::data::RuntimeData;
use crate::executor::{
    DriftMetrics, DriftThresholds, NodeStats, PipelineGraph, SchedulerConfig, StreamingScheduler,
};
use crate::manifest::Manifest;
use crate::nodes::{InitializeContext, StreamingNode, StreamingNodeRegistry};
use crate::telemetry::node_logs::node_span;
use crate::telemetry::{approx_payload_bytes, QueueCapacity, SessionDescriptor, SessionTelemetry};
use crate::transport::origin::Routed;
use crate::transport::perf_aggregator::PerfAggregator;
use crate::transport::session_control::{aux_port_of, CloseReason, SessionControl, BARGE_IN_PORT};
use crate::transport::TransportData;
use crate::{Error, Result};
use parking_lot::RwLock as DriftRwLock;
use std::collections::HashMap;
use std::sync::Arc;
use std::sync::OnceLock;
use tokio::sync::mpsc;
use tokio::task::JoinHandle;
use tracing::Instrument;

/// After a node fails to initialize, how long the other nodes get to finish
/// (or fail too, so their errors are reported together) before startup is
/// aborted and the rest are cancelled.
pub const INIT_FAILURE_GRACE: std::time::Duration = std::time::Duration::from_secs(2);

/// Default capacity for the router's internal input channel.
///
/// Sized for ~160 ms of headroom at 48 kHz / 20 ms frames (8 frames × 20 ms).
/// Bounded channels apply block-producer backpressure on the transport side,
/// which is the desired behavior for real-time media pipelines — we'd rather
/// stall the ingress than grow memory unboundedly.
///
/// Override at session creation via `REMOTEMEDIA_ROUTER_INPUT_CAPACITY`.
pub const DEFAULT_ROUTER_INPUT_CAPACITY: usize = 8;

/// Default capacity for per-session client output channels.
///
/// Callers (`PipelineExecutor::create_session`, transport streaming handlers)
/// create the output channel and pass the sender in; this constant is the
/// recommended default. Same sizing rationale as the input capacity.
pub const DEFAULT_ROUTER_OUTPUT_CAPACITY: usize = 256;

/// Kind-split client output: one bounded channel per `RuntimeData` kind
/// (Audio, Video, everything-else-as-data).
///
/// **Why this exists.** A single shared `mpsc::Sender<RuntimeData>` for sink
/// outputs serialises every Audio, Video, and Json/Text frame through one
/// FIFO. When the consumer is slow on one kind (e.g. CPU h264 encode at
/// ~16 fps versus a 30 fps source) the FIFO backs up and Audio sits behind
/// Video for tens of seconds. Splitting by kind gives each path its own
/// queue so a slow video drain can't head-of-line-block audio. Within a
/// kind, ordering across stream_ids is still FIFO; the per-stream
/// dispatcher in `webrtc/server_peer.rs` handles the within-kind split.
#[derive(Clone)]
pub struct ClientOutputRouter {
    audio_tx: mpsc::Sender<TransportData>,
    video_tx: mpsc::Sender<TransportData>,
    data_tx: mpsc::Sender<TransportData>,
    /// Set on the handle of a sink whose outputs go only to the participant
    /// whose input produced them (`deliver: "author"`).
    to_author: bool,
}

/// Owning consumer end of a [`ClientOutputRouter`]: three receivers, one per
/// kind. Kept together because they're created as a unit and almost always
/// handed to the same consumer (e.g. `SessionHandle`, the WebRTC peer's
/// per-kind drainers).
pub struct ClientOutputReceivers {
    pub audio_rx: mpsc::Receiver<TransportData>,
    pub video_rx: mpsc::Receiver<TransportData>,
    pub data_rx: mpsc::Receiver<TransportData>,
}

impl ClientOutputRouter {
    /// Create a new router with all three kind channels sized at `capacity`.
    /// Returns the cloneable sender side and the matching receiver triple.
    pub fn new(capacity: usize) -> (Self, ClientOutputReceivers) {
        let (audio_tx, audio_rx) = mpsc::channel(capacity);
        let (video_tx, video_rx) = mpsc::channel(capacity);
        let (data_tx, data_rx) = mpsc::channel(capacity);
        (
            Self {
                audio_tx,
                video_tx,
                data_tx,
                to_author: false,
            },
            ClientOutputReceivers {
                audio_rx,
                video_rx,
                data_rx,
            },
        )
    }

    /// This handle for a sink that delivers to the author only: each of its
    /// outputs is addressed (`participant.to`) to the participant whose input
    /// produced it, and an output nobody's input produced to nobody.
    pub fn to_author(mut self) -> Self {
        self.to_author = true;
        self
    }

    /// Whether outputs sent through this handle are addressed to their author.
    pub fn is_to_author(&self) -> bool {
        self.to_author
    }

    /// Route one piece of sink output to the channel for its kind.
    ///
    /// A TTS node's end mark (`{ "kind": "speech_end" }`) travels with the
    /// audio: on the data channel it would overtake audio that is waiting
    /// for a paced sender, and the sender would report a text chunk as
    /// wholly released while its audio was still queued.
    ///
    /// Awaits when that kind's channel is full — backpressure is per-kind,
    /// so a stalled video consumer no longer holds back audio. Legacy Vec audio
    /// is promoted first, so later consumer clones share the samples. The
    /// output's metadata carries its participant attribution
    /// (see [`crate::transport::origin`]).
    pub async fn send(
        &self,
        output: impl Into<TransportData>,
    ) -> std::result::Result<(), mpsc::error::SendError<TransportData>> {
        let mut output = output.into();
        output.data = output.data.into_shared();
        match &output.data {
            RuntimeData::Audio { .. } => self.audio_tx.send(output).await,
            // In order with the audio it ends.
            data if is_audio_end_mark(data) => self.audio_tx.send(output).await,
            RuntimeData::Video { .. } => self.video_tx.send(output).await,
            _ => self.data_tx.send(output).await,
        }
    }

    /// Non-blocking variant of [`Self::send`].
    pub fn try_send(
        &self,
        output: impl Into<TransportData>,
    ) -> std::result::Result<(), mpsc::error::TrySendError<TransportData>> {
        let mut output = output.into();
        output.data = output.data.into_shared();
        match &output.data {
            RuntimeData::Audio { .. } => self.audio_tx.try_send(output),
            data if is_audio_end_mark(data) => self.audio_tx.try_send(output),
            RuntimeData::Video { .. } => self.video_tx.try_send(output),
            _ => self.data_tx.try_send(output),
        }
    }
}

/// A TTS node's end mark: `{ "kind": "speech_end" }`, the last output of a
/// text chunk's audio.
fn is_audio_end_mark(data: &RuntimeData) -> bool {
    matches!(data, RuntimeData::Json(value) if value.get("kind").and_then(|kind| kind.as_str()) == Some("speech_end"))
}

/// Read the input-channel capacity from the environment, falling back to
/// [`DEFAULT_ROUTER_INPUT_CAPACITY`].
fn input_capacity_from_env() -> usize {
    std::env::var("REMOTEMEDIA_ROUTER_INPUT_CAPACITY")
        .ok()
        .and_then(|s| s.parse::<usize>().ok())
        .filter(|&n| n > 0)
        .unwrap_or(DEFAULT_ROUTER_INPUT_CAPACITY)
}

fn node_trace_enabled() -> bool {
    static ENABLED: OnceLock<bool> = OnceLock::new();
    *ENABLED.get_or_init(|| {
        std::env::var("REMOTEMEDIA_NODE_TRACE")
            .map(|value| {
                matches!(
                    value.trim().to_ascii_lowercase().as_str(),
                    "1" | "true" | "yes" | "on"
                )
            })
            .unwrap_or(false)
    })
}

fn describe_runtime_data(data: &RuntimeData) -> String {
    fn push_json_field(parts: &mut Vec<String>, value: &serde_json::Value, key: &str) {
        if let Some(field) = value.get(key) {
            let rendered = match field {
                serde_json::Value::String(s) => s.clone(),
                serde_json::Value::Number(n) => n.to_string(),
                serde_json::Value::Bool(b) => b.to_string(),
                _ => return,
            };
            parts.push(format!("{key}={rendered}"));
        }
    }

    fn push_json_fields(parts: &mut Vec<String>, value: &serde_json::Value, prefix: Option<&str>) {
        let keys = [
            "kind",
            "type",
            "event",
            "is_speech",
            "is_speech_start",
            "is_speech_end",
            "speech_prob",
            "probability",
            "score",
        ];

        for key in keys {
            let before = parts.len();
            push_json_field(parts, value, key);
            if let Some(prefix) = prefix {
                if parts.len() > before {
                    if let Some(last) = parts.last_mut() {
                        *last = format!("{prefix}.{last}");
                    }
                }
            }
        }
    }

    match data {
        RuntimeData::Audio {
            samples,
            sample_rate,
            channels,
            stream_id,
            timestamp_us,
            ..
        } => format!(
            "audio samples={} rate={}Hz channels={} stream={} ts_us={}",
            samples.len(),
            sample_rate,
            channels,
            stream_id.as_deref().unwrap_or("default"),
            timestamp_us
                .map(|value| value.to_string())
                .unwrap_or_else(|| "none".to_string())
        ),
        RuntimeData::Video {
            pixel_data,
            width,
            height,
            frame_number,
            timestamp_us,
            ..
        } => format!(
            "video {}x{} bytes={} frame={} ts_us={}",
            width,
            height,
            pixel_data.len(),
            frame_number,
            timestamp_us
        ),
        RuntimeData::Text(text) => format!("text chars={}", text.chars().count()),
        RuntimeData::Json(value) => {
            let mut parts = Vec::new();
            push_json_fields(&mut parts, value, None);

            for envelope_key in ["payload", "data", "event"] {
                if let Some(nested) = value.get(envelope_key) {
                    push_json_fields(&mut parts, nested, Some(envelope_key));
                }
            }

            if parts.is_empty() {
                if let Some(object) = value.as_object() {
                    let keys = object
                        .keys()
                        .take(8)
                        .map(String::as_str)
                        .collect::<Vec<_>>()
                        .join(",");
                    format!("json keys=[{keys}]")
                } else {
                    "json value".to_string()
                }
            } else {
                format!("json {}", parts.join(" "))
            }
        }
        other => other.data_type().to_string(),
    }
}

/// Data packet flowing through the pipeline
#[derive(Clone, Debug)]
pub struct DataPacket {
    /// The actual data
    pub data: RuntimeData,
    /// Source node ID (where this data came from)
    pub from_node: String,
    /// Target node ID (optional - for direct routing from client to specific node)
    pub to_node: Option<String>,
    /// Session ID
    pub session_id: String,
    /// Sequence number for ordering
    pub sequence: u64,
    /// Sub-sequence for streaming outputs (multiple outputs per input)
    pub sub_sequence: u64,
    /// Transport envelope metadata preserved until router ingress.
    pub metadata: std::collections::HashMap<String, String>,
}

/// Session-persistent router that processes data through the pipeline graph
///
/// This router:
/// - Validates the pipeline graph at creation (cycle detection, missing nodes)
/// - Caches node instances for the session lifetime
/// - Executes nodes in topological order
/// - Handles fan-in (multiple inputs) and fan-out (multiple outputs)
/// - Only sends outputs from sink nodes to the client
/// - Integrates StreamingScheduler for timeout, retry, and circuit breaker (spec 026)
/// - Tracks per-stream drift metrics for health monitoring (spec 026)
pub struct SessionRouter {
    #[cfg(all(feature = "native-worker", any(windows, target_os = "linux")))]
    mapped_buffer_pool: Option<crate::multiprocess::native_worker::SharedPool>,
    bound_output_allocators: HashMap<String, Arc<remotemedia_types::BoundOutputAllocator>>,
    buffer_contracts: Option<
        std::collections::BTreeMap<
            String,
            Option<remotemedia_traits::buffer_contract::BufferContract>,
        >,
    >,
    node_materialization: super::NodeMaterializationCopies,
    /// Storage selected for producer outputs in this session. Nodes allocate
    /// through their context; routing never converts existing private buffers.
    output_allocator: Arc<dyn remotemedia_types::OutputAllocator>,
    /// Session ID
    session_id: String,

    /// Pipeline manifest
    manifest: Arc<Manifest>,

    /// Pipeline graph (topological order, sources, sinks)
    graph: PipelineGraph,

    /// Registry for creating nodes
    registry: Arc<StreamingNodeRegistry>,

    /// Cached node instances (created once per session)
    cached_nodes: HashMap<String, Box<dyn StreamingNode>>,
    /// The emitter each cached node was initialized with (openspec:
    /// add-node-initiated-output); connected when the node's tasks start.
    emitters: HashMap<String, crate::nodes::Emitter>,
    /// Participants currently in the session.
    roster: Arc<crate::transport::origin::Roster>,
    /// The nodes client input goes to: the graph's sources that are not
    /// self-driven. Set when the node tasks start.
    entry_points: Vec<String>,
    /// Self-driven nodes, and their running instances (`None` without any).
    self_driven_ids: std::collections::HashSet<String>,
    self_driven_live: Option<Arc<SelfDrivenLive>>,
    /// The session's start signal (openspec: add-source-node-lifecycle).
    /// Each node instance has its own start gate; this opens them. Open
    /// from the beginning unless the session is built parked.
    start: SessionStart,
    snapshot_bindings: Option<SnapshotBindings>,

    /// Kind-split sink output. See [`ClientOutputRouter`] for why we don't
    /// share a single FIFO across Audio/Video/Json. Cloneable; sinks each
    /// hold a clone via their fan-out drain task.
    output_router: ClientOutputRouter,

    /// Channel to receive inputs from client.
    ///
    /// Bounded — see [`DEFAULT_ROUTER_INPUT_CAPACITY`].
    ///
    /// Wrapped in `std::sync::Mutex` so the router struct stays `Sync`
    /// once it is shared across per-packet spawn tasks (`tokio::spawn`
    /// requires `Arc<Self>: Send`, which requires `Self: Sync`). The
    /// receiver is `take()`-n once at the top of `run()` and used
    /// locally from then on, so lock contention is irrelevant.
    input_rx: std::sync::Mutex<Option<mpsc::Receiver<DataPacket>>>,

    /// Channel to send inputs to router (held by external code, dropped in run()).
    input_tx: Option<super::SessionPacketSender>,

    /// Shutdown signal receiver. See [`Self::input_rx`] for why the
    /// receiver is wrapped in a `std::sync::Mutex`.
    shutdown_rx: std::sync::Mutex<Option<mpsc::Receiver<()>>>,

    /// Shutdown signal sender (held externally)
    _shutdown_tx: mpsc::Sender<()>,

    /// A drain request: refuse new input from every sender, deliver what was
    /// already accepted, and end the session gracefully once the pipeline
    /// has drained ([`SessionRouter::drain_signal`]).
    drain: Arc<tokio::sync::Notify>,

    /// Capability resolution context (spec 025)
    /// Stores pending capability updates for downstream nodes
    resolution_ctx: Option<ResolutionContext>,

    /// StreamingScheduler for node execution with timeout, retry, circuit breaker (spec 026)
    scheduler: Arc<StreamingScheduler>,

    /// Per-stream drift metrics for health monitoring (spec 026).
    ///
    /// Map is `DashMap` (lock-free sharded hashmap). Phase B1 swaps
    /// the inner `tokio::sync::RwLock` for `parking_lot::RwLock` —
    /// no `.await` is ever held across the lock (writes finish in
    /// `record_sample` before any await), so the async RwLock was
    /// pure overhead on the per-packet path. `parking_lot::RwLock`
    /// uncontended fast path is a single CAS.
    ///
    /// Key: stream_id (from RuntimeData.stream_id or "default").
    drift_metrics: Arc<dashmap::DashMap<String, Arc<DriftRwLock<DriftMetrics>>>>,

    /// Real-time latency probes (Phase 0 of the tokio-off-data-plane
    /// migration). Records into `ingress` and `egress` today; `route_in`,
    /// `node_in`, `node_out` are reserved for follow-up wiring inside
    /// `process_input`.
    ///
    /// Accessed out-of-band via [`Self::probe_snapshots`]. Shared via
    /// `Arc` because consumers may want to poll from a separate task.
    probes: Arc<crate::metrics::RtProbeSet>,

    /// Drift thresholds for new streams
    drift_thresholds: DriftThresholds,

    /// Optional per-session control bus (client-side pub/sub/intercept).
    /// Attached via [`Self::attach_control`] after construction, before
    /// `start()`. When `None`, the router's hot path skips the control
    /// hook entirely — no overhead for sessions without attaches.
    control: Option<Arc<SessionControl>>,

    /// Per-session performance aggregator (slice 1 of the perf-tap
    /// feature). Records dispatch-site I/O timings into HDR
    /// histograms; a periodic flush task publishes a `PerfSnapshot`
    /// on the `__perf__` tap. Disabled by default — set
    /// `REMOTEMEDIA_PERF_TAP=1` to enable. When disabled, every
    /// `record_input`/`record_output` is an inline atomic-load + early
    /// return, so production pays no cost.
    perf: Arc<PerfAggregator>,

    /// Running-topology descriptor (openspec: add-live-pipeline-observer).
    /// Refined after node init (pacing) and pushed to the control bus.
    descriptor: SessionDescriptor,

    /// Lock-free per-node / per-edge counters, shared with node tasks and
    /// the telemetry publisher.
    telemetry: Arc<SessionTelemetry>,
}

/// Bounded capacity of each node's input channel.
///
/// Sized the same as the router's own ingress: enough to absorb a small burst
/// without drops, not so large that a stalled node hides backpressure. If a
/// node is a bottleneck, we want the upstream producer to block at `send`
/// rather than silently queuing megabytes of buffered audio.
const NODE_INPUT_CAPACITY: usize = 16;

/// Bounded capacity of each node's internal fan-out (callback → drain task).
///
/// Larger than the input because one input packet can produce many output
/// chunks (e.g. a TTS sentence → ~20 audio frames). `try_send` overflow
/// drops a chunk with a warning; sizing this generously avoids drops under
/// normal TTS/VAD burst patterns while still bounding memory growth.
const NODE_FANOUT_CAPACITY: usize = 1024;

/// A back connection does not wait, so the queue it feeds takes a burst.
fn input_capacity(fed_back: bool) -> usize {
    if fed_back {
        NODE_FANOUT_CAPACITY
    } else {
        NODE_INPUT_CAPACITY
    }
}

const RELAXED: std::sync::atomic::Ordering = std::sync::atomic::Ordering::Relaxed;

/// Per-node task handles + input sender map, owned by the router for the
/// lifetime of the session. Built in [`SessionRouter::spawn_pipeline_tasks`]
/// and torn down in [`SessionRouter::teardown_pipeline_tasks`].
struct PipelineTasks {
    /// Input sender for each node (keyed by node id). The router pushes
    /// source-bound and `to_node`-addressed packets through these.
    input_txs: HashMap<String, InputQueue>,
    /// Telemetry ingress edge index for each source node.
    ingress_edges: HashMap<String, usize>,
    /// Participant joins/leaves, for per-participant node dispatchers.
    lifecycle: tokio::sync::broadcast::Sender<ParticipantEvent>,
    /// All spawned tasks (main + fan-out per node). Awaited on shutdown.
    tasks: TaskGroup,
    /// Set for a pipeline with back connections.
    back_links: Option<BackLinks>,
}

/// Whether the runtime drives a node with this nature from a clock.
fn is_paced(nature: crate::nodes::PacingNature) -> bool {
    use crate::nodes::PacingNature;
    matches!(nature, PacingNature::SourceWall(hz) if hz > 0)
        || matches!(nature, PacingNature::ClockedToOutboundMedia)
}

/// Opens the start gate of every node instance of a session (openspec:
/// add-source-node-lifecycle). A session built for immediate use is started
/// from the beginning: an instance's gate opens as soon as its tasks run,
/// which is after every node has initialized. A session built for the warm
/// pool is held; [`SessionStart::start`] runs when a client acquires it.
#[derive(Clone)]
pub struct SessionStart(Arc<tokio::sync::watch::Sender<bool>>);

impl Default for SessionStart {
    fn default() -> Self {
        Self(Arc::new(tokio::sync::watch::channel(true).0))
    }
}

impl SessionStart {
    /// Keep node instances loaded, not running, until [`Self::start`].
    pub(crate) fn hold(&self) {
        self.0.send_replace(false);
    }

    /// Start the session's node instances. Idempotent.
    pub fn start(&self) {
        self.0.send_replace(true);
    }

    pub fn is_started(&self) -> bool {
        *self.0.borrow()
    }

    /// Open `emitter`'s gate now, or when the session starts.
    fn gate(&self, emitter: &crate::nodes::Emitter) {
        let mut started = self.0.subscribe();
        if *started.borrow_and_update() {
            emitter.start();
            return;
        }
        let emitter = emitter.clone();
        tokio::spawn(async move {
            tokio::select! {
                _ = emitter.closed() => {}
                result = started.wait_for(|started| *started) => {
                    if result.is_ok() {
                        emitter.start();
                    }
                }
            }
        });
    }
}

/// The self-driven node instances of a session that are still running
/// (openspec: add-node-initiated-output). An instance runs until its emitter
/// closes: the node finished, its participant left, or the session stopped.
#[derive(Default)]
struct SelfDrivenLive {
    running: std::sync::atomic::AtomicUsize,
    started: std::sync::atomic::AtomicBool,
    changed: tokio::sync::Notify,
}

impl SelfDrivenLive {
    /// Count an instance until its emitter closes.
    fn track(self: &Arc<Self>, emitter: crate::nodes::Emitter) {
        use std::sync::atomic::Ordering::SeqCst;
        emitter.mark_self_driven();
        self.running.fetch_add(1, SeqCst);
        self.started.store(true, SeqCst);
        let live = Arc::clone(self);
        tokio::spawn(async move {
            emitter.closed().await;
            live.running.fetch_sub(1, SeqCst);
            live.changed.notify_waiters();
        });
    }

    fn any_running(&self) -> bool {
        self.running.load(std::sync::atomic::Ordering::SeqCst) > 0
    }

    /// Resolves once an instance has run and none is running any more.
    async fn finished(&self) {
        use std::sync::atomic::Ordering::SeqCst;
        loop {
            let changed = self.changed.notified();
            if self.started.load(SeqCst) && self.running.load(SeqCst) == 0 {
                return;
            }
            changed.await;
        }
    }
}

/// One stream successor of a node: its input channel plus the telemetry edge
/// index of the connection feeding it.
#[derive(Clone)]
struct Successor {
    tx: InputQueue,
    edge: Option<usize>,
    /// The producer's named stream output port this connection reads
    /// (`from_port`), when the producer's factory declares that port as
    /// [`PortKind::Stream`](crate::nodes::ports::PortKind). Such a successor
    /// receives only the outputs the node emitted on that port (an
    /// `__aux_port__` envelope naming it), unwrapped; every other successor
    /// receives only the node's other outputs. `None` for every connection
    /// of a node that declares no named stream output.
    port: Option<Arc<str>>,
}

/// The payload of an output a node emitted on a named stream port.
fn port_payload(data: &RuntimeData) -> RuntimeData {
    match data {
        RuntimeData::Json(value) => RuntimeData::Json(
            value
                .get("payload")
                .cloned()
                .unwrap_or(serde_json::Value::Null),
        ),
        other => other.clone(),
    }
}

/// Everything a node's tasks need to update telemetry.
struct NodeTelemetryHandle {
    tel: Arc<SessionTelemetry>,
    idx: usize,
    /// Egress edge (sink → client), when this node forwards to the client.
    egress_edge: Option<usize>,
    /// Weak handle on the node's router-side input channel (queue probe).
    input_weak: mpsc::WeakSender<Routed>,
}

/// Publish a per-node loading event (`{kind: "loading", status, node,
/// message, ts_ms}`) on the session's `__system__` tap.
fn publish_node_loading(
    control: Option<&Arc<SessionControl>>,
    status: &str,
    node_id: &str,
    message: &str,
) {
    if let Some(ctrl) = control {
        let ts = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_millis() as u64)
            .unwrap_or(0);
        let event = RuntimeData::Json(serde_json::json!({
            "kind": "loading",
            "status": status,
            "node": node_id,
            "message": message,
            "ts_ms": ts,
        }));
        ctrl.publish_tap("__system__", None, event);
    }
}

/// The message of a caught panic payload (`&str` or `String`; anything else
/// is reported generically).
fn panic_message(payload: &(dyn std::any::Any + Send)) -> String {
    payload
        .downcast_ref::<&str>()
        .map(|s| (*s).to_string())
        .or_else(|| payload.downcast_ref::<String>().cloned())
        .unwrap_or_else(|| "non-string panic payload".to_string())
}

impl SessionRouter {
    /// The session's drain request ([`SessionHandle::request_drain`]).
    pub fn drain_signal(&self) -> Arc<tokio::sync::Notify> {
        Arc::clone(&self.drain)
    }

    /// Create a new session router
    ///
    /// # Arguments
    ///
    /// * `session_id` - Unique identifier for this session
    /// * `manifest` - Pipeline manifest defining nodes and connections
    /// * `registry` - Registry for creating streaming nodes
    /// * `output_router` - Kind-split client output (Audio/Video/Data). See
    ///   [`ClientOutputRouter::new`] — callers typically pair it with a
    ///   [`ClientOutputReceivers`] held by the consumer-side `SessionHandle`.
    ///
    /// # Returns
    ///
    /// * `Ok((router, shutdown_tx))` - Router and shutdown signal sender
    /// * `Err` - Graph validation failed (cycles, missing nodes, etc.)
    pub fn new(
        session_id: String,
        manifest: Arc<Manifest>,
        registry: Arc<StreamingNodeRegistry>,
        output_router: ClientOutputRouter,
    ) -> Result<(Self, mpsc::Sender<()>)> {
        Self::with_config(session_id, manifest, registry, output_router, None, None)
    }

    /// Create a new session router with optional scheduler and drift threshold configuration
    ///
    /// # Arguments
    ///
    /// * `session_id` - Unique identifier for this session
    /// * `manifest` - Pipeline manifest defining nodes and connections
    /// * `registry` - Registry for creating streaming nodes
    /// * `output_router` - Kind-split client output ([`ClientOutputRouter`]).
    /// * `scheduler_config` - Optional scheduler configuration (uses defaults if None)
    /// * `drift_thresholds` - Optional drift threshold configuration (uses defaults if None)
    ///
    /// # Returns
    ///
    /// * `Ok((router, shutdown_tx))` - Router and shutdown signal sender
    /// * `Err` - Graph validation failed (cycles, missing nodes, etc.)
    pub fn with_config(
        session_id: String,
        manifest: Arc<Manifest>,
        registry: Arc<StreamingNodeRegistry>,
        output_router: ClientOutputRouter,
        scheduler_config: Option<SchedulerConfig>,
        drift_thresholds: Option<DriftThresholds>,
    ) -> Result<(Self, mpsc::Sender<()>)> {
        // Build and validate the pipeline graph
        let graph = PipelineGraph::from_manifest(&manifest)?;
        tracing::info!(
            "Session {}: Built pipeline graph with {} nodes, execution_order: {:?}, sources: {:?}, sinks: {:?}",
            session_id,
            graph.node_count(),
            graph.execution_order,
            graph.sources,
            graph.sinks
        );

        // Create input/shutdown channels.
        //
        // The input channel is bounded so that transport ingress applies
        // backpressure to the upstream (gRPC/WebRTC/etc.) when the pipeline
        // falls behind. Capacity is configurable via
        // `REMOTEMEDIA_ROUTER_INPUT_CAPACITY` (default 8 frames ≈ 160 ms at
        // 48 kHz/20 ms) — see [`DEFAULT_ROUTER_INPUT_CAPACITY`].
        let (input_tx, input_rx) = mpsc::channel(input_capacity_from_env());
        let (shutdown_tx, shutdown_rx) = mpsc::channel(1);
        let shutdown_tx_clone = shutdown_tx.clone();

        // Create scheduler config, extracting fast_path nodes from manifest
        let mut config = scheduler_config.unwrap_or_default();
        for node_def in &manifest.nodes {
            if node_def.fast_path {
                config.fast_path_nodes.insert(node_def.id.clone());
                tracing::debug!(
                    "Session {}: Node '{}' configured for fast path execution",
                    session_id,
                    node_def.id
                );
            }
        }

        // Create scheduler with config
        let scheduler = Arc::new(StreamingScheduler::new(config));

        let perf = Arc::new(PerfAggregator::with_sample_stride(
            session_id.clone(),
            PerfAggregator::enabled_from_env(),
            PerfAggregator::window_ms_from_env(),
            PerfAggregator::sample_stride_from_env(),
        ));

        let descriptor = SessionDescriptor::build(
            &session_id,
            &manifest,
            &graph,
            &registry,
            QueueCapacity {
                input: NODE_INPUT_CAPACITY as u32,
                filter: NODE_FANOUT_CAPACITY as u32,
                fanout: NODE_FANOUT_CAPACITY as u32,
            },
        );
        let telemetry = Arc::new(SessionTelemetry::new(
            &descriptor,
            scheduler.clone(),
            perf.clone(),
        ));

        let router = Self {
            #[cfg(all(feature = "native-worker", any(windows, target_os = "linux")))]
            mapped_buffer_pool: None,
            bound_output_allocators: HashMap::new(),
            buffer_contracts: None,
            node_materialization: super::NodeMaterializationCopies::new(
                &session_id,
                manifest.nodes.iter().map(|node| node.id.as_str()),
                remotemedia_types::CopyPolicy::AllowCopies,
            ),
            output_allocator: Arc::new(remotemedia_types::HeapOutputAllocator),
            session_id,
            manifest,
            graph,
            registry,
            cached_nodes: HashMap::new(),
            emitters: HashMap::new(),
            roster: Default::default(),
            entry_points: Vec::new(),
            self_driven_ids: Default::default(),
            self_driven_live: None,
            start: SessionStart::default(),
            snapshot_bindings: None,
            output_router,
            input_rx: std::sync::Mutex::new(Some(input_rx)),
            input_tx: Some(input_tx.into()),
            shutdown_rx: std::sync::Mutex::new(Some(shutdown_rx)),
            _shutdown_tx: shutdown_tx,
            drain: Arc::new(tokio::sync::Notify::new()),
            resolution_ctx: None,
            scheduler,
            drift_metrics: Arc::new(dashmap::DashMap::new()),
            probes: Arc::new(crate::metrics::RtProbeSet::new()),
            drift_thresholds: drift_thresholds.unwrap_or_default(),
            control: None,
            perf,
            descriptor,
            telemetry,
        };

        Ok((router, shutdown_tx_clone))
    }

    /// Attach a [`SessionControl`] bus to this router.
    ///
    /// After this call, the control can:
    ///   - see every node output via `on_node_output` (tap + intercept)
    ///   - inject inputs via `publish` (the bus forwards to the router's
    ///     own input channel, with `to_node` set).
    ///
    /// Must be called before `start()` / `run()`. Safe to skip entirely —
    /// a router with `control = None` has zero control-bus overhead.
    pub async fn attach_control(&mut self, control: Arc<SessionControl>) {
        let input_tx = self
            .input_tx
            .clone()
            .expect("attach_control must be called before run() consumes input_tx");
        control.attach_input_sender(input_tx).await;
        control.set_descriptor(Arc::new(self.descriptor.clone()));
        control.set_telemetry(self.telemetry.clone());
        self.control = Some(control);
    }

    /// Select output storage before starting the session. This does not adapt
    /// existing input buffers or make legacy node allocations shareable.
    pub fn set_output_allocator(&mut self, allocator: Arc<dyn remotemedia_types::OutputAllocator>) {
        self.output_allocator = allocator;
    }

    /// Bind exact mapped-domain identity before initialization. Selecting this
    /// validator does not change the output allocator or adapt incoming buffers.
    #[cfg(all(feature = "native-worker", any(windows, target_os = "linux")))]
    pub fn set_mapped_buffer_pool(&mut self, pool: crate::multiprocess::native_worker::SharedPool) {
        self.mapped_buffer_pool = Some(pool);
    }

    pub(crate) fn set_buffer_contracts(
        &mut self,
        report: &super::buffer_preflight::BufferPreflightReport,
    ) {
        self.buffer_contracts = Some(report.nodes.clone());
    }

    fn validate_effective_buffer_contract(
        &self,
        node: &crate::manifest::NodeManifest,
        params: &serde_json::Value,
    ) -> Result<()> {
        if let Some(contracts) = &self.buffer_contracts {
            let expected = contracts.get(&node.id).ok_or_else(|| {
                Error::ConfigError(format!("missing buffer preflight for node '{}'", node.id))
            })?;
            let actual = self
                .registry
                .get_factory(&node.node_type)
                .map(|factory| factory.try_buffer_contract(params))
                .transpose()?
                .flatten();
            if &actual != expected {
                return Err(Error::ConfigError(format!("buffer contract node '{}': effective runtime parameters changed the preflight declaration", node.id)));
            }
        }
        Ok(())
    }

    /// Select explicit host-node materialization policy before starting execution.
    /// The returned ledgers survive session shutdown. This does not certify
    /// foreign adapters, arbitrary node internals or whole-graph zero-copy.
    pub fn set_node_materialization_policy(
        &mut self,
        policy: remotemedia_types::CopyPolicy,
    ) -> super::NodeMaterializationCopies {
        self.node_materialization = super::NodeMaterializationCopies::new(
            &self.session_id,
            self.manifest.nodes.iter().map(|node| node.id.as_str()),
            policy,
        );
        self.node_materialization.clone()
    }

    /// Flag nodes that were spliced into the manifest by capability
    /// negotiation (or other manifest rewriting) so observers can tell them
    /// apart from author-written nodes.
    pub fn mark_inserted_nodes(&mut self, ids: &std::collections::HashSet<String>) {
        self.descriptor.mark_inserted(ids);
        if let Some(ctrl) = &self.control {
            ctrl.set_descriptor(Arc::new(self.descriptor.clone()));
        }
    }

    /// The session's running-topology descriptor.
    pub fn descriptor(&self) -> &SessionDescriptor {
        &self.descriptor
    }

    /// The session's telemetry handle. Clone before `run*` consumes the
    /// router to read counters out-of-band.
    pub fn telemetry(&self) -> Arc<SessionTelemetry> {
        self.telemetry.clone()
    }

    /// Bind a live ingress budget before any packet is submitted. Sender clones
    /// obtained earlier share the binding. Rebinding or binding after use fails.
    pub fn set_ingress_budget(&self, budget: remotemedia_types::BufferBudget) -> Result<()> {
        self.input_tx
            .as_ref()
            .ok_or_else(|| {
                Error::ConfigError("ingress budget cannot be bound after router start".into())
            })?
            .bind_budget(budget)
    }

    /// Get a clone of the budget-aware, bounded input sender. Channel fullness
    /// backpressures; configured owner/byte exhaustion fails before enqueueing.
    pub fn get_input_sender(&self) -> super::SessionPacketSender {
        self.input_tx
            .clone()
            .expect("input_tx not yet consumed by run()")
    }

    /// Get the pipeline graph
    pub fn graph(&self) -> &PipelineGraph {
        &self.graph
    }

    /// Get the execution order
    pub fn execution_order(&self) -> &[String] {
        &self.graph.execution_order
    }

    /// Get the source nodes (nodes with no inputs)
    pub fn sources(&self) -> &[String] {
        &self.graph.sources
    }

    /// Get the sink nodes (nodes with no outputs)
    pub fn sinks(&self) -> &[String] {
        &self.graph.sinks
    }

    /// Get the per-session performance aggregator. Lets performance
    /// tooling call [`PerfAggregator::peek_snapshot`] at the end of a
    /// run to capture an entire execution window in one merged HDR
    /// histogram (instead of trying to combine percentile-of-percentiles
    /// across the periodic flush task's 1 s windows).
    pub fn perf_aggregator(&self) -> Arc<PerfAggregator> {
        self.perf.clone()
    }

    /// Shape the exact parameters factories receive, including resolved Python
    /// environment metadata. Buffer preflight must be rechecked on this value.
    /// Per-participant scope needs a reactive node: a node that paces its own
    /// output has no input to tell participants apart.
    fn validate_instance_scopes(&self) -> Result<()> {
        for (node_id, node) in &self.cached_nodes {
            let spec = self.manifest.nodes.iter().find(|n| &n.id == node_id);
            if self.instance_scope(spec, node.as_ref())
                == crate::nodes::InstanceScope::PerParticipant
                && !matches!(node.pacing_nature(), crate::nodes::PacingNature::Reactive)
            {
                return Err(Error::ConfigError(format!(
                    "node '{node_id}' paces its own output and cannot run per participant \
                     (instance_scope = \"per_participant\")"
                )));
            }
        }
        Ok(())
    }

    /// The self-driven nodes among `nodes`.
    /// The session's start signal. See [`SessionStart`].
    pub fn session_start(&self) -> SessionStart {
        self.start.clone()
    }

    fn self_driven_ids(
        &self,
        nodes: &HashMap<String, Box<dyn StreamingNode>>,
    ) -> std::collections::HashSet<String> {
        nodes
            .iter()
            .filter(|(id, node)| {
                let spec = self.manifest.nodes.iter().find(|n| &n.id == *id);
                self.self_driven(spec, node.as_ref())
                    || self.paced_source(id.as_str(), spec, node.as_ref())
            })
            .map(|(id, _)| id.clone())
            .collect()
    }

    /// A clock-paced node with no upstream is a source like any other
    /// (openspec: add-source-node-lifecycle): client input is not delivered
    /// to it, and the session counts it as running until it finishes
    /// (`finish_source()`) or stops. A manifest node with
    /// `"session_input": true` keeps taking client input.
    fn paced_source(
        &self,
        node_id: &str,
        spec: Option<&crate::manifest::NodeManifest>,
        node: &dyn StreamingNode,
    ) -> bool {
        is_paced(node.pacing_nature())
            && self.graph.sources.iter().any(|source| source == node_id)
            && spec.and_then(|spec| spec.session_input) != Some(true)
    }

    /// Whether the node is self-driven: the manifest node's `session_input`,
    /// else the instance's declaration, else its factory's, else not
    /// (openspec: add-node-initiated-output).
    fn self_driven(
        &self,
        spec: Option<&crate::manifest::NodeManifest>,
        node: &dyn StreamingNode,
    ) -> bool {
        spec.and_then(|spec| spec.session_input)
            .map(|takes_input| !takes_input)
            .or_else(|| node.self_driven())
            .or_else(|| {
                spec.and_then(|spec| self.registry.get_factory(&spec.node_type))
                    .and_then(|factory| factory.self_driven())
            })
            .unwrap_or(false)
    }

    /// The node's effective instance scope: the manifest node's
    /// `instance_scope`, else the instance's declaration, else its factory's,
    /// else shared (openspec: add-multi-participant-sessions).
    fn instance_scope(
        &self,
        spec: Option<&crate::manifest::NodeManifest>,
        node: &dyn StreamingNode,
    ) -> crate::nodes::InstanceScope {
        spec.and_then(|spec| spec.instance_scope)
            .or_else(|| node.instance_scope())
            .or_else(|| {
                spec.and_then(|spec| self.registry.get_factory(&spec.node_type))
                    .and_then(|factory| factory.instance_scope())
            })
            .unwrap_or_default()
    }

    fn effective_node_parameters(&self, node: &crate::manifest::NodeManifest) -> serde_json::Value {
        let mut params = node.params.clone();
        let Some(obj) = params.as_object_mut() else {
            return params;
        };
        if let Some(deps) = &node.python_deps {
            obj.insert("__python_deps__".into(), serde_json::json!(deps));
        }
        if let Some(env) = &self.manifest.python_env {
            if !env.extra_deps.is_empty() {
                obj.insert(
                    "__python_extra_deps__".into(),
                    serde_json::json!(env.extra_deps),
                );
            }
            if let Some(version) = &env.python_version {
                obj.insert("__python_version__".into(), serde_json::json!(version));
            }
            // A materialized frozen venv overrides dependency resolution.
            if let Some(venv) = env.explicit_venv.as_ref().filter(|path| !path.is_empty()) {
                obj.insert("__python_explicit_venv__".into(), serde_json::json!(venv));
            }
            // Preserve the frozen wheelhouse for offline ABI-compatible installs.
            if !env.find_links.is_empty() {
                obj.insert(
                    "__python_find_links__".into(),
                    serde_json::json!(env.find_links),
                );
            }
        }
        let scope = node
            .python_env
            .as_ref()
            .and_then(|env| env.scope.as_ref())
            .or_else(|| {
                self.manifest
                    .python_env
                    .as_ref()
                    .and_then(|env| env.scope.as_ref())
            });
        if let Some(scope) = scope {
            obj.insert(
                "__python_env_scope__".into(),
                serde_json::to_value(scope).unwrap_or_else(|_| serde_json::Value::Null),
            );
            use crate::python::env_manager::EnvScope;
            let context = match scope {
                EnvScope::Global => None,
                EnvScope::PerPipeline => Some(format!("session:{}", self.session_id)),
                EnvScope::PerNode => Some(format!(
                    "session:{};node:{};type:{}",
                    self.session_id, node.id, node.node_type
                )),
            };
            if let Some(context) = context {
                obj.insert(
                    "__python_env_scope_context__".into(),
                    serde_json::json!(context),
                );
            }
        }
        params
    }

    /// Initialize all nodes in the pipeline
    ///
    /// This pre-creates and caches all nodes before streaming starts,
    /// eliminating cold-start latency.
    pub async fn initialize_nodes(&mut self) -> Result<()> {
        use futures::stream::{FuturesUnordered, StreamExt};
        self.snapshot_bindings = None;
        self.bound_output_allocators.clear();

        let total = self.manifest.nodes.len();
        tracing::info!(
            "Session {}: Initializing {} nodes (parallel)",
            self.session_id,
            total
        );
        self.emit_loading_event("initializing", Some(format!("Starting {} nodes", total)));

        // Validate every effective declaration before creating the first node.
        let prepared = self
            .manifest
            .nodes
            .iter()
            .map(|node_spec| {
                let params = self.effective_node_parameters(node_spec);
                self.validate_effective_buffer_contract(node_spec, &params)?;
                Ok((node_spec, params))
            })
            .collect::<Result<Vec<_>>>()?;
        let mut created: Vec<(String, String, Box<dyn StreamingNode>)> = Vec::with_capacity(total);
        // Every node that cannot be created, not just the first: a manifest
        // with two bad nodes should not take two attempts to learn that.
        let mut create_failures: Vec<(String, String, Error)> = Vec::new();
        for (node_spec, params) in prepared {
            let made = node_span(&self.session_id, &node_spec.id).in_scope(|| {
                self.registry.create_node(
                    &node_spec.node_type,
                    node_spec.id.clone(),
                    &params,
                    Some(self.session_id.clone()),
                )
            });
            let mut node = match made {
                Ok(node) => node,
                Err(e) => {
                    create_failures.push((node_spec.id.clone(), node_spec.node_type.clone(), e));
                    continue;
                }
            };
            if let Some(contract) = self
                .buffer_contracts
                .as_ref()
                .and_then(|contracts| contracts.get(&node_spec.id))
                .and_then(Option::as_ref)
            {
                let allocator =
                    remotemedia_types::BoundOutputAllocator::new(self.output_allocator.clone());
                let allocator = match contract.retention {
                    Some(limit) => allocator.with_budget(remotemedia_types::BufferBudget::new(
                        limit.owners,
                        limit.bytes,
                    )),
                    None => allocator,
                };
                let allocator = Arc::new(allocator);
                self.bound_output_allocators
                    .insert(node_spec.id.clone(), allocator.clone());
                let checked = super::buffer_validation::BufferCheckedNode::new(
                    node_spec.id.clone(),
                    contract.clone(),
                    node,
                    Some(allocator),
                );
                #[cfg(all(feature = "native-worker", any(windows, target_os = "linux")))]
                let checked = match &self.mapped_buffer_pool {
                    Some(pool) => checked.with_mapped_pool(pool.clone()),
                    None => checked,
                };
                node = Box::new(checked);
            }
            created.push((node_spec.id.clone(), node_spec.node_type.clone(), node));
        }
        if !create_failures.is_empty() {
            for (id, ty, e) in &create_failures {
                tracing::error!(
                    session_id = %self.session_id,
                    node_id = %id,
                    node_type = %ty,
                    error = %e,
                    "Node creation failed; aborting session startup"
                );
            }
            // One failure keeps its original error (and message).
            if create_failures.len() == 1 {
                return Err(create_failures.pop().expect("one").2);
            }
            let lines: Vec<String> = create_failures
                .iter()
                .map(|(id, ty, e)| format!("- Node '{id}' ({ty}): {e}"))
                .collect();
            return Err(Error::Execution(format!(
                "{} of {} nodes could not be created:\n{}",
                create_failures.len(),
                total,
                lines.join("\n")
            )));
        }

        // Phase 2: emit `loading_node` for every node up front so the
        // UI sees the full initialising set immediately. With parallel
        // init the order in which they finish is non-deterministic, so
        // observers must track per-node lifecycle, not a singleton
        // "currently loading" pointer.
        for (id, ty, _) in &created {
            self.emit_node_loading_event("loading_node", id, &format!("Loading {} ({})", id, ty));
        }

        // Phase 3: drive every node's initialize() concurrently.
        //
        // Why this is a big win: each Python multiprocess node spawns
        // its own OS process and waits independently for its
        // post-init READY signal (see node._publish_ready_signal).
        // Sequential init time = sum(individual); parallel = max. For
        // the avatar pipeline that turns ~150s of cold start into
        // ~140s gated entirely on Kimodo, with whisper / kokoro /
        // audio2face folded inside that window for free.
        //
        // try_join_all short-circuits on the first failure. Other
        // futures are dropped, which drops their owned
        // Box<dyn StreamingNode>; for Python multiprocess nodes that
        // chains into ProcessManager::Drop and SIGKILLs the spawned
        // child, so we don't leak partially-initialised processes.
        //
        // A node whose initialize() panics (a device API asserting on an
        // unsupported config, say) fails the session like any other init
        // error. Uncaught, the panic unwinds the caller's task, so session
        // creation never returns and the session stays "initializing".
        //
        // `node_ready` goes out as each node finishes, so an observer can
        // tell which nodes are still loading while a slow one holds up the
        // pipeline.
        let session_id = self.session_id.clone();
        let control = self.control.clone();
        let node_materialization = self.node_materialization.clone();
        self.emitters = created
            .iter()
            .map(|(id, _, _)| (id.clone(), crate::nodes::Emitter::pending(id.clone())))
            .collect();
        let emitters = self.emitters.clone();
        let init_futures = created.into_iter().map(|(id, ty, node)| {
            let copies = node_materialization.context(&id);
            let emitter = emitters[&id].clone();
            let init_ctx = InitializeContext {
                session_id: session_id.clone(),
                node_id: id.clone(),
                control: control.clone(),
            };
            let control = control.clone();
            let span = node_span(&session_id, &id);
            async move {
                let copies = copies.map_err(|error| (id.clone(), ty.clone(), error))?;
                let init_ctx = init_ctx.for_instance(copies, emitter);
                use futures::FutureExt;
                let result = std::panic::AssertUnwindSafe(node.initialize(&init_ctx))
                    .catch_unwind()
                    .await
                    .unwrap_or_else(|panic| {
                        Err(Error::Execution(format!(
                            "initialize panicked: {}",
                            panic_message(panic.as_ref())
                        )))
                    });
                match result {
                    Ok(()) => {
                        publish_node_loading(
                            control.as_ref(),
                            "node_ready",
                            &id,
                            &format!("Node '{}' ({}) ready", id, ty),
                        );
                        Ok((id, ty, node))
                    }
                    Err(e) => Err((id, ty, e)),
                }
            }
            .instrument(span)
        });

        // Collect every node's result. After the first failure the others
        // get INIT_FAILURE_GRACE to finish (a misconfigured device fails in
        // milliseconds, so its error is reported alongside the first) before
        // the rest are dropped, which cancels them: a slow model load must
        // not delay the report.
        let mut pending: FuturesUnordered<_> = init_futures.collect();
        let mut initialised = Vec::with_capacity(total);
        let mut failures: Vec<(String, String, Error)> = Vec::new();
        let mut deadline: Option<tokio::time::Instant> = None;
        loop {
            let next = match deadline {
                None => pending.next().await,
                Some(d) => match tokio::time::timeout_at(d, pending.next()).await {
                    Ok(n) => n,
                    Err(_) => break,
                },
            };
            match next {
                None => break,
                Some(Ok(done)) => initialised.push(done),
                Some(Err(failed)) => {
                    deadline
                        .get_or_insert_with(|| tokio::time::Instant::now() + INIT_FAILURE_GRACE);
                    failures.push(failed);
                }
            }
        }
        if !failures.is_empty() {
            let done: std::collections::HashSet<&str> = initialised
                .iter()
                .map(|(id, _, _)| id.as_str())
                .chain(failures.iter().map(|(id, _, _)| id.as_str()))
                .collect();
            let unchecked: Vec<String> = self
                .manifest
                .nodes
                .iter()
                .filter(|n| !done.contains(n.id.as_str()))
                .map(|n| format!("'{}' ({})", n.id, n.node_type))
                .collect();
            drop(pending);
            // Report in manifest order.
            let order = |id: &str| self.manifest.nodes.iter().position(|n| n.id == id);
            failures.sort_by_key(|(id, _, _)| order(id));
            for (id, ty, e) in &failures {
                tracing::error!(
                    session_id = %self.session_id,
                    node_id = %id,
                    node_type = %ty,
                    error = %e,
                    "Node initialization failed; aborting session startup"
                );
                self.emit_node_loading_event(
                    "error",
                    id,
                    &format!("Node '{}' ({}) failed to initialize: {}", id, ty, e),
                );
            }
            let still = if unchecked.is_empty() {
                String::new()
            } else {
                format!(
                    "\nNot checked (still initializing when startup was aborted): {}",
                    unchecked.join(", ")
                )
            };
            if failures.len() == 1 {
                let (id, ty, e) = &failures[0];
                return Err(Error::Execution(format!(
                    "Node '{}' ({}) failed to initialize: {}{}",
                    id, ty, e, still
                )));
            }
            let lines: Vec<String> = failures
                .iter()
                .map(|(id, ty, e)| format!("- Node '{id}' ({ty}): {e}"))
                .collect();
            return Err(Error::Execution(format!(
                "{} of {} nodes failed to initialize:\n{}{}",
                failures.len(),
                total,
                lines.join("\n"),
                still
            )));
        }

        // Phase 4: move every initialised node into `cached_nodes`. The
        // router emitted an authoritative `node_ready` for each as it
        // finished (above), so the frontend has a reliable transition
        // signal even if a node doesn't call `ctx.emit_progress("ready", …)`.
        for (id, ty, node) in initialised {
            tracing::debug!(
                "Session {}: Initialized node '{}' (type: {})",
                self.session_id,
                id,
                ty
            );
            self.cached_nodes.insert(id, node);
        }

        tracing::info!(
            "Session {}: All {} nodes initialized",
            self.session_id,
            self.cached_nodes.len()
        );

        self.validate_instance_scopes()?;
        self.snapshot_bindings = Some(self.bind_snapshot_inputs()?);

        // Now that instances exist, their own declarations count: record how
        // many nodes take client input, for callers that need one (unary).
        if let Some(control) = &self.control {
            let self_driven = self.self_driven_ids(&self.cached_nodes);
            let entry_points = self
                .graph
                .sources
                .iter()
                .filter(|id| !self_driven.contains(*id))
                .count();
            control.set_entry_points(entry_points);
        }

        // Refine the descriptor now that node instances exist: pacing is a
        // property of the instance, not the factory.
        let pacing: HashMap<String, String> = self
            .cached_nodes
            .iter()
            .map(|(id, node)| {
                (
                    id.clone(),
                    crate::telemetry::descriptor::pacing_label(node.pacing_nature()),
                )
            })
            .collect();
        self.descriptor.set_pacing(&pacing);
        let scopes: HashMap<String, String> = self
            .cached_nodes
            .iter()
            .map(|(id, node)| {
                let spec = self.manifest.nodes.iter().find(|n| &n.id == id);
                (
                    id.clone(),
                    self.instance_scope(spec, node.as_ref())
                        .as_str()
                        .to_string(),
                )
            })
            .collect();
        self.descriptor.set_instance_scopes(&scopes);
        if let Some(ctrl) = &self.control {
            ctrl.set_descriptor(Arc::new(self.descriptor.clone()));
        }

        // Settle each connection's format from what the nodes discovered
        // (spec 025 handshake) before declaring the pipeline ready.
        self.propagate_runtime_capabilities().await?;

        // Pipeline-level "ready": every node is up.
        self.emit_loading_event("ready", Some("Pipeline ready".to_string()));

        Ok(())
    }

    /// Emit a pipeline-level loading event on the control bus.
    ///
    /// Clients subscribed to `__system__.out` receive these as JSON events
    /// with `kind: "loading"`. Used for `initializing` (start), `ready`
    /// (all nodes done) — both with no `node` field, signalling
    /// pipeline-level transitions.
    fn emit_loading_event(&self, status: &str, message: Option<String>) {
        if let Some(ctrl) = &self.control {
            let ts = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map(|d| d.as_millis() as u64)
                .unwrap_or(0);
            let event = RuntimeData::Json(serde_json::json!({
                "kind": "loading",
                "status": status,
                "message": message,
                "ts_ms": ts,
            }));
            ctrl.publish_tap("__system__", None, event);
        }
    }

    /// Emit a per-node loading event on the control bus.
    ///
    /// Same wire shape as [`emit_loading_event`] but with a `node` field
    /// so the frontend can track lifecycle state per node. Used for:
    /// - `loading_node` — node init kicked off
    /// - `node_ready`   — node init returned `Ok` (authoritative — the
    ///                    router emits this regardless of whether the node
    ///                    itself called `ctx.emit_progress("ready", …)`)
    /// - `error`        — node init returned `Err`
    fn emit_node_loading_event(&self, status: &str, node_id: &str, message: &str) {
        publish_node_loading(self.control.as_ref(), status, node_id, message);
    }

    /// Runtime capability handshake after initialization (spec 025): see
    /// [`super::caps_handshake`]. Sources' discovered outputs flow forward,
    /// sinks' discovered inputs flow back to the nearest Adaptive node
    /// (a resampler takes its target from the speaker after it), each node
    /// keeps its upstream format where the next one accepts it, and every
    /// connection is checked. Mismatches involving a discovered (device)
    /// format fail startup, all of them in one error.
    async fn propagate_runtime_capabilities(&mut self) -> Result<()> {
        let outcome =
            super::caps_handshake::negotiate(&self.session_id, &self.manifest, &self.cached_nodes);
        for w in &outcome.warnings {
            tracing::warn!(session_id = %self.session_id, "capability handshake: {w}");
        }
        for (node, f) in &outcome.formats {
            tracing::debug!(
                session_id = %self.session_id,
                node_id = %node,
                sample_rate = ?f.sample_rate,
                channels = ?f.channels,
                "negotiated output format"
            );
        }
        if outcome.errors.is_empty() {
            return Ok(());
        }
        for e in &outcome.errors {
            tracing::error!(session_id = %self.session_id, "capability handshake: {e}");
        }
        self.emit_loading_event("error", Some(outcome.errors.join("; ")));
        Err(Error::Execution(if outcome.errors.len() == 1 {
            format!("Pipeline formats do not fit: {}", outcome.errors[0])
        } else {
            format!(
                "Pipeline formats do not fit ({} problems):
- {}",
                outcome.errors.len(),
                outcome.errors.join(
                    "
- "
                )
            )
        }))
    }

    /// Apply pending capability updates to downstream nodes (spec 025).
    ///
    /// Iterates through all pending updates in the resolution context and calls
    /// `configure_from_upstream()` on each target node.
    pub async fn apply_pending_updates(&mut self) -> Result<()> {
        let ctx = match &mut self.resolution_ctx {
            Some(ctx) => ctx,
            None => return Ok(()), // No context, nothing to apply
        };

        if !ctx.has_pending_updates() {
            return Ok(());
        }

        // Get the list of nodes with pending updates
        let nodes_to_update: Vec<String> = ctx
            .nodes_with_pending_updates()
            .iter()
            .map(|s| s.to_string())
            .collect();

        tracing::debug!(
            "Session {}: Applying {} pending capability updates",
            self.session_id,
            nodes_to_update.len()
        );

        for node_id in nodes_to_update {
            // Take the pending update (removes from context)
            if let Some(notification) = ctx.take_pending_update(&node_id) {
                if let Some(node) = self.cached_nodes.get(&node_id) {
                    tracing::debug!(
                        "Session {}: Configuring '{}' from upstream '{}'",
                        self.session_id,
                        node_id,
                        notification.upstream_node_id
                    );

                    // Apply the upstream capabilities to this node
                    if let Err(e) = node.configure_from_upstream(&notification.upstream_output) {
                        tracing::warn!(
                            "Session {}: Failed to configure '{}' from upstream: {}",
                            self.session_id,
                            node_id,
                            e
                        );
                    }
                }
            }
        }

        Ok(())
    }

    /// Start the router - runs until shutdown signal
    pub fn start(self) -> JoinHandle<()> {
        let session_id = self.session_id.clone();
        tracing::info!("Session {}: Starting session router", session_id);

        tokio::spawn(async move {
            if let Err(e) = self.run().await {
                tracing::error!("Session {}: Router error: {}", session_id, e);
            }
            tracing::info!("Session {}: Router stopped", session_id);
        })
    }

    /// Main routing loop
    /// Run the session router main loop
    ///
    /// This is the public entry point for starting the session router.
    /// It takes ownership of the input/shutdown channels and processes
    /// data through the pipeline graph.
    pub async fn run_public(self) -> Result<()> {
        self.run().await
    }

    async fn run(mut self) -> Result<()> {
        // Initialize all nodes before processing starts
        self.initialize_nodes().await?;
        self.run_after_init().await
    }

    /// Run the streaming loop assuming [`Self::initialize_nodes`] has
    /// already been called. Used by
    /// [`crate::transport::PipelineExecutor::cold_build_session`] so
    /// init completes synchronously before a `SessionHandle` is
    /// returned — without this split, `WarmSessionPool::prewarm`
    /// would return `Ok` while heavy nodes were still loading models
    /// in the background.
    pub async fn run_after_init(mut self) -> Result<()> {
        // Spawn one task per node, wired through mpsc channels along the
        // manifest connections. From here on, every node runs concurrently:
        // an audio chunk yielded by node A reaches node B's input_rx on the
        // same scheduler tick, instead of being batched into a `Vec` until
        // A's `process_streaming_async` returns. Sink yields go straight to
        // the client `output_tx`. See `spawn_pipeline_tasks` for the wiring.
        let mut pipeline = self.spawn_pipeline_tasks()?;

        // Spawn the telemetry publisher (openspec: add-live-pipeline-observer).
        // Replaces the old conditional `__perf__` flush task: it runs for
        // every session, is idle (two atomic loads per tick) when nobody
        // subscribes, turns latency histograms on while observed, and keeps
        // publishing the historical `__perf__` schema for existing HUDs.
        let publisher_shutdown = Arc::new(tokio::sync::Notify::new());
        let publisher_handle = crate::telemetry::publisher::spawn_publisher(
            self.telemetry.clone(),
            self.control.clone(),
            publisher_shutdown.clone(),
        );

        // Drop router's own input_tx so the transport channel closes when
        // all external senders (SessionHandle) are dropped.
        self.input_tx.take();

        let mut input_rx =
            self.input_rx.lock().unwrap().take().ok_or_else(|| {
                crate::Error::Execution("Input channel already taken".to_string())
            })?;

        let mut shutdown_rx =
            self.shutdown_rx.lock().unwrap().take().ok_or_else(|| {
                crate::Error::Execution("Shutdown channel already taken".to_string())
            })?;

        tracing::info!(
            "Session {}: Router running, waiting for input...",
            self.session_id
        );
        if node_trace_enabled() {
            log::info!(
                "Session {}: Router running, sources={:?}, sinks={:?}",
                self.session_id,
                self.graph.sources,
                self.graph.sinks
            );
        }

        // Single-threaded ingress loop. We no longer spawn per-packet tasks
        // because work is performed by per-node tasks; the router's only
        // job here is to shovel input packets into the right source node's
        // input channel. Each node's bounded input mpsc provides natural
        // backpressure back through `input_rx`.
        let mut sources_finished = false;
        let drain = Arc::clone(&self.drain);
        let mut drain_requested = false;
        // With self-driven nodes the end of client input does not end the
        // session: it ends when it is closed, or when client input has ended
        // (or no node takes any) and every self-driven instance has finished.
        let live = self.self_driven_live.clone();
        let mut input_ended = false;
        let explicit_close = loop {
            let ingress_start = std::time::Instant::now();
            tokio::select! {
                biased;

                _ = pipeline.tasks.wait_for_failure() => break true,

                // One rule for every kind of source (emitter-based and
                // paced): the session ends when client input has ended, or
                // no node takes any, and every source has finished.
                _ = async { live.as_ref().expect("guarded").finished().await },
                    if live.is_some()
                        && !sources_finished
                        && (input_ended || self.entry_points.is_empty()) =>
                {
                    tracing::info!(
                        "Session {}: every self-driven node has finished, draining the pipeline",
                        self.session_id
                    );
                    sources_finished = true;
                    if input_ended {
                        break false;
                    }
                    // No node takes client input. Refuse new ingress, but
                    // deliver packets already accepted (addressed to a node)
                    // before the last source finished.
                    input_rx.close();
                },

                // A drain request (openspec extend-ai-sdk-media-streaming,
                // D12): no sender may add input any more, but everything
                // already accepted is still routed; the recv arm then sees
                // the end of input and the pipeline drains.
                _ = drain.notified(), if !drain_requested && !input_ended => {
                    tracing::info!(
                        "Session {}: drain requested, closing client input",
                        self.session_id
                    );
                    drain_requested = true;
                    input_rx.close();
                },

                result = input_rx.recv(), if !input_ended => {
                    match result {
                        Some(packet) => {
                            self.probes.ingress.record_since(ingress_start);
                            tokio::select! {
                                biased;
                                _ = pipeline.tasks.wait_for_failure() => break true,
                                _ = shutdown_rx.recv() => break true,
                                _ = self.route_input(packet, &pipeline.input_txs, &pipeline.ingress_edges, &pipeline.lifecycle) => {}
                            }
                        }
                        None if live.as_ref().is_some_and(|live| live.any_running()) => {
                            // Client input ended while a self-driven node
                            // runs: the input-driven nodes drain, the rest of
                            // the session stays up.
                            tracing::info!(
                                "Session {}: client input ended; self-driven nodes keep the session open",
                                self.session_id
                            );
                            input_ended = true;
                            let keep = &self.self_driven_ids;
                            pipeline.input_txs.retain(|id, _| keep.contains(id));
                        }
                        None => {
                            tracing::warn!(
                                "Session {}: Input channel closed (all senders dropped), shutting down pipeline",
                                self.session_id
                            );
                            break false;
                        }
                    }
                }
                result = shutdown_rx.recv() => {
                    match result {
                        Some(()) => {
                            tracing::info!(
                                "Session {}: Shutdown signal received, closing pipeline",
                                self.session_id
                            );
                        }
                        None => {
                            tracing::warn!(
                                "Session {}: Shutdown channel closed (sender dropped), closing pipeline",
                                self.session_id
                            );
                        }
                    }
                    break true;
                }
            }
        };

        // Graceful teardown. Dropping every source input_tx cascades through
        // the pipeline: each node's main task exits when its input_rx
        // closes, which drops its fan_tx, which closes the next hop.
        let force_shutdown = pipeline.tasks.shutdown_signal();
        let teardown = Self::teardown_pipeline_tasks(pipeline, explicit_close);
        tokio::pin!(teardown);
        let teardown = tokio::select! {
            result = &mut teardown => result,
            _ = shutdown_rx.recv() => {
                // Keep polling the same teardown future and original handles.
                // A caller may explicitly close while graceful drain is blocked.
                force_shutdown.send_replace(true);
                teardown.await
            }
        };

        // Stop the publisher before the control bus is signalled closed. It
        // publishes one final snapshot (`final: true`) — node tasks have
        // stopped by now, so observers see the end state.
        publisher_shutdown.notify_one();
        let _ = publisher_handle.await;

        // Wake every attached control client so they drain and exit.
        // Idempotent — harmless if no control is attached.
        if let Some(ctrl) = &self.control {
            ctrl.signal_close(match &teardown {
                Ok(()) => CloseReason::Normal,
                Err(error) => CloseReason::Error(error.to_string()),
            });
        }

        teardown
    }

    /// Build the per-node task pipeline.
    ///
    /// For every node in the graph we create a bounded input mpsc. We then
    /// walk the manifest connections to decide each node's successor set.
    /// Sinks additionally get a send-to-client hop.
    ///
    /// Drains `self.cached_nodes` — the node instances are moved into their
    /// owning tasks, so we can no longer borrow them from `self`. That's
    /// fine; after this call the router's only remaining role is shovelling
    /// packets into the source nodes' input channels.
    fn spawn_pipeline_tasks(&mut self) -> Result<PipelineTasks> {
        let SnapshotBindings {
            inputs: mut snapshot_inputs,
            edges: snapshot_edges,
        } = match self.snapshot_bindings.take() {
            Some(bindings) => bindings,
            None => self.bind_snapshot_inputs()?,
        };
        let (shutdown, _) = tokio::sync::watch::channel(false);
        let (lifecycle, _) = tokio::sync::broadcast::channel(64);
        let mut back_links = BackLinks::of(&self.manifest);
        let (input_txs, mut input_rxs) = input_queue::channels(
            self.cached_nodes.keys(),
            &fed_back(&self.manifest),
            back_links.as_ref().map(BackLinks::trips),
            &self.bound_output_allocators,
        );

        // Use the validated snapshot readers; other edges become stream channels.
        let mut stream_successors: HashMap<String, Vec<Successor>> = HashMap::new();
        for node_id in self.cached_nodes.keys() {
            stream_successors.insert(node_id.clone(), Vec::new());
        }
        for (conn_idx, conn) in self.manifest.connections.iter().enumerate() {
            if snapshot_edges.contains(&conn_idx) {
                continue;
            }
            if let Some(tx) = input_txs.get(&conn.to) {
                // A connection from a declared named stream output carries
                // only that port's outputs (e.g. `HostedTurnNode`'s `ui`).
                let port = conn.from_port.as_deref().and_then(|port| {
                    let declared = self
                        .graph
                        .nodes
                        .get(&conn.from)
                        .and_then(|node| self.registry.get_factory(&node.node_type))
                        .is_some_and(|factory| {
                            factory.output_port_kinds().get(port).copied()
                                == Some(crate::nodes::ports::PortKind::Stream)
                        });
                    declared.then(|| Arc::<str>::from(port))
                });
                stream_successors
                    .entry(conn.from.clone())
                    .or_default()
                    .push(Successor {
                        tx: match &mut back_links {
                            Some(links) if conn.back => links.hold(tx),
                            _ => tx.clone(),
                        },
                        edge: (conn_idx < self.telemetry.edge_count()).then_some(conn_idx),
                        port,
                    });
            }
        }

        let sinks: std::collections::HashSet<String> = self.graph.sinks.iter().cloned().collect();

        // Drain node instances out of the cache. Each task owns its node.
        let nodes = std::mem::take(&mut self.cached_nodes);
        let mut emitters = std::mem::take(&mut self.emitters);

        // Self-driven nodes do not take client input: a source among them is
        // not an entry point. The session stays open while one runs.
        let self_driven = self.self_driven_ids(&nodes);
        self.entry_points = self
            .graph
            .sources
            .iter()
            .filter(|id| !self_driven.contains(*id))
            .cloned()
            .collect();
        let live = (!self_driven.is_empty()).then(|| Arc::new(SelfDrivenLive::default()));
        if !self_driven.is_empty() {
            tracing::info!(
                session_id = %self.session_id,
                nodes = ?self_driven,
                entry_points = ?self.entry_points,
                "self-driven nodes do not take client input"
            );
        }
        self.self_driven_live = live.clone();
        self.self_driven_ids = self_driven.clone();

        let mut handles = Vec::with_capacity(nodes.len() * 2);

        for (node_id, node) in nodes {
            let input_rx = match input_rxs.remove(&node_id) {
                Some(rx) => rx,
                None => {
                    tracing::error!(
                        "Session {}: node '{}' has no input channel (bug)",
                        self.session_id,
                        node_id
                    );
                    continue;
                }
            };
            let succ_txs = stream_successors.remove(&node_id).unwrap_or_default();
            let Some(node_idx) = self.telemetry.node_index(&node_id) else {
                tracing::error!(
                    "Session {}: node '{}' missing from telemetry index (bug)",
                    self.session_id,
                    node_id
                );
                continue;
            };
            let input_weak = input_txs
                .get(&node_id)
                .map(|tx| tx.sender.downgrade())
                .expect("input channel created in pass 1");
            let egress_edge = self.descriptor.egress_edge(&node_id);
            let snap_inputs = snapshot_inputs.remove(&node_id).unwrap_or_default();
            let is_sink = sinks.contains(&node_id);
            let is_output_node = self
                .manifest
                .nodes
                .iter()
                .any(|n| n.id == node_id && n.is_output_node);

            let output_allocator = self
                .bound_output_allocators
                .get(&node_id)
                .map(|allocator| allocator.clone() as Arc<dyn remotemedia_types::OutputAllocator>)
                .unwrap_or_else(|| self.output_allocator.clone());
            let materialization = self.node_materialization.context(&node_id)?;
            let client = if is_sink || is_output_node {
                // `deliver: "author"` on a client-facing node: what it produces
                // is for the participant whose input it came from.
                let to_author = self
                    .manifest
                    .nodes
                    .iter()
                    .find(|n| n.id == node_id)
                    .and_then(|n| n.params.get("deliver"))
                    .and_then(|deliver| deliver.as_str())
                    == Some("author");
                Some(if to_author {
                    self.output_router.clone().to_author()
                } else {
                    self.output_router.clone()
                })
            } else {
                None
            };

            // A node that was cached without going through `initialize_nodes`
            // still gets an emitter for its per-call context.
            let emitter = emitters
                .remove(&node_id)
                .unwrap_or_else(|| crate::nodes::Emitter::pending(node_id.clone()));
            let node_live = live.clone().filter(|_| self_driven.contains(&node_id));
            let spec = self.manifest.nodes.iter().find(|n| n.id == node_id);
            let scope = self.instance_scope(spec, node.as_ref());
            if scope == crate::nodes::InstanceScope::PerParticipant {
                if !matches!(node.pacing_nature(), crate::nodes::PacingNature::Reactive) {
                    return Err(Error::ConfigError(format!(
                        "node '{node_id}' paces its own output and cannot run per participant \
                         (instance_scope = \"per_participant\")"
                    )));
                }
                let spec = spec.expect("per-participant scope comes from a manifest node");
                tracing::info!(
                    session_id = %self.session_id,
                    node_id = %node_id,
                    "node runs one instance per participant"
                );
                // Everything an instance's tasks need, captured once.
                let spawn: partition::SpawnInstance = {
                    let node_id = node_id.clone();
                    let session_id = self.session_id.clone();
                    let scheduler = self.scheduler.clone();
                    let control = self.control.clone();
                    let probes = self.probes.clone();
                    let perf = self.perf.clone();
                    let tel = self.telemetry.clone();
                    let shutdown = shutdown.subscribe();
                    let output_allocator = output_allocator.clone();
                    let materialization = materialization.clone();
                    let roster = self.roster.clone();
                    let node_live = node_live.clone();
                    let start = self.start.clone();
                    let on_cancel = spec.on_cancel;
                    Arc::new(
                        move |node: Box<dyn StreamingNode>,
                              input_rx: mpsc::Receiver<Routed>,
                              emitter: crate::nodes::Emitter,
                              participant: Option<Arc<crate::transport::origin::Origin>>,
                              primary: bool| {
                            Self::spawn_node_pipeline(
                                output_allocator.clone(),
                                materialization.clone(),
                                node_id.clone(),
                                node,
                                input_rx,
                                succ_txs.clone(),
                                snap_inputs.clone(),
                                client.clone(),
                                session_id.clone(),
                                scheduler.clone(),
                                control.clone(),
                                probes.clone(),
                                perf.clone(),
                                NodeTelemetryHandle {
                                    tel: tel.clone(),
                                    idx: node_idx,
                                    egress_edge,
                                    input_weak: input_weak.clone(),
                                },
                                shutdown.clone(),
                                primary,
                                emitter,
                                participant,
                                roster.clone(),
                                node_live.clone(),
                                start.clone(),
                                on_cancel,
                            )
                        },
                    )
                };
                let factory = Arc::new(partition::InstanceFactory {
                    registry: self.registry.clone(),
                    node_type: spec.node_type.clone(),
                    params: self.effective_node_parameters(spec),
                    session_id: self.session_id.clone(),
                    control: self.control.clone(),
                    copies: materialization,
                    contract: self
                        .buffer_contracts
                        .as_ref()
                        .and_then(|contracts| contracts.get(&node_id))
                        .and_then(Option::clone),
                    allocator: self.bound_output_allocators.get(&node_id).cloned(),
                    #[cfg(all(feature = "native-worker", any(windows, target_os = "linux")))]
                    mapped_pool: self.mapped_buffer_pool.clone(),
                });
                let dispatcher = partition::Dispatcher {
                    node_id: node_id.clone(),
                    session_id: self.session_id.clone(),
                    input_rx,
                    primary: Some((node, emitter)),
                    factory,
                    spawn,
                    max_instances: spec
                        .max_instances
                        .unwrap_or_else(partition::default_max_instances),
                    control: self.control.clone(),
                    telemetry: self.telemetry.clone(),
                    node_index: node_idx,
                    lifecycle: lifecycle.subscribe(),
                    shutdown: shutdown.subscribe(),
                    self_driven: node_live.is_some(),
                };
                handles.push((
                    format!("{node_id} participants"),
                    tokio::spawn(
                        dispatcher
                            .run()
                            .instrument(node_span(&self.session_id, &node_id)),
                    ),
                ));
                continue;
            }

            let (main_handle, fan_handle) = Self::spawn_node_pipeline(
                output_allocator,
                materialization,
                node_id.clone(),
                node,
                input_rx,
                succ_txs,
                snap_inputs,
                client,
                self.session_id.clone(),
                self.scheduler.clone(),
                self.control.clone(),
                self.probes.clone(),
                self.perf.clone(),
                NodeTelemetryHandle {
                    tel: self.telemetry.clone(),
                    idx: node_idx,
                    egress_edge,
                    input_weak,
                },
                shutdown.subscribe(),
                true,
                emitter,
                None,
                self.roster.clone(),
                node_live,
                self.start.clone(),
                spec.and_then(|spec| spec.on_cancel),
            );

            handles.push((format!("{node_id} main"), main_handle));
            handles.push((format!("{node_id} fan-out"), fan_handle));
        }

        let ingress_edges = self
            .graph
            .sources
            .iter()
            .filter_map(|s| self.descriptor.ingress_edge(s).map(|e| (s.clone(), e)))
            .collect();

        Ok(PipelineTasks {
            input_txs,
            ingress_edges,
            lifecycle,
            tasks: TaskGroup::new(shutdown, handles),
            back_links,
        })
    }

    /// Spawn the two tasks that drive a single node:
    ///
    /// 1. **main**: owns the node instance, consumes `input_rx`, and calls
    ///    `process_streaming_async` once per input. The scheduler wraps the
    ///    call so timeouts, retries, circuit breakers, and metrics still
    ///    apply. The sync callback passed into the node `try_send`s each
    ///    yield into an internal fan-out channel (`fan_tx`).
    ///
    /// 2. **fan_out**: drains `fan_rx`, applies the control-bus hook (tap +
    ///    intercept), and forwards surviving outputs to every successor's
    ///    input channel AND — for sinks — to the client `output_tx`. The
    ///    hook must run async, so it cannot live inside the sync callback;
    ///    that's why we need the second task.
    ///
    /// Returns both `JoinHandle`s so the router can await clean shutdown.
    fn spawn_node_pipeline(
        output_allocator: Arc<dyn remotemedia_types::OutputAllocator>,
        materialization: remotemedia_types::CopyContext,
        node_id: String,
        node: Box<dyn StreamingNode>,
        mut input_rx: mpsc::Receiver<Routed>,
        successor_txs: Vec<Successor>,
        snapshot_inputs: HashMap<String, Arc<dyn crate::nodes::ports::SnapshotPort>>,
        client_tx: Option<ClientOutputRouter>,
        session_id: String,
        scheduler: Arc<StreamingScheduler>,
        control: Option<Arc<SessionControl>>,
        probes: Arc<crate::metrics::RtProbeSet>,
        perf: Arc<PerfAggregator>,
        nt: NodeTelemetryHandle,
        mut shutdown: tokio::sync::watch::Receiver<bool>,
        // The node's only instance, or the startup instance of a
        // per-participant node: owns liveness telemetry and RPC handlers.
        primary: bool,
        // The instance's handle onto its own output edge, and the participant
        // a per-participant instance serves (its default attribution).
        emitter: crate::nodes::Emitter,
        participant: Option<Arc<crate::transport::origin::Origin>>,
        roster: Arc<crate::transport::origin::Roster>,
        // Set for an instance of a self-driven node: the session counts it as
        // running until its emitter closes.
        live: Option<Arc<SelfDrivenLive>>,
        start: SessionStart,
        // The manifest node's `on_cancel` (openspec: add-generator-cancellation).
        on_cancel: Option<remotemedia_traits::DispositionOverride>,
    ) -> (JoinHandle<Result<()>>, JoinHandle<Result<()>>) {
        let (fan_tx, mut fan_rx) = mpsc::channel::<Routed>(NODE_FANOUT_CAPACITY);
        // Emitted frames enter the same queue as the outputs of a call, so
        // taps, intercepts, successors and telemetry treat them alike and a
        // node's outputs keep the order it produced them in. The emitter holds
        // its sender only while open; it is closed when the main task ends,
        // also when that task is aborted.
        emitter.bind(
            fan_tx.clone(),
            participant,
            roster,
            Some((nt.tel.clone(), nt.idx)),
        );
        if let Some(trips) = successor_txs.iter().find_map(|succ| succ.tx.trips.clone()) {
            emitter.track(trips);
        }
        let emitter_closer = emitter.close_on_drop();
        if let Some(live) = live {
            live.track(emitter.clone());
        }
        // The instance is loaded. It runs once the session has started.
        start.gate(&emitter);
        // Device tensors leaving the session or entering a host-only node are
        // transferred under this node's copy policy (device_delivery).
        let egress_copies = materialization.clone();
        let device_copies = materialization.clone();
        // Every task of this node logs inside its span (`rm_node_logs`).
        let span = node_span(&session_id, &node_id);
        // Endpoint-call opt-in (openspec: add-agent-harness-integration).
        let rpc_methods = node.rpc_methods();
        // Latest-input-wins opt-in (e.g. `OpenAIChatNode.supersede_on_new_input`):
        // a newer data input cancels the node's in-flight call.
        let supersede_on_new_input = node.supersede_on_new_input();
        // What a cancel does with this node's data, and its in-flight call's
        // token (openspec: add-generator-cancellation).
        let cancel_profile = Arc::new(call_cancel::CancelProfile::of(node.as_ref(), on_cancel));
        let call_slot = Arc::new(call_cancel::CallCancelSlot::default());
        let call_mode = super::call_routing::call_mode(&rpc_methods, control.is_some());
        let envelope_calls: super::call_routing::EnvelopeCalls = Default::default();
        let NodeTelemetryHandle {
            tel,
            idx: node_idx,
            egress_edge,
            input_weak,
        } = nt;

        // ── Fan-out drain task ─────────────────────────────────────────
        let fan_node_id = node_id.clone();
        let fan_session_id = session_id.clone();
        let fan_control = control.clone();
        let fan_probes = probes.clone();
        let fan_tel = tel.clone();
        let mut fan_shutdown = shutdown.clone();
        let fan_envelope_calls = envelope_calls.clone();
        let has_port_successors = successor_txs.iter().any(|succ| succ.port.is_some());
        let fan_task = async move {
            let forward = async move {
                let tel = fan_tel;
                // Dropped with this task: aborts reply forwarders, which
                // cancels their in-flight endpoint calls.
                let mut call_tasks = super::call_routing::CallTasks::default();
                while let Some(Routed {
                    data: out,
                    origin,
                    trip,
                }) = fan_rx.recv().await
                {
                    // `__call__` envelopes from opted-in nodes become endpoint
                    // calls and never reach taps, intercepts or successors.
                    if call_mode != super::call_routing::CallMode::Legacy {
                        if let Some(ctrl) = &fan_control {
                            if let Some(parsed) = super::call_routing::parse_call_envelope(&out) {
                                super::call_routing::start_envelope_call(
                                    ctrl,
                                    &fan_node_id,
                                    parsed,
                                    call_mode,
                                    &fan_envelope_calls,
                                    &mut call_tasks,
                                );
                                continue;
                            }
                        }
                    }
                    tel.node(node_idx).outputs.fetch_add(1, RELAXED);
                    let kept = match &fan_control {
                        Some(ctrl) => {
                            let who = origin.as_deref().map(|origin| origin.id());
                            ctrl.on_node_output_from(&fan_node_id, None, out, who).await
                        }
                        None => Some(out.into_shared()),
                    };
                    let Some(kept) = kept else { continue };
                    // One size estimate per output, shared by every edge.
                    let kept_bytes = approx_payload_bytes(&kept);
                    let kept_desc = if node_trace_enabled() {
                        Some(describe_runtime_data(&kept))
                    } else {
                        None
                    };

                    // An output on a named stream port goes, unwrapped, to
                    // the connections that read that port and to no other.
                    let ported = if has_port_successors {
                        aux_port_of(&kept).and_then(|port| {
                            successor_txs
                                .iter()
                                .any(|succ| succ.port.as_deref() == Some(port.as_str()))
                                .then(|| (port, port_payload(&kept)))
                        })
                    } else {
                        None
                    };

                    // Fan out to successors first. Bounded `send` awaits on
                    // full, providing real backpressure all the way back to
                    // the node's callback (via `fan_tx` filling up).
                    for succ in &successor_txs {
                        let kept = match (&ported, succ.port.as_deref()) {
                            (None, None) => &kept,
                            (Some((port, payload)), Some(reads)) if port == reads => payload,
                            _ => continue,
                        };
                        if let Some(desc) = kept_desc.as_deref() {
                            tracing::info!(
                                session_id = %fan_session_id,
                                node_id = %fan_node_id,
                                output = %desc,
                                "node output forwarded to successor"
                            );
                            log::info!(
                                "Session {}: node '{}' output forwarded to successor: {}",
                                fan_session_id,
                                fan_node_id,
                                desc
                            );
                        }
                        let delivered = succ
                            .tx
                            .deliver(
                                Routed::new(kept.clone(), origin.clone()).on(trip.clone()),
                                &tel,
                                succ.edge,
                                fan_control.as_deref(),
                            )
                            .await;
                        if !delivered {
                            tracing::debug!(
                                "Session {}: node '{}' successor did not accept output",
                                fan_session_id,
                                fan_node_id
                            );
                        }
                    }

                    // Sinks: also forward to the client. Routed by RuntimeData
                    // kind so a slow Video consumer never head-of-line-blocks
                    // Audio (or vice versa) — see [`ClientOutputRouter`].
                    if let Some(ref out_router) = client_tx {
                        if let Some(desc) = kept_desc.as_deref() {
                            tracing::info!(
                                session_id = %fan_session_id,
                                node_id = %fan_node_id,
                                output = %desc,
                                "sink output forwarded to client"
                            );
                            log::info!(
                                "Session {}: sink '{}' output forwarded to client: {}",
                                fan_session_id,
                                fan_node_id,
                                desc
                            );
                        }
                        // Client transports need host bytes.
                        let kept = match super::device_delivery::host_unless_accepted(
                            kept,
                            |_| false,
                            &egress_copies,
                        )
                        .await
                        {
                            Ok(kept) => kept,
                            Err(error) => {
                                crate::telemetry::publisher::record_node_error(
                                    &tel,
                                    Some(node_idx),
                                    fan_control.as_deref(),
                                    &fan_node_id,
                                    &format!("session output needs a device transfer: {error}"),
                                );
                                tracing::error!(
                                    "Session {}: sink '{}' output not delivered: {}",
                                    fan_session_id,
                                    fan_node_id,
                                    error
                                );
                                continue;
                            }
                        };
                        let egress_start = std::time::Instant::now();
                        let edge = egress_edge.and_then(|e| tel.edge(e));
                        // Attributed to the participant whose input produced it,
                        // and, on a sink that delivers to the author, for it alone.
                        let author = out_router.is_to_author().then(|| {
                            origin
                                .as_deref()
                                .map(|origin| origin.id().to_string())
                                .unwrap_or_default()
                        });
                        let mut kept = Routed::new(kept, origin).into_transport();
                        if let Some(author) = author {
                            kept.metadata
                                .entry(crate::transport::data::participant::TO.to_string())
                                .or_insert(author);
                        }
                        let res = match out_router.try_send(kept) {
                            Ok(()) => Ok(()),
                            Err(mpsc::error::TrySendError::Full(v)) => {
                                if let Some(e) = edge {
                                    e.begin_stall();
                                }
                                let r = out_router.send(v).await.map_err(|_| ());
                                if let Some(e) = edge {
                                    e.end_stall(egress_start.elapsed().as_micros() as u64);
                                }
                                r
                            }
                            Err(mpsc::error::TrySendError::Closed(_)) => Err(()),
                        };
                        fan_probes.egress.record_since(egress_start);
                        match (&res, edge) {
                            (Ok(()), Some(e)) => e.record_frame(kept_bytes),
                            (Err(_), Some(e)) => e.record_drop(),
                            _ => {}
                        }
                        if res.is_err() {
                            tracing::warn!(
                                "Session {}: sink '{}' client channel closed",
                                fan_session_id,
                                fan_node_id
                            );
                        }
                    }
                }
            };
            tokio::select! {
                biased;
                _ = fan_shutdown.changed() => {},
                _ = forward => {},
            }
            Ok(())
        };
        let fan_handle = tokio::spawn(fan_task.instrument(span.clone()));

        // ── Aux-port filter task ───────────────────────────────────────
        //
        // Sits between the router-level `input_rx` and the main node
        // task. It does TWO things every node benefits from for free:
        //
        //   1. `barge_in` envelopes are intercepted here. They never
        //      reach the node's `process_*`. Instead they fire
        //      `cancel.notify_waiters()` which aborts whatever the
        //      node is currently doing (see select! below). This is
        //      the universal cancellation primitive — every node
        //      becomes preemptible without any per-node code.
        //
        //   2. All other frames (normal data + non-barge aux ports
        //      like `context` for nodes that opt into them) are
        //      forwarded unchanged. Nodes that consume aux ports
        //      (e.g. lfm2_text, qwen_tts_mlx) keep working.
        //
        // Putting this filter in the runtime — rather than asking
        // every node to recognise barge envelopes — was a direct
        // response to barge frames leaking into LLM prompts and TTS
        // synthesis whenever a node forgot to filter them.
        // Per-(session, node) cancel gate. Replaces a bare `Notify`
        // because nodes need to be able to TEMPORARILY suppress barge
        // cancellation — e.g. while a non-cancelable LLM tool call is
        // streaming, where dropping the HTTP future mid-tool-call
        // loses irreversible work. See `crate::transport::CancelGate`
        // for the protection-counter mechanics; nodes opt in by
        // taking a `ProtectGuard` from `ctx.cancel_gate.protect()`.
        let cancel = Arc::new(crate::transport::CancelGate::new());
        let (filt_tx, mut filt_rx) = mpsc::channel::<(u64, Routed)>(NODE_FANOUT_CAPACITY);
        // Weak handles only: telemetry must never keep a channel open.
        tel.install_queues(
            node_idx,
            Box::new(input_weak),
            Box::new(filt_tx.downgrade()),
            Box::new(fan_tx.downgrade()),
        );
        let (control_tx, mut control_rx) = mpsc::channel::<Routed>(16);
        let rpc_rx = if rpc_methods.is_empty() || !primary {
            None
        } else {
            control
                .as_ref()
                .map(|control| control.register_rpc(&node_id, &rpc_methods))
        };
        let input_generation = Arc::new(std::sync::atomic::AtomicU64::new(0));
        let filter_generation = input_generation.clone();
        let filter_cancel = Arc::clone(&cancel);
        let filter_node_id = node_id.clone();
        let filter_session_id = session_id.clone();
        let filter_profile = cancel_profile.clone();
        let filter_slot = call_slot.clone();
        let children = Children::default();
        let filter_task = async move {
            while let Some(input) = input_rx.recv().await {
                if let Some(port) = aux_port_of(&input.data) {
                    if port == BARGE_IN_PORT {
                        // What this cancel does with data: the envelope's
                        // choice, else the manifest's, else the node's.
                        let request = filter_profile.request(
                            remotemedia_traits::CancelReason::BargeIn,
                            crate::transport::session_control::barge_in_disposition(&input.data),
                        );
                        // Invalidate queued work before waking the active call
                        // when the cancel discards pending input (an interrupt
                        // keeps it for the next call). ProtectGuard preserves an
                        // irreversible in-flight call, but a discard still
                        // applies to its queued inputs.
                        if filter_profile.discard_pending(&request) {
                            filter_generation.fetch_add(1, std::sync::atomic::Ordering::AcqRel);
                        }
                        // Try to fire the cancel; the main task fires the
                        // call's token with it. If a node currently
                        // holds a `ProtectGuard` (e.g. the chat
                        // backend mid-non-cancelable-tool-call) the
                        // gate is closed and this returns
                        // false; we still forward the envelope to
                        // `process_control_message` so any &self
                        // state-clearing logic runs.
                        let cancelled = filter_slot.cancel(&filter_cancel, request);
                        if cancelled {
                            tracing::debug!(
                                session_id = %filter_session_id,
                                node_id = %filter_node_id,
                                "Runtime: barge_in received — cancelling in-flight call \
                                 and forwarding to node.process_control_message"
                            );
                        } else {
                            tracing::info!(
                                session_id = %filter_session_id,
                                node_id = %filter_node_id,
                                "Runtime: barge_in suppressed by active ProtectGuard \
                                 (non-cancelable tool call in progress); envelope still \
                                 forwarded to process_control_message"
                            );
                        }
                        // Also forward the barge envelope to the main
                        // task so the node's `process_control_message`
                        // override can clear `&self`-held state
                        // (audio buffers, GRU state, smoother, etc.).
                        // For nodes whose only meaningful response to
                        // barge is in-flight cancellation (e.g. the
                        // OpenAIChatNode HTTP-stream-drop path), the
                        // default `process_control_message` returns
                        // `Ok(false)`, so this is a free no-op.
                        // Avatar M2.6 wires this through to the
                        // Audio2FaceLipSyncNode + SyntheticLipSyncNode.
                        if control_tx.send(input).await.is_err() {
                            break;
                        }
                        continue;
                    }
                    // Other aux ports fall through — node-side aux
                    // handlers (e.g. `_handle_aux_port` in Python
                    // nodes) still receive them.
                } else if supersede_on_new_input {
                    // Latest input wins. A plain data input (aux envelopes
                    // are excluded above) preempts the in-flight call
                    // instead of queueing behind it. The new input always
                    // runs: it is sent after any bump. The cancel honours
                    // ProtectGuard, and is a no-op when nothing is in flight.
                    let request =
                        filter_profile.request(remotemedia_traits::CancelReason::Superseded, None);
                    if filter_profile.discard_pending(&request) {
                        filter_generation.fetch_add(1, std::sync::atomic::Ordering::AcqRel);
                    }
                    if !filter_slot.cancel(&filter_cancel, request) {
                        tracing::info!(
                            session_id = %filter_session_id,
                            node_id = %filter_node_id,
                            "Runtime: newer input arrived but supersede suppressed by \
                             active ProtectGuard (non-cancelable tool call in progress)"
                        );
                    } else {
                        tracing::info!(
                            session_id = %filter_session_id,
                            node_id = %filter_node_id,
                            "Runtime: newer input arrived — superseding any in-flight call"
                        );
                    }
                }
                let generation = filter_generation.load(std::sync::atomic::Ordering::Acquire);
                if filt_tx.send((generation, input)).await.is_err() {
                    break;
                }
            }
        };
        let filter_handle = tokio::spawn(filter_task.instrument(span.clone()));

        // ── Main node task ─────────────────────────────────────────────
        children.add("input filter", filter_handle);
        let main_node_id = node_id.clone();
        let main_session_id = session_id.clone();
        let main_cancel = Arc::clone(&cancel);
        let main_call_slot = call_slot;
        let main_profile = cancel_profile;
        let main_tel = tel.clone();
        let supervised_children = children.clone();
        let main_body = async move {
            let emitter_closer = emitter_closer;
            let tel = main_tel;
            let cell = tel.node(node_idx);
            if primary {
                tel.set_alive(node_idx, true);
            }
            // Read node state from the telemetry cache (one atomic load)
            // when it mirrors this router's control bus.
            let use_state_cache = control
                .as_ref()
                .and_then(|c| c.telemetry())
                .map(|t| Arc::ptr_eq(&t, &tel))
                .unwrap_or(false);
            // Convert the Box<dyn StreamingNode> into an Arc so capability
            // forwarder tasks can hold their own refs alongside the main
            // dispatch path. The Arc is cheap and the trait object's
            // vtable handles `&self` dispatch the same as Box.
            let node: Arc<dyn StreamingNode> = Arc::from(node);
            let node_ref: &dyn StreamingNode = &*node;

            // Construct the per-(node, session) NodeRuntimeContext once at
            // bind time. Cloning it per dispatch is cheap — every field is
            // an `Arc`. `make_session_state` is invoked exactly once per
            // session so heavy state (e.g. LlamaCpp's per-session
            // ChatState) is not reallocated on every input.
            let init_ctx_for_state = crate::nodes::InitializeContext {
                session_id: main_session_id.clone(),
                node_id: main_node_id.clone(),
                control: control.clone(),
            };
            let init_ctx_for_state = init_ctx_for_state.with_copy_context(materialization.clone());
            let session_state = node_ref.make_session_state(&init_ctx_for_state);
            let ctx_control = control
                .clone()
                .unwrap_or_else(|| SessionControl::new(main_session_id.clone()));
            let bound_ctx = crate::nodes::NodeRuntimeContext::with_input_snapshots(
                main_session_id.clone(),
                main_node_id.clone(),
                Arc::clone(&ctx_control),
                session_state,
                snapshot_inputs,
            )
            // Hand the node-side ctx the SAME `Arc<CancelGate>` the
            // filter task owns above. Without this every ctx would
            // start with a fresh, never-fired gate and `protect()`
            // calls inside the node would have no effect on the real
            // barge path.
            .with_cancel_gate(Arc::clone(&cancel))
            .with_output_allocator(output_allocator)
            .with_copy_context(materialization)
            .with_emitter(emitter);

            // The node's background body: a supervised child of this
            // instance (openspec: add-source-node-lifecycle). It waits for
            // the start gate; its error or panic fails the node; it is
            // aborted, before the emitter closes, when the instance stops.
            if node_ref.has_background() {
                let body_node = Arc::clone(&node);
                let body_ctx = bound_ctx.clone();
                let (body_tel, body_control, body_node_id) =
                    (tel.clone(), control.clone(), main_node_id.clone());
                children.add_fallible(
                    "background",
                    tokio::spawn(
                        async move {
                            let emitter = body_ctx.emitter();
                            emitter.started().await;
                            if emitter.is_closed() {
                                return Ok(());
                            }
                            if let Err(error) = body_node.background(&body_ctx).await {
                                // Observers learn which node failed, as for
                                // a failed call, before the session ends.
                                crate::telemetry::publisher::record_node_error(
                                    &body_tel,
                                    Some(node_idx),
                                    body_control.as_deref(),
                                    &body_node_id,
                                    &format!("background body failed: {error}"),
                                );
                                return Err(error);
                            }
                            // A self-driven node has finished producing.
                            emitter.body_finished();
                            Ok(())
                        }
                        .in_current_span(),
                    ),
                );
            }

            if let Some((rx, call_replies)) = rpc_rx {
                let (rpc_shutdown, rpc_stop) = tokio::sync::watch::channel(false);
                children.add_cooperative(
                    "RPC",
                    rpc_shutdown,
                    tokio::spawn(
                        super::rpc_dispatch::run(
                            node.clone(),
                            bound_ctx.clone(),
                            rx,
                            call_replies,
                            rpc_stop,
                        )
                        .in_current_span(),
                    ),
                );
            }

            // Capability transient channel: subscribe to every address the
            // node declared interest in, drain into `on_capability_update`.
            // Default impl writes the value to `ctx.capabilities`, so the
            // node's per-call methods can read via `ctx.capability(addr)`
            // without overriding anything else. Spawned tasks hold their
            // own `Arc<dyn StreamingNode>` clone + ctx clone so they keep
            // running even after the main loop drops `node_ref`.
            let cap_addrs = node_ref.capability_subscriptions();
            for addr in cap_addrs {
                let mut rx = ctx_control.subscribe_capability(&addr);
                // Seed: deliver the retained value synchronously so
                // `ctx.capability(addr)` returns it on the very next input
                // dispatch, even if no fresh publish lands first.
                if let Some(seed) = ctx_control.current_capability(&addr) {
                    let _ = node_ref.on_capability_update(&addr, seed, &bound_ctx).await;
                }
                let cap_node = Arc::clone(&node);
                let cap_ctx = bound_ctx.clone();
                let cap_addr = addr.clone();
                children.add(
                    format!("capability {addr:?}"),
                    tokio::spawn(
                        async move {
                            loop {
                                match rx.recv().await {
                                    Ok(caps) => {
                                        let _ = cap_node
                                            .on_capability_update(&cap_addr, caps, &cap_ctx)
                                            .await;
                                    }
                                    Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => {
                                        // Slow consumer fell behind. Re-seed from
                                        // the retained value so we can't observe
                                        // a stale capability and drop a real one
                                        // — `current_capability` is always the
                                        // latest publish.
                                        if let Some(seed) =
                                            cap_ctx.control.current_capability(&cap_addr)
                                        {
                                            let _ = cap_node
                                                .on_capability_update(&cap_addr, seed, &cap_ctx)
                                                .await;
                                        }
                                    }
                                    Err(tokio::sync::broadcast::error::RecvError::Closed) => break,
                                }
                            }
                        }
                        .in_current_span(),
                    ),
                );
            }

            // Pacer wiring: delegate to `crate::transport::pacer`.
            //
            // - `SourceWall(hz)` → `WallTickSource(hz)`. Headless,
            //   self-paced (idle generators, debug demos).
            // - `ClockedToOutboundMedia` with `clocked_media_addr =
            //   Some(medium, stream_id)` → `WireTickSource` subscribed
            //   to the WebRTC sender's media_clock at
            //   `<medium>:<stream_id>`. Avatar render bound to the
            //   outbound video clock.
            // - `ClockedToOutboundMedia` with `clocked_media_addr =
            //   None` → fallback `WallTickSource(fallback_rate_hz)`
            //   so the node still ticks during headless tests / before
            //   a peer connects (Phase 5.9 fallback).
            //
            // Outputs flow into the same `fan_tx` reactive emits use,
            // so downstream wiring is identical regardless of pacing.
            let pacer_handle = {
                use crate::nodes::PacingNature;
                use crate::transport::pacer::{
                    OnMiss, Pacer, TickSource, WallTickSource, WireTickSource,
                };
                let source: Option<Box<dyn TickSource>> = match node_ref.pacing_nature() {
                    PacingNature::SourceWall(hz) if hz > 0 => {
                        Some(Box::new(WallTickSource::new(hz)))
                    }
                    PacingNature::ClockedToOutboundMedia => match node_ref.clocked_media_addr() {
                        Some((medium, stream_id)) => {
                            tracing::debug!(
                                pacer_node = %main_node_id,
                                medium = %medium,
                                stream_id = %stream_id,
                                "Subscribing ClockedToOutboundMedia node to wire clock"
                            );
                            Some(Box::new(WireTickSource::subscribe(
                                &ctx_control,
                                &medium,
                                &stream_id,
                            )))
                        }
                        None => {
                            let hz = node_ref.fallback_rate_hz().max(1);
                            tracing::warn!(
                                pacer_node = %main_node_id,
                                fallback_hz = hz,
                                "ClockedToOutboundMedia node has no wire clock binding; falling back to wall pacer"
                            );
                            Some(Box::new(WallTickSource::new(hz)))
                        }
                    },
                    PacingNature::SourceWall(_) | PacingNature::Reactive => None,
                };
                source.map(|src| {
                    let pacer = Pacer::new(
                        main_node_id.clone(),
                        Arc::clone(&node),
                        bound_ctx.clone(),
                        fan_tx.clone(),
                        src,
                        OnMiss::default(),
                    )
                    .with_perf(perf.clone());
                    pacer.spawn_draining(shutdown.clone())
                })
            };

            if let Some((handle, stop)) = pacer_handle {
                children.add_draining("pacer", stop, handle);
            }
            let drain = loop {
                let (generation, input) = tokio::select! {
                    biased;
                    _ = shutdown.changed() => break false,
                    Some(control) = control_rx.recv() => (None, control),
                    input = filt_rx.recv() => match input {
                        Some((generation, input)) => (Some(generation), input),
                        None => break true,
                    },
                };
                // From here on a cancel is for this input, although its call
                // does not run yet. Taken before the generation check: a
                // barge that drops queued inputs bumps the generation first,
                // so it is seen by the check or by the call.
                let taken_up = main_call_slot.take_up(&main_cancel);
                if generation.is_some_and(|generation| {
                    generation != input_generation.load(std::sync::atomic::Ordering::Acquire)
                }) {
                    // Superseded by a barge-in.
                    cell.discarded.fetch_add(1, RELAXED);
                    continue;
                }
                // The participant whose input this is; outputs of this call inherit it.
                let Routed {
                    data: input,
                    origin,
                    trip,
                } = input;
                if node_trace_enabled() {
                    tracing::info!(
                        session_id = %main_session_id,
                        node_id = %main_node_id,
                        input = %describe_runtime_data(&input),
                        "node input received"
                    );
                    log::info!(
                        "Session {}: node '{}' input received: {}",
                        main_session_id,
                        main_node_id,
                        describe_runtime_data(&input)
                    );
                }
                // Device tensors reach only nodes that accept their device;
                // others receive a counted host transfer (strict: rejected).
                let input = match super::device_delivery::host_unless_accepted(
                    input,
                    |device| node_ref.accepts_device(device),
                    &device_copies,
                )
                .await
                {
                    Ok(input) => input,
                    Err(error) => {
                        let message = format!("input needs a device transfer: {error}");
                        crate::telemetry::publisher::record_node_error(
                            &tel,
                            Some(node_idx),
                            control.as_deref(),
                            &main_node_id,
                            &message,
                        );
                        tracing::error!(
                            "Session {}: node '{}' {}",
                            main_session_id,
                            main_node_id,
                            message
                        );
                        continue;
                    }
                };
                // Barge-in dispatch. The filter task forwards barge
                // envelopes here in addition to firing
                // `cancel.notify_waiters()`. We route the envelope to
                // `process_control_message` so nodes can clear
                // `&self`-held state (e.g. audio buffers, GRU). This
                // does NOT flow through `process_streaming_async` —
                // barge envelopes never appear in the data path. The
                // result is dropped: barge handling is fire-and-forget
                // and a node returning `Ok(false)` (or an error) just
                // means it had no state to clear.
                if let Some(port) = aux_port_of(&input) {
                    if port == BARGE_IN_PORT {
                        // The barge is attributed like any input: the node
                        // can tell whose start it stands for.
                        let mut control_ctx = bound_ctx.clone();
                        control_ctx.origin = origin.clone();
                        if let Err(e) = node_ref.process_control_message(input, &control_ctx).await
                        {
                            tracing::debug!(
                                node_id = %main_node_id,
                                "process_control_message(barge_in) error (ignored): {}",
                                e
                            );
                        }
                        continue;
                    }
                }

                // Node-state gate (Bypass / Disabled). Per-input, so a
                // runtime control-bus toggle takes effect on the next
                // packet.
                {
                    use crate::transport::session_control::NodeState;
                    let state = if use_state_cache {
                        cell.node_state()
                    } else if let Some(ctrl) = &control {
                        ctrl.node_state(&main_node_id)
                    } else {
                        NodeState::Enabled
                    };
                    match state {
                        NodeState::Enabled => {}
                        NodeState::Bypass => {
                            cell.bypassed.fetch_add(1, RELAXED);
                            if fan_tx
                                .send(Routed::new(input, origin).on(trip))
                                .await
                                .is_err()
                            {
                                break false;
                            }
                            continue;
                        }
                        NodeState::Disabled => {
                            cell.discarded.fetch_add(1, RELAXED);
                            continue;
                        }
                    }
                }
                cell.inputs.fetch_add(1, RELAXED);

                // Perf instrumentation: record one input event,
                // and per-output latency via the wrapped callback.
                // When the perf aggregator is disabled, every
                // `record_*` call is an inline atomic-load + early
                // return.
                perf.record_input(&main_node_id);
                let perf_node_id = main_node_id.clone();
                let perf_clone = perf.clone();
                let dispatch_start_for_perf = std::time::Instant::now();
                let first_emit_seen =
                    std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
                let output_count = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));

                // Per-input sync callback: try_send first; if the
                // fan-out channel is full, fall back to a blocking
                // send so backpressure propagates to the producer
                // instead of silently dropping the frame. This was
                // load-bearing for the avatar pipeline where
                // audio2face emits 30 blendshapes/sec and the
                // renderer consumes ~16/sec — without this fallback,
                // ~25% of blendshapes were dropped, breaking
                // lip-sync. The blocking_send runs in the calling
                // task's tokio worker; on the multi-thread runtime
                // other tasks keep running on other workers, and
                // the producer task simply stalls until the consumer
                // catches up.
                let cb_fan_tx = fan_tx.clone();
                let cb_node_id = main_node_id.clone();
                let cb_session_id = main_session_id.clone();
                let cb_first_emit = first_emit_seen.clone();
                let cb_output_count = output_count.clone();
                let cb_origin = origin.clone();
                let cb_trip = trip.clone();
                let cb = Box::new(move |out: RuntimeData| {
                    // Latency from input arrival to this output.
                    let lat_us = dispatch_start_for_perf.elapsed().as_micros() as u64;
                    let is_first = !cb_first_emit.swap(true, std::sync::atomic::Ordering::Relaxed);
                    perf_clone.record_output(&perf_node_id, lat_us, is_first);
                    let emit_index =
                        cb_output_count.fetch_add(1, std::sync::atomic::Ordering::Relaxed) + 1;

                    if node_trace_enabled() {
                        tracing::info!(
                            session_id = %cb_session_id,
                            node_id = %cb_node_id,
                            output_index = emit_index,
                            latency_us = lat_us,
                            output = %describe_runtime_data(&out),
                            "node output emitted"
                        );
                        log::info!(
                            "Session {}: node '{}' output #{} emitted after {}us: {}",
                            cb_session_id,
                            cb_node_id,
                            emit_index,
                            lat_us,
                            describe_runtime_data(&out)
                        );
                    }

                    crate::transport::output_delivery::send_output(
                        &cb_fan_tx,
                        &cb_node_id,
                        Routed::new(out, cb_origin.clone()).on(cb_trip.clone()),
                    )
                });

                let use_fast = scheduler.config.is_fast_path(&main_node_id);
                let node_dispatch_start = std::time::Instant::now();
                // +1 so that 0 keeps meaning "idle".
                cell.in_flight_since_us.store(tel.now_us() + 1, RELAXED);

                // Cheap clone of the per-(node, session) ctx built above.
                // Every field is `Arc`-backed; this keeps the per-dispatch
                // session state stable while still letting closures own
                // their own clone for spawning.
                let mut ctx = bound_ctx.clone();
                // The node can keep this to attribute a later emit.
                ctx.origin = origin.clone();
                // This call's cancellation token (openspec:
                // add-generator-cancellation).
                let ctx = ctx.with_call_cancel(main_call_slot.begin());

                // Build the dispatch future (not yet awaited). Once
                // we await it inside the select!, dropping it on
                // cancel will run all destructors — including HTTP
                // streams, multiprocess IPC sends in flight, etc. —
                // so cancellation is genuine, not just gated output.
                let dispatch_fut = async {
                    if use_fast {
                        let input_clone = input.clone();
                        let ctx_clone = ctx.clone();
                        scheduler
                            .execute_streaming_node_fast(&main_node_id, || async move {
                                node_ref
                                    .process_streaming_async(input_clone, &ctx_clone, cb)
                                    .await
                                    .map(|_| ())
                            })
                            .await
                    } else {
                        // Full path retries the closure on transient failures,
                        // so each retry rebuilds the callback + input clone.
                        let input_outer = input.clone();
                        let ctx_outer = ctx.clone();
                        let cb_outer = std::sync::Mutex::new(Some(cb));
                        scheduler
                            .execute_streaming_node(&main_node_id, || {
                                let input_clone = input_outer.clone();
                                let ctx_clone = ctx_outer.clone();
                                // Take the callback for the first attempt;
                                // subsequent retries rebuild a fresh one
                                // against the same fan_tx so yields from a
                                // retry still reach the drain task.
                                let cb_taken = cb_outer.lock().unwrap().take();
                                let cb_for_attempt: Box<
                                    dyn FnMut(RuntimeData) -> Result<()> + Send,
                                > = match cb_taken {
                                    Some(c) => c,
                                    None => {
                                        let fan_tx = fan_tx.clone();
                                        let id = main_node_id.clone();
                                        let origin = origin.clone();
                                        let trip = trip.clone();
                                        Box::new(move |out| {
                                            // try_send with blocking_send
                                            // fallback — see the primary
                                            // cb above for rationale.
                                            match fan_tx.try_send(Routed::new(out, origin.clone()).on(trip.clone())) {
                                                Ok(()) => Ok(()),
                                                Err(tokio::sync::mpsc::error::TrySendError::Full(out)) => {
                                                    tokio::task::block_in_place(|| {
                                                        fan_tx.blocking_send(out)
                                                    })
                                                    .map_err(|_| {
                                                        tracing::warn!(
                                                            "node '{}' fan_tx receiver dropped during retry blocking send",
                                                            id
                                                        );
                                                        crate::error::Error::Execution(
                                                            "fan_tx receiver dropped".into(),
                                                        )
                                                    })?;
                                                    Ok(())
                                                }
                                                Err(tokio::sync::mpsc::error::TrySendError::Closed(_)) => {
                                                    tracing::warn!(
                                                        "node '{}' fan_tx closed; dropping output",
                                                        id
                                                    );
                                                    Ok(())
                                                }
                                            }
                                        })
                                    }
                                };
                                async move {
                                    node_ref
                                        .process_streaming_async(
                                            input_clone,
                                            &ctx_clone,
                                            cb_for_attempt,
                                        )
                                        .await
                                        .map(|_| ())
                                }
                            })
                            .await
                    }
                };

                // `select!` drops the losing branches before it runs the
                // winner's handler, so the call's token fires inside these
                // branch futures: its callbacks (a plugin's `cancel_call`, a
                // worker's cancel frame) run before the call's future is
                // dropped.
                let cancelled_by = async {
                    main_cancel.cancelled_since(taken_up).await;
                    main_call_slot.fire(
                        node_ref,
                        remotemedia_traits::CancelReason::CallerCancelled,
                        &main_profile,
                    )
                };
                let closing = async {
                    let _ = shutdown.changed().await;
                    main_call_slot.fire(
                        node_ref,
                        remotemedia_traits::CancelReason::SessionClosed,
                        &main_profile,
                    )
                };
                let cancelled = tokio::select! {
                    biased;
                    fired = closing => {
                        main_call_slot.end();
                        if let Some(cancellation) = fired {
                            call_cancel::spawn_on_cancel(
                                &node, &main_session_id, &main_node_id, cancellation,
                            );
                        }
                        break false;
                    }
                    fired = cancelled_by => {
                        tracing::info!(
                            session_id = %main_session_id,
                            node_id = %main_node_id,
                            reason = ?fired.map(|c| c.reason),
                            "Runtime: in-flight call cancelled"
                        );
                        if let Some(cancellation) = fired {
                            call_cancel::spawn_on_cancel(
                                &node, &main_session_id, &main_node_id, cancellation,
                            );
                        }
                        // Envelope-originated endpoint calls belong to the
                        // cancelled processing call: cancel them at the host.
                        if let Some(ctrl) = &control {
                            super::call_routing::cancel_envelope_calls(
                                ctrl,
                                &main_node_id,
                                &envelope_calls,
                            );
                        }
                        // Dropping the dispatch_fut here cascades drop
                        // through every awaited future inside the
                        // node call (HTTP streams, IPC sends, etc.),
                        // which is the cancellation mechanism.
                        true
                    }
                    r = dispatch_fut => {
                        if let Err(e) = r {
                            crate::telemetry::publisher::record_node_error(
                                &tel, Some(node_idx), control.as_deref(), &main_node_id, &e.to_string(),
                            );
                            tracing::error!(
                                "Session {}: node '{}' execution error: {}",
                                main_session_id,
                                main_node_id,
                                e
                            );
                            if node_trace_enabled() {
                                log::error!(
                                    "Session {}: node '{}' execution error: {}",
                                    main_session_id,
                                    main_node_id,
                                    e
                                );
                            }
                        }
                        false
                    }
                };
                main_call_slot.end();
                if node_trace_enabled() {
                    tracing::info!(
                        session_id = %main_session_id,
                        node_id = %main_node_id,
                        cancelled = cancelled,
                        outputs = output_count.load(std::sync::atomic::Ordering::Relaxed),
                        elapsed_ms = node_dispatch_start.elapsed().as_millis(),
                        "node execution finished"
                    );
                    log::info!(
                        "Session {}: node '{}' execution finished: cancelled={}, outputs={}, elapsed_ms={}",
                        main_session_id,
                        main_node_id,
                        cancelled,
                        output_count.load(std::sync::atomic::Ordering::Relaxed),
                        node_dispatch_start.elapsed().as_millis()
                    );
                }
                let _ = cancelled;

                cell.busy_us
                    .fetch_add(node_dispatch_start.elapsed().as_micros() as u64, RELAXED);
                cell.in_flight_since_us.store(0, RELAXED);
                probes.node_out.record_since(node_dispatch_start);
            };
            // Capability forwarders block on a broadcast::Receiver, so
            // they need an explicit abort when the node task exits —
            // dropping the Arc<SessionControl> doesn't close the
            // broadcast (other subscribers may still hold it).
            // The node's body is one of these children: it is cancelled
            // while the emitter is still open, so a body never sees an emit
            // fail because its instance is stopping.
            let mut failures = if drain {
                children.drain().await
            } else {
                children.stop().await
            };
            // The instance is stopping: emitting ends here, before the
            // node's shutdown runs.
            drop(emitter_closer);
            // input_rx closed: drop fan_tx so the drain task exits once
            // it finishes forwarding any already-queued outputs.
            drop(fan_tx);
            if let Err(error) = node_ref
                .process_control_message(
                    crate::transport::session_control::wrap_aux_port(
                        "shutdown",
                        RuntimeData::Json(serde_json::json!({})),
                    ),
                    &bound_ctx,
                )
                .await
            {
                tracing::error!(node = %main_node_id, %error, "node shutdown failed");
                failures.push(format!("shutdown: {error}"));
            }
            if failures.is_empty() {
                Ok(())
            } else {
                Err(Error::Execution(format!(
                    "node {main_node_id}: {}",
                    failures.join("; ")
                )))
            }
        };
        let main_handle = tokio::spawn(
            async move {
                let result = children::supervise(supervised_children, main_body).await;
                if primary {
                    tel.set_alive(node_idx, false);
                }
                result
            }
            .instrument(span),
        );

        (main_handle, fan_handle)
    }

    /// Dispatch an incoming [`DataPacket`] to the right source/target
    /// node's input channel. Stamps the arrival timestamp and records a
    /// drift sample if the payload is timed media.
    async fn route_input(
        &self,
        packet: DataPacket,
        input_txs: &HashMap<String, InputQueue>,
        ingress_edges: &HashMap<String, usize>,
        lifecycle: &tokio::sync::broadcast::Sender<ParticipantEvent>,
    ) {
        // A participant leaving is a session event, not data for a node.
        if packet
            .metadata
            .get(crate::transport::origin::LIFECYCLE)
            .map(String::as_str)
            == Some(crate::transport::origin::LEAVE)
        {
            if let Some(id) = packet.metadata.get(crate::transport::data::participant::ID) {
                self.roster.leave(id);
                let _ = lifecycle.send(ParticipantEvent::Left(id.clone()));
                if let Some(control) = &self.control {
                    control.publish_member_left(id);
                }
            }
            return;
        }
        // An explicit join carries no data either.
        if packet
            .metadata
            .get(crate::transport::origin::LIFECYCLE)
            .map(String::as_str)
            == Some(crate::transport::origin::JOIN)
        {
            if let Some(origin) =
                crate::transport::origin::Origin::from_metadata(&packet.metadata).map(Arc::new)
            {
                if self.roster.note(&origin) {
                    if let Some(control) = &self.control {
                        control.publish_member_joined(&origin);
                    }
                    let _ = lifecycle.send(ParticipantEvent::Joined(origin));
                }
            }
            return;
        }
        let arrival_ts_us = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_micros() as u64;

        // Who sent this frame; carried next to the payload through the graph.
        let origin =
            crate::transport::origin::Origin::from_metadata(&packet.metadata).map(Arc::new);
        // Agent speech (a turn-tagged frame, e.g. `SessionControl::speak`) is
        // attributed to the member it is for but is not that member's input:
        // it neither joins the member nor replaces its identity.
        let agent_speech = packet
            .metadata
            .contains_key(crate::transport::turn_audio::keys::TURN_ID);
        if let Some(origin) = origin.as_ref().filter(|_| !agent_speech) {
            // A participant's first input is also how it joins.
            if self.roster.note(origin) {
                if let Some(control) = &self.control {
                    control.publish_member_joined(origin);
                }
                let _ = lifecycle.send(ParticipantEvent::Joined(origin.clone()));
            }
        }
        let mut input_data = crate::transport::data::apply_transport_metadata_to_runtime(
            packet.data.into_shared(),
            &packet.metadata,
        );
        input_data.set_arrival_timestamp(arrival_ts_us);

        if input_data.is_timed_media() {
            self.record_drift_sample(&input_data).await;
        }

        let targets: Vec<&str> = if let Some(ref target) = packet.to_node {
            vec![target.as_str()]
        } else {
            // Client input goes to the sources that take it.
            self.entry_points.iter().map(|s| s.as_str()).collect()
        };

        for target in targets {
            let Some(tx) = input_txs.get(target) else {
                tracing::warn!(
                    "Session {}: input routed to unknown node '{}'",
                    self.session_id,
                    target
                );
                continue;
            };
            if node_trace_enabled() {
                tracing::info!(
                    session_id = %self.session_id,
                    target_node = %target,
                    input = %describe_runtime_data(&input_data),
                    "router input routed to source"
                );
                log::info!(
                    "Session {}: router routed input to '{}': {}",
                    self.session_id,
                    target,
                    describe_runtime_data(&input_data)
                );
            }
            let delivered = tx
                .deliver(
                    Routed::new(input_data.clone(), origin.clone()),
                    &self.telemetry,
                    ingress_edges.get(target).copied(),
                    self.control.as_deref(),
                )
                .await;
            if !delivered {
                tracing::warn!(
                    "Session {}: node '{}' input queue did not accept packet",
                    self.session_id,
                    target
                );
            }
        }
    }

    /// Await every spawned task after dropping the router's own input_txs.
    async fn teardown_pipeline_tasks(pipeline: PipelineTasks, explicit_close: bool) -> Result<()> {
        let PipelineTasks {
            input_txs,
            ingress_edges: _,
            lifecycle: _,
            mut tasks,
            back_links,
        } = pipeline;
        // Drop the router's copies of every node's input sender; each source
        // node sees `input_rx.recv()` return `None` and exits, cascading
        // through the graph.
        drop(input_txs);
        // In a circle the queues would keep each other open.
        if let Some(links) = back_links.filter(|_| !explicit_close) {
            links.finish(&mut tasks).await;
        }
        tasks.join(explicit_close).await
    }

    /// Snapshot all RT latency probes in declaration order:
    /// `ingress, route_in, node_in, node_out, egress`.
    ///
    /// `ingress`, `egress`, and `node_out` are actively recorded;
    /// `route_in` and `node_in` will be wired as A-wave migrations
    /// land and the dispatch path gets more inspectable.
    pub fn probe_snapshots(&self) -> [(&'static str, crate::metrics::ProbeSnapshot); 5] {
        self.probes.snapshot_all()
    }

    /// Snapshot the router's operational counters (`spawn_count`,
    /// `loopback_depth`). Core router doesn't currently spawn per
    /// packet, so `spawn_count` stays at 0 — useful as a baseline and
    /// to flag regressions if any future code adds a per-packet spawn.
    pub fn operational_snapshot(&self) -> crate::metrics::OperationalSnapshot {
        self.probes.operational_snapshot()
    }

    /// Clone the router's probe handle.
    ///
    /// [`Self::start`] consumes the router, so anything that wants to
    /// read probe state *after* the router is running (admin
    /// endpoints, test harnesses) needs the `Arc` before the `start`
    /// call. `probes().snapshot_all()` / `probes().operational_snapshot()`
    /// is the out-of-band equivalent of the `&self` accessors above.
    pub fn probes(&self) -> Arc<crate::metrics::RtProbeSet> {
        Arc::clone(&self.probes)
    }

    // The old `process_input` (topological per-packet loop with per-node
    // Vec batching) has been deleted. Per-node concurrent execution now
    // lives in `spawn_pipeline_tasks` + `spawn_node_pipeline`; ingress
    // routing is `route_input`.

    /// Record drift sample for timed media (spec 026).
    ///
    /// Phase B1: inner lock is `parking_lot::RwLock`; no `.await` is
    /// held across it. `async` kept on the method only so callers
    /// that already use `.await` here don't need to change.
    async fn record_drift_sample(&self, data: &RuntimeData) {
        let (media_ts_us, arrival_ts_us) = data.timing();

        // Need both timestamps to record drift
        let (media_ts, arrival_ts) = match (media_ts_us, arrival_ts_us) {
            (Some(m), Some(a)) => (m, a),
            _ => return,
        };

        // Get or create drift metrics for this stream
        let stream_id = data.stream_id().unwrap_or("default").to_string();

        // Lock-free per-packet lookup via DashMap. `entry().or_insert_with`
        // atomically gets-or-creates the per-stream metrics without the
        // read-upgrade-write double-check pattern the old RwLock needed.
        let metrics = self
            .drift_metrics
            .entry(stream_id.clone())
            .or_insert_with(|| {
                Arc::new(DriftRwLock::new(DriftMetrics::new(
                    stream_id.clone(),
                    self.drift_thresholds.clone(),
                )))
            })
            .clone();

        // Sync write lock — parking_lot, uncontended CAS fast path.
        let mut metrics_guard = metrics.write();

        // Use appropriate method based on media type
        let alert_changed = if data.is_audio() {
            metrics_guard.record_audio_sample(media_ts, arrival_ts)
        } else if data.is_video() {
            // For video, we'd ideally compute a content hash, but for now use None
            metrics_guard.record_video_sample(media_ts, arrival_ts, None)
        } else {
            metrics_guard.record_sample(media_ts, arrival_ts, None)
        };

        if alert_changed {
            let alerts = metrics_guard.alerts();
            tracing::warn!(
                "Session {}: Stream '{}' alert state changed: {:?}, health_score: {:.2}",
                self.session_id,
                stream_id,
                alerts,
                metrics_guard.health_score()
            );
        }
    }

    // ==================== Metrics API (spec 026) ====================

    /// Get scheduler metrics (node execution stats)
    pub async fn get_scheduler_metrics(&self) -> crate::executor::metrics::PipelineMetrics {
        self.scheduler.get_metrics().await
    }

    /// Get node-level execution statistics
    pub async fn get_node_stats(&self, node_id: &str) -> Option<NodeStats> {
        self.scheduler.get_node_stats(node_id).await
    }

    /// Get all node statistics
    pub async fn get_all_node_stats(&self) -> HashMap<String, NodeStats> {
        self.scheduler.get_all_node_stats().await
    }

    /// Get drift metrics for a specific stream.
    ///
    /// `async` is preserved for API stability; inner `read()` is sync
    /// parking_lot (B1).
    pub async fn get_drift_metrics(&self, stream_id: &str) -> Option<serde_json::Value> {
        let metrics = self.drift_metrics.get(stream_id)?.clone();
        let m = metrics.read();
        Some(m.to_debug_json())
    }

    /// Get all stream IDs with drift metrics
    pub async fn get_stream_ids(&self) -> Vec<String> {
        self.drift_metrics.iter().map(|e| e.key().clone()).collect()
    }

    /// Export all metrics in Prometheus format
    pub async fn prometheus_metrics(&self) -> String {
        let mut output = String::new();

        // Scheduler metrics
        output.push_str(&self.scheduler.to_prometheus().await);

        // Drift metrics (aggregated — per-stream detail available via debug endpoint).
        // Snapshot via DashMap::iter (no global lock) so we don't hold
        // the shard guard across the per-stream reads.
        let stream_metrics: Vec<Arc<DriftRwLock<DriftMetrics>>> = self
            .drift_metrics
            .iter()
            .map(|e| e.value().clone())
            .collect();
        if !stream_metrics.is_empty() {
            output.push_str(&format!(
                "session_router_active_streams{{session_id=\"{}\"}} {}\n",
                self.session_id,
                stream_metrics.len()
            ));

            // Aggregate health score (minimum across streams). Sync
            // reads via parking_lot.
            let mut min_health = 1.0f64;
            for metrics in &stream_metrics {
                let m = metrics.read();
                min_health = min_health.min(m.health_score());
            }
            output.push_str(&format!(
                "session_router_min_health_score{{session_id=\"{}\"}} {:.6}\n",
                self.session_id, min_health
            ));
        }

        output
    }

    /// Export per-stream debug metrics as JSON
    pub async fn debug_stream_metrics(&self) -> serde_json::Value {
        // Snapshot pairs first so the per-stream reads happen off the
        // DashMap shard guard (even with sync reads now, we keep the
        // clone-and-iterate pattern).
        let pairs: Vec<(String, Arc<DriftRwLock<DriftMetrics>>)> = self
            .drift_metrics
            .iter()
            .map(|e| (e.key().clone(), e.value().clone()))
            .collect();
        let stream_count = pairs.len();
        let mut streams = serde_json::Map::new();
        for (stream_id, metrics) in pairs {
            let m = metrics.read();
            streams.insert(stream_id, m.to_debug_json());
        }

        serde_json::json!({
            "session_id": self.session_id,
            "stream_count": stream_count,
            "streams": streams,
            "scheduler": {
                "max_concurrency": self.scheduler.config.max_concurrency,
                "available_permits": "N/A", // Can't get this synchronously
            }
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    pub(super) struct BlockingCloseNode {
        pub(super) started: Arc<tokio::sync::Notify>,
        pub(super) stopped: Arc<std::sync::atomic::AtomicBool>,
    }

    struct ShutdownResultNode {
        cleaned: Arc<std::sync::atomic::AtomicUsize>,
        fail: bool,
    }
    #[async_trait::async_trait]
    impl crate::nodes::AsyncStreamingNode for ShutdownResultNode {
        fn node_type(&self) -> &str {
            "ShutdownResultNode"
        }
        async fn process(&self, data: RuntimeData) -> Result<RuntimeData> {
            Ok(data)
        }
        async fn process_control_message(
            &self,
            data: RuntimeData,
            _: Option<String>,
        ) -> Result<bool> {
            if aux_port_of(&data).as_deref() != Some("shutdown") {
                return Ok(false);
            }
            // Another node's failure must not short-circuit this cleanup.
            tokio::task::yield_now().await;
            self.cleaned
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            if self.fail {
                Err(Error::Execution("cleanup sentinel".into()))
            } else {
                Ok(true)
            }
        }
    }

    #[tokio::test]
    async fn shutdown_failure_reaches_router_result_and_control_after_all_nodes_join() {
        let manifest = create_test_manifest(
            vec![
                ("bad", "ShutdownResultNode"),
                ("good", "ShutdownResultNode"),
            ],
            vec![],
        );
        let (output, _received) = ClientOutputRouter::new(1);
        let (mut router, shutdown) = SessionRouter::new(
            "shutdown-failure".into(),
            Arc::new(manifest),
            Arc::new(StreamingNodeRegistry::new()),
            output,
        )
        .unwrap();
        let cleaned = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        for (id, fail) in [("bad", true), ("good", false)] {
            router.cached_nodes.insert(
                id.into(),
                Box::new(crate::nodes::AsyncNodeWrapper(Arc::new(
                    ShutdownResultNode {
                        cleaned: cleaned.clone(),
                        fail,
                    },
                ))),
            );
        }
        let control = SessionControl::new("shutdown-failure");
        let mut close = control.close_subscriber();
        router.attach_control(control).await;
        shutdown.send(()).await.unwrap();
        let error =
            tokio::time::timeout(std::time::Duration::from_secs(2), router.run_after_init())
                .await
                .unwrap()
                .unwrap_err()
                .to_string();
        assert!(
            error.contains("bad main") && error.contains("cleanup sentinel"),
            "{error}"
        );
        assert_eq!(cleaned.load(std::sync::atomic::Ordering::SeqCst), 2);
        let CloseReason::Error(reason) = close.recv().await.unwrap() else {
            panic!("normal close hid failure")
        };
        assert_eq!(reason, error);
    }

    #[tokio::test]
    async fn teardown_observes_panics_and_cancellation_without_abandoning_other_tasks() {
        let (shutdown, mut waiting) = tokio::sync::watch::channel(false);
        let joined = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let finished = joined.clone();
        let blocked = tokio::spawn(async move {
            waiting.changed().await.unwrap();
            tokio::task::yield_now().await;
            finished.store(true, std::sync::atomic::Ordering::SeqCst);
            Ok(())
        });
        let panicked = tokio::spawn(async { panic!("teardown panic sentinel") });
        let cancelled = tokio::spawn(std::future::pending::<Result<()>>());
        cancelled.abort();
        let pipeline = PipelineTasks {
            input_txs: HashMap::new(),
            ingress_edges: HashMap::new(),
            lifecycle: tokio::sync::broadcast::channel(1).0,
            tasks: TaskGroup::new(
                shutdown,
                vec![
                    ("blocked".into(), blocked),
                    ("panicked".into(), panicked),
                    ("cancelled".into(), cancelled),
                ],
            ),
            back_links: None,
        };
        let error = tokio::time::timeout(
            std::time::Duration::from_secs(2),
            SessionRouter::teardown_pipeline_tasks(pipeline, false),
        )
        .await
        .unwrap()
        .unwrap_err()
        .to_string();
        assert!(
            error.contains("panicked") && error.contains("teardown panic sentinel"),
            "{error}"
        );
        assert!(error.contains("cancelled"), "{error}");
        assert!(joined.load(std::sync::atomic::Ordering::SeqCst));
    }
    #[async_trait::async_trait]
    impl crate::nodes::AsyncStreamingNode for BlockingCloseNode {
        fn node_type(&self) -> &str {
            "BlockingCloseNode"
        }
        async fn process(&self, data: RuntimeData) -> crate::Result<RuntimeData> {
            Ok(data)
        }
        async fn process_streaming<F>(
            &self,
            data: RuntimeData,
            _session: Option<String>,
            mut callback: F,
        ) -> crate::Result<usize>
        where
            F: FnMut(RuntimeData) -> crate::Result<()> + Send,
        {
            if matches!(&data, RuntimeData::Text(text) if text != "start") {
                callback(data)?;
                return Ok(1);
            }
            for _ in 0..8 {
                callback(RuntimeData::Json(serde_json::json!({"pending":true})))?;
            }
            self.started.notify_one();
            std::future::pending().await
        }
        async fn process_control_message(
            &self,
            data: RuntimeData,
            _session: Option<String>,
        ) -> crate::Result<bool> {
            if matches!(
                aux_port_of(&data).as_deref(),
                Some("shutdown" | BARGE_IN_PORT)
            ) {
                self.stopped
                    .store(true, std::sync::atomic::Ordering::Release);
                return Ok(true);
            }
            Ok(false)
        }
    }

    #[tokio::test]
    async fn barge_preempts_queued_inputs_and_preserves_fresh_input() {
        let manifest = create_test_manifest(vec![("A", "BlockingCloseNode")], vec![]);
        let (output, mut received) = ClientOutputRouter::new(32);
        let (mut router, _) = SessionRouter::new(
            "barge-queue".into(),
            Arc::new(manifest),
            Arc::new(StreamingNodeRegistry::new()),
            output,
        )
        .unwrap();
        let started = Arc::new(tokio::sync::Notify::new());
        let stopped = Arc::new(std::sync::atomic::AtomicBool::new(false));
        router.cached_nodes.insert(
            "A".into(),
            Box::new(crate::nodes::AsyncNodeWrapper(Arc::new(
                BlockingCloseNode {
                    started: started.clone(),
                    stopped: stopped.clone(),
                },
            ))),
        );
        let pipeline = router.spawn_pipeline_tasks().unwrap();
        let input = &pipeline.input_txs["A"];
        input.send(RuntimeData::Text("start".into())).await.unwrap();
        started.notified().await;
        for _ in 0..8 {
            input
                .send(RuntimeData::Text("obsolete speech".into()))
                .await
                .unwrap();
        }
        input
            .send(crate::transport::session_control::wrap_aux_port(
                BARGE_IN_PORT,
                RuntimeData::Json(serde_json::json!({})),
            ))
            .await
            .unwrap();
        input
            .send(RuntimeData::Text("fresh speech".into()))
            .await
            .unwrap();
        tokio::time::timeout(std::time::Duration::from_secs(1), async {
            loop {
                let packet = received.data_rx.recv().await.unwrap().data;
                if let RuntimeData::Text(text) = packet {
                    assert_eq!(text, "fresh speech", "cancelled queue must not replay");
                    assert!(
                        stopped.load(std::sync::atomic::Ordering::Acquire),
                        "control precedes fresh work"
                    );
                    break;
                }
            }
        })
        .await
        .unwrap();
        SessionRouter::teardown_pipeline_tasks(pipeline, true)
            .await
            .unwrap();
    }

    /// Passes its input on; with `emit`, turns the text "barge" into a
    /// `barge_in` envelope on its ordinary output.
    struct BargeRelayNode {
        emit: bool,
        stopped: Arc<std::sync::atomic::AtomicBool>,
    }
    #[async_trait::async_trait]
    impl crate::nodes::AsyncStreamingNode for BargeRelayNode {
        fn node_type(&self) -> &str {
            "BargeRelayNode"
        }
        async fn process(&self, data: RuntimeData) -> crate::Result<RuntimeData> {
            if self.emit && matches!(&data, RuntimeData::Text(text) if text == "barge") {
                return Ok(crate::transport::session_control::wrap_aux_port(
                    BARGE_IN_PORT,
                    RuntimeData::Json(serde_json::json!({})),
                ));
            }
            Ok(data)
        }
        async fn process_control_message(
            &self,
            data: RuntimeData,
            _session: Option<String>,
        ) -> crate::Result<bool> {
            if aux_port_of(&data).as_deref() == Some(BARGE_IN_PORT) {
                self.stopped
                    .store(true, std::sync::atomic::Ordering::Release);
                return Ok(true);
            }
            Ok(false)
        }
    }

    /// A barge is an ordinary frame: a node can emit it on a connection.
    /// It stops the node it is wired to and goes no further.
    #[tokio::test]
    async fn a_barge_emitted_by_a_node_stops_the_next_node_only() {
        let manifest = create_test_manifest(
            vec![
                ("S", "BargeRelayNode"),
                ("A", "BlockingCloseNode"),
                ("B", "BargeRelayNode"),
            ],
            vec![("S", "A"), ("A", "B")],
        );
        let (output, mut received) = ClientOutputRouter::new(64);
        let (mut router, _) = SessionRouter::new(
            "barge-graph".into(),
            Arc::new(manifest),
            Arc::new(StreamingNodeRegistry::new()),
            output,
        )
        .unwrap();
        let started = Arc::new(tokio::sync::Notify::new());
        let flag = || Arc::new(std::sync::atomic::AtomicBool::new(false));
        let (s_stopped, a_stopped, b_stopped) = (flag(), flag(), flag());
        router.cached_nodes.insert(
            "S".into(),
            Box::new(crate::nodes::AsyncNodeWrapper(Arc::new(BargeRelayNode {
                emit: true,
                stopped: s_stopped.clone(),
            }))),
        );
        router.cached_nodes.insert(
            "A".into(),
            Box::new(crate::nodes::AsyncNodeWrapper(Arc::new(
                BlockingCloseNode {
                    started: started.clone(),
                    stopped: a_stopped.clone(),
                },
            ))),
        );
        router.cached_nodes.insert(
            "B".into(),
            Box::new(crate::nodes::AsyncNodeWrapper(Arc::new(BargeRelayNode {
                emit: false,
                stopped: b_stopped.clone(),
            }))),
        );
        let pipeline = router.spawn_pipeline_tasks().unwrap();
        let input = &pipeline.input_txs["S"];
        input.send(RuntimeData::Text("start".into())).await.unwrap();
        started.notified().await;
        for _ in 0..8 {
            input
                .send(RuntimeData::Text("obsolete speech".into()))
                .await
                .unwrap();
        }
        input.send(RuntimeData::Text("barge".into())).await.unwrap();
        input
            .send(RuntimeData::Text("fresh speech".into()))
            .await
            .unwrap();
        tokio::time::timeout(std::time::Duration::from_secs(2), async {
            loop {
                let packet = received.data_rx.recv().await.unwrap().data;
                assert!(
                    aux_port_of(&packet).is_none(),
                    "the barge must not leave the node it stopped"
                );
                if let RuntimeData::Text(text) = packet {
                    assert_eq!(text, "fresh speech", "cancelled queue must not replay");
                    break;
                }
            }
        })
        .await
        .unwrap();
        let load = |flag: &Arc<std::sync::atomic::AtomicBool>| {
            flag.load(std::sync::atomic::Ordering::Acquire)
        };
        assert!(load(&a_stopped), "the wired node is stopped");
        assert!(!load(&s_stopped), "the emitter is not");
        assert!(!load(&b_stopped), "nor the node after the stopped one");
        SessionRouter::teardown_pipeline_tasks(pipeline, true)
            .await
            .unwrap();
    }

    /// A node whose `initialize` panics (cpal asserting on an unsupported
    /// sample rate, say) or never returns.
    struct InitNode {
        panic: bool,
    }
    #[async_trait::async_trait]
    impl crate::nodes::AsyncStreamingNode for InitNode {
        fn node_type(&self) -> &str {
            if self.panic {
                "PanicInitNode"
            } else {
                "OkInitNode"
            }
        }
        async fn initialize(
            &self,
            _ctx: &dyn crate::nodes::InitializeContextRead,
        ) -> crate::Result<()> {
            if self.panic {
                panic!("sample rate out of range");
            }
            Ok(())
        }
        async fn process(&self, data: RuntimeData) -> crate::Result<RuntimeData> {
            Ok(data)
        }
    }
    struct InitNodeFactory(bool);
    impl crate::nodes::StreamingNodeFactory for InitNodeFactory {
        fn node_type(&self) -> &str {
            if self.0 {
                "PanicInitNode"
            } else {
                "OkInitNode"
            }
        }
        fn create(
            &self,
            _node_id: String,
            _params: &serde_json::Value,
            _session_id: Option<String>,
        ) -> crate::Result<Box<dyn StreamingNode>> {
            Ok(Box::new(crate::nodes::AsyncNodeWrapper(Arc::new(
                InitNode { panic: self.0 },
            ))))
        }
    }

    #[tokio::test]
    async fn a_panicking_initialize_fails_session_startup_instead_of_hanging() {
        let mut registry = StreamingNodeRegistry::new();
        registry.register(Arc::new(InitNodeFactory(false)));
        registry.register(Arc::new(InitNodeFactory(true)));
        let manifest = create_test_manifest(
            vec![("ok", "OkInitNode"), ("mic", "PanicInitNode")],
            vec![("ok", "mic")],
        );
        let (output, _rx) = ClientOutputRouter::new(8);
        let (mut router, _) = SessionRouter::new(
            "init-panic".into(),
            Arc::new(manifest),
            Arc::new(registry),
            output,
        )
        .unwrap();
        let err =
            tokio::time::timeout(std::time::Duration::from_secs(5), router.initialize_nodes())
                .await
                .expect("initialize_nodes returned")
                .expect_err("a panicking node fails initialisation");
        let msg = err.to_string();
        assert!(msg.contains("'mic' (PanicInitNode)"), "{msg}");
        assert!(msg.contains("panicked: sample rate out of range"), "{msg}");
    }

    /// A node whose creation or initialization behaves as its type says.
    #[derive(Clone, Copy)]
    enum Mode {
        Ok,
        FailInit(&'static str),
        SlowInit,
        FailCreate(&'static str),
    }
    struct ModeNode(Mode);
    #[async_trait::async_trait]
    impl crate::nodes::AsyncStreamingNode for ModeNode {
        fn node_type(&self) -> &str {
            "ModeNode"
        }
        async fn initialize(
            &self,
            _ctx: &dyn crate::nodes::InitializeContextRead,
        ) -> crate::Result<()> {
            match self.0 {
                Mode::FailInit(why) => Err(Error::Execution(why.into())),
                Mode::SlowInit => {
                    tokio::time::sleep(std::time::Duration::from_secs(60)).await;
                    Ok(())
                }
                _ => Ok(()),
            }
        }
        async fn process(&self, data: RuntimeData) -> crate::Result<RuntimeData> {
            Ok(data)
        }
    }
    struct ModeFactory(&'static str, Mode);
    impl crate::nodes::StreamingNodeFactory for ModeFactory {
        fn node_type(&self) -> &str {
            self.0
        }
        fn create(
            &self,
            _node_id: String,
            _params: &serde_json::Value,
            _session_id: Option<String>,
        ) -> crate::Result<Box<dyn StreamingNode>> {
            if let Mode::FailCreate(why) = self.1 {
                return Err(Error::Execution(why.into()));
            }
            Ok(Box::new(crate::nodes::AsyncNodeWrapper(Arc::new(
                ModeNode(self.1),
            ))))
        }
    }

    async fn start_err(nodes: Vec<(&str, &str)>, factories: Vec<ModeFactory>) -> String {
        let mut registry = StreamingNodeRegistry::new();
        for f in factories {
            registry.register(Arc::new(f));
        }
        let manifest = create_test_manifest(nodes, vec![]);
        let (output, _rx) = ClientOutputRouter::new(8);
        let (mut router, _) = SessionRouter::new(
            "init-errors".into(),
            Arc::new(manifest),
            Arc::new(registry),
            output,
        )
        .unwrap();
        tokio::time::timeout(
            std::time::Duration::from_secs(10),
            router.initialize_nodes(),
        )
        .await
        .expect("initialize_nodes returned")
        .expect_err("startup fails")
        .to_string()
    }

    #[tokio::test]
    async fn every_failing_node_is_reported_not_just_the_first() {
        let msg = start_err(
            vec![("mic", "FailA"), ("ok", "Fine"), ("speaker", "FailB")],
            vec![
                ModeFactory("FailA", Mode::FailInit("mic: 1 channel unsupported")),
                ModeFactory("Fine", Mode::Ok),
                ModeFactory("FailB", Mode::FailInit("speaker: 16000 Hz unsupported")),
            ],
        )
        .await;
        assert!(
            msg.contains(
                "2 of 3 nodes failed to initialize:
"
            ),
            "{msg}"
        );
        let mic = msg.find("- Node 'mic' (FailA): ").expect("mic listed");
        let spk = msg
            .find("- Node 'speaker' (FailB): ")
            .expect("speaker listed");
        assert!(mic < spk, "manifest order: {msg}");
        assert!(msg.contains("1 channel unsupported") && msg.contains("16000 Hz unsupported"));
        assert!(!msg.contains("Not checked"), "{msg}");
    }

    #[tokio::test]
    async fn a_slow_node_does_not_delay_the_report_and_is_named_unchecked() {
        let t0 = std::time::Instant::now();
        let msg = start_err(
            vec![("mic", "FailA"), ("stt", "Slow")],
            vec![
                ModeFactory("FailA", Mode::FailInit("mic: unsupported")),
                ModeFactory("Slow", Mode::SlowInit),
            ],
        )
        .await;
        assert!(t0.elapsed() < INIT_FAILURE_GRACE + std::time::Duration::from_secs(2));
        // A single failure keeps the original message shape.
        assert!(
            msg.contains("Node 'mic' (FailA) failed to initialize:"),
            "{msg}"
        );
        assert!(
            msg.contains("Not checked (still initializing when startup was aborted): 'stt' (Slow)"),
            "{msg}"
        );
    }

    #[tokio::test]
    async fn every_node_that_cannot_be_created_is_reported() {
        let msg = start_err(
            vec![("a", "BadA"), ("b", "Fine"), ("c", "BadC")],
            vec![
                ModeFactory("BadA", Mode::FailCreate("unknown param 'rate'")),
                ModeFactory("Fine", Mode::Ok),
                ModeFactory("BadC", Mode::FailCreate("unknown param 'chans'")),
            ],
        )
        .await;
        assert!(
            msg.contains(
                "2 of 3 nodes could not be created:
"
            ),
            "{msg}"
        );
        assert!(msg.contains("- Node 'a' (BadA): ") && msg.contains("- Node 'c' (BadC): "));
    }

    #[tokio::test]
    async fn explicit_close_cancels_generation_and_full_sink_then_runs_shutdown() {
        let manifest = create_test_manifest(vec![("A", "BlockingCloseNode")], vec![]);
        let (output, _unread) = ClientOutputRouter::new(1);
        let (mut router, _) = SessionRouter::new(
            "close-test".into(),
            Arc::new(manifest),
            Arc::new(StreamingNodeRegistry::new()),
            output,
        )
        .unwrap();
        let started = Arc::new(tokio::sync::Notify::new());
        let stopped = Arc::new(std::sync::atomic::AtomicBool::new(false));
        router.cached_nodes.insert(
            "A".into(),
            Box::new(crate::nodes::AsyncNodeWrapper(Arc::new(
                BlockingCloseNode {
                    started: started.clone(),
                    stopped: stopped.clone(),
                },
            ))),
        );
        let pipeline = router.spawn_pipeline_tasks().unwrap();
        pipeline.input_txs["A"]
            .send(RuntimeData::Text("start".into()))
            .await
            .unwrap();
        tokio::time::timeout(std::time::Duration::from_secs(1), started.notified())
            .await
            .unwrap();
        tokio::time::timeout(
            std::time::Duration::from_secs(1),
            SessionRouter::teardown_pipeline_tasks(pipeline, true),
        )
        .await
        .unwrap()
        .unwrap();
        assert!(stopped.load(std::sync::atomic::Ordering::Acquire));
    }
    use crate::manifest::{Connection, ManifestMetadata, NodeManifest};

    pub(super) fn create_test_manifest(
        nodes: Vec<(&str, &str)>,
        connections: Vec<(&str, &str)>,
    ) -> Manifest {
        Manifest {
            version: "v1".to_string(),
            metadata: ManifestMetadata {
                name: "test-pipeline".to_string(),
                ..Default::default()
            },
            nodes: nodes
                .into_iter()
                .map(|(id, node_type)| NodeManifest {
                    id: id.to_string(),
                    node_type: node_type.to_string(),
                    params: serde_json::json!({}),
                    ..Default::default()
                })
                .collect(),
            connections: connections
                .into_iter()
                .map(|(from, to)| Connection {
                    from: from.to_string(),
                    to: to.to_string(),
                    ..Default::default()
                })
                .collect(),
            python_env: None,
            plugins: Vec::new(),
        }
    }

    #[test]
    fn test_session_router_graph_validation() {
        // Create a valid linear pipeline
        let manifest = create_test_manifest(
            vec![("A", "TestNode"), ("B", "TestNode"), ("C", "TestNode")],
            vec![("A", "B"), ("B", "C")],
        );

        let registry = Arc::new(StreamingNodeRegistry::new());
        let (output_tx, _output_rxs) = ClientOutputRouter::new(DEFAULT_ROUTER_OUTPUT_CAPACITY);

        let result = SessionRouter::new(
            "test-session".to_string(),
            Arc::new(manifest),
            registry,
            output_tx,
        );

        assert!(result.is_ok());
        let (router, _shutdown_tx) = result.unwrap();

        assert_eq!(router.execution_order(), &["A", "B", "C"]);
        assert_eq!(router.sources(), &["A"]);
        assert_eq!(router.sinks(), &["C"]);
    }

    #[test]
    fn test_session_router_cycle_detection() {
        // Create a cyclic pipeline (should fail)
        let manifest = create_test_manifest(
            vec![("A", "TestNode"), ("B", "TestNode"), ("C", "TestNode")],
            vec![("A", "B"), ("B", "C"), ("C", "A")], // Cycle!
        );

        let registry = Arc::new(StreamingNodeRegistry::new());
        let (output_tx, _output_rxs) = ClientOutputRouter::new(DEFAULT_ROUTER_OUTPUT_CAPACITY);

        let result = SessionRouter::new(
            "test-session".to_string(),
            Arc::new(manifest),
            registry,
            output_tx,
        );

        assert!(result.is_err());
        let error = result.err().unwrap().to_string();
        assert!(
            error.contains("cycle"),
            "Error should mention cycle: {}",
            error
        );
    }

    #[test]
    fn test_session_router_fan_out() {
        // A -> B, A -> C (fan-out)
        let manifest = create_test_manifest(
            vec![("A", "TestNode"), ("B", "TestNode"), ("C", "TestNode")],
            vec![("A", "B"), ("A", "C")],
        );

        let registry = Arc::new(StreamingNodeRegistry::new());
        let (output_tx, _output_rxs) = ClientOutputRouter::new(DEFAULT_ROUTER_OUTPUT_CAPACITY);

        let (router, _shutdown_tx) = SessionRouter::new(
            "test-session".to_string(),
            Arc::new(manifest),
            registry,
            output_tx,
        )
        .unwrap();

        assert_eq!(router.sources(), &["A"]);
        assert_eq!(router.sinks().len(), 2);
        assert!(router.sinks().contains(&"B".to_string()));
        assert!(router.sinks().contains(&"C".to_string()));
    }

    #[test]
    fn test_session_router_fan_in() {
        // A -> C, B -> C (fan-in)
        let manifest = create_test_manifest(
            vec![("A", "TestNode"), ("B", "TestNode"), ("C", "TestNode")],
            vec![("A", "C"), ("B", "C")],
        );

        let registry = Arc::new(StreamingNodeRegistry::new());
        let (output_tx, _output_rxs) = ClientOutputRouter::new(DEFAULT_ROUTER_OUTPUT_CAPACITY);

        let (router, _shutdown_tx) = SessionRouter::new(
            "test-session".to_string(),
            Arc::new(manifest),
            registry,
            output_tx,
        )
        .unwrap();

        assert_eq!(router.sources().len(), 2);
        assert!(router.sources().contains(&"A".to_string()));
        assert!(router.sources().contains(&"B".to_string()));
        assert_eq!(router.sinks(), &["C"]);
    }

    #[test]
    fn test_session_router_diamond() {
        // A -> B, A -> C, B -> D, C -> D (diamond)
        let manifest = create_test_manifest(
            vec![
                ("A", "TestNode"),
                ("B", "TestNode"),
                ("C", "TestNode"),
                ("D", "TestNode"),
            ],
            vec![("A", "B"), ("A", "C"), ("B", "D"), ("C", "D")],
        );

        let registry = Arc::new(StreamingNodeRegistry::new());
        let (output_tx, _output_rxs) = ClientOutputRouter::new(DEFAULT_ROUTER_OUTPUT_CAPACITY);

        let (router, _shutdown_tx) = SessionRouter::new(
            "test-session".to_string(),
            Arc::new(manifest),
            registry,
            output_tx,
        )
        .unwrap();

        assert_eq!(router.sources(), &["A"]);
        assert_eq!(router.sinks(), &["D"]);

        // Verify execution order respects dependencies
        let order = router.execution_order();
        let a_idx = order.iter().position(|x| x == "A").unwrap();
        let b_idx = order.iter().position(|x| x == "B").unwrap();
        let c_idx = order.iter().position(|x| x == "C").unwrap();
        let d_idx = order.iter().position(|x| x == "D").unwrap();

        assert!(a_idx < b_idx);
        assert!(a_idx < c_idx);
        assert!(b_idx < d_idx);
        assert!(c_idx < d_idx);
    }

    // ==================== Spec 026 Integration Tests ====================

    #[test]
    fn test_session_router_with_scheduler_config() {
        // Test creating router with custom scheduler config
        let manifest =
            create_test_manifest(vec![("A", "TestNode"), ("B", "TestNode")], vec![("A", "B")]);

        let registry = Arc::new(StreamingNodeRegistry::new());
        let (output_tx, _output_rxs) = ClientOutputRouter::new(DEFAULT_ROUTER_OUTPUT_CAPACITY);

        let scheduler_config = SchedulerConfig::with_concurrency(8)
            .with_timeout(5000)
            .with_circuit_breaker_threshold(3);

        let result = SessionRouter::with_config(
            "test-session".to_string(),
            Arc::new(manifest),
            registry,
            output_tx,
            Some(scheduler_config),
            None,
        );

        assert!(result.is_ok());
        let (router, _shutdown_tx) = result.unwrap();
        assert_eq!(router.scheduler.config.max_concurrency, 8);
        assert_eq!(router.scheduler.config.default_timeout_ms, 5000);
        assert_eq!(router.scheduler.config.circuit_breaker_threshold, 3);
    }

    #[test]
    fn test_session_router_with_drift_thresholds() {
        // Test creating router with custom drift thresholds
        let manifest = create_test_manifest(vec![("A", "TestNode")], vec![]);

        let registry = Arc::new(StreamingNodeRegistry::new());
        let (output_tx, _output_rxs) = ClientOutputRouter::new(DEFAULT_ROUTER_OUTPUT_CAPACITY);

        let drift_thresholds = DriftThresholds {
            slope_threshold_ms_per_s: 10.0,
            av_skew_threshold_us: 100_000,
            ..Default::default()
        };

        let result = SessionRouter::with_config(
            "test-session".to_string(),
            Arc::new(manifest),
            registry,
            output_tx,
            None,
            Some(drift_thresholds.clone()),
        );

        assert!(result.is_ok());
        let (router, _shutdown_tx) = result.unwrap();
        assert_eq!(router.drift_thresholds.slope_threshold_ms_per_s, 10.0);
        assert_eq!(router.drift_thresholds.av_skew_threshold_us, 100_000);
    }

    #[tokio::test]
    async fn test_session_router_drift_metrics_creation() {
        // Test that drift metrics are created for streams
        let manifest = create_test_manifest(vec![("A", "TestNode")], vec![]);

        let registry = Arc::new(StreamingNodeRegistry::new());
        let (output_tx, _output_rxs) = ClientOutputRouter::new(DEFAULT_ROUTER_OUTPUT_CAPACITY);

        let (router, _shutdown_tx) = SessionRouter::new(
            "test-session".to_string(),
            Arc::new(manifest),
            registry,
            output_tx,
        )
        .unwrap();

        // Initially no streams
        assert!(router.get_stream_ids().await.is_empty());

        // Record a drift sample manually by accessing internals
        let audio_data = RuntimeData::Audio {
            samples: vec![0.1; 100].into(),
            sample_rate: 16000,
            channels: 1,
            stream_id: Some("stream_1".to_string()),
            timestamp_us: Some(1_000_000),
            arrival_ts_us: Some(1_001_000),
            metadata: None,
        };

        router.record_drift_sample(&audio_data).await;

        // Now we should have one stream
        let stream_ids = router.get_stream_ids().await;
        assert_eq!(stream_ids.len(), 1);
        assert!(stream_ids.contains(&"stream_1".to_string()));

        // Get drift metrics for the stream
        let metrics = router.get_drift_metrics("stream_1").await;
        assert!(metrics.is_some());
        let metrics_json = metrics.unwrap();
        assert_eq!(metrics_json["stream_id"], "stream_1");
    }

    #[tokio::test]
    async fn test_session_router_prometheus_metrics() {
        // Test Prometheus metrics export
        let manifest = create_test_manifest(vec![("A", "TestNode")], vec![]);

        let registry = Arc::new(StreamingNodeRegistry::new());
        let (output_tx, _output_rxs) = ClientOutputRouter::new(DEFAULT_ROUTER_OUTPUT_CAPACITY);

        let (router, _shutdown_tx) = SessionRouter::new(
            "test-session".to_string(),
            Arc::new(manifest),
            registry,
            output_tx,
        )
        .unwrap();

        // Record a sample to create stream metrics
        let audio_data = RuntimeData::Audio {
            samples: vec![0.1; 100].into(),
            sample_rate: 16000,
            channels: 1,
            stream_id: Some("test_stream".to_string()),
            timestamp_us: Some(1_000_000),
            arrival_ts_us: Some(1_000_000),
            metadata: None,
        };
        router.record_drift_sample(&audio_data).await;

        let prom = router.prometheus_metrics().await;

        // Should contain scheduler metrics
        assert!(prom.contains("streaming_scheduler_max_concurrency"));

        // Should contain router metrics since we have a stream
        assert!(prom.contains("session_router_active_streams"));
        assert!(prom.contains("session_router_min_health_score"));
    }

    #[tokio::test]
    async fn test_session_router_debug_stream_metrics() {
        // Test debug JSON metrics export
        let manifest = create_test_manifest(vec![("A", "TestNode")], vec![]);

        let registry = Arc::new(StreamingNodeRegistry::new());
        let (output_tx, _output_rxs) = ClientOutputRouter::new(DEFAULT_ROUTER_OUTPUT_CAPACITY);

        let (router, _shutdown_tx) = SessionRouter::new(
            "test-session".to_string(),
            Arc::new(manifest),
            registry,
            output_tx,
        )
        .unwrap();

        // Record samples from two streams
        let audio_1 = RuntimeData::Audio {
            samples: vec![0.1; 100].into(),
            sample_rate: 16000,
            channels: 1,
            stream_id: Some("audio_1".to_string()),
            timestamp_us: Some(1_000_000),
            arrival_ts_us: Some(1_000_500),
            metadata: None,
        };
        let audio_2 = RuntimeData::Audio {
            samples: vec![0.2; 100].into(),
            sample_rate: 16000,
            channels: 1,
            stream_id: Some("audio_2".to_string()),
            timestamp_us: Some(2_000_000),
            arrival_ts_us: Some(2_001_000),
            metadata: None,
        };

        router.record_drift_sample(&audio_1).await;
        router.record_drift_sample(&audio_2).await;

        let debug_json = router.debug_stream_metrics().await;

        assert_eq!(debug_json["session_id"], "test-session");
        assert_eq!(debug_json["stream_count"], 2);
        assert!(debug_json["streams"]["audio_1"].is_object());
        assert!(debug_json["streams"]["audio_2"].is_object());
    }

    #[tokio::test]
    async fn test_session_router_node_stats() {
        // Test node statistics retrieval
        let manifest = create_test_manifest(vec![("A", "TestNode")], vec![]);

        let registry = Arc::new(StreamingNodeRegistry::new());
        let (output_tx, _output_rxs) = ClientOutputRouter::new(DEFAULT_ROUTER_OUTPUT_CAPACITY);

        let (router, _shutdown_tx) = SessionRouter::new(
            "test-session".to_string(),
            Arc::new(manifest),
            registry,
            output_tx,
        )
        .unwrap();

        // Initially no node stats (no executions yet)
        let stats = router.get_node_stats("A").await;
        assert!(stats.is_none());

        // Get all node stats (empty initially)
        let all_stats = router.get_all_node_stats().await;
        assert!(all_stats.is_empty());
    }
}

#[cfg(test)]
#[path = "session_router_telemetry_tests.rs"]
mod telemetry_tests;
