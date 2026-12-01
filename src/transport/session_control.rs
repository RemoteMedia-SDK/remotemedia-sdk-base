//! Session Control Bus — client-side pub/sub/intercept over a live session.
//!
//! # Goal
//!
//! Let a client (Python SDK, browser, operator UI) observe, inject, and edit
//! data flowing through any node of a running session without redefining the
//! pipeline manifest. The session is the first-class address; nodes are named
//! endpoints within it; ports are an optional qualifier defaulting to `main`.
//!
//! # Address model
//!
//! ```text
//! session_id / node_id [ . port ] / direction
//! ─────┬────── ──┬──── ───┬──── ────┬─────
//!   primary   topic     default   "in" = inject   (client -> node input)
//!   key       segment   "main"    "out" = tap     (node output -> client)
//! ```
//!
//! The control bus is **per-session** — a client "attaches to session X" and
//! from there addresses `{node_id}[.port]` for any operation. Ports are not
//! modeled in this prototype beyond an optional string; extending them to
//! structured capabilities is a later step (see spec 023/025).
//!
//! # Topology
//!
//! ```text
//!                  ┌────────────────────────────┐
//!                  │        SessionRouter       │
//!                  │                            │
//!   client ──publish──> input_tx (to_node = X) ─┤  [inject path]
//!                  │           │                │
//!                  │           ▼                │
//!                  │       node X runs          │
//!                  │           │                │
//!                  │           ▼                │
//!                  │     outputs ───────────────┤  [tap path]
//!                  │           │   ├─> broadcast to subscribers
//!                  │           │   └─> (if intercepted) oneshot-to-client,
//!                  │           │       awaits reply with deadline
//!                  │           ▼                │
//!                  │     downstream nodes       │
//!                  └────────────────────────────┘
//! ```
//!
//! # What this prototype provides
//!
//! - [`SessionControlBus`]       — process-wide registry, keyed by session_id.
//! - [`SessionControl`]          — per-session handle holding subscribers,
//!                                 injectors, and intercept hooks.
//! - [`ControlFrame`]            — wire frame (Subscribe/Publish/Intercept/Reply).
//! - [`ControlAddress`]          — `{node_id, port, direction}` tuple.
//! - A single integration hook for [`SessionRouter`]:
//!     * `SessionRouter::attach_control(&SessionControl)` — called at session
//!       creation; gives the router a handle it consults in `process_input`
//!       to broadcast outputs and apply intercepts.
//!
//! # What this prototype does NOT do (yet)
//!
//! - Per-node auxiliary *port schemas* / capability typing. Ports here are
//!   free-form strings; nodes choose how to interpret auxiliary publishes
//!   (e.g. `llm.in.context` is just metadata on the `DataPacket` that the
//!   node's `process_streaming` inspects). Typed ports are a follow-up.
//! - Authorization. Attach frames are trusted in this prototype; a real
//!   deployment must gate `attach(session_id)` on ownership.
//!   Noted as [`ControlAuth`] placeholder below.
//! - Transport framing. `ControlFrame` is the logical message; gRPC /
//!   WebSocket wrapping lives in the transport crates.

use crate::data::RuntimeData;
use crate::transport::endpoint::{
    CancelReason, EndpointCallStream, EndpointError, EndpointHost, EndpointInfo, EndpointPresence,
    EndpointRegistry, EndpointSpec,
};
use crate::transport::session_router::DataPacket;
use crate::transport::turn_audio::{
    AudioReleased, FlushTarget, MediaEvent, SpeechAccepted, SpeechRequest, MEDIA_PORT, SPEAK_PORT,
};
use crate::Result;
use dashmap::DashMap;
use remotemedia_traits::call::{
    CallReplyEnvelope, CallReplyEvent, CallRequestEnvelope, CALL_REPLY_METHOD,
};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::{broadcast, mpsc, oneshot, watch, RwLock};

/// Owns RPC invocation lifetime for one control attachment. Closing or dropping
/// it cancels its calls, independently of reply subscribers or session lifetime.
pub struct RpcCallScope {
    id: u64,
    closed: watch::Sender<bool>,
}

impl Default for RpcCallScope {
    fn default() -> Self {
        static NEXT_ID: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1);
        Self {
            id: NEXT_ID.fetch_add(1, std::sync::atomic::Ordering::Relaxed),
            closed: watch::channel(false).0,
        }
    }
}

impl RpcCallScope {
    pub fn close(&self) {
        self.closed.send_replace(true);
    }
    fn caller(&self) -> RpcCaller {
        RpcCaller {
            id: self.id,
            closed: self.closed.subscribe(),
        }
    }
}

impl Drop for RpcCallScope {
    fn drop(&mut self) {
        self.close();
    }
}

pub(super) struct RpcCaller {
    pub id: u64,
    pub closed: watch::Receiver<bool>,
}

/// A node's native RPC lane.
#[derive(Clone)]
pub(super) struct RpcLane {
    pub tx: mpsc::Sender<RpcInvocation>,
    /// The node declared only `__call_reply__`.
    pub call_reply_only: bool,
}

/// Capacity of a node's serial `__call_reply__` delivery lane.
const CALL_REPLY_LANE_CAPACITY: usize = 64;

async fn caller_scope_closed(caller: &mut Option<RpcCaller>) {
    match caller {
        Some(c) => {
            if !*c.closed.borrow() {
                let _ = c.closed.changed().await;
            }
        }
        None => std::future::pending::<()>().await,
    }
}

/// Typed-RPC reply JSON (`{corr_id, kind, data}`) for one endpoint reply
/// chunk. Errors carry `data: "<kind>: <message>"` (what typed-RPC clients
/// read) plus the machine-readable `error` kind.
pub(crate) fn typed_rpc_reply(
    corr_id: &serde_json::Value,
    env: &CallReplyEnvelope,
) -> serde_json::Value {
    let mut reply = match &env.event {
        CallReplyEvent::Value { data } => serde_json::json!({
            "corr_id": corr_id, "kind": "value", "data": data,
        }),
        CallReplyEvent::End => serde_json::json!({"corr_id": corr_id, "kind": "end"}),
        CallReplyEvent::Error { error, message } => serde_json::json!({
            "corr_id": corr_id,
            "kind": "error",
            "data": if message.is_empty() { error.to_string() } else { format!("{error}: {message}") },
            "error": error.as_str(),
            "message": message,
        }),
    };
    if let (Some(meta), Some(obj)) = (&env.meta, reply.as_object_mut()) {
        obj.insert("meta".into(), meta.clone());
    }
    reply
}

pub(super) struct RpcInvocation {
    pub method: String,
    pub data: RuntimeData,
    pub caller: Option<RpcCaller>,
}

// Capacity of the per-(node,port) output broadcast channel.
// Slow subscribers get `RecvError::Lagged` and skip ahead — never block the
// hot path. Sized for bursty multi-output nodes (e.g. LFM2-Audio emitting
// 20+ text tokens + 60+ audio-liveness envelopes per turn). 16 was enough
// for 20ms mic frames but truncated every model reply.
const DEFAULT_TAP_CAPACITY: usize = 1024;

/// Default cap for `SessionControl::system_retained`. Override per-session
/// via [`SessionControl::set_system_retained_cap`].
pub const DEFAULT_SYSTEM_RETAINED_CAP: usize = 256;

// Deadline a node's output will wait on an intercept reply before the
// original frame is passed through unchanged (and a warning is logged).
// Prevents a disconnected client from stalling the pipeline.
const DEFAULT_INTERCEPT_DEADLINE: Duration = Duration::from_millis(50);

// Capacity of each media_clock broadcast channel. Sized for ~1 second
// of bursty audio frames (50 Hz Opus = 50 events/sec) so a momentarily
// stalled subscriber gets `Lagged` rather than the publisher dropping
// silently. Wire pacers re-seed from the source's next event after a
// Lagged anyway.
const MEDIA_CLOCK_CAPACITY: usize = 64;

// ────────────────────────────────────────────────────────────────────────────
// Addressing
// ────────────────────────────────────────────────────────────────────────────

/// A point within a session the client wants to talk to.
#[derive(Clone, Debug, Hash, PartialEq, Eq, Serialize, Deserialize)]
pub struct ControlAddress {
    /// Node id within the session's manifest.
    pub node_id: String,
    /// Optional named port. `None` means the node's `main` port.
    pub port: Option<String>,
    /// Which side of the node: input-facing or output-facing.
    pub direction: Direction,
}

#[derive(Copy, Clone, Debug, Hash, PartialEq, Eq, Serialize, Deserialize)]
pub enum Direction {
    /// `publish` target — client -> node input (auxiliary input if port is set).
    In,
    /// `subscribe` / `intercept` target — node output -> client.
    Out,
}

impl ControlAddress {
    pub fn node_in(node_id: impl Into<String>) -> Self {
        Self {
            node_id: node_id.into(),
            port: None,
            direction: Direction::In,
        }
    }
    pub fn node_out(node_id: impl Into<String>) -> Self {
        Self {
            node_id: node_id.into(),
            port: None,
            direction: Direction::Out,
        }
    }
    pub fn with_port(mut self, port: impl Into<String>) -> Self {
        self.port = Some(port.into());
        self
    }
}

// ────────────────────────────────────────────────────────────────────────────
// Wire frames
// ────────────────────────────────────────────────────────────────────────────

/// Logical control-plane frame. Transport crates wrap this in gRPC/WS framing.
#[derive(Clone, Debug)]
pub enum ControlFrame {
    /// Start observing outputs of a node/port.
    Subscribe(ControlAddress),
    /// Stop observing.
    Unsubscribe(ControlAddress),
    /// Push data into a node's input (main or auxiliary port).
    Publish {
        addr: ControlAddress,
        data: RuntimeData,
    },
    /// Splice a hook between a node's output and its downstream fanout.
    /// The client is expected to respond with `InterceptReply` keyed by
    /// `correlation_id` within the deadline.
    Intercept {
        addr: ControlAddress,
        deadline: Option<Duration>,
    },
    /// Detach an intercept.
    RemoveIntercept(ControlAddress),
    /// Client response to an `InterceptRequest` event.
    InterceptReply {
        correlation_id: u64,
        decision: InterceptDecision,
    },
    /// Flip a node's runtime execution state (Enabled / Bypass / Disabled).
    /// Applies on the next packet the router processes.
    SetNodeState { node_id: String, state: NodeState },
    /// Reset a node to the default `Enabled` state.
    ClearNodeState { node_id: String },
}

#[derive(Clone, Debug)]
pub enum InterceptDecision {
    /// Forward this data unchanged to downstream.
    Pass,
    /// Replace the frame with this data before forwarding.
    Replace(RuntimeData),
    /// Drop the frame entirely — downstream nodes don't see it.
    Drop,
}

/// Events the bus emits toward a connected client.
#[derive(Clone, Debug)]
pub enum ControlEvent {
    /// A tapped output. Addr is the origin (`node_id`, `port`, `Out`).
    Tap {
        addr: ControlAddress,
        data: RuntimeData,
    },
    /// An intercept asking for a decision; reply with `InterceptReply`.
    InterceptRequest {
        addr: ControlAddress,
        correlation_id: u64,
        data: RuntimeData,
    },
    /// Out-of-band error (e.g., publish rejected, deadline exceeded).
    Error {
        addr: Option<ControlAddress>,
        message: String,
    },
}

// ────────────────────────────────────────────────────────────────────────────
// Per-session control state
// ────────────────────────────────────────────────────────────────────────────

/// Placeholder — real deployments will gate attach on this.
#[derive(Clone, Debug, Default)]
pub struct ControlAuth {
    pub principal: Option<String>,
}

type TapKey = (String, Option<String>); // (node_id, port)

/// A tapped output together with the id of the participant whose input
/// produced it (`None` for unattributed output). See
/// [`SessionControl::subscribe_attributed`].
pub type AttributedTap = (Option<Arc<str>>, RuntimeData);
type InterceptKey = (String, Option<String>);

/// One active interception. The router awaits `reply_rx` for at most `deadline`.
struct InterceptSlot {
    events_tx: mpsc::Sender<ControlEvent>,
    deadline: Duration,
    next_correlation: std::sync::atomic::AtomicU64,
    /// Map correlation_id -> reply oneshot. Bounded by pipeline latency; we
    /// clear entries on deadline expiry.
    pending: DashMap<u64, oneshot::Sender<InterceptDecision>>,
}

/// Reason a session closed — propagated to every attached control client
/// via [`SessionControl::close_subscriber`].
#[derive(Clone, Debug)]
pub enum CloseReason {
    Normal,
    Error(String),
}

/// Envelope field name for aux-port publishes. Nodes inspect the payload
/// for this key to distinguish aux-channel input from the main input.
pub const AUX_PORT_ENVELOPE_KEY: &str = "__aux_port__";

/// Reserved aux port name for "the user has barged in / cancel the
/// in-flight call". Handled universally by the router (see
/// `session_router::spawn_node_pipeline`) — nodes never see a frame
/// on this port; the runtime aborts whatever they're currently doing
/// and drops the envelope.
pub const BARGE_IN_PORT: &str = "barge_in";

/// Reserved tap channel name for periodic per-node performance
/// snapshots (`PerfSnapshot`). The session router's perf aggregator
/// publishes here on a 1 Hz timer when `REMOTEMEDIA_PERF_TAP=1`.
/// Frontends subscribe to `__perf__.out` to render a HUD without
/// changing any node code. Distinct from `__system__` (loading
/// progress) so consumers can opt in/out independently.
pub const PERF_PORT: &str = "__perf__";

/// Reserved tap channel name for ad-hoc pipeline timeline events.
/// Different from `__system__` (lifecycle) and `__perf__` (rolling
/// metrics): this port carries one-shot debug markers like
/// `tool_call`, `motion_intent`, `motion_visible` that the UI strings
/// together into a per-turn timeline. Use [`publish_timeline_event`].
pub const TIMELINE_PORT: &str = "__timeline__";

/// Reserved tap channel name for cumulative per-node / per-edge telemetry
/// snapshots ([`crate::telemetry::TelemetrySnapshot`]). Published by the
/// session's telemetry publisher only while somebody subscribes to
/// `__telemetry__.out`. Superset of `__perf__` (which keeps its historical
/// per-window schema for existing HUDs).
pub const TELEMETRY_PORT: &str = "__telemetry__";

/// Reserved tap channel for system lifecycle / progress / error events.
pub const SYSTEM_PORT: &str = "__system__";

/// Coarse lifecycle phase of a session, for discovery.
#[derive(Copy, Clone, Debug, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum SessionPhase {
    /// Registered; nodes are initializing.
    #[default]
    Initializing,
    /// Fully initialized and parked in a warm pool, not yet serving a client.
    Warm,
    /// Serving.
    Active,
    /// Being torn down.
    Closing,
}

impl SessionPhase {
    fn from_u8(v: u8) -> Self {
        match v {
            1 => Self::Warm,
            2 => Self::Active,
            3 => Self::Closing,
            _ => Self::Initializing,
        }
    }
    fn as_u8(self) -> u8 {
        match self {
            Self::Initializing => 0,
            Self::Warm => 1,
            Self::Active => 2,
            Self::Closing => 3,
        }
    }
}

/// Discovery summary of one registered session.
#[derive(Clone, Debug, Default, Serialize, Deserialize, PartialEq)]
#[serde(default)]
pub struct SessionSummary {
    pub session_id: String,
    pub pipeline_name: String,
    pub created_at_ms: u64,
    /// Transport kind (`grpc`, `webrtc`, `http`, `ui`, `ffi`, ...), if known.
    pub transport: Option<String>,
    /// Transport-specific origin (peer id, remote address), if known.
    pub origin: Option<String>,
    pub phase: SessionPhase,
    pub node_count: u32,
    /// Whether hot-path telemetry counters are available for this session.
    pub has_telemetry: bool,
    /// True once any endpoint call reached a `HostKind::Agent` host, or a
    /// component called [`SessionControl::mark_agent_backed`] (e.g. a chat
    /// node targeting an agent gateway). Benchmarks must not treat such
    /// sessions' latency as representative.
    pub agent_backed: bool,
}

/// Session lifecycle events broadcast by [`SessionControlBus::watch`].
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
#[serde(tag = "event", rename_all = "snake_case")]
pub enum SessionLifecycleEvent {
    Created {
        session: SessionSummary,
    },
    Updated {
        session: SessionSummary,
    },
    Closed {
        session_id: String,
        reason: Option<String>,
        ts_ms: u64,
    },
}

/// Shared between the bus and every registered control so that lifecycle
/// mutations and `watch()` snapshots are serialized (no missed events).
struct LifecycleHub {
    tx: broadcast::Sender<SessionLifecycleEvent>,
    lock: parking_lot::Mutex<()>,
}

/// Capacity of the lifecycle broadcast. A lagging watcher should `list()`.
const LIFECYCLE_CAPACITY: usize = 1024;

#[derive(Clone, Debug, Default)]
struct SessionMeta {
    transport: Option<String>,
    origin: Option<String>,
}

/// Publish a one-shot debug marker on `__timeline__.out` so the UI can
/// thread together a wall-clock timeline of pipeline events for the
/// current turn (tool calls, motion-intent dispatch, animation start,
/// etc). Silent no-op when no global control bus / session is
/// registered (e.g. unit tests, gRPC transport).
///
/// Schema of the JSON payload:
/// ```json
/// {
///   "kind":   "timeline_event",
///   "label":  "tool_call",            // canonical, machine-readable
///   "text":   "perform_motion",       // optional human-readable detail
///   "source": "llm",                  // node id that emitted the marker
///   "ts_ms":  1715200000000           // unix epoch ms
/// }
/// ```
pub fn publish_timeline_event(session_id: &str, label: &str, text: Option<&str>, source: &str) {
    let Some(bus) = global_bus() else { return };
    let Some(ctrl) = bus.get(session_id) else {
        return;
    };
    let ts_ms = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0);
    let envelope = RuntimeData::Json(serde_json::json!({
        "kind":   "timeline_event",
        "label":  label,
        "text":   text,
        "source": source,
        "ts_ms":  ts_ms,
    }));
    ctrl.publish_tap(TIMELINE_PORT, None, envelope);
}

/// If `data` is an aux-port envelope produced by [`wrap_aux_port`],
/// return the port name. Otherwise return `None`.
///
/// Recognises envelopes in two on-the-wire shapes:
///   1. `RuntimeData::Json({"__aux_port__": "...", "payload": ...})`
///      — the canonical form produced by Rust nodes via [`wrap_aux_port`].
///   2. `RuntimeData::Text("[channel-tagged]{...JSON...}")` whose decoded
///      JSON contains an `__aux_port__` key — produced by the Python
///      multiprocess runner's [`_make_reply_frame`] (typed RPC replies),
///      where the IPC layer ships JSON envelopes as channel-tagged text
///      rather than promoting to `Json` (only the `"json"` channel-tag
///      is auto-promoted today; `"rpc"` and other tags stay as Text).
///      Recognising both forms is what lets typed-RPC reply frames
///      (`__reply__`) route to the right tap regardless of whether
///      the producing node was spawned in-host multiprocess or as a
///      loadable cdylib plugin — see [`Self::on_node_output`].
///
/// Used by the router to filter universal control frames (currently
/// `barge_in`) before they reach `process_*` and to decide whether a
/// frame is aux-channel or main-channel for routing purposes.
///
/// Returns `Option<String>` (not `Option<&str>`) because the Text path
/// has to parse JSON to extract the port and the returned slice would
/// outlive the parsed value otherwise. The Json path still avoids the
/// allocation when no aux-port marker is present.
pub fn aux_port_of(data: &RuntimeData) -> Option<String> {
    match data {
        RuntimeData::Json(v) => v
            .get(AUX_PORT_ENVELOPE_KEY)
            .and_then(|p| p.as_str())
            .map(str::to_owned),
        RuntimeData::Text(s) => {
            // Strip the optional `[0x00][len][channel]` channel tag
            // before attempting to parse — Python wraps reply frames as
            // `RuntimeData.text(json_str, channel="rpc")` so the wire
            // bytes are `[0x00][3]rpc{...}`. Untagged text passes
            // through `split_text_str` unchanged.
            let body = crate::data::text_channel::split_text_str(s).1;
            let trimmed = body.trim_start();
            // Cheap early-exit so the common case (non-JSON text like
            // transcripts, tts output) skips the parser entirely.
            if !trimmed.starts_with('{') {
                return None;
            }
            serde_json::from_str::<serde_json::Value>(trimmed)
                .ok()
                .and_then(|v| {
                    v.get(AUX_PORT_ENVELOPE_KEY)
                        .and_then(|p| p.as_str())
                        .map(str::to_owned)
                })
        }
        _ => None,
    }
}

/// Wrap a `RuntimeData` payload in the aux-port envelope described in
/// [`SessionControl::publish`]. Pulled out so `python_streaming_node.rs`
/// and test code can construct the same shape.
pub fn wrap_aux_port(port: &str, data: RuntimeData) -> RuntimeData {
    let inner = match data {
        RuntimeData::Json(v) => v,
        RuntimeData::Text(t) => serde_json::json!({ "text": t }),
        RuntimeData::Binary(b) => {
            use base64::Engine as _;
            serde_json::json!({
                "binary_b64": base64::engine::general_purpose::STANDARD.encode(&b),
            })
        }
        // For richer types (Audio, Video, Tensor, Numpy), the envelope
        // carries a type tag; the node is expected to consult the
        // original payload via another code path if needed. For the
        // common aux-port use cases (text context, JSON facts, tool
        // results) the cases above cover the traffic.
        other => serde_json::json!({
            "_unsupported_for_envelope": format!("{:?}", std::mem::discriminant(&other)),
        }),
    };
    RuntimeData::Json(serde_json::json!({
        AUX_PORT_ENVELOPE_KEY: port,
        "payload": inner,
    }))
}

/// The aux envelope's `payload` object, if `data` is an aux envelope.
fn aux_payload_of(data: &RuntimeData) -> Option<serde_json::Value> {
    let envelope = match data {
        RuntimeData::Json(v) => v.clone(),
        RuntimeData::Text(s) => {
            let body = crate::data::text_channel::split_text_str(s).1.trim_start();
            if !body.starts_with('{') {
                return None;
            }
            serde_json::from_str::<serde_json::Value>(body).ok()?
        }
        _ => return None,
    };
    envelope.get(AUX_PORT_ENVELOPE_KEY)?;
    envelope.get("payload").cloned()
}

/// The disposition a `barge_in` envelope chooses (openspec:
/// add-generator-cancellation): its payload's `disposition` field, e.g.
/// `{"pending_input":"discard"}`. `None` when absent or not a barge.
pub fn barge_in_disposition(data: &RuntimeData) -> Option<remotemedia_traits::DispositionOverride> {
    if aux_port_of(data).as_deref() != Some(BARGE_IN_PORT) {
        return None;
    }
    let payload = aux_payload_of(data)?;
    let disposition = payload.get("disposition")?;
    match serde_json::from_value(disposition.clone()) {
        Ok(over) => Some(over),
        Err(error) => {
            tracing::warn!(%error, "barge_in: ignoring an invalid disposition");
            None
        }
    }
}

/// What to publish to a node's `barge_in` port (the bus wraps it in the aux
/// envelope). Producers state only what they mean beyond a plain interrupt:
/// with `None`, the node's own default applies (an LLM keeps its cut-off
/// reply and the queued speech, a TTS node drops its queued text); a turn
/// that is dropped discards pending input; a retraction aborts.
pub fn barge_in_payload(
    disposition: Option<remotemedia_traits::DispositionOverride>,
) -> RuntimeData {
    RuntimeData::Json(match disposition {
        Some(d) if !d.is_empty() => serde_json::json!({ "disposition": d }),
        _ => serde_json::json!({}),
    })
}

/// A whole `barge_in` envelope: [`barge_in_payload`] on the barge port.
pub fn barge_in_envelope(
    disposition: Option<remotemedia_traits::DispositionOverride>,
) -> RuntimeData {
    wrap_aux_port(BARGE_IN_PORT, barge_in_payload(disposition))
}

/// Runtime execution state for a single node, controlled via the bus.
///
/// - `Enabled` (default): node runs normally.
/// - `Bypass`: node is skipped; its inputs are forwarded as its outputs.
///   Downstream nodes see the same data the bypassed node would have
///   received — as if the node were a passthrough.
/// - `Disabled`: node is skipped and produces no outputs. Downstream
///   nodes see nothing from this branch for the current input. Useful
///   when you want to temporarily sever a subgraph without modifying
///   the manifest.
#[derive(Copy, Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum NodeState {
    Enabled,
    Bypass,
    Disabled,
}

impl Default for NodeState {
    fn default() -> Self {
        NodeState::Enabled
    }
}

struct ControlIngress {
    sender: Option<super::SessionPacketSender>,
    admission: super::ingress::IngressAdmission,
}

/// Per-session control state. Created alongside the `SessionRouter` and
/// handed to the router via `attach_control`.
pub struct SessionControl {
    session_id: String,
    /// How many nodes take the session's client input, once the router has
    /// initialized its nodes (openspec: add-node-initiated-output).
    entry_points: std::sync::OnceLock<usize>,
    transport_copies: remotemedia_types::CopyContext,
    /// Latest office observation, read at the start of an LLM turn. This is
    /// replaceable state, not a queued input that could stall the media router.
    office_observation: parking_lot::RwLock<Option<serde_json::Value>>,
    /// Broadcasts a node output to every subscriber of (node_id, port).
    /// `broadcast::Sender` is cheap to clone; slow receivers lag, not block.
    taps: DashMap<TapKey, broadcast::Sender<RuntimeData>>,
    /// Taps that also carry the output's participant, for subscribers that
    /// may only see one participant's frames. Empty unless such a subscriber
    /// exists, so ordinary sessions pay one `is_empty` per output.
    attributed_taps: DashMap<TapKey, broadcast::Sender<AttributedTap>>,
    /// Active intercepts keyed by (node_id, port). Only one intercept per
    /// output port in v1 — stacking is possible but adds ordering ambiguity.
    intercepts: DashMap<InterceptKey, Arc<InterceptSlot>>,
    /// Handle to the router's input channel so `publish` can inject packets.
    /// Set by `attach_input_sender` after the router is constructed.
    input_tx: parking_lot::RwLock<Option<ControlIngress>>,
    rpc_inputs: DashMap<String, RpcLane>,
    /// Serial `__call_reply__` delivery lanes for nodes that opted into
    /// endpoint calls (see `rpc_dispatch::run`).
    call_reply_lanes: DashMap<String, mpsc::Sender<CallReplyEnvelope>>,
    /// Client-hosted endpoints (openspec: add-agent-harness-integration).
    endpoints: Arc<EndpointRegistry>,
    agent_backed: std::sync::atomic::AtomicBool,
    /// Monotonic sequence for injected packets (kept separate from the
    /// transport's own sequence to make out-of-band traffic identifiable).
    inject_seq: std::sync::atomic::AtomicU64,
    /// Broadcasts session-close to every attached client. Sent once by the
    /// router when its run-loop exits. Unbounded lag is fine — the payload
    /// is one terminal message.
    close_tx: broadcast::Sender<CloseReason>,
    /// Per-node execution state, driven by the bus. Absent entry = Enabled.
    /// Read on the router hot path once per node per packet; lock-free via
    /// DashMap to avoid an async RwLock on every output.
    node_states: DashMap<String, NodeState>,
    /// Optional fire-and-forget channel installed by the transport layer
    /// (e.g. WebRTC `ServerPeer`) so Rust nodes can request a drain of
    /// the transport's outbound audio buffer without depending on the
    /// transport crate directly. The transport sets the hook once at
    /// session setup; nodes call `request_flush_audio()` to send a
    /// ping. Absent on transports that don't have a flushable audio
    /// queue (gRPC, etc.) — callers should treat its absence as a
    /// no-op.
    flush_audio_tx: RwLock<Option<mpsc::Sender<()>>>,
    /// Member readiness, targeted-flush hooks and speech waiting for
    /// `media_ready` (openspec: add-ai-sdk-voice-library).
    media: super::turn_audio::MediaState,
    /// Text sent to speech synthesis, its audio and its release
    /// (openspec: add-speech-playout-pacing).
    speech_ledger: super::speech_ledger::SpeechLedger,
    /// Capability transient channel, addressed by `<medium>:<stream_id>`
    /// (e.g. `"video:default"`, `"audio:default"`).
    ///
    /// **Retain-latest semantics**: the most recently published value per
    /// address is stored in the `DashMap`, so subscribers that register
    /// after the publish still observe the current value via
    /// [`Self::current_capability`]. New publishes go to all live
    /// subscribers via the per-address `broadcast::Sender`.
    ///
    /// Spec: `node-runtime-context` capability transient channel. Producers
    /// are transports (e.g. WebRTC `ServerPeer` post-SDP); consumers are
    /// nodes whose `on_capability_update` is invoked by the session router
    /// when an update lands on an address the node is subscribed to.
    capabilities: DashMap<String, CapabilityEntry>,

    /// Media-clock transient channel, addressed by `<medium>:<stream_id>`
    /// (e.g. `"audio:default"`, `"video:default"`).
    ///
    /// Producers — typically the WebRTC `AudioSender` after each Opus
    /// frame and `VideoTrack::send_video_runtime_data` after each
    /// encoded frame — publish a [`MediaClock`] event carrying the
    /// sender-side `pts_us`, monotonic `frame_idx`, and
    /// `wire_deadline_us` (when the frame must be queued by to hit RTP
    /// timing). Consumers are wire-bound `WireTickSource`s in
    /// [`crate::transport::pacer`] driving `ClockedToOutboundMedia`
    /// nodes.
    ///
    /// Unlike capabilities (retain-latest), media_clock is a fire-and-
    /// forget broadcast: each tick is a discrete event, not a state
    /// snapshot. Late subscribers don't replay missed ticks. Slow
    /// subscribers see `Lagged` and skip; the wire pacer exits
    /// cleanly when the broadcast closes via [`Self::stop_media_clock`].
    media_clocks: DashMap<String, broadcast::Sender<MediaClock>>,

    /// Retained ring buffer of `__system__` topic events.
    ///
    /// `publish_tap("__system__", None, ...)` appends here in addition to
    /// broadcasting. `subscribe_system` returns a receiver primed with a
    /// snapshot of the current buffer (so peers connecting after warm-pool
    /// prewarm completes still see the per-node "loading…" UX).
    ///
    /// Cap is configurable via [`Self::set_system_retained_cap`]. Default
    /// 256. Setting cap to 0 disables retention entirely.
    ///
    /// Phase 7 of the warm-session-pool feature.
    system_retained: std::sync::Mutex<std::collections::VecDeque<RuntimeData>>,

    /// Cap for `system_retained`. Atomic so it can be tuned at runtime
    /// from any thread without locking the buffer.
    system_retained_cap: std::sync::atomic::AtomicUsize,

    // ─── Discovery / telemetry (openspec: add-live-pipeline-observer) ────
    created_at_ms: u64,
    /// Running topology. Replaceable: refined once nodes are initialized
    /// (pacing labels).
    descriptor: parking_lot::RwLock<Option<Arc<crate::telemetry::SessionDescriptor>>>,
    /// Hot-path counters, when the session runs on the core router.
    telemetry: std::sync::OnceLock<Arc<crate::telemetry::SessionTelemetry>>,
    meta: parking_lot::RwLock<SessionMeta>,
    phase: std::sync::atomic::AtomicU8,
    /// Set while registered on a bus; used to announce `Updated` events.
    lifecycle: parking_lot::RwLock<Option<Arc<LifecycleHub>>>,
}

/// Per-frame clock event published by an outbound RTP sender.
///
/// Consumers (`WireTickSource`) translate this into a [`crate::nodes::Tick`]:
/// `clock_id = "<medium>:<stream_id>"`, `pts_us`, `frame_idx`,
/// `deadline_us = wire_deadline_us`.
///
/// `wire_deadline_us` is the absolute wall-clock microsecond at which
/// the next RTP packet must be queued to hit the encoder's frame
/// budget. For a 30 fps video stream that's `pts_us + 33_333`; for a
/// 50 Hz Opus audio stream it's `pts_us + 20_000`. Pacer uses this to
/// detect overruns and apply the on-miss policy.
#[derive(Debug, Clone)]
pub struct MediaClock {
    /// Medium name. Conventionally `"audio"` or `"video"` so the
    /// address matches the capability bus convention.
    pub medium: String,
    /// Logical stream identifier on the producer (typically `"default"`
    /// in single-track sessions; named tracks for multi-stream
    /// scenarios).
    pub stream_id: String,
    /// Sender-side presentation timestamp in microseconds, originating
    /// from the producer's wall-clock or RTP-clock-derived monotonic
    /// origin.
    pub pts_us: u64,
    /// Monotonic per-stream frame index. Increments by 1 per published
    /// event. Wraps at `u64::MAX` (not a real concern at audio/video
    /// rates).
    pub frame_idx: u64,
    /// Absolute deadline (microseconds, same axis as `pts_us`) by which
    /// the consumer must produce its next frame. Pacer measures
    /// elapsed time against this when applying on-miss policy.
    pub wire_deadline_us: u64,
}

/// One capability address's retain-latest entry. `value` is the most
/// recently published `MediaCapabilities`; `tx` fans out to live
/// subscribers and is created lazily on first subscribe-or-publish.
struct CapabilityEntry {
    value: parking_lot::RwLock<Option<crate::capabilities::MediaCapabilities>>,
    tx: broadcast::Sender<crate::capabilities::MediaCapabilities>,
}

impl CapabilityEntry {
    fn new() -> Self {
        let (tx, _) = broadcast::channel(8);
        Self {
            value: parking_lot::RwLock::new(None),
            tx,
        }
    }
}

/// Receiver returned by [`SessionControl::subscribe_system`].
///
/// Yields any retained `__system__` events in publication order, then
/// transitions to the live broadcast stream. After all retained events
/// are yielded, behaves identically to a `tokio::sync::broadcast::Receiver`.
pub struct SystemEventReceiver {
    buffered: std::collections::VecDeque<RuntimeData>,
    live: tokio::sync::broadcast::Receiver<RuntimeData>,
}

impl SystemEventReceiver {
    /// Receive the next event. Returns `None` when the underlying
    /// broadcast channel is closed AND the buffered queue is drained.
    /// `Lagged` errors from the live channel are converted to `None`
    /// — slow subscribers should re-subscribe if they need fresh state.
    pub async fn recv(&mut self) -> Option<RuntimeData> {
        if let Some(ev) = self.buffered.pop_front() {
            return Some(ev);
        }
        match self.live.recv().await {
            Ok(ev) => Some(ev),
            Err(tokio::sync::broadcast::error::RecvError::Closed) => None,
            Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => None,
        }
    }
}

impl SessionControl {
    pub fn new(session_id: impl Into<String>) -> Arc<Self> {
        Self::with_transport_copy_context(
            session_id,
            remotemedia_types::CopyContext::legacy().clone(),
        )
    }

    /// Bind control transports to the same immutable authority as session media.
    pub fn with_transport_copy_context(
        session_id: impl Into<String>,
        transport_copies: remotemedia_types::CopyContext,
    ) -> Arc<Self> {
        let session_id: String = session_id.into();
        let (close_tx, _) = broadcast::channel(1);

        // Honor the env-var opt-out for tests that want strict live-only semantics.
        let retained_cap = if std::env::var_os("RUNTIME_DISABLE_SYSTEM_REPLAY").is_some() {
            0
        } else {
            DEFAULT_SYSTEM_RETAINED_CAP
        };

        Arc::new(Self {
            session_id: session_id.clone(),
            entry_points: std::sync::OnceLock::new(),
            transport_copies,
            office_observation: parking_lot::RwLock::new(None),
            taps: DashMap::new(),
            attributed_taps: DashMap::new(),
            intercepts: DashMap::new(),
            input_tx: parking_lot::RwLock::new(None),
            rpc_inputs: DashMap::new(),
            call_reply_lanes: DashMap::new(),
            endpoints: EndpointRegistry::new(session_id.clone()),
            agent_backed: std::sync::atomic::AtomicBool::new(false),
            inject_seq: std::sync::atomic::AtomicU64::new(0),
            close_tx,
            node_states: DashMap::new(),
            flush_audio_tx: RwLock::new(None),
            media: Default::default(),
            speech_ledger: Default::default(),
            capabilities: DashMap::new(),
            media_clocks: DashMap::new(),
            system_retained: std::sync::Mutex::new(std::collections::VecDeque::with_capacity(
                retained_cap,
            )),
            system_retained_cap: std::sync::atomic::AtomicUsize::new(retained_cap),
            created_at_ms: std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map(|d| d.as_millis() as u64)
                .unwrap_or(0),
            descriptor: parking_lot::RwLock::new(None),
            telemetry: std::sync::OnceLock::new(),
            meta: parking_lot::RwLock::new(SessionMeta::default()),
            phase: std::sync::atomic::AtomicU8::new(SessionPhase::Initializing.as_u8()),
            lifecycle: parking_lot::RwLock::new(None),
        })
    }

    // ─── Discovery / telemetry ─────────────────────────────────────────────

    /// Retained transport authority remains valid after the session closes.
    pub fn transport_copy_context(&self) -> remotemedia_types::CopyContext {
        self.transport_copies.clone()
    }

    /// Wall-clock creation time (ms since epoch).
    pub fn created_at_ms(&self) -> u64 {
        self.created_at_ms
    }

    /// Running topology, if the session builder attached one.
    pub fn descriptor(&self) -> Option<Arc<crate::telemetry::SessionDescriptor>> {
        self.descriptor.read().clone()
    }

    /// Attach or replace the topology descriptor. Announces `Updated`.
    pub fn set_descriptor(&self, descriptor: Arc<crate::telemetry::SessionDescriptor>) {
        self.mutate_and_announce(|this| {
            *this.descriptor.write() = Some(descriptor);
        });
    }

    /// Hot-path telemetry handle, when available.
    /// Record how many nodes take the session's client input.
    pub(crate) fn set_entry_points(&self, count: usize) {
        let _ = self.entry_points.set(count);
    }

    /// Whether some node takes the session's client input. `None` until the
    /// session's nodes are initialized.
    pub fn takes_session_input(&self) -> Option<bool> {
        self.entry_points.get().map(|count| *count > 0)
    }

    pub fn telemetry(&self) -> Option<Arc<crate::telemetry::SessionTelemetry>> {
        self.telemetry.get().cloned()
    }

    /// Attach the session's telemetry. First call wins. Existing node-state
    /// overrides are mirrored into the telemetry state cache.
    pub fn set_telemetry(&self, telemetry: Arc<crate::telemetry::SessionTelemetry>) {
        if self.telemetry.set(telemetry.clone()).is_ok() {
            for entry in self.node_states.iter() {
                telemetry.set_cached_state(entry.key(), *entry.value());
            }
        }
    }

    /// Record which transport serves this session. Announces `Updated`.
    pub fn set_transport_info(&self, transport: impl Into<String>, origin: Option<String>) {
        let transport = transport.into();
        self.mutate_and_announce(|this| {
            let mut meta = this.meta.write();
            meta.transport = Some(transport);
            if origin.is_some() {
                meta.origin = origin;
            }
        });
    }

    /// Current lifecycle phase.
    pub fn phase(&self) -> SessionPhase {
        SessionPhase::from_u8(self.phase.load(std::sync::atomic::Ordering::Relaxed))
    }

    /// Change the lifecycle phase. Announces `Updated` when it changes.
    pub fn set_phase(&self, phase: SessionPhase) {
        if self.phase() == phase {
            return;
        }
        self.mutate_and_announce(|this| {
            this.phase
                .store(phase.as_u8(), std::sync::atomic::Ordering::Relaxed);
        });
    }

    /// Discovery summary.
    pub fn summary(&self) -> SessionSummary {
        let desc = self.descriptor.read();
        let meta = self.meta.read();
        SessionSummary {
            session_id: self.session_id.clone(),
            pipeline_name: desc
                .as_ref()
                .map(|d| d.pipeline_name.clone())
                .unwrap_or_default(),
            created_at_ms: self.created_at_ms,
            transport: meta.transport.clone(),
            origin: meta.origin.clone(),
            phase: self.phase(),
            node_count: desc.as_ref().map(|d| d.nodes.len() as u32).unwrap_or(0),
            has_telemetry: self.telemetry.get().is_some(),
            agent_backed: self.agent_backed(),
        }
    }

    /// Apply `f` and, if registered on a bus, broadcast `Updated` — under the
    /// bus's lifecycle lock so a concurrent `watch()` can't miss it.
    fn mutate_and_announce(&self, f: impl FnOnce(&Self)) {
        let hub = self.lifecycle.read().clone();
        match hub {
            Some(hub) => {
                let _guard = hub.lock.lock();
                f(self);
                let _ = hub.tx.send(SessionLifecycleEvent::Updated {
                    session: self.summary(),
                });
            }
            None => f(self),
        }
    }

    /// Publish a `__system__` event to live subscribers **without** adding it
    /// to the retained replay ring. Used for high-volume events (runtime
    /// `node_error`) that must not evict lifecycle history.
    pub fn publish_system_ephemeral(&self, data: RuntimeData) {
        let key: TapKey = (SYSTEM_PORT.to_string(), None);
        if let Some(sender) = self.taps.get(&key) {
            // Hold the retained-ring lock so ordering relative to
            // subscribe_system's snapshot stays consistent.
            let _buf = self
                .system_retained
                .lock()
                .expect("system_retained mutex poisoned");
            let _ = sender.send(data.into_shared());
        }
    }

    /// Install the flush-audio hook. Called by the transport layer at
    /// session setup; later calls overwrite the previous hook (last-
    /// writer-wins, rare in practice since each session has one
    /// transport).
    pub async fn install_flush_audio_hook(&self, tx: mpsc::Sender<()>) {
        *self.flush_audio_tx.write().await = Some(tx);
    }

    /// Request an audio-buffer flush on the transport attached to this
    /// session. Fire-and-forget: returns `true` if a hook was installed
    /// and the ping was accepted (or the channel is just slow),
    /// `false` if no transport registered a hook. Never blocks.
    pub async fn request_flush_audio(&self) -> bool {
        let tx = self.flush_audio_tx.read().await.clone();
        match tx {
            Some(tx) => tx.try_send(()).is_ok(),
            None => false,
        }
    }

    // ─── Media readiness, release reports, targeted flush, speech ──────────
    // (openspec: add-ai-sdk-voice-library, group 2; see `turn_audio`)

    /// Install a targeted-flush hook. Each transport serving members of this
    /// session installs one; a request goes to all of them.
    pub fn install_flush_audio_for_hook(&self, tx: mpsc::Sender<FlushTarget>) {
        let mut hooks = self.media.flush_hooks.write();
        hooks.retain(|hook| !hook.is_closed());
        hooks.push(tx);
    }

    /// Ask the transports to drop the queued audio of one turn for some
    /// members: only frames tagged with `target.turn_id`, only for
    /// `target.members` (empty: every member). Other turns and other members
    /// are untouched. With `drop_rest`, those members' outputs also refuse
    /// the turn's later frames. [`Self::request_flush_audio`] is unchanged
    /// and still means everyone and every turn.
    ///
    /// Fire-and-forget: `true` if a transport accepted the request, `false`
    /// if none installed a hook. Never blocks.
    pub fn request_flush_audio_for(&self, target: FlushTarget) -> bool {
        let hooks = self.media.flush_hooks.read().clone();
        let mut accepted = false;
        for hook in hooks {
            accepted |= hook.try_send(target.clone()).is_ok();
        }
        accepted
    }

    /// Subscribe to the session's media events (`__media__.out`):
    /// `media_ready`, `media_lost` and `audio_released`
    /// ([`super::turn_audio::MediaEvent`]).
    pub fn subscribe_media(&self) -> broadcast::Receiver<RuntimeData> {
        self.tap_sender(MEDIA_PORT, None).subscribe()
    }

    /// A member can hear output: its WebRTC peer is connected with its
    /// outbound audio track bound, or its call was answered. `connection`
    /// identifies the member's connection. Publishes `media_ready` once per
    /// connection: again only after [`Self::publish_media_lost`], or when the
    /// member comes back on another connection. Speech waiting for the member
    /// is then sent. `true` if the event was published.
    pub fn publish_media_ready(
        self: &Arc<Self>,
        member: &str,
        transport: &str,
        connection: &str,
    ) -> bool {
        {
            let mut ready = self.media.ready.write();
            if ready
                .get(member)
                .is_some_and(|current| current == connection)
            {
                return false;
            }
            ready.insert(member.to_string(), connection.to_string());
        }
        let event = MediaEvent::MediaReady {
            member: member.to_string(),
            transport: transport.to_string(),
            ts_ms: super::turn_audio::now_ms(),
        };
        self.publish_tap(MEDIA_PORT, None, event.to_runtime());
        if let Ok(runtime) = tokio::runtime::Handle::try_current() {
            let this = Arc::clone(self);
            runtime.spawn(async move { this.drain_pending_speech().await });
        }
        true
    }

    /// The member's connection ended. Ignored when the member has since
    /// become ready on another connection. `true` if `media_lost` was
    /// published.
    pub fn publish_media_lost(&self, member: &str, transport: &str, connection: &str) -> bool {
        {
            let mut ready = self.media.ready.write();
            if ready
                .get(member)
                .is_none_or(|current| current != connection)
            {
                return false;
            }
            ready.remove(member);
        }
        let event = MediaEvent::MediaLost {
            member: member.to_string(),
            transport: transport.to_string(),
            ts_ms: super::turn_audio::now_ms(),
        };
        self.publish_tap(MEDIA_PORT, None, event.to_runtime());
        true
    }

    /// Whether `media_ready` holds for the member now.
    pub fn is_media_ready(&self, member: &str) -> bool {
        self.media.ready.read().contains_key(member)
    }

    /// The members that are media-ready now. A subscriber that attached
    /// after a `media_ready` event reads this to catch up.
    pub fn media_ready_members(&self) -> Vec<String> {
        self.media.ready.read().keys().cloned().collect()
    }

    /// Subscribe to member joins and leaves (`__members__.out`,
    /// [`super::turn_audio::MemberEvent`]). A subscriber that attached late
    /// learns the current members from the inputs it sees.
    pub fn subscribe_members(&self) -> broadcast::Receiver<RuntimeData> {
        self.tap_sender(super::turn_audio::MEMBERS_PORT, None)
            .subscribe()
    }

    /// The router saw a member join (its first input, or an explicit join).
    pub fn publish_member_joined(&self, origin: &super::origin::Origin) {
        let event = super::turn_audio::MemberEvent::MemberJoined {
            member: origin.id().to_string(),
            fields: origin.fields().clone(),
            ts_ms: super::turn_audio::now_ms(),
        };
        self.publish_tap(super::turn_audio::MEMBERS_PORT, None, event.to_runtime());
    }

    /// The router saw a member leave.
    pub fn publish_member_left(&self, member: &str) {
        let event = super::turn_audio::MemberEvent::MemberLeft {
            member: member.to_string(),
            ts_ms: super::turn_audio::now_ms(),
        };
        self.publish_tap(super::turn_audio::MEMBERS_PORT, None, event.to_runtime());
    }

    /// The session's record of speech sent, produced and released
    /// (openspec: add-speech-playout-pacing).
    pub fn speech_ledger(&self) -> &super::speech_ledger::SpeechLedger {
        &self.speech_ledger
    }

    /// Publish an `audio_released` report from a transport's audio sender.
    pub fn publish_audio_released(&self, report: AudioReleased) {
        self.speech_ledger
            .released(&report, std::time::Instant::now());
        self.publish_tap(
            MEDIA_PORT,
            None,
            MediaEvent::AudioReleased(report).to_runtime(),
        );
    }

    /// Speak `request.text` through the TTS node `request.node`: the text
    /// enters that node's input tagged with a turn id (generated when not
    /// given) and addressed to `request.to`, so the audio is delivered,
    /// reported (`audio_released`) and flushable like a turn's. Unless
    /// `wait_for_media` is false, the text is held until its listeners are
    /// media-ready, in order with other waiting speech.
    ///
    /// Also reachable from any control client as a publish to
    /// `<node>.in.__speak__` with the request as JSON (`node` then comes
    /// from the address) or a bare text.
    pub async fn speak(&self, mut request: SpeechRequest) -> Result<SpeechAccepted> {
        if request.node.is_empty() {
            return Err(crate::Error::Execution("speech needs a TTS node id".into()));
        }
        let turn_id = match request.turn_id.clone().filter(|id| !id.is_empty()) {
            Some(turn_id) => turn_id,
            None => format!(
                "speak-{}",
                self.media
                    .speech_seq
                    .fetch_add(1, std::sync::atomic::Ordering::Relaxed)
            ),
        };
        request.turn_id = Some(turn_id.clone());
        let queued = {
            let mut pending = self.media.pending_speech.lock();
            // Speech already waiting goes first.
            if request.wait_for_media && (!pending.is_empty() || !self.media.can_hear(&request)) {
                if pending.len() >= super::turn_audio::MAX_PENDING_SPEECH {
                    return Err(crate::Error::Execution(format!(
                        "session {}: too much speech is waiting for media_ready",
                        self.session_id
                    )));
                }
                pending.push_back(request.clone());
                true
            } else {
                false
            }
        };
        if queued {
            // The listeners may have become ready while it was queued.
            self.drain_pending_speech().await;
            let still = self
                .media
                .pending_speech
                .lock()
                .iter()
                .any(|pending| pending.turn_id == request.turn_id);
            return Ok(SpeechAccepted {
                turn_id,
                queued: still,
            });
        }
        self.send_speech(&request).await?;
        Ok(SpeechAccepted {
            turn_id,
            queued: false,
        })
    }

    /// Send waiting speech whose listeners are ready, oldest first. Speech
    /// behind a request that still waits keeps waiting, so order holds.
    async fn drain_pending_speech(&self) {
        let _serial = self.media.drain.lock().await;
        loop {
            let next = {
                let mut pending = self.media.pending_speech.lock();
                match pending.front() {
                    Some(request) if self.media.can_hear(request) => pending.pop_front(),
                    _ => None,
                }
            };
            let Some(request) = next else { break };
            if let Err(error) = self.send_speech(&request).await {
                tracing::warn!(
                    "session {}: queued speech for {:?} not sent: {error}",
                    self.session_id,
                    request.to
                );
            }
        }
    }

    async fn send_speech(&self, request: &SpeechRequest) -> Result<()> {
        use super::data::participant;
        let turn_id = request.turn_id.as_deref().unwrap_or_default();
        // Attributed to the member spoken to (or to the agent when it is for
        // everyone): the router carries these fields to the TTS audio.
        let mut metadata = HashMap::from([
            (
                participant::ID.to_string(),
                request
                    .to
                    .first()
                    .cloned()
                    .unwrap_or_else(|| participant::role::AGENT.to_string()),
            ),
            (
                participant::ROLE.to_string(),
                participant::role::AGENT.to_string(),
            ),
        ]);
        if !request.to.is_empty() {
            metadata.insert(participant::TO.to_string(), request.to.join(","));
        }
        super::turn_audio::TurnTag::new(turn_id, 0).write_to(&mut metadata);
        self.publish_inner(
            &ControlAddress::node_in(&request.node),
            RuntimeData::Text(request.text.clone()),
            None,
            metadata,
        )
        .await
    }

    /// Set a node's runtime execution state.
    ///
    /// Takes effect on the **next** packet the router processes. Callers
    /// that need a happens-before guarantee on an in-flight packet should
    /// coordinate with the data plane separately — this is a best-effort
    /// toggle, not a barrier.
    pub fn set_node_state(&self, node_id: impl Into<String>, state: NodeState) {
        let node_id = node_id.into();
        if let Some(t) = self.telemetry.get() {
            t.set_cached_state(&node_id, state);
        }
        self.node_states.insert(node_id, state);
    }

    /// Reset a node to the default `Enabled` state (removes the override).
    pub fn clear_node_state(&self, node_id: &str) {
        self.node_states.remove(node_id);
        if let Some(t) = self.telemetry.get() {
            t.set_cached_state(node_id, NodeState::Enabled);
        }
    }

    /// Current state for a node. Nodes without an explicit override are
    /// `Enabled`. Called on the router hot path — DashMap lookup is
    /// lock-free.
    pub fn node_state(&self, node_id: &str) -> NodeState {
        self.node_states
            .get(node_id)
            .map(|e| *e.value())
            .unwrap_or(NodeState::Enabled)
    }

    /// Per-attach handle that fires once when the session closes.
    /// Every attach subscribes; dropping the receiver is harmless.
    pub fn close_subscriber(&self) -> broadcast::Receiver<CloseReason> {
        self.close_tx.subscribe()
    }

    /// Called once from `SessionRouter` just before its run-loop returns.
    /// Signals every attach to drain and exit. Idempotent.
    pub fn signal_close(&self, reason: CloseReason) {
        // Pending endpoint calls are cancelled (callers get `cancelled`,
        // hosts get `Cancelled { reason: session_closed }`).
        self.endpoints.close();
        let _ = self.close_tx.send(reason);
    }

    pub fn session_id(&self) -> &str {
        &self.session_id
    }

    pub(crate) fn set_office_observation(&self, state: serde_json::Value) -> Result<()> {
        if state.to_string().len() > 65536 {
            return Err(crate::Error::Execution(
                "office observation exceeds 64 KiB".into(),
            ));
        }
        *self.office_observation.write() = Some(state);
        Ok(())
    }

    pub(crate) fn office_observation(&self) -> Option<serde_json::Value> {
        self.office_observation.read().clone()
    }

    /// Wire the router's input channel so `publish` can reach nodes.
    /// Called once from `SessionRouter::attach_control`.
    pub async fn attach_input_sender(&self, tx: impl Into<super::SessionPacketSender>) {
        let sender = tx.into();
        *self.input_tx.write() = Some(ControlIngress {
            admission: sender.admission(),
            sender: Some(sender),
        });
    }

    /// Release only the internal sender; independent participant handles still
    /// own their input lifetime. Keep admission checks active through draining.
    pub(crate) fn finish_input(&self) {
        if let Some(input) = self.input_tx.write().as_mut() {
            input.sender = None;
        }
    }

    /// Clone the router input sender for transport-level participant joins.
    pub async fn input_sender(&self) -> Option<super::SessionPacketSender> {
        self.input_tx
            .read()
            .as_ref()
            .and_then(|input| input.sender.clone())
    }

    fn admit_external_control(&self, mut data: RuntimeData) -> Result<RuntimeData> {
        if let Some(input) = self.input_tx.read().as_ref() {
            input.admission.admit_payload(&mut data).map_err(|error| {
                crate::Error::Execution(format!(
                    "session {} control ingress buffer budget: {error}",
                    self.session_id
                ))
            })?;
        }
        Ok(data)
    }

    // ─── Client-facing API (driven by `handle_frame`) ──────────────────────

    /// Subscribe to a node's output. Returns a broadcast receiver the
    /// transport layer forwards to the client as `ControlEvent::Tap`.
    pub fn subscribe(&self, addr: &ControlAddress) -> Result<broadcast::Receiver<RuntimeData>> {
        if addr.direction != Direction::Out {
            return Err(crate::Error::Execution(
                "subscribe requires Direction::Out".into(),
            ));
        }
        self._subscribe(addr)
    }

    /// Subscribe to a node's input — bypasses the direction check of
    /// :method:`subscribe`.
    ///
    /// Used for control-plane communication where an external process must
    /// read from a ``.in`` address that the publisher writes to.
    pub fn subscribe_in(&self, addr: &ControlAddress) -> Result<broadcast::Receiver<RuntimeData>> {
        if addr.direction != Direction::In {
            return Err(crate::Error::Execution(
                "subscribe_in requires Direction::In (use subscribe for Direction::Out)".into(),
            ));
        }
        self._subscribe(addr)
    }

    fn _subscribe(&self, addr: &ControlAddress) -> Result<broadcast::Receiver<RuntimeData>> {
        let key: TapKey = (addr.node_id.clone(), addr.port.clone());
        let sender = self
            .taps
            .entry(key)
            .or_insert_with(|| broadcast::channel(DEFAULT_TAP_CAPACITY).0)
            .clone();
        Ok(sender.subscribe())
    }

    /// Subscribe to a node's output with each frame's participant: the id
    /// of the participant whose input produced the frame, as the router
    /// carried it. A transport that may show a subscriber only its own
    /// frames filters on it.
    pub fn subscribe_attributed(
        &self,
        addr: &ControlAddress,
    ) -> Result<broadcast::Receiver<AttributedTap>> {
        if addr.direction != Direction::Out {
            return Err(crate::Error::Execution(
                "subscribe requires Direction::Out".into(),
            ));
        }
        let key: TapKey = (addr.node_id.clone(), addr.port.clone());
        let sender = self
            .attributed_taps
            .entry(key)
            .or_insert_with(|| broadcast::channel(DEFAULT_TAP_CAPACITY).0)
            .clone();
        Ok(sender.subscribe())
    }

    /// Subscribe to the `__system__` topic with replay of retained events.
    ///
    /// Returns a [`SystemEventReceiver`] that yields buffered events
    /// first (in publication order, snapshot taken atomically with the
    /// subscription), then transitions to the live broadcast stream.
    /// Equivalent to calling [`Self::subscribe`] for `__system__.out`
    /// except that the late subscriber sees the retained ring's contents.
    ///
    /// Phase 7 of the warm-session-pool feature.
    pub fn subscribe_system(&self) -> SystemEventReceiver {
        let key: TapKey = ("__system__".to_string(), None);
        // CRITICAL: snapshot and subscribe must be atomic with respect to the
        // publish path. We hold `system_retained` across BOTH the buffer
        // clone and `sender.subscribe()`. `publish_tap` for `__system__`
        // holds the same mutex across BOTH retain-append and broadcast::send.
        // The mutex therefore serializes the two operations:
        //   * publish before subscribe → event in buffered, broadcast precedes
        //     our subscribe (live misses, buffered delivers — once).
        //   * publish after subscribe → event NOT in buffered, broadcast
        //     follows our subscribe (live delivers — once).
        // No third state: a publish during our locked region blocks until we
        // release. Phase 7 of the warm-session-pool feature.
        let sender = self
            .taps
            .entry(key)
            .or_insert_with(|| broadcast::channel(DEFAULT_TAP_CAPACITY).0)
            .clone();
        let (buffered, live) = {
            let buf = self
                .system_retained
                .lock()
                .expect("system_retained mutex poisoned");
            let snapshot = buf.clone();
            let receiver = sender.subscribe();
            (snapshot, receiver)
        };
        SystemEventReceiver { buffered, live }
    }

    /// Set the cap for the `__system__` retained ring buffer. The buffer
    /// is truncated immediately if the new cap is below the current size.
    ///
    /// Setting cap to 0 disables retention; subsequent `__system__` events
    /// are not added to the buffer. Already-buffered events are dropped.
    pub fn set_system_retained_cap(&self, cap: usize) {
        self.system_retained_cap
            .store(cap, std::sync::atomic::Ordering::Relaxed);
        let mut buf = self
            .system_retained
            .lock()
            .expect("system_retained mutex poisoned");
        while buf.len() > cap {
            buf.pop_front();
        }
    }

    /// Register a node's native RPC lane. Returns the invocation receiver
    /// and, when the node declares `__call_reply__`, the serial call-reply
    /// receiver.
    ///
    /// A node whose only declared method is `__call_reply__` (e.g. Python
    /// multiprocess nodes, which answer every other typed-RPC method through
    /// their input path) gets a *call-reply-only* lane: every other
    /// `<node>.in.<method>` RPC publish keeps the legacy input-path routing.
    pub(super) fn register_rpc(
        &self,
        node_id: &str,
        methods: &[remotemedia_traits::rpc::RpcMethod],
    ) -> (
        mpsc::Receiver<RpcInvocation>,
        Option<mpsc::Receiver<CallReplyEnvelope>>,
    ) {
        let (tx, rx) = mpsc::channel(32);
        let declares_reply = methods.iter().any(|m| m.name == CALL_REPLY_METHOD);
        let call_reply_only = declares_reply && methods.iter().all(|m| m.name == CALL_REPLY_METHOD);
        self.rpc_inputs.insert(
            node_id.to_string(),
            RpcLane {
                tx,
                call_reply_only,
            },
        );
        let replies = declares_reply.then(|| {
            let (tx, rx) = mpsc::channel(CALL_REPLY_LANE_CAPACITY);
            self.call_reply_lanes.insert(node_id.to_string(), tx);
            rx
        });
        (rx, replies)
    }

    /// Deliver one endpoint-call reply chunk to `node_id` through its serial
    /// `__call_reply__` lane. Waits for lane capacity (bounded).
    pub(crate) async fn deliver_call_reply(&self, node_id: &str, env: CallReplyEnvelope) -> bool {
        let lane = self
            .call_reply_lanes
            .get(node_id)
            .map(|l| l.value().clone());
        match lane {
            Some(tx) => tx.send(env).await.is_ok(),
            None => false,
        }
    }

    // ─── Client-hosted endpoints ───────────────────────────────────────────

    /// Register `spec` as a client-hosted endpoint. Exclusive: fails with
    /// `already_hosted` unless `takeover` is set, in which case the previous
    /// host's pending calls fail with `responder_gone` and its
    /// [`EndpointHost::next`] returns `None`. Dropping the returned handle
    /// unregisters the endpoint.
    pub fn host_endpoint(
        &self,
        spec: EndpointSpec,
        takeover: bool,
    ) -> std::result::Result<EndpointHost, EndpointError> {
        if self.phase() == SessionPhase::Closing {
            return Err(EndpointError::SessionClosed);
        }
        let host = self
            .endpoints
            .host(spec, takeover, |name| self.is_node_id(name))?;
        self.sync_agent_backed();
        Ok(host)
    }

    /// Whether `name` is a node of this session (descriptor nodes or a node
    /// with a registered RPC lane).
    fn is_node_id(&self, name: &str) -> bool {
        if self.rpc_inputs.contains_key(name) {
            return true;
        }
        self.descriptor
            .read()
            .as_ref()
            .map(|d| d.nodes.iter().any(|n| n.id == name))
            .unwrap_or(false)
    }

    /// Whether a client currently hosts endpoint `name`.
    pub fn has_endpoint(&self, name: &str) -> bool {
        self.endpoints.has(name)
    }

    /// Currently hosted endpoints.
    pub fn endpoints(&self) -> Vec<EndpointInfo> {
        self.endpoints.list()
    }

    /// Presence changes (`{name, hosted}`) from now on.
    pub fn watch_endpoints(&self) -> broadcast::Receiver<EndpointPresence> {
        self.endpoints.watch()
    }

    /// Call a method on a hosted endpoint on behalf of `caller_node`. Never
    /// blocks; failures (`no_responder`, `overloaded`, …) arrive as the
    /// stream's terminal chunk. A request with `cancel: true` cancels the
    /// caller's in-flight call with the same `corr_id` and returns an empty
    /// stream.
    pub fn call_endpoint(&self, caller_node: &str, req: CallRequestEnvelope) -> EndpointCallStream {
        let stream = self.endpoints.call(caller_node, req);
        self.sync_agent_backed();
        stream
    }

    /// Cancel `caller_node`'s in-flight call `corr_id` (host receives
    /// `Cancelled { reason: caller }`; a later reply counts as late).
    pub fn cancel_endpoint_call(&self, caller_node: &str, corr_id: &str) {
        self.endpoints
            .cancel_call(caller_node, corr_id, CancelReason::Caller);
    }

    /// Per-endpoint, per-method call telemetry. Latency percentiles are
    /// included only when `histograms` is true.
    pub fn endpoint_telemetry(&self, histograms: bool) -> Vec<crate::telemetry::EndpointTelemetry> {
        self.endpoints.telemetry(histograms)
    }

    /// Whether this session's results depend on an agent (see
    /// [`SessionSummary::agent_backed`]).
    pub fn agent_backed(&self) -> bool {
        self.agent_backed.load(std::sync::atomic::Ordering::Relaxed)
    }

    /// Flag the session as agent-backed (e.g. a chat node targets an agent
    /// gateway). Announces `Updated` the first time.
    pub fn mark_agent_backed(&self) {
        if self.agent_backed() {
            return;
        }
        self.mutate_and_announce(|this| {
            this.agent_backed
                .store(true, std::sync::atomic::Ordering::Relaxed);
        });
    }

    fn sync_agent_backed(&self) {
        if self.endpoints.agent_hit() && !self.agent_backed() {
            self.mark_agent_backed();
        }
    }

    /// An RPC-shaped publish (`{corr_id, …}` on `<endpoint>.in.<method>`)
    /// to a hosted endpoint becomes an endpoint call (Hermes compatibility).
    ///
    /// * Caller identity: the payload's `node_id` (Hermes requests carry
    ///   it), else the publishing control attachment.
    /// * Arguments: `args`/`kwargs` when present (typed-RPC shape), else the
    ///   remaining payload fields as kwargs (Hermes shape).
    /// * Deadline: `deadline_ms`, else `timeout_ms`, else 30 s.
    /// * Replies use the typed-RPC reply shape `{corr_id, kind, data}`
    ///   (errors also carry the machine-readable `error` kind). They go to
    ///   `<node_id>.out.__reply__` unwrapped when the payload names a
    ///   `node_id` (what Hermes hosts publish today), else to
    ///   `<endpoint>.out.__reply__` wrapped as a `__reply__` aux envelope
    ///   (the typed-RPC client convention).
    fn publish_rpc_to_endpoint(
        &self,
        endpoint: &str,
        method: &str,
        payload: &serde_json::Value,
        caller: Option<RpcCaller>,
    ) -> Result<()> {
        let obj = payload
            .as_object()
            .ok_or_else(|| crate::Error::Execution("RPC payload must be an object".into()))?;
        let corr_value = obj
            .get("corr_id")
            .cloned()
            .unwrap_or(serde_json::Value::Null);
        let corr = match &corr_value {
            serde_json::Value::String(s) => s.clone(),
            serde_json::Value::Number(n) => n.to_string(),
            _ => {
                return Err(crate::Error::Execution(
                    "invalid RPC correlation: corr_id must be a string or integer".into(),
                ))
            }
        };
        let reply_node = obj
            .get("node_id")
            .and_then(|v| v.as_str())
            .filter(|s| !s.is_empty())
            .map(str::to_owned);
        let caller_key = match (&reply_node, &caller) {
            (Some(node), _) => node.clone(),
            (None, Some(c)) => format!("__control__#{}", c.id),
            (None, None) => "__control__".to_string(),
        };
        if method.ends_with(".__cancel__") {
            self.cancel_endpoint_call(&caller_key, &corr);
            return Ok(());
        }
        let mut req = CallRequestEnvelope::new(endpoint, method, corr.clone());
        let typed = obj.contains_key("args") || obj.contains_key("kwargs");
        if typed {
            if let Some(args) = obj.get("args").and_then(|a| a.as_array()) {
                req.args = args.clone();
            }
            if let Some(kwargs) = obj.get("kwargs").and_then(|k| k.as_object()) {
                req.kwargs = kwargs.clone();
            }
        } else {
            req.kwargs = obj
                .iter()
                .filter(|(k, _)| k.as_str() != "corr_id")
                .map(|(k, v)| (k.clone(), v.clone()))
                .collect();
        }
        if let Some(ms) = obj
            .get("deadline_ms")
            .or_else(|| obj.get("timeout_ms"))
            .and_then(|v| v.as_u64())
        {
            req.deadline_ms = ms;
        }
        req.hold_ms = obj.get("hold_ms").and_then(|v| v.as_u64());
        req.route_hint = obj
            .get("route_hint")
            .and_then(|v| v.as_str())
            .map(str::to_owned);
        req.adapter_hint = obj
            .get("adapter_hint")
            .and_then(|v| v.as_str())
            .map(str::to_owned);

        let (tap, wrap) = match &reply_node {
            Some(node) => (self.tap_sender(node, Some("__reply__")), false),
            None => (self.tap_sender(endpoint, Some("__reply__")), true),
        };
        let handle = tokio::runtime::Handle::try_current().map_err(|_| {
            crate::Error::Execution("endpoint call requires a tokio runtime".into())
        })?;
        let mut stream = self.call_endpoint(&caller_key, req);
        let mut caller = caller;
        handle.spawn(async move {
            loop {
                let env = tokio::select! {
                    biased;
                    _ = caller_scope_closed(&mut caller) => return,
                    env = stream.recv() => env,
                };
                let Some(env) = env else { return };
                let reply = typed_rpc_reply(&corr_value, &env);
                let data = if wrap {
                    wrap_aux_port("__reply__", RuntimeData::Json(reply))
                } else {
                    RuntimeData::Json(reply)
                };
                let _ = tap.send(data);
                if env.is_terminal() {
                    return;
                }
            }
        });
        Ok(())
    }

    fn tap_sender(&self, node_id: &str, port: Option<&str>) -> broadcast::Sender<RuntimeData> {
        let key: TapKey = (node_id.to_string(), port.map(|s| s.to_string()));
        self.taps
            .entry(key)
            .or_insert_with(|| broadcast::channel(DEFAULT_TAP_CAPACITY).0)
            .clone()
    }

    pub(super) fn publish_rpc_reply(&self, node_id: &str, data: RuntimeData) -> Result<()> {
        let key = (node_id.to_string(), Some("__reply__".to_string()));
        let tap = self
            .taps
            .get(&key)
            .ok_or_else(|| crate::Error::Execution("RPC reply subscriber closed".into()))?;
        tap.send(data.into_shared())
            .map_err(|_| crate::Error::Execution("RPC reply subscriber closed".into()))?;
        Ok(())
    }

    /// Inject data into a node's input port.
    ///
    /// When `addr.port` is `Some(port_name)` — i.e. the client is writing
    /// to an auxiliary input rail, not the node's main input — the payload
    /// is wrapped in an envelope so the node can distinguish aux-channel
    /// input from main-channel input:
    ///
    /// ```json
    /// {
    ///   "__aux_port__": "context",
    ///   "payload": <original payload, recursive>
    /// }
    /// ```
    ///
    /// Nodes that care about aux ports (e.g. an LLM reading a `context`
    /// rail) inspect the envelope in their `.process()`. Nodes that don't
    /// care can treat the envelope as opaque and ignore it, or unwrap
    /// `payload` to get the original shape.
    ///
    /// `addr.port == None` means the main rail — payload is forwarded
    /// unchanged, preserving the existing wire behavior.
    pub async fn publish(&self, addr: &ControlAddress, data: RuntimeData) -> Result<()> {
        self.publish_inner(addr, data, None, HashMap::new()).await
    }

    /// Publish from a control attachment. Its RPCs end when the scope closes;
    /// media injection and session lifetime retain their existing behavior.
    pub async fn publish_scoped(
        &self,
        addr: &ControlAddress,
        data: RuntimeData,
        scope: &RpcCallScope,
    ) -> Result<()> {
        self.publish_inner(addr, data, Some(scope.caller()), HashMap::new())
            .await
    }

    /// [`Self::publish_scoped`] with transport metadata for the injected
    /// frame, e.g. the `participant.*` fields of the attach that published it
    /// (openspec: add-multi-participant-sessions). The router attributes the
    /// frame, and everything it produces, to that participant.
    pub async fn publish_scoped_with_metadata(
        &self,
        addr: &ControlAddress,
        data: RuntimeData,
        scope: &RpcCallScope,
        metadata: HashMap<String, String>,
    ) -> Result<()> {
        self.publish_inner(addr, data, Some(scope.caller()), metadata)
            .await
    }

    async fn publish_inner(
        &self,
        addr: &ControlAddress,
        data: RuntimeData,
        caller: Option<RpcCaller>,
        metadata: HashMap<String, String>,
    ) -> Result<()> {
        if addr.direction != Direction::In {
            return Err(crate::Error::Execution(
                "publish requires Direction::In".into(),
            ));
        }
        // `<tts>.in.__speak__`: speech through that node (see `speak`).
        if addr.port.as_deref() == Some(SPEAK_PORT) {
            let mut request: SpeechRequest = match &data {
                RuntimeData::Json(payload) => serde_json::from_value(payload.clone())
                    .map_err(|e| crate::Error::Execution(format!("invalid speech request: {e}")))?,
                RuntimeData::Text(text) => SpeechRequest {
                    node: String::new(),
                    text: text.clone(),
                    to: Vec::new(),
                    turn_id: None,
                    wait_for_media: true,
                },
                other => {
                    return Err(crate::Error::Execution(format!(
                        "a speech request is JSON or text, not {}",
                        other.data_type()
                    )))
                }
            };
            request.node = addr.node_id.clone();
            // Boxed: `speak` publishes the text through this function.
            return Box::pin(self.speak(request)).await.map(|_| ());
        }
        // RPC-shaped publishes to a client-hosted endpoint become endpoint
        // calls (host-only delivery, presence, deadlines). Unhosted ids keep
        // the legacy behavior below.
        if let (Some(port), RuntimeData::Json(payload)) = (&addr.port, &data) {
            if payload.get("corr_id").is_some() && self.endpoints.has(&addr.node_id) {
                return self.publish_rpc_to_endpoint(&addr.node_id, port, payload, caller);
            }
        }
        // Dedicated native RPC bypasses the media/router ingress queues entirely.
        if let (Some(port), RuntimeData::Json(payload)) = (&addr.port, &data) {
            if payload.get("corr_id").is_some() {
                let rpc = self.rpc_inputs.get(&addr.node_id).and_then(|entry| {
                    let lane = entry.value();
                    let base = port.strip_suffix(".__cancel__").unwrap_or(port);
                    // A call-reply-only lane carries nothing but runtime-
                    // delivered `__call_reply__`; other methods keep the
                    // input path the node's own dispatcher relies on.
                    (!lane.call_reply_only || base == CALL_REPLY_METHOD).then(|| lane.tx.clone())
                });
                if rpc.is_some() && port == CALL_REPLY_METHOD {
                    return Err(crate::Error::Execution(
                        "__call_reply__ is reserved for runtime-delivered endpoint replies".into(),
                    ));
                }
                if let Some(tx) = rpc {
                    serde_json::from_value::<remotemedia_traits::rpc::RpcId>(
                        payload["corr_id"].clone(),
                    )
                    .map_err(|e| {
                        crate::Error::Execution(format!("invalid RPC correlation: {e}"))
                    })?;
                    return tx
                        .try_send(RpcInvocation {
                            method: port.clone(),
                            data,
                            caller,
                        })
                        .map_err(|e| {
                            crate::Error::Execution(format!("RPC input unavailable: {e}"))
                        });
                }
            }
        }
        let tx = {
            let binding = self.input_tx.read();
            let input = binding.as_ref().ok_or_else(|| {
                crate::Error::Execution("session control not yet attached to router".into())
            })?;
            input.sender.clone().ok_or_else(|| {
                crate::Error::Execution("session control input is complete".into())
            })?
        };

        let payload = tx.control_payload(addr.port.as_deref(), data, &self.transport_copies)?;

        let packet = DataPacket {
            data: payload,
            from_node: format!("__control__:{}", self.session_id),
            to_node: Some(addr.node_id.clone()),
            session_id: self.session_id.clone(),
            sequence: self
                .inject_seq
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed),
            sub_sequence: 0,
            metadata,
        };
        tx.send(packet).await.map_err(|error| {
            crate::Error::Execution(format!("session {} ingress: {error}", self.session_id))
        })
    }

    /// Publish data to a ``.out`` address — bypasses the direction check of
    /// :method:`publish`.
    ///
    /// Used for control-plane communication where an external process must
    /// write to a ``.out`` address that a subscriber reads from.
    pub async fn publish_out(&self, addr: &ControlAddress, data: RuntimeData) -> Result<()> {
        if addr.direction != Direction::Out {
            return Err(crate::Error::Execution(
                "publish_out requires Direction::Out (use publish for Direction::In)".into(),
            ));
        }
        // Write to the tap (broadcast channel) for this node/port.
        let data = self.admit_external_control(data)?;
        self.publish_tap(&addr.node_id, addr.port.as_deref(), data);
        Ok(())
    }

    /// Install an intercept for a node's output port. The returned
    /// `events_rx` is handed to the transport to forward
    /// `InterceptRequest`s to the client.
    pub fn intercept(
        &self,
        addr: &ControlAddress,
        deadline: Option<Duration>,
    ) -> Result<mpsc::Receiver<ControlEvent>> {
        if addr.direction != Direction::Out {
            return Err(crate::Error::Execution(
                "intercept requires Direction::Out".into(),
            ));
        }
        let key: InterceptKey = (addr.node_id.clone(), addr.port.clone());
        let (events_tx, events_rx) = mpsc::channel(DEFAULT_TAP_CAPACITY);
        let slot = Arc::new(InterceptSlot {
            events_tx,
            deadline: deadline.unwrap_or(DEFAULT_INTERCEPT_DEADLINE),
            next_correlation: std::sync::atomic::AtomicU64::new(0),
            pending: DashMap::new(),
        });
        if self.intercepts.insert(key, slot).is_some() {
            tracing::warn!(
                session = %self.session_id,
                node = %addr.node_id,
                "replaced existing intercept"
            );
        }
        Ok(events_rx)
    }

    pub fn remove_intercept(&self, addr: &ControlAddress) {
        let key: InterceptKey = (addr.node_id.clone(), addr.port.clone());
        self.intercepts.remove(&key);
    }

    /// Complete a pending intercept. Called by the transport when the
    /// client sends an `InterceptReply` frame.
    /// A rejected replacement leaves the pending intercept open for retry, Pass
    /// or Drop until its original deadline. No unadmitted buffer is delivered.
    pub fn complete_intercept(
        &self,
        correlation_id: u64,
        decision: InterceptDecision,
    ) -> Result<()> {
        // We don't know which (node,port) owns this correlation_id without
        // searching — intercepts are few, so a linear scan is fine.
        for entry in self.intercepts.iter() {
            if let dashmap::mapref::entry::Entry::Occupied(pending) =
                entry.value().pending.entry(correlation_id)
            {
                let decision = match decision {
                    InterceptDecision::Replace(data) => {
                        InterceptDecision::Replace(self.admit_external_control(data)?)
                    }
                    other => other,
                };
                let tx = pending.remove();
                return tx
                    .send(decision)
                    .map_err(|_| crate::Error::Execution("intercept receiver closed".into()));
            }
        }
        Ok(())
    }

    /// Dispatch a client-originated frame. This is the single entry point the
    /// transport layer calls; it returns any event stream the frame opens
    /// (for Subscribe/Intercept) wrapped in `FrameOutcome`.
    pub async fn handle_frame(&self, frame: ControlFrame) -> Result<FrameOutcome> {
        match frame {
            ControlFrame::Subscribe(addr) => {
                let rx = self.subscribe(&addr)?;
                Ok(FrameOutcome::Tap(rx))
            }
            ControlFrame::Unsubscribe(addr) => {
                // Receivers are reclaimed when the transport drops its
                // broadcast::Receiver; nothing to actively cancel here.
                let _ = addr;
                Ok(FrameOutcome::Done)
            }
            ControlFrame::Publish { addr, data } => {
                self.publish(&addr, data).await?;
                Ok(FrameOutcome::Done)
            }
            ControlFrame::Intercept { addr, deadline } => {
                let rx = self.intercept(&addr, deadline)?;
                Ok(FrameOutcome::Intercept(rx))
            }
            ControlFrame::RemoveIntercept(addr) => {
                self.remove_intercept(&addr);
                Ok(FrameOutcome::Done)
            }
            ControlFrame::InterceptReply {
                correlation_id,
                decision,
            } => {
                self.complete_intercept(correlation_id, decision)?;
                Ok(FrameOutcome::Done)
            }
            ControlFrame::SetNodeState { node_id, state } => {
                self.set_node_state(node_id, state);
                Ok(FrameOutcome::Done)
            }
            ControlFrame::ClearNodeState { node_id } => {
                self.clear_node_state(&node_id);
                Ok(FrameOutcome::Done)
            }
        }
    }

    /// Publish a frame to a node's tap WITHOUT sending it through the
    /// data-path. This is the side channel nodes use to emit
    /// control-plane events (e.g. `turn_state` envelopes from the
    /// `ConversationCoordinatorNode`) that clients subscribed to
    /// `<node>.out` should see but that must NOT reach the
    /// downstream consumer. `broadcast::Sender::send` is sync so the
    /// method stays sync; callers can invoke from any context
    /// including the middle of a sync `process_streaming`.
    ///
    /// Ensures the tap sender exists so the broadcast ring captures
    /// the event even if no subscriber has attached yet — the first
    /// late subscriber then sees whatever's still in the buffer.
    pub fn publish_tap(&self, node_id: &str, port: Option<&str>, data: RuntimeData) {
        let key: TapKey = (node_id.to_string(), port.map(|s| s.to_string()));
        let sender = self
            .taps
            .entry(key)
            .or_insert_with(|| broadcast::channel(DEFAULT_TAP_CAPACITY).0)
            .clone();
        self.publish_tap_inner(node_id, port, data, sender);
    }

    /// Returns the live subscriber count on `(node_id, port)`. `0` when
    /// no broadcast channel has been created yet **or** when all
    /// subscribers have dropped. Cheap (one shard lookup +
    /// `Sender::receiver_count` which is an atomic load).
    ///
    /// Producers that pay a non-trivial serialization cost (e.g. the
    /// `__perf__` flush task building JSON) gate on this so an idle
    /// session with no HUD attached pays nothing past the in-process
    /// HDR-histogram aggregation. The retain-latest `__system__` ring
    /// must NOT use this — late subscribers replay missed events from
    /// the ring buffer.
    pub fn tap_receiver_count(&self, node_id: &str, port: Option<&str>) -> usize {
        let key: TapKey = (node_id.to_string(), port.map(|s| s.to_string()));
        self.taps
            .get(&key)
            .map(|s| s.value().receiver_count())
            .unwrap_or(0)
    }

    fn publish_tap_inner(
        &self,
        node_id: &str,
        port: Option<&str>,
        data: RuntimeData,
        sender: broadcast::Sender<RuntimeData>,
    ) {
        let data = data.into_shared();
        if node_id == "__system__" && port.is_none() {
            // CRITICAL: hold `system_retained` across both retain-append AND
            // broadcast::send so a concurrent subscribe_system either sees this
            // event in its snapshot OR is registered before our broadcast fires.
            // broadcast::send is non-blocking (slow subscribers lag rather than
            // block the publisher), so the lock-hold time stays in microseconds.
            // Phase 7 of the warm-session-pool feature.
            let cap = self
                .system_retained_cap
                .load(std::sync::atomic::Ordering::Relaxed);
            let mut buf = self
                .system_retained
                .lock()
                .expect("system_retained mutex poisoned");
            if cap > 0 {
                buf.push_back(data.clone());
                while buf.len() > cap {
                    buf.pop_front();
                }
            }
            let _ = sender.send(data);
            // lock drops at end of scope
        } else {
            let _ = sender.send(data);
        }
    }

    // ─── Capability transient channel ───────────────────────────────────────
    //
    // Spec: `node-runtime-context` capability transient channel. Producers
    // are transports (e.g. WebRTC `ServerPeer` post-SDP); consumers are
    // nodes whose `on_capability_update` is invoked by the session router
    // when an update lands on an address the node is subscribed to.
    //
    // Address scheme: `<medium>:<stream_id>` (e.g. `"video:default"`,
    // `"audio:default"`). Retain-latest: late subscribers immediately see
    // the current value.

    /// Publish (or re-publish) a `MediaCapabilities` value to `addr`.
    /// Stores under retain-latest semantics — subsequent
    /// [`Self::current_capability`] calls return this value until
    /// overwritten by a newer publish. Live subscribers receive the new
    /// value via their broadcast channel.
    pub fn publish_capability(&self, addr: &str, caps: crate::capabilities::MediaCapabilities) {
        let entry = self
            .capabilities
            .entry(addr.to_string())
            .or_insert_with(CapabilityEntry::new);
        *entry.value.write() = Some(caps.clone());
        // Slow subscribers receive `Lagged`; we never block the publisher.
        let _ = entry.tx.send(caps);
    }

    /// Read the latest published capability for `addr`, or `None` if no
    /// publisher has emitted yet. Atomic load against the per-address
    /// retain-latest cache; never blocks. Safe to call from any context
    /// (sync or async, hot or cold path).
    ///
    /// `NodeRuntimeContext::capability` writes through to a per-(node,
    /// session) cache populated by the default `on_capability_update`,
    /// so most node code reads via `ctx.capability(addr)` rather than
    /// going through the bus directly.
    pub fn current_capability(&self, addr: &str) -> Option<crate::capabilities::MediaCapabilities> {
        self.capabilities
            .get(addr)
            .and_then(|e| e.value.read().clone())
    }

    /// Subscribe to capability updates on `addr`. The returned receiver
    /// fires on every subsequent [`Self::publish_capability`]. **Does not
    /// replay** the current retained value — callers that need it should
    /// call [`Self::current_capability`] after subscribing to seed their
    /// state. (Subscribe-then-load is race-free against later publishes
    /// because the lookup happens after the subscriber is registered.)
    ///
    /// The session router uses this in its connection-graph walk at
    /// session start to wire each node to the streams it terminates into.
    pub fn subscribe_capability(
        &self,
        addr: &str,
    ) -> broadcast::Receiver<crate::capabilities::MediaCapabilities> {
        let entry = self
            .capabilities
            .entry(addr.to_string())
            .or_insert_with(CapabilityEntry::new);
        entry.tx.subscribe()
    }

    // ─── Media-clock transient channel (pacing-domains spec, Phase 5.1/5.2) ─

    /// Publish one media-clock tick to `addr` (e.g. `"audio:default"`,
    /// `"video:default"`). Producers call this once per outbound RTP
    /// frame from the WebRTC sender path. Slow subscribers see
    /// `Lagged`; the publisher never blocks. No-op if no subscriber
    /// has registered yet (the broadcast channel is created lazily on
    /// first subscribe).
    pub fn publish_media_clock(&self, addr: &str, clock: MediaClock) {
        if let Some(entry) = self.media_clocks.get(addr) {
            let _ = entry.send(clock);
        }
    }

    /// Subscribe to the media-clock stream on `addr`. Each subsequent
    /// [`Self::publish_media_clock`] fires an event. Late subscribers
    /// do **not** replay missed ticks — media_clock is a discrete
    /// event stream, not a retain-latest state snapshot.
    ///
    /// The broadcast channel is created lazily on first subscribe so
    /// publishers without subscribers don't allocate. Returns
    /// `RecvError::Closed` to subscribers when the producer calls
    /// [`Self::stop_media_clock`] (peer disconnect, sender shutdown);
    /// the wire pacer interprets this as a clean shutdown signal.
    pub fn subscribe_media_clock(&self, addr: &str) -> broadcast::Receiver<MediaClock> {
        let entry = self
            .media_clocks
            .entry(addr.to_string())
            .or_insert_with(|| broadcast::channel(MEDIA_CLOCK_CAPACITY).0);
        entry.subscribe()
    }

    /// Signal that the producer at `addr` has stopped emitting ticks.
    /// Closes the broadcast channel so subscribers see `RecvError::Closed`
    /// on the next `recv()`. Idempotent — calling on an already-stopped
    /// or never-published address is a no-op.
    ///
    /// Producers call this on graceful shutdown (peer disconnect, sender
    /// teardown) so wire-bound pacers exit cleanly. Phase 5.9.
    pub fn stop_media_clock(&self, addr: &str) {
        // Removing the entry from the DashMap drops the broadcast::Sender,
        // which closes all receivers' channels. Existing receivers
        // observe `RecvError::Closed` on their next `recv()`.
        self.media_clocks.remove(addr);
    }

    // ─── Router-facing API (called from SessionRouter::process_input) ──────

    /// Called by the router after a node produces an output, before the
    /// output is stored for downstream routing. Returns the (possibly
    /// replaced) data, or `None` if the intercept asked to drop it.
    ///
    /// Fans out to tap subscribers as a side effect.
    pub async fn on_node_output(
        &self,
        node_id: &str,
        port: Option<&str>,
        data: RuntimeData,
    ) -> Option<RuntimeData> {
        self.on_node_output_from(node_id, port, data, None).await
    }

    /// [`Self::on_node_output`] with the id of the participant whose input
    /// produced the output, for [`Self::subscribe_attributed`].
    pub async fn on_node_output_from(
        &self,
        node_id: &str,
        port: Option<&str>,
        data: RuntimeData,
        participant: Option<&str>,
    ) -> Option<RuntimeData> {
        let data = data.into_shared();
        let port_owned = port.map(|s| s.to_string());

        if !self.attributed_taps.is_empty() {
            let who: Option<Arc<str>> = participant.map(Arc::from);
            let key: TapKey = (node_id.to_string(), port_owned.clone());
            if let Some(tap) = self.attributed_taps.get(&key) {
                let _ = tap.send((who.clone(), data.clone()));
            }
            if let Some(aux) = aux_port_of(&data) {
                if Some(aux.as_str()) != port_owned.as_deref() {
                    let aux_key: TapKey = (node_id.to_string(), Some(aux));
                    if let Some(tap) = self.attributed_taps.get(&aux_key) {
                        let _ = tap.send((who, data.clone()));
                    }
                }
            }
        }

        // 1. Broadcast to tap subscribers (fire-and-forget; slow subs lag).
        let tap_key: TapKey = (node_id.to_string(), port_owned.clone());
        if let Some(tap) = self.taps.get(&tap_key) {
            let _ = tap.send(data.clone());
        }

        // 1b. Aux-port dual broadcast.
        //
        // If `data` carries an `__aux_port__` envelope (typed-RPC reply
        // frame, `context`/`barge_in` aux-port emissions, etc.), ALSO
        // broadcast to the (`node_id`, `Some(aux_port)`) tap so
        // subscribers using `subscribe("<node>.out.<aux_port>")` see
        // their frames. The caller-supplied `port` parameter is always
        // `None` for normal node outputs (see
        // `session_router::spawn_node_pipeline`), so without this branch
        // every aux-port-tagged frame would land only on the catch-all
        // tap. This is what makes typed RPC work end-to-end against
        // both the in-host multiprocess executor and loadable cdylib
        // plugins — the routing key lives inside the frame, not in
        // the caller's argument.
        //
        // The catch-all tap above still receives the same frame so
        // `subscribe("<node>.out")` callers (port=None) keep their
        // current behaviour. The aux-port tap is additive.
        if let Some(aux) = aux_port_of(&data) {
            if Some(aux.as_str()) != port_owned.as_deref() {
                let aux_key: TapKey = (node_id.to_string(), Some(aux));
                if let Some(tap) = self.taps.get(&aux_key) {
                    let _ = tap.send(data.clone());
                }
            }
        }

        // 2. If an intercept is installed, ask the client and wait (bounded).
        let intercept = self.intercepts.get(&tap_key).map(|r| r.value().clone());
        let Some(slot) = intercept else {
            return Some(data);
        };

        let correlation_id = slot
            .next_correlation
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let (reply_tx, reply_rx) = oneshot::channel();
        slot.pending.insert(correlation_id, reply_tx);

        let request = ControlEvent::InterceptRequest {
            addr: ControlAddress {
                node_id: node_id.to_string(),
                port: port_owned,
                direction: Direction::Out,
            },
            correlation_id,
            data: data.clone(),
        };

        // If the event channel is full or closed, we fall through to Pass so
        // the data plane never stalls on a wedged control plane.
        if slot.events_tx.try_send(request).is_err() {
            slot.pending.remove(&correlation_id);
            tracing::warn!(
                session = %self.session_id,
                node = %node_id,
                "intercept event channel saturated; passing through"
            );
            return Some(data);
        }

        match tokio::time::timeout(slot.deadline, reply_rx).await {
            Ok(Ok(InterceptDecision::Pass)) => Some(data),
            Ok(Ok(InterceptDecision::Replace(replacement))) => Some(replacement.into_shared()),
            Ok(Ok(InterceptDecision::Drop)) => None,
            Ok(Err(_canceled)) => {
                tracing::warn!(
                    session = %self.session_id,
                    node = %node_id,
                    "intercept reply channel dropped; passing through"
                );
                Some(data)
            }
            Err(_elapsed) => {
                slot.pending.remove(&correlation_id);
                tracing::warn!(
                    session = %self.session_id,
                    node = %node_id,
                    deadline_ms = slot.deadline.as_millis() as u64,
                    "intercept deadline exceeded; passing through"
                );
                Some(data)
            }
        }
    }
}

/// Return type of [`SessionControl::handle_frame`]. The transport layer
/// decides how to ferry streams (broadcast receiver / mpsc receiver) back
/// to the client over its wire protocol.
pub enum FrameOutcome {
    Done,
    Tap(broadcast::Receiver<RuntimeData>),
    Intercept(mpsc::Receiver<ControlEvent>),
}

// ────────────────────────────────────────────────────────────────────────────
// Process-wide registry
// ────────────────────────────────────────────────────────────────────────────

/// Process-wide registry of active session controls. The control-plane
/// transport (gRPC/WebSocket handler) looks up a `SessionControl` here by
/// `session_id` after the client sends its `Attach(session_id)` frame.
///
/// The `PipelineExecutor` is the natural owner of this bus; `create_session`
/// inserts, `terminate_session` removes.
pub struct SessionControlBus {
    sessions: DashMap<String, Arc<SessionControl>>,
    lifecycle: Arc<LifecycleHub>,
}

impl Default for SessionControlBus {
    fn default() -> Self {
        let (tx, _) = broadcast::channel(LIFECYCLE_CAPACITY);
        Self {
            sessions: DashMap::new(),
            lifecycle: Arc::new(LifecycleHub {
                tx,
                lock: parking_lot::Mutex::new(()),
            }),
        }
    }
}

impl SessionControlBus {
    pub fn new() -> Arc<Self> {
        Arc::new(Self::default())
    }

    /// Register a new session. Typically called by the executor right after
    /// `SessionRouter::new`. Announces `Created` to watchers.
    pub fn register(&self, control: Arc<SessionControl>) {
        let _guard = self.lifecycle.lock.lock();
        *control.lifecycle.write() = Some(self.lifecycle.clone());
        let summary = control.summary();
        self.sessions.insert(control.session_id.clone(), control);
        let _ = self
            .lifecycle
            .tx
            .send(SessionLifecycleEvent::Created { session: summary });
    }

    /// Remove a session (on shutdown / termination). All active subscribers
    /// drop their receivers naturally. Announces `Closed`.
    pub fn unregister(&self, session_id: &str) {
        self.unregister_with(session_id, None);
    }

    /// Like [`Self::unregister`] but records why the session closed (e.g. an
    /// initialization error) in the `Closed` event.
    pub fn unregister_with(&self, session_id: &str, reason: Option<String>) {
        let _guard = self.lifecycle.lock.lock();
        if let Some((_, control)) = self.sessions.remove(session_id) {
            control.phase.store(
                SessionPhase::Closing.as_u8(),
                std::sync::atomic::Ordering::Relaxed,
            );
            *control.lifecycle.write() = None;
            let ts_ms = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map(|d| d.as_millis() as u64)
                .unwrap_or(0);
            let _ = self.lifecycle.tx.send(SessionLifecycleEvent::Closed {
                session_id: session_id.to_string(),
                reason,
                ts_ms,
            });
        }
    }

    /// Summaries of every registered session, oldest first.
    pub fn list(&self) -> Vec<SessionSummary> {
        let mut out: Vec<SessionSummary> =
            self.sessions.iter().map(|e| e.value().summary()).collect();
        out.sort_by(|a, b| {
            a.created_at_ms
                .cmp(&b.created_at_ms)
                .then_with(|| a.session_id.cmp(&b.session_id))
        });
        out
    }

    /// Atomic snapshot + live lifecycle stream. Every session is reported
    /// exactly once: either in the snapshot or as a later `Created`. On
    /// `RecvError::Lagged` the caller should re-`list()`.
    pub fn watch(
        &self,
    ) -> (
        Vec<SessionSummary>,
        broadcast::Receiver<SessionLifecycleEvent>,
    ) {
        let _guard = self.lifecycle.lock.lock();
        let rx = self.lifecycle.tx.subscribe();
        (self.list(), rx)
    }

    /// Number of registered sessions.
    pub fn len(&self) -> usize {
        self.sessions.len()
    }

    pub fn is_empty(&self) -> bool {
        self.sessions.is_empty()
    }

    /// Look up a session's control handle. Transport handler calls this
    /// once per client `Attach` and caches the Arc for the connection's
    /// lifetime.
    pub fn get(&self, session_id: &str) -> Option<Arc<SessionControl>> {
        self.sessions.get(session_id).map(|e| e.value().clone())
    }

    /// Install `bus` as the process-wide singleton if none is set yet.
    /// First-writer-wins: later calls from secondary executors (typical
    /// only in multi-executor tests) silently no-op. Regular single-
    /// executor deployments install their bus here once.
    ///
    /// Also installs the `plugin-sdk` control-message hook (when the
    /// `python-source-plugin` feature is enabled) so runtime
    /// `PROGRESS:` / `PUBLISH:` traffic from Python source-plugin
    /// subprocesses (e.g. LFM2-Audio blip events, in-`initialize()`
    /// progress) is routed to this bus instead of being dropped.
    /// Idempotent and best-effort: a second install attempt
    /// (multi-executor tests) returns the boxed hook from
    /// `install_control_message_hook` which we just discard.
    ///
    /// MUST be called from inside a tokio runtime — we capture
    /// `Handle::current()` so the hook can spawn router publishes
    /// from the plugin-sdk IPC OS thread (which has no TLS runtime).
    /// Panics if invoked outside any runtime; callers that legitimately
    /// install from a sync context should use `install_global_no_hook`.
    pub fn install_global(bus: Arc<Self>) {
        let _ = GLOBAL_BUS.set(bus);
        #[cfg(feature = "python-source-plugin")]
        {
            // Capture the host's runtime handle so the control-message
            // hook can fire `ctrl.publish(...).await` even when called
            // from plugin-sdk's std::thread::spawn IPC worker (which
            // has no `tokio::runtime::Handle` in TLS).
            let rt_handle = tokio::runtime::Handle::try_current().ok();
            if rt_handle.is_none() {
                tracing::warn!(
                    "SessionControlBus::install_global was called outside a tokio runtime — \
                     plugin-sdk PUBLISH messages will be dropped. Call from inside the runtime."
                );
            }
            let _ = remotemedia_plugin_sdk::control_hook::install_control_message_hook(Box::new(
                move |session_id: &str, node_id: &str, bytes: &[u8]| {
                    handle_plugin_control_message(rt_handle.as_ref(), session_id, node_id, bytes);
                },
            ));
        }
    }
}

/// Dispatch a single runtime control-message payload from a Python
/// source-plugin subprocess. Recognised prefixes mirror the in-tree
/// multiprocess executor (`PROGRESS:` / `PUBLISH:`); unknown payloads
/// are dropped silently. See
/// `crates/core/src/python/multiprocess/multiprocess_executor.rs::handle_runtime_control_message`
/// for the canonical wire format definitions.
#[cfg(feature = "python-source-plugin")]
fn handle_plugin_control_message(
    rt_handle: Option<&tokio::runtime::Handle>,
    session_id: &str,
    node_id: &str,
    bytes: &[u8],
) {
    let preview = std::str::from_utf8(bytes)
        .map(|s| s.chars().take(160).collect::<String>())
        .unwrap_or_else(|_| format!("<{} non-utf8 bytes>", bytes.len()));
    tracing::info!(
        "[plugin-ctrl] handle_plugin_control_message node={} session={} payload={:?}",
        node_id,
        session_id,
        preview
    );

    let Some(bus) = global_bus() else {
        tracing::warn!(
            "[plugin-ctrl] node {} payload dropped — no global SessionControlBus installed",
            node_id
        );
        return;
    };
    let Some(ctrl) = bus.get(session_id) else {
        tracing::warn!(
            "[plugin-ctrl] node {} payload dropped — no SessionControl for session {}",
            node_id,
            session_id
        );
        return;
    };

    if bytes.starts_with(b"PROGRESS:") {
        let json_str = std::str::from_utf8(&bytes[9..]).unwrap_or("{}");
        let Ok(json) = serde_json::from_str::<serde_json::Value>(json_str) else {
            tracing::warn!(
                "[plugin-ctrl] node {} PROGRESS: payload was not valid JSON: {:?}",
                node_id,
                json_str
            );
            return;
        };
        let ts = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_millis() as u64)
            .unwrap_or(0);
        let status = json
            .get("status")
            .and_then(|v| v.as_str())
            .unwrap_or("loading");
        let message = json.get("message").and_then(|v| v.as_str()).unwrap_or("");
        tracing::info!(
            "[{}] Plugin node {} runtime progress: {} - {}",
            session_id,
            node_id,
            status,
            message
        );
        ctrl.publish_tap(
            "__system__",
            None,
            crate::data::RuntimeData::Json(serde_json::json!({
                "kind": "loading",
                "status": status,
                "node": node_id,
                "message": message,
                "ts_ms": ts,
            })),
        );
    } else if bytes.starts_with(b"PUBLISH:") {
        let json_str = std::str::from_utf8(&bytes[8..]).unwrap_or("{}");
        let Ok(json) = serde_json::from_str::<serde_json::Value>(json_str) else {
            tracing::warn!(
                "[plugin-ctrl] node {} PUBLISH: payload was not valid JSON: {:?}",
                node_id,
                json_str
            );
            return;
        };
        let target = match json.get("target").and_then(|v| v.as_str()) {
            Some(t) if !t.is_empty() => t.to_string(),
            _ => return,
        };
        let port = match json.get("port").and_then(|v| v.as_str()) {
            Some(p) if !p.is_empty() => p.to_string(),
            _ => return,
        };
        let payload = json
            .get("payload")
            .cloned()
            .unwrap_or(serde_json::Value::Null);
        let addr = ControlAddress::node_in(target.clone()).with_port(port.clone());
        let data = crate::data::RuntimeData::Json(payload);

        // Hook runs on plugin-sdk's IPC OS thread, which has no tokio
        // runtime in TLS. Get the current Handle if we're inside one
        // (typical for a server) and spawn there; otherwise drop the
        // publish and log. Spawning rather than block_on avoids stalling
        // the IPC thread on a slow router send.
        let publish_target = format!("{}.in.{}", target, port);
        tracing::info!(
            "[plugin-ctrl] node {} PUBLISH -> {} (spawning router send)",
            node_id,
            publish_target
        );
        // Prefer the runtime handle captured at install time (the
        // plugin-sdk IPC OS thread has no `Handle::current()`), fall
        // back to `try_current` for in-runtime callers (tests).
        let handle = rt_handle
            .cloned()
            .or_else(|| tokio::runtime::Handle::try_current().ok());
        match handle {
            Some(handle) => {
                let node_id_owned = node_id.to_string();
                handle.spawn(async move {
                    match ctrl.publish(&addr, data).await {
                        Ok(()) => tracing::info!(
                            "[plugin-ctrl] node {} PUBLISH -> {} delivered",
                            node_id_owned,
                            publish_target
                        ),
                        Err(e) => tracing::warn!(
                            "[plugin-ctrl] node {} PUBLISH -> {} failed: {}",
                            node_id_owned,
                            publish_target,
                            e
                        ),
                    }
                });
            }
            None => {
                tracing::warn!(
                    "[plugin-ctrl] node {} PUBLISH -> {} dropped — no tokio runtime captured at install_global nor available via try_current",
                    node_id, publish_target
                );
            }
        }
    } else {
        tracing::debug!(
            "[plugin-ctrl] node {} unknown payload prefix — dropping",
            node_id
        );
    }
}

static GLOBAL_BUS: std::sync::OnceLock<Arc<SessionControlBus>> = std::sync::OnceLock::new();

/// Get the process-wide [`SessionControlBus`] if one has been installed.
///
/// Returns `None` until `PipelineExecutor::new` / `with_config` has run
/// once in this process. Rust nodes that need to publish to another
/// node's aux port (e.g. `ConversationCoordinatorNode` firing
/// `llm.in.barge_in` on a user-barge) look themselves up via
/// `global_bus()?.get(session_id)?.publish(...)`.
///
/// Intentionally permissive about missing state — nodes that reach for
/// the bus before an executor exists just degrade to a no-op (the
/// client-side barge-in fanout is the fallback), so a wrong test setup
/// doesn't panic the data plane.
pub fn global_bus() -> Option<Arc<SessionControlBus>> {
    GLOBAL_BUS.get().cloned()
}

// ────────────────────────────────────────────────────────────────────────────
// Integration hook for SessionRouter
// ────────────────────────────────────────────────────────────────────────────
//
// Adding the bus to the existing router requires two small edits to
// session_router.rs. They are written out here rather than applied, so you
// can review before I touch that file.
//
// 1.  Field + setter on `SessionRouter`:
//
//         control: Option<Arc<SessionControl>>,
//
//     and:
//
//         pub async fn attach_control(&mut self, control: Arc<SessionControl>) {
//             control
//                 .attach_input_sender(self.input_tx.clone().expect("pre-run"))
//                 .await;
//             self.control = Some(control);
//         }
//
// 2.  One hook inside `process_input`, after the node's outputs are
//     collected and before they're stored for downstream routing:
//
//         let node_outputs = node_outputs_ref.lock().unwrap().clone();
//         let node_outputs = if let Some(ctrl) = &self.control {
//             let mut filtered = Vec::with_capacity(node_outputs.len());
//             for out in node_outputs {
//                 if let Some(kept) = ctrl.on_node_output(node_id, None, out).await {
//                     filtered.push(kept);
//                 }
//             }
//             filtered
//         } else {
//             node_outputs
//         };
//         all_node_outputs.insert(node_id.clone(), node_outputs);
//
//     (Once typed output ports land, replace `None` with the actual port
//     name the node wrote to.)
//
// 3.  Inject path is already handled: publish() pushes a `DataPacket` with
//     `to_node = addr.node_id` into the router's existing input channel,
//     which process_input already respects (see `packet.to_node` branch).
//     The only missing field is `port` on DataPacket for aux-input routing;
//     adding it is backwards compatible (Option<String>, default None).

// ────────────────────────────────────────────────────────────────────────────
// Tests
// ────────────────────────────────────────────────────────────────────────────

#[cfg(test)]
#[path = "session_media_tests.rs"]
mod media_tests;

#[cfg(test)]
#[path = "session_control_input_tests.rs"]
mod input_completion_tests;

#[cfg(test)]
mod tests {
    use super::*;

    fn text(s: &str) -> RuntimeData {
        RuntimeData::Text(s.to_string())
    }

    #[tokio::test]
    async fn tap_receives_node_outputs() {
        let ctrl = SessionControl::new("sess-1");
        let addr = ControlAddress::node_out("whisper");
        let mut rx = ctrl.subscribe(&addr).unwrap();

        let kept = ctrl.on_node_output("whisper", None, text("hello")).await;
        assert!(kept.is_some());

        let got = rx.recv().await.unwrap();
        match got {
            RuntimeData::Text(s) => assert_eq!(s, "hello"),
            _ => panic!("wrong type"),
        }
    }

    #[tokio::test]
    async fn intercept_replace_mutates_downstream() {
        let ctrl = SessionControl::new("sess-1");
        let addr = ControlAddress::node_out("llm");
        let mut events = ctrl
            .intercept(&addr, Some(Duration::from_millis(200)))
            .unwrap();

        // Spawn the data-plane side.
        let ctrl_dp = ctrl.clone();
        let data_task =
            tokio::spawn(async move { ctrl_dp.on_node_output("llm", None, text("raw")).await });

        // Receive the intercept request and reply with Replace.
        let ev = events.recv().await.unwrap();
        let ControlEvent::InterceptRequest { correlation_id, .. } = ev else {
            panic!("expected InterceptRequest");
        };
        ctrl.complete_intercept(correlation_id, InterceptDecision::Replace(text("redacted")))
            .unwrap();

        let out = data_task.await.unwrap().unwrap();
        match out {
            RuntimeData::Text(s) => assert_eq!(s, "redacted"),
            _ => panic!("wrong type"),
        }
    }

    #[tokio::test]
    async fn intercept_deadline_passes_through() {
        let ctrl = SessionControl::new("sess-1");
        let addr = ControlAddress::node_out("llm");
        let _events = ctrl
            .intercept(&addr, Some(Duration::from_millis(20)))
            .unwrap();
        // No reply — deadline should fire and the frame passes through.
        let out = ctrl.on_node_output("llm", None, text("x")).await.unwrap();
        match out {
            RuntimeData::Text(s) => assert_eq!(s, "x"),
            _ => panic!("wrong type"),
        }
    }

    #[tokio::test]
    async fn publish_without_router_errors_cleanly() {
        let ctrl = SessionControl::new("sess-1");
        let addr = ControlAddress::node_in("llm").with_port("context");
        let err = ctrl.publish(&addr, text("doc")).await.unwrap_err();
        assert!(err.to_string().contains("not yet attached"));
    }

    #[tokio::test]
    async fn bus_registry_lookup() {
        let bus = SessionControlBus::new();
        let ctrl = SessionControl::new("sess-A");
        bus.register(ctrl.clone());

        assert!(bus.get("sess-A").is_some());
        assert!(bus.get("missing").is_none());

        bus.unregister("sess-A");
        assert!(bus.get("sess-A").is_none());
    }

    fn caps_audio(rate: u32) -> crate::capabilities::MediaCapabilities {
        use crate::capabilities::{
            AudioConstraints, AudioSampleFormat, ConstraintValue, MediaCapabilities,
            MediaConstraints,
        };
        MediaCapabilities::with_input(MediaConstraints::Audio(AudioConstraints {
            sample_rate: Some(ConstraintValue::Exact(rate)),
            channels: Some(ConstraintValue::Exact(1)),
            format: Some(ConstraintValue::Exact(AudioSampleFormat::F32)),
        }))
    }

    /// `current_capability` returns `None` before any publish, then the
    /// most recent value, replaced atomically on republish.
    #[test]
    fn capability_retain_latest_round_trip() {
        let ctrl = SessionControl::new("sess-1");
        assert!(ctrl.current_capability("audio:default").is_none());

        ctrl.publish_capability("audio:default", caps_audio(48_000));
        assert!(ctrl.current_capability("audio:default").is_some());

        ctrl.publish_capability("audio:default", caps_audio(16_000));
        let observed = ctrl.current_capability("audio:default").expect("populated");
        // Cheapest stable check — MediaCapabilities doesn't impl PartialEq
        // across all inner enums.
        let dbg = format!("{:?}", observed);
        assert!(
            dbg.contains("16000"),
            "expected the latest publish: {}",
            dbg
        );
    }

    /// Live subscribers see every publish. New subscribers register lazily
    /// (the entry is created on first publish or subscribe), so the order
    /// of `subscribe()` vs `publish_capability()` matters only for the
    /// first event — the retained value is always reachable via
    /// `current_capability`.
    #[tokio::test]
    async fn capability_live_subscriber_receives_publishes() {
        let ctrl = SessionControl::new("sess-2");
        let mut rx = ctrl.subscribe_capability("video:default");

        ctrl.publish_capability("video:default", caps_audio(60));
        let got = tokio::time::timeout(std::time::Duration::from_millis(100), rx.recv())
            .await
            .expect("timed out")
            .expect("rx not closed");
        assert!(format!("{:?}", got).contains("60"));
    }

    /// Late subscriber (registered after the publish) does not replay the
    /// retained value via the broadcast channel — but
    /// `current_capability` returns it. This is the documented contract:
    /// subscribers seed via `current_capability`, then receive deltas.
    #[tokio::test]
    async fn capability_late_subscriber_seeds_via_current() {
        let ctrl = SessionControl::new("sess-3");
        ctrl.publish_capability("audio:default", caps_audio(48_000));

        // Late subscriber.
        let mut rx = ctrl.subscribe_capability("audio:default");

        // No publish since subscribe → broadcast channel has nothing.
        let immediate = tokio::time::timeout(std::time::Duration::from_millis(20), rx.recv()).await;
        assert!(immediate.is_err(), "broadcast should not replay");

        // Retained value still reachable via current_capability.
        assert!(ctrl.current_capability("audio:default").is_some());

        // New publish reaches the live subscriber.
        ctrl.publish_capability("audio:default", caps_audio(16_000));
        let got = tokio::time::timeout(std::time::Duration::from_millis(100), rx.recv())
            .await
            .expect("timed out")
            .expect("rx not closed");
        assert!(format!("{:?}", got).contains("16000"));
    }

    fn json_event(label: &str) -> RuntimeData {
        RuntimeData::Json(serde_json::json!({ "status": label }))
    }

    #[tokio::test]
    async fn subscribe_system_replays_retained_events() {
        let control = SessionControl::new("test");
        control.publish_tap("__system__", None, json_event("loading_a"));
        control.publish_tap("__system__", None, json_event("loading_b"));
        control.publish_tap("__system__", None, json_event("loading_c"));

        let mut rx = control.subscribe_system();
        let a = rx.recv().await.unwrap();
        let b = rx.recv().await.unwrap();
        let c = rx.recv().await.unwrap();

        // Order matches publication order.
        match (a, b, c) {
            (RuntimeData::Json(va), RuntimeData::Json(vb), RuntimeData::Json(vc)) => {
                assert_eq!(va["status"], "loading_a");
                assert_eq!(vb["status"], "loading_b");
                assert_eq!(vc["status"], "loading_c");
            }
            _ => panic!("expected three Json events"),
        }
    }

    #[tokio::test]
    async fn subscribe_system_yields_buffered_then_live() {
        let control = SessionControl::new("test");
        control.publish_tap("__system__", None, json_event("buffered"));

        let mut rx = control.subscribe_system();

        // Live event published AFTER subscribe.
        control.publish_tap("__system__", None, json_event("live"));

        let buffered = rx.recv().await.unwrap();
        let live = rx.recv().await.unwrap();
        match (buffered, live) {
            (RuntimeData::Json(vb), RuntimeData::Json(vl)) => {
                assert_eq!(vb["status"], "buffered");
                assert_eq!(vl["status"], "live");
            }
            _ => panic!("expected Json events"),
        }
    }

    #[tokio::test]
    async fn buffer_overflow_drops_oldest() {
        let control = SessionControl::new("test");
        control.set_system_retained_cap(3);

        for i in 0..5 {
            control.publish_tap("__system__", None, json_event(&format!("event_{i}")));
        }

        let mut rx = control.subscribe_system();
        let mut got = Vec::new();
        for _ in 0..3 {
            let RuntimeData::Json(v) = rx.recv().await.unwrap() else {
                panic!("expected Json")
            };
            got.push(v["status"].as_str().unwrap().to_string());
        }
        assert_eq!(
            got,
            vec![
                "event_2".to_string(),
                "event_3".to_string(),
                "event_4".to_string()
            ]
        );
    }

    #[tokio::test]
    async fn cap_zero_disables_retention() {
        let control = SessionControl::new("test");
        control.set_system_retained_cap(0);
        control.publish_tap("__system__", None, json_event("dropped_a"));
        control.publish_tap("__system__", None, json_event("dropped_b"));

        let mut rx = control.subscribe_system();

        // No buffered events. The next recv awaits a live event;
        // wrap in a short timeout to avoid hanging the test.
        let next = tokio::time::timeout(std::time::Duration::from_millis(50), rx.recv()).await;
        assert!(next.is_err(), "expected no buffered events when cap=0");

        // Live events still flow.
        control.publish_tap("__system__", None, json_event("live"));
        let live = tokio::time::timeout(std::time::Duration::from_millis(500), rx.recv())
            .await
            .expect("live event should arrive within 500ms")
            .unwrap();
        if let RuntimeData::Json(v) = live {
            assert_eq!(v["status"], "live");
        } else {
            panic!("expected Json");
        }
    }

    #[tokio::test]
    async fn non_system_topics_are_not_buffered() {
        let control = SessionControl::new("test");
        control.publish_tap("audio_node", None, json_event("audio_event"));

        // The `__system__` retained buffer must be empty.
        let buffered = control.system_retained.lock().unwrap().clone();
        assert!(
            buffered.is_empty(),
            "non-__system__ topics should not be retained"
        );

        // The `audio_node.out` broadcast still works (existing semantics
        // unchanged — late subscribers miss the event).
        let addr = ControlAddress::node_out("audio_node");
        let mut rx = control.subscribe(&addr).unwrap();

        // Publish a NEW event after subscribing.
        control.publish_tap("audio_node", None, json_event("new"));
        let got = tokio::time::timeout(std::time::Duration::from_millis(500), rx.recv())
            .await
            .expect("event should arrive within 500ms")
            .unwrap();
        if let RuntimeData::Json(v) = got {
            assert_eq!(v["status"], "new");
        } else {
            panic!("expected Json");
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn mid_stream_subscriber_sees_every_concurrent_event() {
        use std::collections::HashSet;

        // Regression for the snapshot↔subscribe race in `subscribe_system`.
        // Pre-fix, that function dropped `system_retained` between cloning
        // the retained buffer and calling `sender.subscribe()`, and pre-fix
        // `publish_tap` dropped the mutex between the retain-append and
        // the broadcast. A `publish_tap` running fully in the subscriber's
        // snapshot↔subscribe window landed in retained AFTER the snapshot
        // AND broadcast BEFORE the live receiver registered — invisible on
        // both paths. Post-fix, the mutex is held across BOTH halves of
        // `publish_tap` and BOTH halves of `subscribe_system`, so the two
        // operations strictly serialize: every event is either in the
        // subscriber's `buffered` snapshot OR delivered to its live
        // receiver, never neither.
        //
        // The previous regression test only asserted on a post-publish
        // retained-snapshot subscriber, which pre-fix code already
        // handled correctly. This test exercises the live-receive path:
        // a single mid-stream subscriber registers BEFORE the publisher
        // starts and drains its receiver throughout the publisher's run,
        // asserting every event was observed via either the buffered
        // snapshot or the live broadcast.
        let ctrl = SessionControl::new("race");
        const N: usize = 200;

        // Subscriber spawns FIRST so it'll race the publisher. Subscribes
        // once, drains until it sees the sentinel "done" event.
        let sub_ctrl = ctrl.clone();
        let sub_task = tokio::spawn(async move {
            let mut rx = sub_ctrl.subscribe_system();
            let mut seen: HashSet<String> = HashSet::new();
            let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(5);
            loop {
                let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
                if remaining.is_zero() {
                    break;
                }
                match tokio::time::timeout(remaining, rx.recv()).await {
                    Ok(Some(RuntimeData::Json(v))) => {
                        let s = v["status"].as_str().unwrap_or("").to_string();
                        if s == "done" {
                            break;
                        }
                        seen.insert(s);
                    }
                    Ok(Some(_)) => {}
                    Ok(None) | Err(_) => break,
                }
            }
            seen
        });

        // Yield once so the subscriber actually registers before the
        // publisher starts; otherwise the entire publish stream could
        // land purely in retained (which the pre-fix code handled
        // correctly — no race exposure on the live-receive path).
        tokio::task::yield_now().await;

        // Publisher fires N events with yields to encourage interleaving.
        // Each yield gives the runtime a chance to context-switch into
        // the subscriber's snapshot↔subscribe window (pre-fix), the exact
        // window this regression test targets.
        let pub_ctrl = ctrl.clone();
        let pub_task = tokio::spawn(async move {
            for i in 0..N {
                pub_ctrl.publish_tap("__system__", None, json_event(&format!("e{i}")));
                tokio::task::yield_now().await;
            }
            // Sentinel so the subscriber stops draining cleanly.
            pub_ctrl.publish_tap("__system__", None, json_event("done"));
        });

        pub_task.await.unwrap();
        let seen = sub_task.await.unwrap();

        let expected: HashSet<String> = (0..N).map(|i| format!("e{i}")).collect();
        let missing: Vec<&String> = expected.difference(&seen).collect();
        assert!(
            missing.is_empty(),
            "mid-stream subscriber lost {} of {N} events under contention: {:?}",
            missing.len(),
            missing,
        );
    }
}

#[cfg(test)]
mod discovery_tests {
    use super::*;

    #[test]
    fn register_list_unregister_emit_lifecycle() {
        let bus = SessionControlBus::new();
        let (initial, mut rx) = bus.watch();
        assert!(initial.is_empty());

        let a = SessionControl::new("a");
        bus.register(a.clone());
        match rx.try_recv().unwrap() {
            SessionLifecycleEvent::Created { session } => {
                assert_eq!(session.session_id, "a");
                assert_eq!(session.phase, SessionPhase::Initializing);
            }
            other => panic!("expected created, got {other:?}"),
        }

        a.set_transport_info("webrtc", Some("peer-1".into()));
        a.set_phase(SessionPhase::Active);
        let mut updates = 0;
        while let Ok(ev) = rx.try_recv() {
            if let SessionLifecycleEvent::Updated { session } = ev {
                updates += 1;
                assert_eq!(session.transport.as_deref(), Some("webrtc"));
            }
        }
        assert_eq!(updates, 2);
        // Setting the same phase again is a no-op.
        a.set_phase(SessionPhase::Active);
        assert!(rx.try_recv().is_err());

        let listed = bus.list();
        assert_eq!(listed.len(), 1);
        assert_eq!(listed[0].phase, SessionPhase::Active);
        assert_eq!(listed[0].origin.as_deref(), Some("peer-1"));

        bus.unregister_with("a", Some("init failed: boom".into()));
        match rx.try_recv().unwrap() {
            SessionLifecycleEvent::Closed {
                session_id, reason, ..
            } => {
                assert_eq!(session_id, "a");
                assert_eq!(reason.as_deref(), Some("init failed: boom"));
            }
            other => panic!("expected closed, got {other:?}"),
        }
        assert!(bus.list().is_empty());
        // Unregistered controls no longer announce.
        a.set_phase(SessionPhase::Closing);
        assert!(rx.try_recv().is_err());
        // Unknown session: no event.
        bus.unregister("nope");
        assert!(rx.try_recv().is_err());
    }

    #[test]
    fn lifecycle_events_serialize_with_event_tag() {
        let ev = SessionLifecycleEvent::Closed {
            session_id: "s".into(),
            reason: None,
            ts_ms: 1,
        };
        let v = serde_json::to_value(&ev).unwrap();
        assert_eq!(v["event"], "closed");
        let back: SessionLifecycleEvent = serde_json::from_value(v).unwrap();
        assert_eq!(back, ev);
    }

    #[test]
    fn watch_never_misses_or_duplicates_concurrent_registrations() {
        const N: usize = 1000;
        let bus = SessionControlBus::new();
        let barrier = Arc::new(std::sync::Barrier::new(5));
        let mut writers = Vec::new();
        for t in 0..4 {
            let bus = bus.clone();
            let barrier = barrier.clone();
            writers.push(std::thread::spawn(move || {
                barrier.wait();
                for i in 0..N / 4 {
                    bus.register(SessionControl::new(format!("s-{t}-{i}")));
                }
            }));
        }
        barrier.wait();
        // Watch while registrations are in flight.
        std::thread::sleep(std::time::Duration::from_micros(200));
        let (snapshot, mut rx) = bus.watch();
        for w in writers {
            w.join().unwrap();
        }
        let mut seen: std::collections::HashMap<String, usize> =
            snapshot.into_iter().map(|s| (s.session_id, 1)).collect();
        loop {
            match rx.try_recv() {
                Ok(SessionLifecycleEvent::Created { session }) => {
                    *seen.entry(session.session_id).or_default() += 1;
                }
                Ok(_) => {}
                Err(broadcast::error::TryRecvError::Empty) => break,
                Err(broadcast::error::TryRecvError::Lagged(n)) => {
                    panic!("lagged by {n}; capacity too small for test")
                }
                Err(e) => panic!("{e:?}"),
            }
        }
        assert_eq!(seen.len(), N, "every session seen");
        assert!(seen.values().all(|&c| c == 1), "no duplicates");
    }

    #[test]
    fn node_state_changes_mirror_into_telemetry_cache() {
        use crate::executor::{PipelineGraph, SchedulerConfig, StreamingScheduler};
        use crate::manifest::{Manifest, NodeManifest};
        let m = Manifest {
            nodes: vec![NodeManifest {
                id: "n".into(),
                node_type: "X".into(),
                ..Default::default()
            }],
            ..Default::default()
        };
        let g = PipelineGraph::from_manifest(&m).unwrap();
        let reg = crate::nodes::StreamingNodeRegistry::new();
        let d = crate::telemetry::SessionDescriptor::build("s", &m, &g, &reg, Default::default());
        let tel = Arc::new(crate::telemetry::SessionTelemetry::new(
            &d,
            Arc::new(StreamingScheduler::new(SchedulerConfig::default())),
            Arc::new(crate::transport::perf_aggregator::PerfAggregator::new(
                "s".into(),
                false,
                1000,
            )),
        ));
        let ctrl = SessionControl::new("s");
        // State set before telemetry is attached is synced on attach.
        ctrl.set_node_state("n", NodeState::Disabled);
        ctrl.set_telemetry(tel.clone());
        assert_eq!(tel.node(0).node_state(), NodeState::Disabled);
        ctrl.set_node_state("n", NodeState::Bypass);
        assert_eq!(tel.node(0).node_state(), NodeState::Bypass);
        ctrl.clear_node_state("n");
        assert_eq!(tel.node(0).node_state(), NodeState::Enabled);
        assert!(ctrl.summary().has_telemetry);
    }

    fn legacy_audio(fill: f32) -> (RuntimeData, *const f32) {
        let samples = vec![fill; 32];
        let address = samples.as_ptr();
        let data = RuntimeData::Audio {
            samples: crate::data::AudioSamples::Vec(samples),
            sample_rate: 16_000,
            channels: 1,
            stream_id: None,
            timestamp_us: None,
            arrival_ts_us: None,
            metadata: None,
        };
        (data, address)
    }

    fn shared_at(data: &RuntimeData, expected: *const f32) {
        let RuntimeData::Audio { samples, .. } = data else {
            panic!("expected audio");
        };
        assert!(!matches!(samples, crate::data::AudioSamples::Vec(_)));
        assert_eq!(
            samples.as_ptr(),
            expected,
            "control path copied the samples"
        );
    }

    #[tokio::test]
    async fn intercept_pass_and_replace_retain_promoted_owners() {
        let ctrl = SessionControl::new("sess-identity");
        let addr = ControlAddress::node_out("tts");
        let mut tap = ctrl.subscribe(&addr).unwrap();
        let mut events = ctrl.intercept(&addr, Some(Duration::from_secs(2))).unwrap();
        for replace in [false, true] {
            let (data, original) = legacy_audio(0.5);
            let ctrl_dp = ctrl.clone();
            let task = tokio::spawn(async move { ctrl_dp.on_node_output("tts", None, data).await });
            let ControlEvent::InterceptRequest {
                correlation_id,
                data: requested,
                ..
            } = events.recv().await.unwrap()
            else {
                panic!("expected InterceptRequest");
            };
            shared_at(&requested, original);
            shared_at(&tap.recv().await.unwrap(), original);
            let (replacement, replaced) = legacy_audio(0.75);
            let (decision, expected) = if replace {
                (InterceptDecision::Replace(replacement), replaced)
            } else {
                (InterceptDecision::Pass, original)
            };
            ctrl.complete_intercept(correlation_id, decision).unwrap();
            let forwarded = task.await.unwrap().expect("not dropped");
            shared_at(&forwarded, expected);
            // The client's request copy and the forwarded owner coexist.
            shared_at(&requested, original);
        }
    }

    #[tokio::test]
    async fn system_and_rpc_reply_broadcasts_promote_legacy_audio() {
        let ctrl = SessionControl::new("sess-broadcast");
        let mut system = ctrl
            .subscribe(&ControlAddress::node_out(SYSTEM_PORT))
            .unwrap();
        let mut second = ctrl
            .subscribe(&ControlAddress::node_out(SYSTEM_PORT))
            .unwrap();
        let (data, original) = legacy_audio(0.25);
        ctrl.publish_system_ephemeral(data);
        shared_at(&system.recv().await.unwrap(), original);
        shared_at(&second.recv().await.unwrap(), original);

        let reply = ControlAddress {
            node_id: "tts".into(),
            port: Some("__reply__".into()),
            direction: Direction::Out,
        };
        let mut replies = ctrl.subscribe(&reply).unwrap();
        let (data, original) = legacy_audio(0.125);
        ctrl.publish_rpc_reply("tts", data).unwrap();
        shared_at(&replies.recv().await.unwrap(), original);
    }
}
