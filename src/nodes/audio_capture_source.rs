//! `AudioCaptureSource` — a gated, wall-paced audio capture node.
//!
//! This is the SDK-side realization of the Steam Deck PTT microphone:
//! it owns an exclusive host capture device (PulseAudio `parec` by
//! default) and follows a `CaptureGate` lifecycle. The device is held
//! only while the node is `Open` or `Muted`; a `Closed`/`Disabled` node
//! releases the device entirely so a warm, parked session holds no
//! microphone. See `openspec/changes/add-gated-audio-source-node`.
//!
//! Capture is delegated to an injectable [`CaptureBackend`] so the node
//! is testable without host audio hardware and so the default transport
//! (`parec`) can be swapped for a native libpulse/cpal backend later
//! without touching the gating logic.

use crate::data::RuntimeData;
use crate::nodes::{CaptureGate, NodeGateState, PacingNature, StreamingNode};
use crate::Error;
use async_trait::async_trait;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Mutex as StdMutex;
use tokio::sync::Mutex;

use remotemedia_traits::runtime_context::{InitializeContextRead, NodeRuntimeContextRead};
use remotemedia_types::{AudioSamples, RuntimeData as RtData};

/// Configuration for [`AudioCaptureSource`].
#[derive(Clone, Debug)]
pub struct AudioCaptureConfig {
    /// Wall-clock capture rate in Hz (one tick == one chunk emission).
    pub rate_hz: u32,
    /// Capture sample rate requested from the host (e.g. 16000).
    pub sample_rate: u32,
    /// Channels (1 = mono, matching whisper's expectation).
    pub channels: u32,
    /// Host source device / monitor name passed to `parec`. `None`
    /// captures the default source.
    pub source_name: Option<String>,
    /// Chunk size per tick, in samples (per channel). At 16 kHz / 100 Hz
    /// that's 160 samples; the adapter historically used a similar
    /// chunking.
    pub chunk_samples: usize,
    /// Backend selection.
    pub backend: CaptureBackendKind,
}

impl Default for AudioCaptureConfig {
    fn default() -> Self {
        Self {
            rate_hz: 100,
            sample_rate: 16_000,
            channels: 1,
            source_name: None,
            chunk_samples: 160,
            backend: CaptureBackendKind::Parec,
        }
    }
}

impl AudioCaptureConfig {
    /// Parse from node params. Missing keys fall back to defaults.
    pub fn from_params(params: &serde_json::Value) -> Self {
        let mut cfg = Self::default();
        if let Some(v) = params.get("rate_hz").and_then(|v| v.as_u64()) {
            cfg.rate_hz = v as u32;
        }
        if let Some(v) = params.get("sample_rate").and_then(|v| v.as_u64()) {
            cfg.sample_rate = v as u32;
        }
        if let Some(v) = params.get("channels").and_then(|v| v.as_u64()) {
            cfg.channels = v as u32;
        }
        if let Some(v) = params.get("source_name").and_then(|v| v.as_str()) {
            cfg.source_name = Some(v.to_string());
        }
        if let Some(v) = params.get("chunk_samples").and_then(|v| v.as_u64()) {
            cfg.chunk_samples = v as usize;
        }
        if let Some(v) = params.get("backend").and_then(|v| v.as_str()) {
            cfg.backend = match v {
                "fake" => CaptureBackendKind::Fake,
                _ => CaptureBackendKind::Parec,
            };
        }
        cfg
    }
}

/// Which capture transport to use.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CaptureBackendKind {
    /// Spawn `parec` and read raw float samples from its stdout.
    Parec,
    /// In-memory synthetic source — used by tests; produces silence.
    Fake,
}

/// Errors a [`CaptureBackend`] can surface during acquire/release/read.
#[derive(Debug, thiserror::Error)]
pub enum CaptureError {
    #[error("capture backend failed to acquire device: {0}")]
    Acquire(String),
    #[error("capture backend read failed: {0}")]
    Read(String),
}

/// A host audio capture device, owned exclusively by one node.
///
/// The trait is intentionally minimal: the router calls [`open`] on a
/// gate open and [`close`] on a gate close. Reads happen inside
/// [`StreamingNode::tick`].
pub trait CaptureBackend: Send + Sync {
    /// Acquire the host device. Must return an error rather than a
    /// silently dead source if acquisition fails.
    fn open(&mut self) -> Result<(), CaptureError>;
    /// Release the host device. Safe to call when already closed.
    fn close(&mut self) -> Result<(), CaptureError>;
    /// Pull up to `max_samples` of interleaved f32 samples. Returns the
    /// number actually read. May block briefly; the pacer budget bounds
    /// tick duration.
    fn read(&mut self, buf: &mut [f32], max_samples: usize) -> Result<usize, CaptureError>;
}

/// `parec`-backed capture. Spawns the process once on [`open`] and reads
/// its raw float stdout in [`read`].
pub struct ParecBackend {
    config: AudioCaptureConfig,
    child: Option<std::process::Child>,
    reader: Option<std::process::ChildStdout>,
}

impl ParecBackend {
    pub fn new(config: AudioCaptureConfig) -> Self {
        Self {
            config,
            child: None,
            reader: None,
        }
    }
}

impl CaptureBackend for ParecBackend {
    fn open(&mut self) -> Result<(), CaptureError> {
        if self.child.is_some() {
            return Ok(());
        }
        let mut cmd = std::process::Command::new("parec");
        cmd.arg("--format=float32le")
            .arg("--rate")
            .arg(self.config.sample_rate.to_string())
            .arg("--channels")
            .arg(self.config.channels.to_string())
            .arg("--raw")
            .stdout(std::process::Stdio::piped())
            .stderr(std::process::Stdio::null());
        if let Some(name) = &self.config.source_name {
            cmd.arg(name.clone());
        }
        let mut child = cmd
            .spawn()
            .map_err(|e| CaptureError::Acquire(format!("spawn parec: {e}")))?;
        let stdout = child
            .stdout
            .take()
            .ok_or_else(|| CaptureError::Acquire("parec stdout unavailable".into()))?;
        self.reader = Some(stdout);
        self.child = Some(child);
        Ok(())
    }

    fn close(&mut self) -> Result<(), CaptureError> {
        if let Some(mut child) = self.child.take() {
            let _ = child.kill();
            let _ = child.wait();
        }
        self.reader = None;
        Ok(())
    }

    fn read(&mut self, buf: &mut [f32], max_samples: usize) -> Result<usize, CaptureError> {
        use std::io::Read;
        let Some(stdout) = self.reader.as_mut() else {
            return Err(CaptureError::Read("parec not open".into()));
        };
        let want = max_samples.min(buf.len());
        // f32le -> 4 bytes per sample.
        let mut bytes = vec![0u8; want * 4];
        let mut filled = 0;
        while filled < bytes.len() {
            match stdout.read(&mut bytes[filled..]) {
                Ok(0) => break, // EOF — device gone.
                Ok(n) => filled += n,
                Err(e) => return Err(CaptureError::Read(format!("parec read: {e}"))),
            }
        }
        let samples = filled / 4;
        for i in 0..samples {
            let b = &bytes[i * 4..i * 4 + 4];
            buf[i] = f32::from_le_bytes([b[0], b[1], b[2], b[3]]);
        }
        Ok(samples)
    }
}

/// In-memory synthetic backend. Produces silence; used for tests so we
/// can exercise the gating path without host audio hardware.
pub struct FakeBackend {
    open: bool,
    emitted: usize,
}

impl FakeBackend {
    pub fn new() -> Self {
        Self {
            open: false,
            emitted: 0,
        }
    }
}

impl Default for FakeBackend {
    fn default() -> Self {
        Self::new()
    }
}

impl CaptureBackend for FakeBackend {
    fn open(&mut self) -> Result<(), CaptureError> {
        self.open = true;
        Ok(())
    }
    fn close(&mut self) -> Result<(), CaptureError> {
        self.open = false;
        Ok(())
    }
    fn read(&mut self, buf: &mut [f32], max_samples: usize) -> Result<usize, CaptureError> {
        if !self.open {
            return Err(CaptureError::Read("fake backend not open".into()));
        }
        let n = max_samples.min(buf.len());
        for s in buf.iter_mut().take(n) {
            *s = 0.0;
        }
        self.emitted += n;
        Ok(n)
    }
}

/// The gated audio capture node.
pub struct AudioCaptureSource {
    node_id: String,
    config: AudioCaptureConfig,
    /// Gate position, updated by the router's gate driver via
    /// [`on_gate_open`]/[`on_gate_close`]. The pacer reads it each tick.
    /// `std::sync::Mutex`: never held across an await, so sync `deliver()`
    /// can read it without blocking an executor thread.
    gate: Arc<std::sync::Mutex<NodeGateState>>,
    /// Backend. Guarded so the gate hooks can open/close it.
    backend: Arc<Mutex<Box<dyn CaptureBackend>>>,
    frame_idx: AtomicU64,
}

impl AudioCaptureSource {
    pub fn new(node_id: impl Into<String>, config: AudioCaptureConfig) -> Self {
        let backend: Box<dyn CaptureBackend> = match config.backend {
            CaptureBackendKind::Parec => Box::new(ParecBackend::new(config.clone())),
            CaptureBackendKind::Fake => Box::new(FakeBackend::new()),
        };
        Self {
            node_id: node_id.into(),
            config,
            gate: Arc::new(StdMutex::new(NodeGateState::Closed)),
            backend: Arc::new(Mutex::new(backend)),
            frame_idx: AtomicU64::new(0),
        }
    }

    pub fn from_params(node_id: impl Into<String>, params: &serde_json::Value) -> Self {
        Self::new(node_id, AudioCaptureConfig::from_params(params))
    }

    fn deliver(&self) -> bool {
        matches!(*self.gate.lock().unwrap(), NodeGateState::Open)
    }
}

#[async_trait::async_trait]
impl StreamingNode for AudioCaptureSource {
    fn node_type(&self) -> &str {
        "AudioCaptureSource"
    }

    fn node_id(&self) -> &str {
        &self.node_id
    }

    fn pacing_nature(&self) -> PacingNature {
        PacingNature::SourceWall(self.config.rate_hz)
    }

    fn is_multi_input(&self) -> bool {
        false
    }

    fn capture_gate(&self) -> CaptureGate {
        CaptureGate::Gated
    }

    async fn initialize(&self, _ctx: &dyn InitializeContextRead) -> Result<(), Error> {
        // Deliberately do NOT acquire the device here. The gate starts
        // Closed; the router's gate driver opens it on demand. A warm
        // session holds no microphone until a PTT press.
        Ok(())
    }

    async fn process_async(
        &self,
        _data: RtData,
        _ctx: &dyn NodeRuntimeContextRead,
    ) -> Result<RtData, Error> {
        Err(Error::Execution(
            "AudioCaptureSource is SourceWall-paced; it does not consume reactive inputs".into(),
        ))
    }

    async fn process_multi_async(
        &self,
        _inputs: std::collections::HashMap<String, RtData>,
        _ctx: &dyn NodeRuntimeContextRead,
    ) -> Result<RtData, Error> {
        Err(Error::Execution(
            "AudioCaptureSource is SourceWall-paced; it does not consume reactive inputs".into(),
        ))
    }

    async fn on_gate_open(&self) -> Result<(), Error> {
        self.backend
            .lock()
            .await
            .open()
            .map_err(|e| Error::Execution(e.to_string()))?;
        *self.gate.lock().unwrap() = NodeGateState::Open;
        Ok(())
    }

    async fn on_gate_close(&self) -> Result<(), Error> {
        // Whatever the prior state (Open or Muted), releasing the device
        // means the gate is now Closed.
        self.backend
            .lock()
            .await
            .close()
            .map_err(|e| Error::Execution(e.to_string()))?;
        *self.gate.lock().unwrap() = NodeGateState::Closed;
        Ok(())
    }

    async fn tick(
        &self,
        tick: crate::nodes::Tick,
        _ctx: &dyn NodeRuntimeContextRead,
        mut cb: Box<dyn FnMut(RtData) -> Result<(), Error> + Send>,
    ) -> Result<(), Error> {
        // The pacer already skips ticks when the gate is Closed, so by
        // the time we are here the device is held (Open or Muted). A
        // source that is merely Muted still ticks — to drain the device
        // and avoid banking stale audio — but emits nothing.
        let mut buf = vec![0f32; self.config.chunk_samples];
        let n = self
            .backend
            .lock()
            .await
            .read(&mut buf, self.config.chunk_samples)
            .map_err(|e| Error::Execution(e.to_string()))?;
        buf.truncate(n);

        self.frame_idx.fetch_add(1, Ordering::Relaxed);

        if !self.deliver() {
            // Muted: dropped. The pacer sets `drop_late` for us, but we
            // also guard here so a single tick's output never leaks past
            // a gate that closed mid-tick.
            return Ok(());
        }

        let samples = AudioSamples::Vec(buf);
        cb(RtData::Audio {
            samples,
            sample_rate: self.config.sample_rate,
            channels: self.config.channels,
            stream_id: None,
            timestamp_us: Some(tick.pts_us),
            arrival_ts_us: None,
            metadata: None,
        })?;
        Ok(())
    }
}

// ---------------------------------------------------------------------------
// Factory
// ---------------------------------------------------------------------------

/// Factory for [`AudioCaptureSource`]. Registered under the node type
/// name so manifests can reference `"AudioCaptureSource"`.
#[derive(Default)]
pub struct AudioCaptureSourceFactory;

impl crate::nodes::StreamingNodeFactory for AudioCaptureSourceFactory {
    fn node_type(&self) -> &str {
        "AudioCaptureSource"
    }

    fn create(
        &self,
        node_id: String,
        params: &serde_json::Value,
        _session_id: Option<String>,
    ) -> Result<Box<dyn StreamingNode>, Error> {
        Ok(Box::new(AudioCaptureSource::from_params(node_id, params)))
    }
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------
#[cfg(test)]
mod tests {
    use super::*;
    use crate::nodes::Tick;

    fn tick_at(idx: u64, pts_us: u64) -> Tick {
        Tick {
            clock_id: "test:1".into(),
            pts_us,
            frame_idx: idx,
            deadline_us: pts_us + 1_000,
        }
    }

    /// A gated source reports `Gated`. This is what makes the router
    /// spin up the gate driver and the pacer's gate check.
    #[test]
    fn node_declares_gated_lifecycle() {
        let node = AudioCaptureSource::from_params(
            "mic",
            &serde_json::json!({"backend": "fake"}),
        );
        assert_eq!(node.capture_gate(), CaptureGate::Gated);
        assert_eq!(node.pacing_nature(), PacingNature::SourceWall(100));
    }

    /// `on_gate_open` acquires the fake device; a subsequent tick emits
    /// an audio chunk. `on_gate_close` then releases it, and a further
    /// tick reads zero samples (device gone).
    #[tokio::test]
    async fn open_then_tick_emits_audio_then_close_silences() {
        let node = Arc::new(AudioCaptureSource::from_params(
            "mic",
            &serde_json::json!({"backend": "fake", "chunk_samples": 4, "rate_hz": 100}),
        ));

        assert!(node.on_gate_open().await.is_ok());
        assert_eq!(*node.gate.lock().unwrap(), NodeGateState::Open);

        let emitted = Arc::new(StdMutex::new(Vec::new()));
        let cb_emitted = Arc::clone(&emitted);
        let captured = Arc::clone(&node);
        let result = captured
            .tick(
                tick_at(0, 0),
                &crate::nodes::NodeRuntimeContext::for_test("s", "mic"),
                Box::new(move |d| {
                    if let RtData::Audio { sample_rate, channels, .. } = &d {
                        cb_emitted.lock().unwrap().push((*sample_rate, *channels));
                    }
                    Ok(())
                }),
            )
            .await;
        assert!(result.is_ok());
        assert_eq!(emitted.lock().unwrap().len(), 1, "open gate must emit one chunk");
        assert_eq!(emitted.lock().unwrap()[0].0, 16_000);

        // Close the gate; backend is released.
        assert!(node.on_gate_close().await.is_ok());
        assert_eq!(*node.gate.lock().unwrap(), NodeGateState::Closed);

        // Backend now closed: read returns an error, surfaced as a tick
        // error rather than silent dead audio.
        let closed = Arc::clone(&node);
        let err = closed
            .tick(
                tick_at(1, 10_000),
                &crate::nodes::NodeRuntimeContext::for_test("s", "mic"),
                Box::new(|_| Ok(())),
            )
            .await;
        assert!(err.is_err(), "tick after close must fail, not emit silence");
    }

    /// `on_gate_open` then a Muted transition (via the router mapping)
    /// keeps the device but stops delivery. We model the router's
    /// Muted->on_gate stays open by checking that a held device still
    /// reads even when delivery is suppressed.
    #[tokio::test]
    async fn muted_suppresses_delivery_but_device_held() {
        let node = Arc::new(AudioCaptureSource::from_params(
            "mic",
            &serde_json::json!({"backend": "fake", "chunk_samples": 4}),
        ));
        node.on_gate_open().await.unwrap();
        // Simulate the router setting Muted (device still held).
        *node.gate.lock().unwrap() = NodeGateState::Muted;

        let count = Arc::new(StdMutex::new(0usize));
        let cb_count = Arc::clone(&count);
        let n = Arc::clone(&node);
        n.tick(
            tick_at(0, 0),
            &crate::nodes::NodeRuntimeContext::for_test("s", "mic"),
            Box::new(move |_| {
                *cb_count.lock().unwrap() += 1;
                Ok(())
            }),
        )
        .await
        .unwrap();
        assert_eq!(*count.lock().unwrap(), 0, "muted gate must deliver nothing");
    }
}
