//! Telephony transport metrics primitives.

use crate::jitter::JitterStats;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::time::{Duration, Instant};

/// Snapshot of per-call RTP counters.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct RtpCounters {
    /// RTP packets received from the network.
    pub packets_received: u64,
    /// RTP packets sent to the network.
    pub packets_sent: u64,
    /// Packets dropped by validation or jitter handling.
    pub packets_dropped: u64,
    /// Packet loss concealment frames generated.
    pub plc_frames: u64,
}

impl RtpCounters {
    /// Record an inbound RTP packet.
    pub fn record_received(&mut self) {
        self.packets_received += 1;
    }

    /// Record an outbound RTP packet.
    pub fn record_sent(&mut self) {
        self.packets_sent += 1;
    }

    /// Record a dropped RTP packet.
    pub fn record_dropped(&mut self) {
        self.packets_dropped += 1;
    }

    /// Record a generated PLC frame.
    pub fn record_plc(&mut self) {
        self.plc_frames += 1;
    }
}

/// What one call has carried so far.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct CallStats {
    /// RTP packets of this call received from the caller.
    pub packets_in: u64,
    /// Their payload bytes.
    pub bytes_in: u64,
    /// RTP packets sent to the caller, silence included.
    pub packets_out: u64,
    /// Their payload bytes.
    pub bytes_out: u64,
    /// Caller packets that never arrived, or not in time to be used.
    pub lost: u64,
    /// Caller packets that arrived after their place had been given up.
    pub late: u64,
    /// Caller packets that arrived more than once.
    pub duplicates: u64,
    /// Times the caller's sender restarted its sequence or changed its SSRC.
    pub restarts: u64,
    /// Datagrams refused: from another source than the caller's, or not RTP.
    pub rejected: u64,
    /// Caller frames dropped because the pipeline did not take them in time.
    pub input_dropped: u64,
    /// Decoded caller audio.
    pub caller_audio: Duration,
    /// Agent audio sent; silence sent to fill the time is not part of it.
    pub agent_audio: Duration,
    /// Silence sent while the agent had nothing to say.
    pub silence_sent: Duration,
    /// Agent audio waiting to be sent.
    pub queued: Duration,
    /// Tap frames dropped because their reader was slow.
    pub tap_dropped: u64,
}

/// The live counters behind [`CallStats`], written by the media loop.
#[derive(Debug)]
pub(crate) struct CallCounters {
    started: Instant,
    pub packets_in: AtomicU64,
    pub bytes_in: AtomicU64,
    pub packets_out: AtomicU64,
    pub bytes_out: AtomicU64,
    pub lost: AtomicU64,
    pub late: AtomicU64,
    pub duplicates: AtomicU64,
    pub restarts: AtomicU64,
    pub rejected: AtomicU64,
    pub input_dropped: AtomicU64,
    pub caller_audio_us: AtomicU64,
    pub agent_audio_us: AtomicU64,
    pub silence_sent_us: AtomicU64,
    pub queued_us: AtomicU64,
    pub tap_dropped: AtomicU64,
    /// When the last RTP packet came, in microseconds after `started`, plus
    /// one; zero for never.
    last_heard: AtomicU64,
    /// The same for the first one from the address the caller named.
    first_audio: AtomicU64,
}

impl Default for CallCounters {
    fn default() -> Self {
        let zero = AtomicU64::default;
        Self {
            started: Instant::now(),
            packets_in: zero(),
            bytes_in: zero(),
            packets_out: zero(),
            bytes_out: zero(),
            lost: zero(),
            late: zero(),
            duplicates: zero(),
            restarts: zero(),
            rejected: zero(),
            input_dropped: zero(),
            caller_audio_us: zero(),
            agent_audio_us: zero(),
            silence_sent_us: zero(),
            queued_us: zero(),
            tap_dropped: zero(),
            last_heard: zero(),
            first_audio: zero(),
        }
    }
}

impl CallCounters {
    pub fn add(counter: &AtomicU64, value: u64) {
        counter.fetch_add(value, Relaxed);
    }

    pub fn add_time(counter: &AtomicU64, value: Duration) {
        counter.fetch_add(value.as_micros() as u64, Relaxed);
    }

    pub fn heard(&self, now: Instant) {
        self.last_heard.store(self.stamp(now), Relaxed);
    }

    /// Audio came from the very address the caller named.
    pub fn heard_at_named_address(&self, now: Instant) {
        let _ = self
            .first_audio
            .compare_exchange(0, self.stamp(now), Relaxed, Relaxed);
    }

    pub fn first_audio(&self) -> Option<Instant> {
        self.moment(&self.first_audio)
    }

    fn stamp(&self, now: Instant) -> u64 {
        now.saturating_duration_since(self.started).as_micros() as u64 + 1
    }

    fn moment(&self, stamp: &AtomicU64) -> Option<Instant> {
        let at = stamp.load(Relaxed).checked_sub(1)?;
        Some(self.started + Duration::from_micros(at))
    }

    /// When the caller's last RTP packet came.
    pub fn last_heard(&self) -> Option<Instant> {
        self.moment(&self.last_heard)
    }

    pub fn record_jitter(&self, stats: JitterStats) {
        self.lost.store(stats.lost, Relaxed);
        self.late.store(stats.late, Relaxed);
        self.duplicates.store(stats.duplicates, Relaxed);
        self.restarts.store(stats.restarts, Relaxed);
    }

    pub fn snapshot(&self) -> CallStats {
        let count = |counter: &AtomicU64| counter.load(Relaxed);
        let time = |counter: &AtomicU64| Duration::from_micros(counter.load(Relaxed));
        CallStats {
            packets_in: count(&self.packets_in),
            bytes_in: count(&self.bytes_in),
            packets_out: count(&self.packets_out),
            bytes_out: count(&self.bytes_out),
            lost: count(&self.lost),
            late: count(&self.late),
            duplicates: count(&self.duplicates),
            restarts: count(&self.restarts),
            rejected: count(&self.rejected),
            input_dropped: count(&self.input_dropped),
            caller_audio: time(&self.caller_audio_us),
            agent_audio: time(&self.agent_audio_us),
            silence_sent: time(&self.silence_sent_us),
            queued: time(&self.queued_us),
            tap_dropped: count(&self.tap_dropped),
        }
    }
}

/// High-level call metrics snapshot.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct CallMetrics {
    /// Active call count.
    pub active_calls: u64,
    /// Completed calls.
    pub completed_calls: u64,
    /// Failed calls.
    pub failed_calls: u64,
    /// RTP counters across calls represented by this snapshot.
    pub rtp: RtpCounters,
}

impl CallMetrics {
    /// Record a call start.
    pub fn record_call_started(&mut self) {
        self.active_calls += 1;
    }

    /// Record a normally completed call.
    pub fn record_call_completed(&mut self) {
        self.active_calls = self.active_calls.saturating_sub(1);
        self.completed_calls += 1;
    }

    /// Record a failed call.
    pub fn record_call_failed(&mut self) {
        self.active_calls = self.active_calls.saturating_sub(1);
        self.failed_calls += 1;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn accumulates_counters() {
        let mut metrics = CallMetrics::default();
        metrics.record_call_started();
        metrics.rtp.record_received();
        metrics.rtp.record_dropped();
        metrics.record_call_completed();

        assert_eq!(metrics.active_calls, 0);
        assert_eq!(metrics.completed_calls, 1);
        assert_eq!(metrics.rtp.packets_received, 1);
        assert_eq!(metrics.rtp.packets_dropped, 1);
    }
}
