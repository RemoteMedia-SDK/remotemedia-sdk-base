//! Both directions of a call's audio on one clock, for recording and for
//! timing measured on audio that was really sent.

use crate::metrics::CallCounters;
use std::collections::VecDeque;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::mpsc;

/// Frames a slow reader may fall behind before frames are dropped (10 s).
const TAP_CAPACITY: usize = 500;
/// Caller audio held back so that network jitter leaves no holes, in frames.
const HOLD_BACK_FRAMES: usize = 1;
/// Caller audio waiting beyond this many frames is cut back to
/// [`HOLD_BACK_FRAMES`]: the caller's clock runs faster than ours.
const MAX_WAITING_FRAMES: usize = 10;

/// One frame time of a call, both directions.
#[derive(Debug, Clone)]
pub struct TapFrame {
    /// Frame times (20 ms) since the media started. It goes on counting
    /// over dropped frames, so a jump is where they are missing.
    pub index: u64,
    /// When `sent` left.
    pub at: Instant,
    /// Samples per second of both directions, constant for the call.
    pub sample_rate: u32,
    /// What was sent to the caller, zeros where it was silence.
    pub sent: Arc<[i16]>,
    /// `sent` is agent audio, not silence to fill the time.
    pub sent_is_agent: bool,
    /// The caller's audio, in order, zeros where none came. It is one frame
    /// (20 ms) behind its arrival.
    pub received: Arc<[i16]>,
}

/// The reading end of a call's tap.
#[derive(Debug)]
pub struct CallTap {
    frames: mpsc::Receiver<TapFrame>,
}

impl CallTap {
    /// The next frame; `None` when the call's media has ended.
    pub async fn recv(&mut self) -> Option<TapFrame> {
        self.frames.recv().await
    }

    /// The next frame if one waits.
    pub fn try_recv(&mut self) -> Option<TapFrame> {
        self.frames.try_recv().ok()
    }
}

/// The writing end, in the media loop. Never waits.
#[derive(Debug)]
pub(crate) struct TapSender {
    frames: mpsc::Sender<TapFrame>,
    counters: Arc<CallCounters>,
    sample_rate: u32,
    frame_len: usize,
    silence: Arc<[i16]>,
    received: VecDeque<i16>,
    /// Caller audio is being played out; false until enough has come.
    playing: bool,
    index: u64,
}

impl TapSender {
    pub fn new(
        sample_rate: u32,
        frame_duration: Duration,
        counters: Arc<CallCounters>,
    ) -> (Self, CallTap) {
        let (tx, rx) = mpsc::channel(TAP_CAPACITY);
        let frame_len = (u128::from(sample_rate) * frame_duration.as_micros() / 1_000_000) as usize;
        let sender = Self {
            frames: tx,
            counters,
            sample_rate,
            frame_len,
            silence: vec![0; frame_len].into(),
            received: VecDeque::new(),
            playing: false,
            index: 0,
        };
        (sender, CallTap { frames: rx })
    }

    /// Audio from the caller, as it was handed to the pipeline.
    pub fn received(&mut self, samples: &[f32]) {
        self.received.extend(samples.iter().copied().map(to_i16));
        if self.received.len() > MAX_WAITING_FRAMES * self.frame_len {
            let keep = (HOLD_BACK_FRAMES + 1) * self.frame_len;
            self.received.drain(..self.received.len() - keep);
        }
    }

    /// One frame time passed, with `sent` on the wire (`None`: silence).
    pub fn tick(&mut self, at: Instant, sent: Option<&[f32]>) {
        let received = self.take_received();
        let frame = TapFrame {
            index: self.index,
            at,
            sample_rate: self.sample_rate,
            sent: match sent {
                Some(sent) => sent.iter().copied().map(to_i16).collect(),
                None => Arc::clone(&self.silence),
            },
            sent_is_agent: sent.is_some(),
            received,
        };
        self.index += 1;
        if let Err(mpsc::error::TrySendError::Full(_)) = self.frames.try_send(frame) {
            CallCounters::add(&self.counters.tap_dropped, 1);
        }
    }

    fn take_received(&mut self) -> Arc<[i16]> {
        if !self.playing && self.received.len() > HOLD_BACK_FRAMES * self.frame_len {
            self.playing = true;
        }
        if !self.playing {
            return Arc::clone(&self.silence);
        }
        let count = self.received.len().min(self.frame_len);
        // Ran dry: what is left is the end, then hold back again.
        self.playing = count == self.frame_len;
        let mut frame: Vec<i16> = self.received.drain(..count).collect();
        frame.resize(self.frame_len, 0);
        frame.into()
    }
}

fn to_i16(sample: f32) -> i16 {
    (sample.clamp(-1.0, 1.0) * 32_767.0).round() as i16
}

#[cfg(test)]
mod tests {
    use super::*;

    fn tap() -> (TapSender, CallTap, Arc<CallCounters>) {
        let counters = Arc::new(CallCounters::default());
        let (sender, tap) = TapSender::new(8_000, Duration::from_millis(20), Arc::clone(&counters));
        (sender, tap, counters)
    }

    #[test]
    fn frames_are_continuous_and_keep_the_callers_samples_in_order() {
        let (mut sender, mut tap, _) = tap();
        let voice: Vec<f32> = (1..=480).map(|n| n as f32 / 32_767.0).collect();
        // Arrives in uneven pieces, one tick late.
        sender.tick(Instant::now(), None);
        sender.received(&voice[..320]);
        sender.tick(Instant::now(), Some(&[1.0; 160]));
        sender.tick(Instant::now(), None);
        sender.received(&voice[320..]);
        sender.received(&[0.0; 160]);
        for _ in 0..3 {
            sender.tick(Instant::now(), None);
        }

        let frames: Vec<TapFrame> = std::iter::from_fn(|| tap.try_recv()).collect();
        assert_eq!(
            frames.iter().map(|frame| frame.index).collect::<Vec<_>>(),
            [0, 1, 2, 3, 4, 5]
        );
        assert!(frames
            .iter()
            .all(|frame| frame.sent.len() == 160 && frame.received.len() == 160));
        assert_eq!(frames[1].sent[0], 32_767);
        assert!(frames[1].sent_is_agent && !frames[2].sent_is_agent);
        let heard: Vec<i16> = frames
            .iter()
            .flat_map(|frame| frame.received.iter().copied())
            .filter(|sample| *sample != 0)
            .collect();
        assert_eq!(heard, (1..=480).collect::<Vec<i16>>());
    }

    #[test]
    fn a_slow_reader_loses_frames_and_the_call_never_waits() {
        let (mut sender, mut tap, counters) = tap();
        for _ in 0..TAP_CAPACITY + 25 {
            sender.tick(Instant::now(), None);
        }
        assert_eq!(counters.snapshot().tap_dropped, 25);
        assert_eq!(tap.try_recv().unwrap().index, 0);
        sender.tick(Instant::now(), None);
        let last = std::iter::from_fn(|| tap.try_recv()).last().unwrap();
        assert_eq!(
            last.index,
            TAP_CAPACITY as u64 + 25,
            "the jump shows the loss"
        );
    }

    #[test]
    fn a_fast_caller_clock_does_not_build_up_delay() {
        let (mut sender, _tap, _) = tap();
        for _ in 0..1_000 {
            sender.received(&[0.1; 168]);
            sender.tick(Instant::now(), None);
            assert!(sender.received.len() <= MAX_WAITING_FRAMES * 160);
        }
    }
}
