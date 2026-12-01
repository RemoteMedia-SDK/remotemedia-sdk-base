//! Measured speech playout (openspec: add-speech-playout-pacing, D1–D3, D6).
//!
//! A per-session record of each text chunk sent to speech synthesis and of its
//! audio: when the chunk was sent, when its first audio left the turn's speech
//! source and how long that audio is, and how much of the turn the transport
//! has released to the network ([`super::turn_audio::AudioReleased`]). It is
//! fed by
//!
//! - the node that sends the text ([`SpeechLedger::chunk_sent`]);
//! - the router, for every audio output tagged with a turn
//!   ([`SpeechLedger::audio_produced`]). Several nodes pass a turn's audio on
//!   (TTS, lip sync, renderer, resampler): only the first node to emit audio
//!   for a turn, its speech source, counts;
//! - the transport's release reports ([`SpeechLedger::released`]).
//!
//! From it any node reads what the output is doing ([`SpeechLedger::view`])
//! and what the next chunk will cost ([`SpeechLedger::predict`]):
//!
//! - queued audio: produced and not yet released, for the member with the
//!   least of it;
//! - in-flight chunks: sent, with no audio yet, and their expected audio;
//! - synthesis latency, text sent to first audio, as a line in the chunk's
//!   spoken characters plus the 90th percentile of its residuals;
//! - output latency, first audio produced to first audio released, sampled
//!   only for chunks that waited behind no other speech;
//! - speech rate, audio per spoken character, with a fixed part per chunk
//!   (a TTS's own lead-in and tail).
//!
//! Each measurement is logged (`speech_pacing` target). A session whose
//! transport never reports releases is played back on a virtual clock: each
//! chunk's audio is taken to play in real time from when it was produced, plus
//! the output latency, after the audio before it.

use super::turn_audio::{AudioReleased, TurnTag};
use std::collections::{HashMap, VecDeque};
use std::sync::Arc;
use std::time::{Duration, Instant};

/// Samples each latency model keeps.
const WINDOW: usize = 16;
/// Turns the ledger keeps: the current one and a few before it, for late
/// audio and reports.
const KEPT_TURNS: usize = 4;
/// Chunks per turn the ledger keeps.
const KEPT_CHUNKS: usize = 64;
/// A chunk whose first audio arrived with less than this queued waited
/// behind no other speech: its release time measures the output latency.
const IDLE_QUEUE_MS: f64 = 60.0;
/// A member's release count advances in real time between its reports for
/// at most this long after the last one.
const EXTRAPOLATE_MS: f64 = 150.0;
/// An earlier turn with no release report for this long has finished.
const STALE_MS: f64 = 1000.0;

/// Starting values, used until the session has measured its own.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct LatencyDefaults {
    /// Text sent to first audio.
    pub synthesis_ms: f64,
    /// First audio produced to first audio released.
    pub output_ms: f64,
    /// Audio per spoken character.
    pub ms_per_char: f64,
}

impl Default for LatencyDefaults {
    fn default() -> Self {
        Self {
            synthesis_ms: 300.0,
            output_ms: 300.0,
            ms_per_char: 70.0,
        }
    }
}

/// What a turn's output is doing now.
#[derive(Debug, Clone, Copy, PartialEq, Default)]
pub struct PlayoutView {
    /// Audio produced and not yet released ahead of the turn's next chunk:
    /// the turn's own and that of earlier turns still playing, for the
    /// member with the least queued.
    pub queued_ms: f64,
    /// Expected audio of the chunks sent with no audio yet.
    pub in_flight_ms: f64,
    /// Chunks sent with no audio yet.
    pub in_flight: usize,
    /// Audio produced for the turn so far.
    pub produced_ms: f64,
    /// Release is measured from transport reports, not the virtual clock.
    pub reported: bool,
}

/// What sending a chunk of a given length is expected to cost.
#[derive(Debug, Clone, Copy, PartialEq, Default)]
pub struct Prediction {
    /// The chunk's audio.
    pub audio_ms: f64,
    /// Text sent to first audio, erring late.
    pub synthesis_ms: f64,
    /// First audio produced to first audio released.
    pub output_ms: f64,
    /// How many samples each figure rests on: synthesis, output, rate.
    pub samples: (usize, usize, usize),
}

impl Prediction {
    /// Time from sending the chunk until its first audio reaches the network.
    pub fn lead_ms(&self) -> f64 {
        self.synthesis_ms + self.output_ms
    }
}

/// Recent `(x, y)` samples and a least-squares line through them.
#[derive(Debug, Default)]
struct Fit {
    points: VecDeque<(f64, f64)>,
}

impl Fit {
    fn push(&mut self, x: f64, y: f64) {
        if self.points.len() >= WINDOW {
            self.points.pop_front();
        }
        self.points.push_back((x, y));
    }

    fn len(&self) -> usize {
        self.points.len()
    }

    /// `(intercept, slope)`, slope never negative; `None` without two
    /// distinct x values.
    fn line(&self) -> Option<(f64, f64)> {
        let n = self.points.len() as f64;
        if self.points.len() < 2 {
            return None;
        }
        let mx = self.points.iter().map(|p| p.0).sum::<f64>() / n;
        let my = self.points.iter().map(|p| p.1).sum::<f64>() / n;
        let sxx: f64 = self.points.iter().map(|p| (p.0 - mx).powi(2)).sum();
        if sxx < 1e-9 {
            return None;
        }
        let sxy: f64 = self.points.iter().map(|p| (p.0 - mx) * (p.1 - my)).sum();
        let slope = (sxy / sxx).max(0.0);
        Some((my - slope * mx, slope))
    }

    /// The fitted value at `x`: the line, or the mean of y.
    fn center(&self, x: f64) -> Option<f64> {
        if self.points.is_empty() {
            return None;
        }
        Some(match self.line() {
            Some((a, b)) => a + b * x,
            None => self.points.iter().map(|p| p.1).sum::<f64>() / self.points.len() as f64,
        })
    }

    /// 90th percentile of how far samples lie above the fit (0 or more).
    fn p90_above(&self) -> f64 {
        if self.points.len() < 2 {
            return 0.0;
        }
        let mut above: Vec<f64> = self
            .points
            .iter()
            .map(|&(x, y)| (y - self.center(x).unwrap_or(y)).max(0.0))
            .collect();
        above.sort_by(|a, b| a.total_cmp(b));
        let at = ((above.len() as f64 * 0.9).ceil() as usize).clamp(1, above.len()) - 1;
        above[at]
    }
}

#[derive(Debug)]
struct Chunk {
    index: u64,
    sent_at: Option<Instant>,
    chars: usize,
    /// Another chunk of any turn was in flight when this one was sent: its
    /// synthesis latency includes waiting and is not a sample.
    busy_at_send: bool,
    first_audio_at: Option<Instant>,
    audio_ms: f64,
    /// Queued audio of the turn just before this chunk's first audio.
    queued_at_first_audio: f64,
    first_release_at: Option<Instant>,
    /// Its audio is complete and counted in the speech rate.
    rated: bool,
}

impl Chunk {
    fn new(index: u64) -> Self {
        Self {
            index,
            sent_at: None,
            chars: 0,
            busy_at_send: false,
            first_audio_at: None,
            audio_ms: 0.0,
            queued_at_first_audio: 0.0,
            first_release_at: None,
            rated: false,
        }
    }

    fn in_flight(&self) -> bool {
        self.sent_at.is_some() && self.first_audio_at.is_none()
    }
}

#[derive(Debug, Clone, Copy)]
struct MemberRelease {
    released_ms: f64,
    at: Instant,
    /// Still sending: the count advances between reports.
    playing: bool,
    chunk: Option<u64>,
}

#[derive(Debug)]
struct Turn {
    id: Arc<str>,
    /// The node whose audio counts as the turn's production.
    source: Option<Arc<str>>,
    chunks: Vec<Chunk>,
    produced_ms: f64,
    members: HashMap<Arc<str>, MemberRelease>,
    /// Virtual playout: when each run of produced audio starts playing and
    /// how long it is (ms), contiguous runs merged.
    playout: Vec<(Instant, f64)>,
    flushed: bool,
}

impl Turn {
    fn new(id: &str) -> Self {
        Self {
            id: Arc::from(id),
            source: None,
            chunks: Vec::new(),
            produced_ms: 0.0,
            members: HashMap::new(),
            playout: Vec::new(),
            flushed: false,
        }
    }

    fn chunk_mut(&mut self, index: u64) -> &mut Chunk {
        let at = match self.chunks.iter().position(|c| c.index == index) {
            Some(at) => at,
            None => {
                if self.chunks.len() >= KEPT_CHUNKS {
                    self.chunks.remove(0);
                }
                let at = self
                    .chunks
                    .iter()
                    .position(|c| c.index > index)
                    .unwrap_or(self.chunks.len());
                self.chunks.insert(at, Chunk::new(index));
                at
            }
        };
        &mut self.chunks[at]
    }
}

#[derive(Debug, Default)]
struct State {
    defaults: LatencyDefaults,
    turns: VecDeque<Turn>,
    synthesis: Fit,
    rate: Fit,
    output_ms: Option<f64>,
    output_samples: usize,
    /// The transport reports releases (any report seen in the session).
    reports: bool,
    virtual_logged: bool,
}

impl State {
    fn turn_mut(&mut self, id: &str) -> Option<&mut Turn> {
        self.turns.iter_mut().find(|t| &*t.id == id)
    }

    /// The turn, created as the newest if unknown. A new turn completes the
    /// chunks of the ones before it.
    fn turn_or_new(&mut self, id: &str) -> &mut Turn {
        if let Some(at) = self.turns.iter().position(|t| &*t.id == id) {
            return &mut self.turns[at];
        }
        let older: Vec<usize> = (0..self.turns.len()).collect();
        for at in older {
            let ids: Vec<u64> = self.turns[at].chunks.iter().map(|c| c.index).collect();
            for index in ids {
                self.rate_chunk(at, index);
            }
        }
        if self.turns.len() >= KEPT_TURNS {
            self.turns.pop_front();
        }
        self.turns.push_back(Turn::new(id));
        self.turns.back_mut().expect("just pushed")
    }

    /// The chunk's audio is complete: count it in the speech rate once.
    fn rate_chunk(&mut self, turn_at: usize, index: u64) {
        let turn = &mut self.turns[turn_at];
        let Some(chunk) = turn.chunks.iter_mut().find(|c| c.index == index) else {
            return;
        };
        if chunk.rated || chunk.chars == 0 || chunk.audio_ms <= 0.0 || turn.flushed {
            return;
        }
        chunk.rated = true;
        let (chars, audio_ms) = (chunk.chars as f64, chunk.audio_ms);
        let turn_id = turn.id.clone();
        self.rate.push(chars, audio_ms);
        tracing::info!(
            target: "speech_pacing",
            turn = %turn_id,
            chunk = index,
            chars,
            audio_ms = audio_ms.round(),
            ms_per_char = (audio_ms / chars).round(),
            "speech rate sample"
        );
    }

    fn any_in_flight(&self) -> bool {
        self.turns
            .iter()
            .any(|t| !t.flushed && t.chunks.iter().any(Chunk::in_flight))
    }

    fn predict_audio_ms(&self, chars: usize) -> f64 {
        let defaults = &self.defaults;
        let x = chars as f64;
        match (self.rate.line(), self.rate.len()) {
            (_, 0) => defaults.ms_per_char * x,
            (Some((a, b)), _) => (a + b * x).max(0.0),
            (None, _) => {
                let (sx, sy) = self
                    .rate
                    .points
                    .iter()
                    .fold((0.0, 0.0), |(sx, sy), p| (sx + p.0, sy + p.1));
                if sx > 0.0 {
                    sy / sx * x
                } else {
                    defaults.ms_per_char * x
                }
            }
        }
    }

    /// Audio of one turn produced and not yet released. With release
    /// reports: produced less the most any member has released, advanced in
    /// real time between reports. An earlier turn whose reports have stopped
    /// for `STALE_MS` is done (what is left was trimmed on the way, never
    /// sent); one with no report yet plays on the virtual clock. Without
    /// reports, the virtual clock.
    fn turn_queued(turn: &Turn, current: bool, reports: bool, now: Instant) -> f64 {
        if turn.flushed || turn.produced_ms <= 0.0 {
            return 0.0;
        }
        let ms_since = |at: Instant| now.saturating_duration_since(at).as_secs_f64() * 1000.0;
        let virtual_queued = || {
            let played: f64 = turn
                .playout
                .iter()
                .map(|&(start, ms)| ms_since(start).min(ms))
                .sum();
            (turn.produced_ms - played).max(0.0)
        };
        if !reports {
            return virtual_queued();
        }
        if turn.members.is_empty() {
            // Not on the network yet: all of it waits.
            return if current {
                turn.produced_ms
            } else {
                virtual_queued()
            };
        }
        if !current && turn.members.values().all(|m| ms_since(m.at) > STALE_MS) {
            return 0.0;
        }
        let released = turn
            .members
            .values()
            .map(|m| {
                let ahead = if m.playing {
                    ms_since(m.at).min(EXTRAPOLATE_MS)
                } else {
                    0.0
                };
                m.released_ms + ahead
            })
            .fold(0.0, f64::max);
        (turn.produced_ms - released).max(0.0)
    }

    fn view_of(&mut self, at: usize, now: Instant) -> PlayoutView {
        let reports = self.reports;
        let turn = &self.turns[at];
        if turn.flushed {
            return PlayoutView {
                produced_ms: turn.produced_ms,
                reported: reports,
                ..Default::default()
            };
        }
        // A turn's next chunk plays after everything queued before it, of
        // this turn and of earlier turns still playing.
        let queued_ms = (0..self.turns.len())
            .map(|i| Self::turn_queued(&self.turns[i], i == at, reports, now))
            .sum();
        let turn = &self.turns[at];
        let in_flight: Vec<usize> = turn
            .chunks
            .iter()
            .filter(|c| c.in_flight())
            .map(|c| c.chars)
            .collect();
        let in_flight_ms = in_flight
            .iter()
            .map(|&chars| self.predict_audio_ms(chars))
            .sum();
        let produced_ms = turn.produced_ms;
        if !reports && produced_ms > 0.0 && !self.virtual_logged {
            self.virtual_logged = true;
            tracing::info!(
                target: "speech_pacing",
                "no audio_released reports in this session yet: assuming real-time playout"
            );
        }
        PlayoutView {
            queued_ms,
            in_flight_ms,
            in_flight: in_flight.len(),
            produced_ms,
            reported: reports,
        }
    }
}

/// Per-session record of text sent to speech synthesis and its audio. Owned
/// by `SessionControl`; every method is cheap and safe from any task.
#[derive(Debug, Default)]
pub struct SpeechLedger {
    state: parking_lot::Mutex<State>,
}

impl SpeechLedger {
    pub fn new() -> Self {
        Self::default()
    }

    /// Starting values until measurements replace them, set by the node
    /// that paces speech.
    pub fn set_defaults(&self, defaults: LatencyDefaults) {
        self.state.lock().defaults = defaults;
    }

    pub fn defaults(&self) -> LatencyDefaults {
        self.state.lock().defaults
    }

    /// A text chunk of `text_chars` spoken characters was sent to TTS.
    pub fn chunk_sent(&self, tag: &TurnTag, text_chars: usize, now: Instant) {
        let mut state = self.state.lock();
        let busy = state.any_in_flight();
        let chunk = state.turn_or_new(&tag.turn_id).chunk_mut(tag.chunk);
        chunk.sent_at = Some(now);
        chunk.chars = text_chars;
        chunk.busy_at_send = busy;
    }

    /// `node_id` emitted `duration` of audio tagged with `tag`. Counts only
    /// for the turn's speech source, the first node to emit audio for it.
    pub fn audio_produced(&self, node_id: &str, tag: &TurnTag, duration: Duration, now: Instant) {
        let mut state = self.state.lock();
        let ms = duration.as_secs_f64() * 1000.0;
        if ms <= 0.0 {
            return;
        }
        let output_ms = state.output_ms.unwrap_or(state.defaults.output_ms);
        state.turn_or_new(&tag.turn_id);
        let at = state
            .turns
            .iter()
            .position(|t| *t.id == *tag.turn_id)
            .expect("turn exists");
        {
            let turn = &mut state.turns[at];
            match &turn.source {
                Some(source) if &**source != node_id => return,
                Some(_) => {}
                None => turn.source = Some(Arc::from(node_id)),
            }
            if turn.flushed {
                return;
            }
        }
        let first = state.turns[at]
            .chunks
            .iter()
            .find(|c| c.index == tag.chunk)
            .is_none_or(|c| c.first_audio_at.is_none());
        let mut synthesis_sample = None;
        if first {
            let queued = state.view_of(at, now).queued_ms;
            let chunk = state.turns[at].chunk_mut(tag.chunk);
            chunk.first_audio_at = Some(now);
            chunk.queued_at_first_audio = queued;
            if let (Some(sent), false) = (chunk.sent_at, chunk.busy_at_send) {
                let latency = now.saturating_duration_since(sent).as_secs_f64() * 1000.0;
                synthesis_sample = Some((chunk.chars as f64, latency));
            }
            // Audio of a later chunk: the chunks before it are complete.
            let earlier: Vec<u64> = state.turns[at]
                .chunks
                .iter()
                .filter(|c| c.index < tag.chunk)
                .map(|c| c.index)
                .collect();
            for index in earlier {
                state.rate_chunk(at, index);
            }
        }
        if let Some((chars, latency)) = synthesis_sample {
            state.synthesis.push(chars, latency);
            tracing::info!(
                target: "speech_pacing",
                turn = %tag.turn_id,
                chunk = tag.chunk,
                chars,
                synthesis_ms = latency.round(),
                "synthesis latency sample"
            );
        }
        let turn = &mut state.turns[at];
        turn.chunk_mut(tag.chunk).audio_ms += ms;
        turn.produced_ms += ms;
        let earliest = now + Duration::from_secs_f64(output_ms / 1000.0);
        match turn.playout.last_mut() {
            Some((start, len)) if *start + Duration::from_secs_f64(*len / 1000.0) >= earliest => {
                *len += ms
            }
            _ => turn.playout.push((earliest, ms)),
        }
        if turn.playout.len() > KEPT_CHUNKS {
            turn.playout.remove(0);
        }
    }

    /// A transport's release report for one member.
    pub fn released(&self, report: &AudioReleased, now: Instant) {
        let mut state = self.state.lock();
        state.reports = true;
        let Some(at) = state.turns.iter().position(|t| *t.id == *report.turn_id) else {
            return;
        };
        let mut output_sample = None;
        {
            let turn = &mut state.turns[at];
            if report.flushed {
                turn.flushed = true;
            }
            let member: Arc<str> = Arc::from(report.member.as_str());
            let previous = turn.members.get(&member).and_then(|m| m.chunk);
            turn.members.insert(
                member,
                MemberRelease {
                    released_ms: report.released_ms as f64,
                    at: now,
                    playing: !report.drained && !report.flushed,
                    chunk: Some(report.chunk),
                },
            );
            let started = report.released_ms > 0 && previous.is_none_or(|c| report.chunk > c);
            if started && !report.flushed {
                let chunk = turn.chunk_mut(report.chunk);
                if chunk.first_release_at.is_none() {
                    chunk.first_release_at = Some(now);
                    if let Some(first_audio) = chunk.first_audio_at {
                        if chunk.queued_at_first_audio < IDLE_QUEUE_MS {
                            output_sample = Some(
                                now.saturating_duration_since(first_audio).as_secs_f64() * 1000.0,
                            );
                        }
                    }
                }
            }
        }
        // Chunks the transport has wholly written are complete.
        let done: Vec<u64> = state.turns[at]
            .chunks
            .iter()
            .filter(|c| c.index < report.chunks_released)
            .map(|c| c.index)
            .collect();
        for index in done {
            state.rate_chunk(at, index);
        }
        if let Some(sample) = output_sample {
            let output = match state.output_ms {
                None => sample,
                // A decaying maximum that recovers from an outlier within a
                // few chunks.
                Some(old) => sample.max(0.5 * old + 0.5 * sample),
            };
            state.output_ms = Some(output);
            state.output_samples += 1;
            tracing::info!(
                target: "speech_pacing",
                turn = %report.turn_id,
                chunk = report.chunk,
                member = %report.member,
                sample_ms = sample.round(),
                output_ms = output.round(),
                "output latency sample"
            );
        }
    }

    /// What the turn's output is doing now. An unknown turn has nothing
    /// queued or in flight.
    pub fn view(&self, turn_id: &str, now: Instant) -> PlayoutView {
        let mut state = self.state.lock();
        match state.turns.iter().position(|t| &*t.id == turn_id) {
            Some(at) => state.view_of(at, now),
            None => PlayoutView {
                reported: state.reports,
                ..Default::default()
            },
        }
    }

    /// What a chunk of `text_chars` spoken characters is expected to cost.
    pub fn predict(&self, text_chars: usize) -> Prediction {
        let state = self.state.lock();
        let defaults = state.defaults;
        let x = text_chars as f64;
        let synthesis_ms = match state.synthesis.center(x) {
            Some(center) => center.max(0.0) + state.synthesis.p90_above(),
            None => defaults.synthesis_ms,
        };
        Prediction {
            audio_ms: state.predict_audio_ms(text_chars),
            synthesis_ms,
            output_ms: state.output_ms.unwrap_or(defaults.output_ms),
            samples: (
                state.synthesis.len(),
                state.output_samples,
                state.rate.len(),
            ),
        }
    }

    /// Forget a turn's queued and in-flight speech (it was cut).
    pub fn turn_flushed(&self, turn_id: &str) {
        if let Some(turn) = self.state.lock().turn_mut(turn_id) {
            turn.flushed = true;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ms(n: u64) -> Duration {
        Duration::from_millis(n)
    }

    fn report(turn: &str, member: &str, released_ms: u64, chunk: u64) -> AudioReleased {
        AudioReleased {
            member: member.into(),
            turn_id: turn.into(),
            released_ms,
            chunks_released: chunk,
            chunk,
            flushed: false,
            drained: false,
            stream_id: None,
            queued_ms: None,
        }
    }

    #[test]
    fn queued_audio_is_produced_less_released() {
        let ledger = SpeechLedger::new();
        let t0 = Instant::now();
        let tag = TurnTag::new("t", 0);
        ledger.chunk_sent(&tag, 40, t0);
        ledger.audio_produced("tts", &tag, ms(4000), t0 + ms(150));
        let mut r = report("t", "alice", 1500, 0);
        r.drained = true; // not advancing between reports
        ledger.released(&r, t0 + ms(2000));
        let view = ledger.view("t", t0 + ms(2000));
        assert!(view.reported);
        assert_eq!(view.queued_ms, 2500.0);
        assert_eq!(view.in_flight, 0);
    }

    #[test]
    fn release_advances_between_reports_while_playing() {
        let ledger = SpeechLedger::new();
        let t0 = Instant::now();
        let tag = TurnTag::new("t", 0);
        ledger.audio_produced("tts", &tag, ms(4000), t0);
        ledger.released(&report("t", "alice", 1000, 0), t0 + ms(1000));
        let view = ledger.view("t", t0 + ms(1080));
        assert_eq!(view.queued_ms, 2920.0);
        // Not past the extrapolation limit.
        let view = ledger.view("t", t0 + ms(1900));
        assert_eq!(view.queued_ms, 4000.0 - 1000.0 - EXTRAPOLATE_MS);
    }

    #[test]
    fn only_the_speech_source_counts() {
        let ledger = SpeechLedger::new();
        let t0 = Instant::now();
        let tag = TurnTag::new("t", 0);
        ledger.audio_produced("tts", &tag, ms(1000), t0);
        // The same audio passing through a resampler and a renderer.
        ledger.audio_produced("resample", &tag, ms(1000), t0 + ms(5));
        ledger.audio_produced("render", &tag, ms(1000), t0 + ms(40));
        ledger.audio_produced("tts", &TurnTag::new("t", 1), ms(500), t0 + ms(60));
        assert_eq!(ledger.view("t", t0 + ms(60)).produced_ms, 1500.0);
    }

    #[test]
    fn in_flight_chunks_use_the_learned_rate() {
        let ledger = SpeechLedger::new();
        let t0 = Instant::now();
        // Before any sample: the configured rate.
        ledger.chunk_sent(&TurnTag::new("t", 0), 10, t0);
        let view = ledger.view("t", t0);
        assert_eq!((view.in_flight, view.in_flight_ms), (1, 700.0));
        // Chunk 0 produces 1000 ms; chunk 1's audio completes it.
        ledger.audio_produced("tts", &TurnTag::new("t", 0), ms(1000), t0 + ms(100));
        ledger.chunk_sent(&TurnTag::new("t", 1), 30, t0 + ms(200));
        ledger.audio_produced("tts", &TurnTag::new("t", 1), ms(2000), t0 + ms(400));
        ledger.chunk_sent(&TurnTag::new("t", 2), 20, t0 + ms(500));
        // One rate sample (10 chars, 1000 ms): 100 ms per char.
        let view = ledger.view("t", t0 + ms(500));
        assert_eq!((view.in_flight, view.in_flight_ms), (1, 2000.0));
        // The next turn completes chunk 1: the line through both samples
        // (10 -> 1000, 30 -> 2000) is 500 + 50 per char.
        ledger.chunk_sent(&TurnTag::new("u", 0), 20, t0 + ms(600));
        assert_eq!(ledger.predict(20).audio_ms, 1500.0);
    }

    #[test]
    fn synthesis_latency_is_measured_and_errs_late() {
        let ledger = SpeechLedger::new();
        let t0 = Instant::now();
        assert_eq!(ledger.predict(40).synthesis_ms, 300.0);
        // Latency grows with length: 100 + 2 ms per char, one sample 30 late.
        let samples = [(20u64, 140u64), (40, 180), (60, 250), (80, 260)];
        for (i, (chars, latency)) in samples.iter().enumerate() {
            let tag = TurnTag::new("t", i as u64);
            let sent = t0 + ms(10_000 * i as u64);
            ledger.chunk_sent(&tag, *chars as usize, sent);
            ledger.audio_produced("tts", &tag, ms(1000), sent + ms(*latency));
        }
        let p = ledger.predict(50);
        assert_eq!(p.samples.0, 4);
        // The fit through the samples, plus the largest residual above it.
        let fit = Fit {
            points: samples.iter().map(|&(x, y)| (x as f64, y as f64)).collect(),
        };
        let expected = fit.center(50.0).unwrap() + fit.p90_above();
        assert!((p.synthesis_ms - expected).abs() < 1e-6);
        assert!(p.synthesis_ms > fit.center(50.0).unwrap());
    }

    #[test]
    fn a_chunk_sent_while_another_is_in_flight_is_not_a_sample() {
        let ledger = SpeechLedger::new();
        let t0 = Instant::now();
        ledger.chunk_sent(&TurnTag::new("t", 0), 20, t0);
        ledger.chunk_sent(&TurnTag::new("t", 1), 20, t0 + ms(10));
        ledger.audio_produced("tts", &TurnTag::new("t", 0), ms(900), t0 + ms(150));
        ledger.audio_produced("tts", &TurnTag::new("t", 1), ms(900), t0 + ms(400));
        assert_eq!(ledger.predict(20).samples.0, 1);
        assert_eq!(ledger.predict(20).synthesis_ms, 150.0);
    }

    #[test]
    fn output_latency_is_sampled_only_from_unqueued_chunks() {
        let ledger = SpeechLedger::new();
        let t0 = Instant::now();
        let first = TurnTag::new("t", 0);
        ledger.chunk_sent(&first, 20, t0);
        ledger.audio_produced("tts", &first, ms(2000), t0 + ms(100));
        ledger.released(&report("t", "alice", 20, 0), t0 + ms(280));
        let p = ledger.predict(20);
        assert_eq!((p.output_ms, p.samples.1), (180.0, 1));
        // Chunk 1 arrives behind 1.5 s of queued audio: its release time is
        // queueing, not output latency.
        let second = TurnTag::new("t", 1);
        ledger.chunk_sent(&second, 20, t0 + ms(400));
        ledger.audio_produced("tts", &second, ms(2000), t0 + ms(500));
        ledger.released(&report("t", "alice", 2020, 1), t0 + ms(2290));
        assert_eq!(ledger.predict(20).samples.1, 1);
    }

    #[test]
    fn an_earlier_turn_still_playing_is_queued_ahead_and_spoils_no_sample() {
        let ledger = SpeechLedger::new();
        let t0 = Instant::now();
        let first = TurnTag::new("t", 0);
        ledger.audio_produced("tts", &first, ms(5000), t0);
        ledger.released(&report("t", "alice", 20, 0), t0 + ms(100));
        // The next reply starts while 4.9 s of the last one is still to play.
        let next = TurnTag::new("u", 0);
        ledger.chunk_sent(&next, 20, t0 + ms(200));
        let view = ledger.view("u", t0 + ms(200));
        assert!(view.queued_ms > 4700.0, "{view:?}");
        ledger.audio_produced("tts", &next, ms(1000), t0 + ms(300));
        // Its first audio leaves once the last reply has played: queueing,
        // not output latency.
        ledger.released(&report("u", "alice", 20, 0), t0 + ms(5100));
        assert_eq!(
            ledger.predict(20).samples.1,
            1,
            "only the first turn's sample"
        );
        assert_eq!(ledger.predict(20).output_ms, 100.0);
    }

    #[test]
    fn an_earlier_turn_whose_reports_stopped_is_done() {
        let ledger = SpeechLedger::new();
        let t0 = Instant::now();
        // 1000 ms produced, 960 ms written: 40 ms was trimmed on the way.
        ledger.audio_produced("tts", &TurnTag::new("t", 0), ms(1000), t0);
        let mut last = report("t", "alice", 960, 0);
        last.drained = true;
        ledger.released(&last, t0 + ms(1000));
        ledger.chunk_sent(&TurnTag::new("u", 0), 20, t0 + ms(1100));
        assert_eq!(ledger.view("u", t0 + ms(1100)).queued_ms, 40.0);
        assert_eq!(ledger.view("u", t0 + ms(2100)).queued_ms, 0.0);
    }

    #[test]
    fn several_members_pace_to_the_least_queued() {
        let ledger = SpeechLedger::new();
        let t0 = Instant::now();
        let tag = TurnTag::new("t", 0);
        ledger.audio_produced("tts", &tag, ms(3000), t0);
        let mut slow = report("t", "bob", 500, 0);
        slow.drained = true;
        let mut fast = report("t", "alice", 2000, 0);
        fast.drained = true;
        ledger.released(&slow, t0 + ms(1000));
        ledger.released(&fast, t0 + ms(1000));
        assert_eq!(ledger.view("t", t0 + ms(1000)).queued_ms, 1000.0);
    }

    #[test]
    fn without_reports_audio_plays_in_real_time_after_the_output_latency() {
        let ledger = SpeechLedger::new();
        let t0 = Instant::now();
        let tag = TurnTag::new("t", 0);
        ledger.audio_produced("tts", &tag, ms(1000), t0);
        let view = ledger.view("t", t0 + ms(800));
        assert!(!view.reported);
        // Plays from 300 ms to 1300 ms: 500 ms left at 800 ms.
        assert_eq!(view.queued_ms, 500.0);
        // Audio produced after a gap plays from when it was produced.
        ledger.audio_produced("tts", &TurnTag::new("t", 1), ms(1000), t0 + ms(3000));
        assert_eq!(ledger.view("t", t0 + ms(3000)).queued_ms, 1000.0);
        assert_eq!(ledger.view("t", t0 + ms(3800)).queued_ms, 500.0);
    }

    #[test]
    fn a_flushed_turn_has_nothing_queued() {
        let ledger = SpeechLedger::new();
        let t0 = Instant::now();
        let tag = TurnTag::new("t", 0);
        ledger.chunk_sent(&TurnTag::new("t", 1), 20, t0);
        ledger.audio_produced("tts", &tag, ms(3000), t0);
        let mut r = report("t", "alice", 200, 0);
        r.flushed = true;
        ledger.released(&r, t0 + ms(300));
        let view = ledger.view("t", t0 + ms(300));
        assert_eq!((view.queued_ms, view.in_flight), (0.0, 0));
        assert_eq!(
            ledger.view("unknown", t0),
            PlayoutView {
                reported: true,
                ..Default::default()
            }
        );
    }
}
