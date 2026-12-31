//! Spoken-so-far reports and targeted flush on one audio track
//! (openspec: add-ai-sdk-voice-library, tasks 2.2 and 2.3a).
use super::*;
use crate::media::audio_sender::ReleaseReporter;
use remotemedia_core::transport::turn_audio::{AudioReleased, TurnTag};
use std::sync::Mutex;
use webrtc::rtp_transceiver::rtp_codec::RTCRtpCodecCapability;

type Reports = Arc<Mutex<Vec<AudioReleased>>>;

pub(crate) fn track() -> Arc<AudioTrack> {
    Arc::new(
        AudioTrack::new(
            Arc::new(TrackLocalStaticSample::new(
                RTCRtpCodecCapability {
                    mime_type: "audio/opus".into(),
                    ..Default::default()
                },
                "audio".into(),
                "stream".into(),
            )),
            AudioEncoderConfig {
                sample_rate: 48000,
                channels: 1,
                // Deep enough that queueing a test's audio never waits for
                // the sender ([`queue_long_chunk`]).
                ring_buffer_capacity: 1500,
                ..Default::default()
            },
        )
        .unwrap(),
    )
}

async fn reporting_track(member: &str) -> (Arc<AudioTrack>, Reports) {
    let track = track();
    let reports: Reports = Default::default();
    let sink = reports.clone();
    track
        .set_release_reporter(ReleaseReporter::new(member, "default", move |report| {
            sink.lock().unwrap().push(report)
        }))
        .await;
    (track, reports)
}

/// `ms` of 48 kHz mono audio tagged with a turn and chunk.
pub(crate) async fn speak(track: &AudioTrack, turn: &str, chunk: u64, ms: usize) {
    track
        .send_audio_tagged(
            vec![0.1f32; 48 * ms].into(),
            48000,
            CopyContext::legacy(),
            Some(TurnTag::new(turn, chunk)),
        )
        .await
        .unwrap();
}

/// Keep the track's sender from taking anything more until it is shut down,
/// so that what is queued from here on can be counted: the sender paces, and
/// it is given one silent frame that lasts an hour. Without this a test counts
/// a queue that empties by a frame every 20 ms, however late the test runs.
pub(crate) async fn hold(track: &AudioTrack) {
    let sender = track.sender.read().await.as_ref().unwrap().clone();
    let silence = vec![0xf8, 0xff, 0xfe];
    sender
        .enqueue_frame(silence, 960, Duration::from_secs(3600))
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(5), async {
        while sender.buffer_len() > 0 {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    })
    .await
    .expect("the sender takes the frame that holds it");
}

/// The length of [`queue_long_chunk`]: more than [`wait_for`] waits, so a
/// running sender cannot reach its end while a test looks for a report.
const LONG_CHUNK_MS: u64 = 24_000;

/// Queue a chunk of a turn that the sender does not finish during a test. Its
/// frames are not encoded here, which would take seconds.
async fn queue_long_chunk(track: &AudioTrack, turn: &str, chunk: u64) {
    let sender = track.sender.read().await.as_ref().unwrap().clone();
    for _ in 0..LONG_CHUNK_MS / 20 {
        sender
            .enqueue_frame_tagged(
                vec![0xf8, 0xff, 0xfe],
                960,
                Duration::from_millis(20),
                Some(TurnTag::new(turn, chunk)),
            )
            .await
            .unwrap();
    }
}

async fn wait_for(reports: &Reports, what: impl Fn(&AudioReleased) -> bool) -> AudioReleased {
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if let Some(found) = reports.lock().unwrap().iter().find(|r| what(r)) {
                return found.clone();
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("no matching audio_released report")
}

#[tokio::test]
async fn interrupted_turn_reports_a_strict_prefix_and_no_queued_frames() {
    let (track, reports) = reporting_track("alice").await;
    let started = std::time::Instant::now();
    // Two text chunks of 400 ms and a long one, sent at real time.
    speak(&track, "t1", 0, 400).await;
    speak(&track, "t1", 1, 400).await;
    queue_long_chunk(&track, "t1", 2).await;
    let queued_ms = 800 + LONG_CHUNK_MS;
    // Let part of the turn leave: at least into the second chunk.
    wait_for(&reports, |r| r.released_ms >= 440).await;
    let dropped = track.flush_turn("t1", true).await;
    assert!(dropped > 0, "frames were still queued at the flush");

    let after = wait_for(&reports, |r| r.flushed).await;
    let elapsed = started.elapsed();
    assert_eq!(after.member, "alice");
    assert_eq!(after.turn_id, "t1");
    assert!(after.released_ms < queued_ms, "a prefix: {after:?}");
    assert!(after.chunks_released < 3, "a strict prefix: {after:?}");
    assert!(
        after.chunks_released >= 1,
        "the first chunk was sent: {after:?}"
    );
    // Exactly what was written to the track: the RTP clock advances 960
    // samples per written 20 ms frame, and dropped frames never advance it.
    assert_eq!(after.released_ms, u64::from(track.timestamp().await) / 48);
    assert_eq!(after.released_ms + dropped as u64 * 20, queued_ms);
    // A chunk counts once audio of a later chunk has been written.
    assert_eq!(
        after.chunks_released,
        ((after.released_ms - 20) / 400).min(2)
    );

    // Nothing of the turn is sent or reported after the flush.
    tokio::time::sleep(Duration::from_millis(120)).await;
    assert_eq!(u64::from(track.timestamp().await) / 48, after.released_ms);
    let last = reports.lock().unwrap().last().cloned().unwrap();
    assert_eq!(last.released_ms, after.released_ms);
    // While sending there is a report at first and then at most one per 100 ms
    // of time, which is more than the audio sent when the sender runs late.
    // The flush adds one.
    let count = reports
        .lock()
        .unwrap()
        .iter()
        .filter(|r| !r.drained)
        .count() as u128;
    assert!(
        count <= elapsed.as_millis() / 100 + 2,
        "{count} reports in {elapsed:?}"
    );
    track.shutdown().await.unwrap();
}

#[tokio::test]
async fn completed_turn_reports_every_chunk_at_its_end_mark() {
    let (track, reports) = reporting_track("alice").await;
    speak(&track, "t1", 0, 60).await;
    speak(&track, "t1", 1, 60).await;
    track
        .finish_audio_tagged(Some(TurnTag::new("t1", 1)))
        .await
        .unwrap();
    let done = wait_for(&reports, |r| r.chunks_released == 2).await;
    assert_eq!(done.released_ms, 120);
    assert!(!done.flushed);
    track.shutdown().await.unwrap();
}

#[tokio::test]
async fn flushing_a_turn_leaves_the_later_turn_and_other_tracks_intact() {
    let (alice, _) = reporting_track("alice").await;
    let (bob, _) = reporting_track("bob").await;
    hold(&alice).await;
    hold(&bob).await;
    speak(&alice, "t", 0, 400).await;
    speak(&alice, "u", 0, 400).await;
    speak(&bob, "t", 0, 400).await;

    assert_eq!(alice.flush_turn("t", true).await, 20);
    assert_eq!(alice.queued_frames_for_turn(Some("t")).await, 0);
    assert_eq!(alice.queued_frames_for_turn(Some("u")).await, 20);
    assert_eq!(bob.queued_frames_for_turn(Some("t")).await, 20);

    // drop_rest: later audio of the flushed turn is refused for alice only.
    speak(&alice, "t", 1, 100).await;
    speak(&bob, "t", 1, 100).await;
    assert_eq!(alice.queued_frames_for_turn(Some("t")).await, 0);
    assert_eq!(bob.queued_frames_for_turn(Some("t")).await, 25);
    // Other turns still play for alice.
    speak(&alice, "v", 0, 100).await;
    assert_eq!(alice.queued_frames_for_turn(Some("v")).await, 5);
    alice.shutdown().await.unwrap();
    bob.shutdown().await.unwrap();
}

#[tokio::test]
async fn flush_without_drop_rest_accepts_later_audio_of_the_turn() {
    let (alice, _) = reporting_track("alice").await;
    hold(&alice).await;
    speak(&alice, "t", 0, 200).await;
    assert_eq!(alice.flush_turn("t", false).await, 10);
    speak(&alice, "t", 1, 100).await;
    assert_eq!(alice.queued_frames_for_turn(Some("t")).await, 5);
    alice.shutdown().await.unwrap();
}

#[tokio::test]
async fn session_wide_flush_still_drops_every_turn_and_untagged_audio() {
    let (alice, reports) = reporting_track("alice").await;
    // Still being sent at the flush, however late that comes.
    queue_long_chunk(&alice, "t", 0).await;
    speak(&alice, "u", 0, 200).await;
    alice
        .send_audio(Arc::new(vec![0.1f32; 4800]), 48000)
        .await
        .unwrap();
    wait_for(&reports, |r| r.turn_id == "t").await;
    let dropped = alice.flush_send_buffer().await as u64;
    assert_eq!(alice.queued_frames_for_turn(Some("t")).await, 0);
    assert_eq!(alice.queued_frames_for_turn(None).await, 0);
    assert_eq!(alice.queued_frames_for_turn(Some("u")).await, 0);
    // The turn being sent is reported once after the flush.
    let after = wait_for(&reports, |r| r.flushed).await;
    assert_eq!(after.turn_id, "t");
    // Dropped: what was left of t, 200 ms of u and 100 ms of no turn.
    assert_eq!(after.released_ms + dropped * 20, LONG_CHUNK_MS + 300);
    alice.shutdown().await.unwrap();
}
