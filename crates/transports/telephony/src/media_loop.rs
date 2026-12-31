//! The per-call RTP media loop, shared by every host of the telephony
//! transport (the `telephony-server` binary, the Python `TelephonyServer`).
//!
//! One task per answered call: inbound RTP is decoded into the pipeline
//! session, and the session's outputs are sent back as RTP, one packet per
//! frame duration. The send side is turn-aware (openspec:
//! add-ai-sdk-voice-library, D7 and D11):
//!
//! - audio is queued with the turn and text chunk in its metadata
//!   (`TurnTag::from_metadata`), and a tagged `speech_end` output is the
//!   chunk's end mark;
//! - what the call has released is published as `audio_released` on the
//!   session bus, for the call leg as the member;
//! - a targeted flush (`SessionControl::request_flush_audio_for`) drops one
//!   turn's queued audio for this call; the session-wide flush
//!   (`request_flush_audio`) drops everything queued.
//!
//! Packets are taken from the queue at the pace they are sent, so a report
//! is at most one frame ahead of the network.
//!
//! While the agent is silent the loop sends silence: carriers end calls
//! that stop sending, and NAT bindings close. Silence is counted and tapped
//! as such, never as the agent's speech.

#[cfg(test)]
#[path = "media_loop_tests.rs"]
mod tests;

use crate::codec::CodecMap;
use crate::dtmf::DtmfDetector;
use crate::metrics::{CallCounters, CallStats};
use crate::rtp::{
    OutboundFrame, RtpMediaSession, RtpOutboundMediaSession, RtpPacket, RtpPortLease,
};
use crate::rtp_source::{Admission, RtpSource, StreamProof, TrustedSources};
use crate::session::ParticipantRole;
use crate::srtp::{MediaSecurity, SrtpKeys};
use crate::tap::TapSender;
use crate::transport::AcceptedCall;
use crate::{AudioCodec, Result};
use remotemedia_core::data::RuntimeData;
use remotemedia_core::transport::data::participant;
use remotemedia_core::transport::session_control::SessionControl;
use remotemedia_core::transport::turn_audio::{FlushTarget, TurnTag};
use remotemedia_core::transport::{StreamSession, TransportData};
use std::collections::VecDeque;
use std::future::Future;
use std::net::SocketAddr;
use std::sync::atomic::Ordering::Relaxed;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::net::UdpSocket;
use tokio::sync::{broadcast, mpsc};
use tracing::{debug, info, warn};

/// Jitter buffer depth of a call's inbound RTP, in packets.
const JITTER_DEPTH_PACKETS: usize = 4;
/// How long packets wait for a missing one before it is given up although
/// fewer than the buffer's depth have come: the caller may have paused.
const MAX_JITTER_WAIT: Duration = Duration::from_millis(80);
/// How long nothing may come from the caller before the pipeline is given
/// silence, so that what listens for the end of speech still finds it.
const FILL_AFTER: Duration = Duration::from_millis(100);
/// How long one batch of caller audio may hold up the loop when the pipeline
/// does not take it.
const INPUT_PATIENCE: Duration = Duration::from_millis(5);
/// Caller frames kept for a pipeline that does not take them (2 s); then the
/// oldest are dropped.
const MAX_WAITING_INPUT: usize = 100;
/// Agent audio kept for one call by default (2 min). Beyond it the pipeline
/// waits.
const DEFAULT_MAX_QUEUED: Duration = Duration::from_secs(120);
/// Datagrams taken from the socket before the loop looks elsewhere.
const RECEIVE_BATCH: usize = 32;

/// Why a call's media ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MediaEnd {
    /// The host stopped it.
    Shutdown,
    /// The pipeline session ended.
    PipelineEnded,
    /// The RTP socket failed.
    SocketFailed,
    /// Nothing came from the caller for `media_timeout`.
    CallerSilent,
}

/// What the media tells the call's signalling.
#[derive(Debug, Clone, Copy)]
pub(crate) enum MediaNotice {
    /// A key was pressed; once per press.
    Digit(char),
    /// The caller speaks to us since then, from the address it named.
    CallerAudio(Instant),
}

/// A change to a running call's media (answer confirmed, re-INVITE).
#[derive(Debug, Clone)]
pub(crate) enum MediaUpdate {
    /// The caller confirmed the answer: media is due from now on.
    Answered,
    /// The caller described its media again.
    Renegotiated {
        remote: Option<SocketAddr>,
        codec: AudioCodec,
        payload_type: u8,
        codec_map: CodecMap,
        telephone_event: Option<u8>,
        /// `None`: plain RTP.
        srtp: Option<SrtpKeys>,
        /// False while the caller has the call on hold.
        send: bool,
    },
}

/// The send side of one call: the session's outputs in, paced RTP datagrams
/// out, `audio_released` reports to the session bus.
pub struct CallAudioSender {
    outbound: RtpOutboundMediaSession,
    /// The call leg's participant id: the `member` of its reports, and the
    /// name a targeted flush or an addressed output uses for this call.
    member: String,
    control: Option<Arc<SessionControl>>,
}

impl CallAudioSender {
    pub fn new(
        outbound: RtpOutboundMediaSession,
        member: impl Into<String>,
        control: Option<Arc<SessionControl>>,
    ) -> Self {
        Self {
            outbound,
            member: member.into(),
            control,
        }
    }

    /// The call leg's participant id.
    pub fn member(&self) -> &str {
        &self.member
    }

    /// The RTP session, for audio that is not a pipeline output.
    pub fn outbound_mut(&mut self) -> &mut RtpOutboundMediaSession {
        &mut self.outbound
    }

    /// Queue one pipeline output for this call.
    ///
    /// - An output addressed (`participant.to`) to other members is skipped.
    /// - Audio is queued under the turn and chunk in its metadata, or
    ///   untagged without them.
    /// - A `speech_end` Json output marks the end of its chunk.
    /// - Anything else is ignored.
    ///
    /// Rejected audio drops everything queued, as the RTP session requires.
    pub fn push_output(&mut self, output: TransportData) -> Result<()> {
        if !participant::is_for(&output.metadata, &self.member) {
            return Ok(());
        }
        let tag = TurnTag::from_metadata(&output.metadata);
        match output.data {
            RuntimeData::Audio {
                samples,
                sample_rate,
                channels,
                ..
            } => {
                let queued = self.outbound.queue_audio_tagged(
                    samples.into_shared(),
                    sample_rate,
                    channels,
                    tag,
                );
                if queued.is_err() {
                    self.flush_all();
                }
                queued
            }
            RuntimeData::Json(value)
                if value.get("kind").and_then(|kind| kind.as_str()) == Some("speech_end") =>
            {
                self.outbound.mark_chunk_end(tag);
                Ok(())
            }
            _ => Ok(()),
        }
    }

    /// The agent audio to send now, with its PCM; a last piece shorter than
    /// a frame is filled up with silence.
    fn next_agent_frame(&mut self) -> Option<OutboundFrame> {
        let frame = match self.outbound.next_frame(true) {
            Ok(frame) => frame,
            Err(error) => {
                warn!("RTP output rejected for {}: {}", self.member, error);
                self.outbound.clear_pending_audio();
                None
            }
        };
        self.publish_reports();
        frame
    }

    /// The datagram to send now, if a whole frame is queued. Call once per
    /// frame duration and send what it returns. Publishes the reports that
    /// became due.
    pub fn next_datagram(&mut self) -> Option<Vec<u8>> {
        let datagram = match self.outbound.next_audio_datagram() {
            Ok(datagram) => datagram,
            Err(error) => {
                warn!("RTP output rejected for {}: {}", self.member, error);
                self.outbound.clear_pending_audio();
                None
            }
        };
        self.publish_reports();
        datagram
    }

    /// Apply a session's targeted flush if it names this call (or nobody).
    /// Returns the samples dropped, `None` when the flush is for others.
    pub fn apply_flush(&mut self, target: &FlushTarget) -> Option<usize> {
        let dropped = self.outbound.apply_flush(target, &self.member);
        self.publish_reports();
        dropped
    }

    /// The session-wide flush: drop everything queued, of every turn.
    pub fn flush_all(&mut self) {
        self.outbound.clear_pending_audio();
        self.publish_reports();
    }

    fn publish_reports(&mut self) {
        let reports = self.outbound.take_release_reports(&self.member);
        if let Some(control) = &self.control {
            for report in reports {
                control.publish_audio_released(report);
            }
        }
    }
}

/// The media of one answered call, ready to [`run`](Self::run).
pub struct CallMedia {
    pub call_id: String,
    pub stream: Box<dyn StreamSession>,
    pub rtp_socket: Arc<UdpSocket>,
    pub local_rtp_addr: SocketAddr,
    /// Where RTP is sent until the caller's packets show their source.
    pub remote_rtp_addr: SocketAddr,
    pub inbound: RtpMediaSession,
    pub sender: CallAudioSender,
    /// One RTP packet is sent per `frame_duration`.
    pub frame_duration: Duration,
    /// Targeted flush requests of the session (`AcceptedCall::flush_requests`).
    pub flush_requests: Option<mpsc::Receiver<FlushTarget>>,
    /// Session-wide flush requests (`AcceptedCall::session_flushes`).
    pub session_flushes: Option<broadcast::Receiver<()>>,
    /// Silence frames sent before anything else, to open NAT bindings; not
    /// needed with `continuous`.
    pub nat_punch_frames: usize,
    /// Send silence while no agent audio is queued, and give the pipeline
    /// silence while nothing comes from the caller. Without it, both stop.
    pub continuous: bool,
    /// End the call when nothing came from the caller for this long.
    pub media_timeout: Option<Duration>,
    /// Agent audio queued before the pipeline has to wait.
    pub max_queued: Duration,
    /// Addresses the caller's RTP may come from besides `remote_rtp_addr`.
    /// `None`: the first source is believed.
    pub trusted_sources: Option<TrustedSources>,
    pub(crate) security: MediaSecurity,
    pub(crate) counters: Arc<CallCounters>,
    pub(crate) tap: Option<TapSender>,
    pub(crate) notices: Option<mpsc::UnboundedSender<MediaNotice>>,
    pub(crate) updates: Option<mpsc::UnboundedReceiver<MediaUpdate>>,
    /// Held so the RTP port stays allocated while the call runs.
    _rtp_port: Option<RtpPortLease>,
}

impl CallMedia {
    /// The media of an accepted call. Send `accepted.response` to the caller
    /// before or after; this does not.
    pub fn from_accepted(accepted: AcceptedCall) -> Self {
        let AcceptedCall {
            copies,
            response: _,
            stream,
            rtp_socket,
            local_rtp_addr,
            remote_rtp_addr,
            negotiated_audio,
            codec_map,
            call_id,
            leg_id,
            session_control,
            flush_requests,
            session_flushes,
            rtp_port,
        } = accepted;
        let inbound = RtpMediaSession::new(
            call_id.clone(),
            leg_id.clone(),
            ParticipantRole::User,
            codec_map,
            JITTER_DEPTH_PACKETS,
        )
        .with_payload_types(negotiated_audio.payload_type, None)
        .with_copy_context(copies.clone());
        let (outbound, ptime_ms) = match RtpOutboundMediaSession::new(
            negotiated_audio.codec,
            negotiated_audio.payload_type,
            rand::random(),
            rand::random(),
            rand::random(),
            negotiated_audio.ptime_ms,
        ) {
            Ok(outbound) => (outbound, negotiated_audio.ptime_ms),
            Err(error) => {
                warn!(
                    "outbound RTP for call {} falls back to PCMU/20ms: {}",
                    call_id, error
                );
                let fallback =
                    RtpOutboundMediaSession::new(AudioCodec::Pcmu, 0, rand::random(), 1, 0, 20)
                        .expect("PCMU 20 ms outbound RTP session");
                (fallback, 20)
            }
        };
        Self {
            call_id,
            stream,
            rtp_socket: Arc::new(rtp_socket),
            local_rtp_addr,
            remote_rtp_addr,
            inbound,
            sender: CallAudioSender::new(
                outbound.with_copy_context(copies),
                leg_id,
                session_control,
            ),
            frame_duration: Duration::from_millis(u64::from(ptime_ms)),
            flush_requests,
            session_flushes,
            nat_punch_frames: 0,
            continuous: true,
            media_timeout: None,
            max_queued: DEFAULT_MAX_QUEUED,
            trusted_sources: None,
            security: MediaSecurity::Plain,
            counters: Arc::default(),
            tap: None,
            notices: None,
            updates: None,
            _rtp_port: Some(rtp_port),
        }
    }

    /// Media built by hand, for a host that does not use
    /// [`AcceptedCall`] (and for tests).
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        call_id: impl Into<String>,
        stream: Box<dyn StreamSession>,
        rtp_socket: Arc<UdpSocket>,
        remote_rtp_addr: SocketAddr,
        inbound: RtpMediaSession,
        sender: CallAudioSender,
        frame_duration: Duration,
    ) -> Self {
        let local_rtp_addr = rtp_socket
            .local_addr()
            .unwrap_or_else(|_| SocketAddr::from(([0, 0, 0, 0], 0)));
        Self {
            call_id: call_id.into(),
            stream,
            rtp_socket,
            local_rtp_addr,
            remote_rtp_addr,
            inbound,
            sender,
            frame_duration,
            flush_requests: None,
            session_flushes: None,
            nat_punch_frames: 0,
            continuous: false,
            media_timeout: None,
            max_queued: DEFAULT_MAX_QUEUED,
            trusted_sources: None,
            security: MediaSecurity::Plain,
            counters: Arc::default(),
            tap: None,
            notices: None,
            updates: None,
            _rtp_port: None,
        }
    }

    /// Keep the RTP port allocated for as long as the media exists.
    pub(crate) fn hold_rtp_port(&mut self, rtp_port: RtpPortLease) {
        self._rtp_port = Some(rtp_port);
    }

    /// Live counters of this call.
    pub fn stats(&self) -> CallStats {
        self.counters.snapshot()
    }

    /// Run the call's media until `shutdown` completes, the pipeline session
    /// ends, the RTP socket fails or the caller falls silent for
    /// `media_timeout`; then close the stream.
    ///
    /// Outbound audio is paced: one packet per frame duration.
    pub async fn run<F: Future>(mut self, shutdown: F) -> MediaEnd {
        tokio::pin!(shutdown);
        let call_id = self.call_id.clone();
        if self.nat_punch_frames > 0 {
            self.punch_nat().await;
        }

        let mut flush_requests = self.flush_requests.take();
        let mut session_flushes = self.session_flushes.take();
        let mut updates = self.updates.take();
        // Media is due from the answer, told by an update if there are any.
        let due_since = updates.is_none().then(Instant::now);
        let max_queued = self.max_queued;
        let socket = Arc::clone(&self.rtp_socket);
        let mut running = RunningCall::new(self, due_since);
        let mut buf = vec![0u8; MAX_DATAGRAM];

        let mut pace = tokio::time::interval(running.media.frame_duration);
        // A packet counts as released when it is taken, so it must leave at
        // its pace: a tick missed by a whole period is skipped, never made
        // up in a burst, and the ticks stay on the 20 ms grid.
        pace.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

        let end = loop {
            let may_queue = running.media.sender.outbound.queued() < max_queued;
            tokio::select! {
                biased;
                _ = &mut shutdown => {
                    info!("shutdown of media loop for call {}", call_id);
                    break MediaEnd::Shutdown;
                }
                target = next_flush(&mut flush_requests) => {
                    if let Some(dropped) = running.media.sender.apply_flush(&target) {
                        debug!(
                            "call {} flushed {} queued samples of turn {}",
                            call_id, dropped, target.turn_id
                        );
                    }
                }
                _ = next_session_flush(&mut session_flushes) => {
                    running.media.sender.flush_all();
                }
                update = next_update(&mut updates) => running.update(update),
                _ = pace.tick() => {
                    if let Some(end) = running.tick().await {
                        break end;
                    }
                }
                received = socket.recv_from(&mut buf) => {
                    match received {
                        Ok((len, source)) => running.receive(&mut buf, len, source).await,
                        // Windows reports an ICMP port-unreachable for a
                        // packet we sent (the caller's port is not open
                        // yet) as a failed receive. The socket is fine.
                        Err(error) if matches!(
                            error.kind(),
                            std::io::ErrorKind::ConnectionReset
                                | std::io::ErrorKind::ConnectionRefused
                        ) => {
                            debug!("RTP port unreachable for call {}: {}", call_id, error);
                        }
                        Err(error) => {
                            warn!("RTP recv error for call {}: {}", call_id, error);
                            break MediaEnd::SocketFailed;
                        }
                    }
                }
                output = running.media.stream.recv_output(), if may_queue => {
                    match output {
                        Ok(Some(output)) => {
                            if let Err(error) = running.media.sender.push_output(output) {
                                warn!("RTP PCM input rejected for call {}: {}", call_id, error);
                            }
                        }
                        Ok(None) | Err(_) => break MediaEnd::PipelineEnded,
                    }
                }
            }
        };

        if let Err(error) = running.media.stream.close().await {
            warn!("closing pipeline stream of call {}: {}", call_id, error);
        }
        info!("media loop ended for call {}: {:?}", call_id, end);
        end
    }

    async fn punch_nat(&mut self) {
        info!(
            "RTP NAT punching: {} silence frames to {} for call {}",
            self.nat_punch_frames, self.remote_rtp_addr, self.call_id
        );
        let silence = vec![0.0f32; self.sender.outbound.samples_per_frame()];
        for _ in 0..self.nat_punch_frames {
            match self.sender.outbound.packetize_audio_datagram(&silence) {
                Ok(datagram) => {
                    let _ = self
                        .rtp_socket
                        .send_to(&datagram, self.remote_rtp_addr)
                        .await;
                }
                Err(error) => {
                    warn!("RTP silence rejected for call {}: {}", self.call_id, error)
                }
            }
            tokio::time::sleep(self.frame_duration).await;
        }
    }
}

/// Largest datagram an RTP packet of a call can be.
const MAX_DATAGRAM: usize = 1500;

/// A call's media while its loop runs.
struct RunningCall {
    media: CallMedia,
    source: RtpSource,
    /// Taken when it has shown the caller's stream.
    stream_proof: Option<StreamProof>,
    dtmf: DtmfDetector,
    /// False while the caller has the call on hold.
    sending: bool,
    /// Caller audio the pipeline has not taken yet.
    input: VecDeque<TransportData>,
    started: Instant,
    /// Frame times accounted for since `started`.
    ticks: u64,
    /// The last audio, keypad or noise packet of the caller.
    heard: Instant,
    /// Since when packets wait behind a missing one.
    waiting_since: Option<Instant>,
    /// The media timeout counts from here.
    due_since: Option<Instant>,
}

impl RunningCall {
    fn new(media: CallMedia, due_since: Option<Instant>) -> Self {
        let now = Instant::now();
        // `0.0.0.0` or port 0: the caller has not said where yet.
        let remote = Some(media.remote_rtp_addr)
            .filter(|addr| !addr.ip().is_unspecified() && addr.port() != 0);
        Self {
            source: RtpSource::new(remote, media.trusted_sources.clone()),
            stream_proof: media.notices.is_some().then(StreamProof::default),
            dtmf: DtmfDetector::default(),
            sending: true,
            input: VecDeque::new(),
            started: now,
            ticks: 0,
            heard: now,
            waiting_since: None,
            due_since,
            media,
        }
    }

    fn update(&mut self, update: MediaUpdate) {
        let now = Instant::now();
        match update {
            MediaUpdate::Answered => self.due_since = Some(now),
            MediaUpdate::Renegotiated {
                remote,
                codec,
                payload_type,
                codec_map,
                telephone_event,
                srtp,
                send,
            } => {
                if let Err(error) = self.media.security.agree(srtp) {
                    warn!("call {}: {}", self.media.call_id, error);
                    return;
                }
                let outbound = &mut self.media.sender.outbound;
                if let Err(error) = outbound.switch_codec(codec, payload_type) {
                    warn!("call {}: {}", self.media.call_id, error);
                    return;
                }
                self.media.inbound.set_codec_map(codec_map);
                self.media
                    .inbound
                    .set_payload_types(payload_type, telephone_event);
                self.source.set_offered(remote);
                self.sending = send;
                self.due_since = self.due_since.map(|_| now);
            }
        }
    }

    /// One frame time: send a packet, tap both directions, and see to what
    /// the caller did not send.
    async fn tick(&mut self) -> Option<MediaEnd> {
        let now = Instant::now();
        let period = self.media.frame_duration;
        let due = (now.duration_since(self.started).as_nanos() / period.as_nanos().max(1)) as u64;
        let missed = due.saturating_sub(self.ticks).min(u64::from(u32::MAX)) as u32;
        if missed > 0 {
            // The machine stalled. What follows belongs at its own time.
            self.media.sender.outbound.skip_frames(missed);
            if let Some(tap) = &mut self.media.tap {
                for _ in 0..missed {
                    tap.tick(now, None);
                }
            }
        }
        self.ticks = due.max(self.ticks) + 1;

        self.send(now).await;

        let counters = Arc::clone(&self.media.counters);
        counters.queued_us.store(
            self.media.sender.outbound.queued().as_micros() as u64,
            Relaxed,
        );

        if self.media.inbound.is_waiting() {
            let since = *self.waiting_since.get_or_insert(now);
            if now.duration_since(since) >= MAX_JITTER_WAIT {
                self.waiting_since = None;
                let frames = self.media.inbound.give_up_waiting();
                counters.record_jitter(self.media.inbound.jitter_stats());
                self.take_frames(frames);
            }
        } else {
            self.waiting_since = None;
        }
        if self.media.continuous && now.duration_since(self.heard) >= FILL_AFTER {
            let silence = self.media.inbound.fill_frame();
            self.input.push_back(silence);
        }
        self.feed_pipeline().await;

        let timeout = self.media.media_timeout?;
        let due_since = self.due_since.filter(|_| self.sending)?;
        (now.duration_since(self.heard.max(due_since)) >= timeout).then_some(MediaEnd::CallerSilent)
    }

    async fn send(&mut self, now: Instant) {
        let destination = self
            .source
            .destination()
            .filter(|_| self.sending && !matches!(self.media.security, MediaSecurity::AwaitingKey));
        let Some(destination) = destination else {
            // Nobody to send to: agent audio waits until there is.
            self.media.sender.outbound.skip_frames(1);
            if let Some(tap) = &mut self.media.tap {
                tap.tick(now, None);
            }
            return;
        };
        let counters = &self.media.counters;
        let sender = &mut self.media.sender;
        let agent = sender.next_agent_frame();
        let packet = match &agent {
            Some(frame) => {
                CallCounters::add_time(&counters.agent_audio_us, frame.duration);
                Some(frame.packet.clone())
            }
            None if self.media.continuous => {
                let silence = vec![0.0f32; sender.outbound.samples_per_frame()];
                CallCounters::add_time(&counters.silence_sent_us, self.media.frame_duration);
                sender
                    .outbound
                    .packetize_audio_frame(&silence)
                    .map_err(|error| warn!("RTP silence rejected: {error}"))
                    .ok()
            }
            None => None,
        };
        let datagram = packet.and_then(|packet| {
            let datagram = sender
                .outbound
                .serialize(&packet)
                .map_err(|error| warn!("RTP output rejected for {}: {error}", sender.member))
                .ok()?;
            let datagram = match &mut self.media.security {
                MediaSecurity::Plain => datagram,
                MediaSecurity::AwaitingKey => return None,
                MediaSecurity::Srtp(srtp) => srtp
                    .protect(&datagram)
                    .map_err(|error| warn!("RTP output of {}: {error}", sender.member))
                    .ok()?,
            };
            Some((datagram, packet.payload.len()))
        });
        if let Some((datagram, payload)) = datagram {
            match self.media.rtp_socket.send_to(&datagram, destination).await {
                Ok(_) => {
                    CallCounters::add(&counters.packets_out, 1);
                    CallCounters::add(&counters.bytes_out, payload as u64);
                }
                Err(error) => debug!("RTP send to {destination} failed: {error}"),
            }
        }
        if let Some(tap) = &mut self.media.tap {
            tap.tick(now, agent.as_ref().map(|frame| &frame.pcm[..]));
        }
    }

    /// Take a received datagram, and what else is waiting, so the socket does
    /// not back up.
    async fn receive(&mut self, buf: &mut Vec<u8>, len: usize, source: SocketAddr) {
        let mut next = Some((len, source));
        let mut taken = 0;
        while let Some((len, source)) = next {
            let mut datagram = std::mem::replace(buf, vec![0; MAX_DATAGRAM]);
            datagram.truncate(len);
            self.receive_datagram(datagram, source);
            taken += 1;
            next = (taken < RECEIVE_BATCH)
                .then(|| self.media.rtp_socket.try_recv_from(buf).ok())
                .flatten();
        }
        self.feed_pipeline().await;
    }

    fn receive_datagram(&mut self, datagram: Vec<u8>, source: SocketAddr) {
        let now = Instant::now();
        let counters = Arc::clone(&self.media.counters);
        let datagram = match &mut self.media.security {
            MediaSecurity::Plain => Some(datagram),
            MediaSecurity::AwaitingKey => None,
            MediaSecurity::Srtp(srtp) => srtp.unprotect(datagram),
        };
        let packet = datagram.map(|datagram| RtpPacket::parse_owned(datagram.into()));
        let packet = match packet {
            Some(Ok(packet)) if self.media.inbound.recognizes(&packet.info) => packet,
            // RTCP on the RTP port, a codec never agreed on, no RTP, or not
            // encrypted by the caller.
            _ => {
                CallCounters::add(&counters.rejected, 1);
                return;
            }
        };
        match self.source.admit(source, now) {
            Admission::Current => {}
            Admission::New => {
                info!(
                    "call {}: caller RTP comes from {}",
                    self.media.call_id, source
                );
                // The caller's media is flowing: it can hear output even if
                // its ACK never reached us.
                if let Some(control) = &self.media.sender.control {
                    control.publish_media_ready(
                        self.media.sender.member(),
                        "telephony",
                        &self.media.call_id,
                    );
                }
            }
            Admission::Refused => {
                CallCounters::add(&counters.rejected, 1);
                return;
            }
        }
        self.heard = now;
        counters.heard(now);
        if self.source.is_offered(source) {
            counters.heard_at_named_address(now);
            let proof = self.stream_proof.as_mut();
            if let Some(since) = proof.and_then(|proof| proof.packet(&packet.info, now)) {
                self.stream_proof = None;
                if let Some(notices) = &self.media.notices {
                    let _ = notices.send(MediaNotice::CallerAudio(since));
                }
            }
        }
        CallCounters::add(&counters.packets_in, 1);
        CallCounters::add(&counters.bytes_in, packet.payload.len() as u64);

        // Digits are taken as they arrive: the detector sorts out repeats,
        // and any one packet of a press is enough.
        if self
            .media
            .inbound
            .is_telephone_event(packet.info.payload_type)
        {
            let digit =
                self.dtmf
                    .packet(packet.info.timestamp, packet.info.marker, &packet.payload);
            if let (Some(digit), Some(notices)) = (digit, &self.media.notices) {
                let _ = notices.send(MediaNotice::Digit(digit));
            }
        }

        let frames = self.media.inbound.receive_packet(packet);
        counters.record_jitter(self.media.inbound.jitter_stats());
        self.take_frames(frames);
    }

    /// Queue decoded caller audio for the pipeline and the tap.
    fn take_frames(&mut self, frames: Result<Vec<TransportData>>) {
        let frames = match frames {
            Ok(frames) => frames,
            Err(error) => {
                debug!(
                    "RTP decode error for call {}: {}",
                    self.media.call_id, error
                );
                return;
            }
        };
        for frame in frames {
            if let RuntimeData::Audio {
                samples,
                sample_rate,
                ..
            } = &frame.data
            {
                let us = samples.len() as u64 * 1_000_000 / u64::from((*sample_rate).max(1));
                CallCounters::add(&self.media.counters.caller_audio_us, us);
                if let Some(tap) = &mut self.media.tap {
                    tap.received(samples);
                }
            }
            self.input.push_back(frame);
        }
    }

    /// Give the pipeline the caller audio it takes. One that is busy or stuck
    /// must not hold up what the caller hears.
    async fn feed_pipeline(&mut self) {
        let patience = tokio::time::Instant::now() + INPUT_PATIENCE;
        while let Some(frame) = self.input.front() {
            let sent =
                tokio::time::timeout_at(patience, self.media.stream.send_input(frame.clone()))
                    .await;
            match sent {
                Ok(Ok(())) => {
                    self.input.pop_front();
                }
                Ok(Err(error)) => {
                    debug!(
                        "pipeline input failed for call {}: {}",
                        self.media.call_id, error
                    );
                    self.input.clear();
                }
                Err(_) => break,
            }
        }
        let excess = self.input.len().saturating_sub(MAX_WAITING_INPUT);
        if excess > 0 {
            self.input.drain(..excess);
            CallCounters::add(&self.media.counters.input_dropped, excess as u64);
        }
    }
}

/// The next change of the call's media; never resolves without a receiver.
async fn next_update(updates: &mut Option<mpsc::UnboundedReceiver<MediaUpdate>>) -> MediaUpdate {
    loop {
        match updates {
            Some(receiver) => match receiver.recv().await {
                Some(update) => return update,
                None => *updates = None,
            },
            None => std::future::pending::<()>().await,
        }
    }
}

/// The next targeted flush; never resolves without a receiver.
async fn next_flush(requests: &mut Option<mpsc::Receiver<FlushTarget>>) -> FlushTarget {
    loop {
        match requests {
            Some(receiver) => match receiver.recv().await {
                Some(target) => return target,
                None => *requests = None,
            },
            None => std::future::pending::<()>().await,
        }
    }
}

/// The next session-wide flush; never resolves without a receiver.
async fn next_session_flush(flushes: &mut Option<broadcast::Receiver<()>>) {
    loop {
        match flushes {
            Some(receiver) => match receiver.recv().await {
                // Missed requests are one flush: everything queued goes.
                Ok(()) | Err(broadcast::error::RecvError::Lagged(_)) => return,
                Err(broadcast::error::RecvError::Closed) => *flushes = None,
            },
            None => std::future::pending::<()>().await,
        }
    }
}
