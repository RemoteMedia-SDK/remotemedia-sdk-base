//! RTP media primitives.

#[cfg(test)]
#[path = "rtp_copy_tests.rs"]
mod copy_tests;

#[cfg(test)]
#[path = "rtp_turn_tests.rs"]
mod turn_tests;

use crate::codec::{decode_g711, encode_g711, CodecMap, OpusCodec};
use crate::jitter::{JitterBuffer, JitterDecision, JitterGap, JitterStats};
use crate::resample::Resampler;
use crate::session::{apply_frame_metadata, CallId, CallLegId, ParticipantRole};
use crate::{AudioCodec, Error, Result};
use remotemedia_core::audio::pcm_frames::AudioPcmPacketizer;
use remotemedia_core::data::{AudioSamples, RuntimeData};
use remotemedia_core::transport::turn_audio::{
    AudioReleased, DroppedTurns, FlushTarget, ReleaseReport, ReleaseTracker, TurnSegments, TurnTag,
};
use remotemedia_core::transport::TransportData;
use remotemedia_types::{CopyContext, CopyReason, SharedBuffer, SharedBytes};
use std::collections::{BTreeSet, HashMap};
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

/// Lost packets replaced by silence for one gap: one second at 20 ms. The rest
/// of a longer gap is left out.
const MAX_CONCEALED_PACKETS: u32 = 50;

/// RTP packet metadata tracked before packet payload decoding.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RtpPacketInfo {
    /// RTP payload type.
    pub payload_type: u8,
    /// RTP sequence number.
    pub sequence: u16,
    /// RTP timestamp.
    pub timestamp: u32,
    /// RTP synchronization source.
    pub ssrc: u32,
    /// Marker bit.
    pub marker: bool,
}

/// Parsed RTP packet.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RtpPacket {
    /// Packet metadata.
    pub info: RtpPacketInfo,
    /// RTP payload bytes after header, CSRC list, and optional extension.
    pub payload: SharedBytes,
}

/// Stateful RTP packetizer for one outbound media stream.
#[derive(Debug, Clone)]
pub struct RtpPacketizer {
    payload_type: u8,
    ssrc: u32,
    next_sequence: u16,
    next_timestamp: u32,
    samples_per_frame: u32,
    mark_next: bool,
}

impl RtpPacketizer {
    /// Create a packetizer for fixed-cadence audio frames.
    pub fn new(
        payload_type: u8,
        ssrc: u32,
        initial_sequence: u16,
        initial_timestamp: u32,
        samples_per_frame: u32,
    ) -> Result<Self> {
        if payload_type > 127 {
            return Err(Error::Rtp(format!(
                "RTP payload type must fit in 7 bits, got {payload_type}"
            )));
        }

        if samples_per_frame == 0 {
            return Err(Error::Rtp(
                "samples_per_frame must be greater than zero".to_string(),
            ));
        }

        Ok(Self {
            payload_type,
            ssrc,
            next_sequence: initial_sequence,
            next_timestamp: initial_timestamp,
            samples_per_frame,
            mark_next: true,
        })
    }

    /// Packetize one encoded audio frame and advance RTP sequence/timestamp state.
    pub fn packetize(&mut self, payload: Vec<u8>) -> RtpPacket {
        let packet = RtpPacket {
            info: RtpPacketInfo {
                payload_type: self.payload_type,
                sequence: self.next_sequence,
                timestamp: self.next_timestamp,
                ssrc: self.ssrc,
                marker: self.mark_next,
            },
            payload: payload.into(),
        };

        self.next_sequence = self.next_sequence.wrapping_add(1);
        self.next_timestamp = self.next_timestamp.wrapping_add(self.samples_per_frame);
        self.mark_next = false;
        packet
    }

    /// Leave out `frames` frame times that nothing was sent in, so the
    /// receiver plays what follows at its time and builds up no delay.
    pub fn skip_frames(&mut self, frames: u32) {
        self.next_timestamp = self
            .next_timestamp
            .wrapping_add(self.samples_per_frame.wrapping_mul(frames));
    }

    /// Return the sequence number that will be used for the next packet.
    pub fn next_sequence(&self) -> u16 {
        self.next_sequence
    }

    /// Return the RTP timestamp that will be used for the next packet.
    pub fn next_timestamp(&self) -> u32 {
        self.next_timestamp
    }
}

impl RtpPacket {
    /// Parse an RTP packet from a UDP datagram.
    pub fn parse(datagram: &[u8]) -> Result<Self> {
        Self::parse_with_context(datagram, CopyContext::legacy())
    }

    /// Snapshot only the validated borrowed payload under caller copy authority.
    pub fn parse_with_context(datagram: &[u8], copies: &CopyContext) -> Result<Self> {
        let (info, payload_offset) = Self::header(datagram)?;
        let payload = copies
            .materialize(
                CopyReason::BorrowedInput,
                (datagram.len() - payload_offset) as u64,
                || datagram[payload_offset..].to_vec().into(),
            )
            .map_err(|e| Error::Rtp(e.to_string()))?;
        Ok(Self { info, payload })
    }

    /// Retain the received datagram through jitter buffering without a payload copy.
    pub fn parse_owned(datagram: SharedBytes) -> Result<Self> {
        let (info, payload_offset) = Self::header(&datagram)?;
        let payload = datagram
            .slice(payload_offset..datagram.len())
            .expect("validated RTP payload bounds");
        Ok(Self { info, payload })
    }

    fn header(datagram: &[u8]) -> Result<(RtpPacketInfo, usize)> {
        if datagram.len() < 12 {
            return Err(Error::Rtp(format!(
                "RTP packet too short: {} bytes",
                datagram.len()
            )));
        }

        let version = datagram[0] >> 6;
        if version != 2 {
            return Err(Error::Rtp(format!("unsupported RTP version: {version}")));
        }

        let has_extension = datagram[0] & 0x10 != 0;
        let csrc_count = usize::from(datagram[0] & 0x0f);
        let marker = datagram[1] & 0x80 != 0;
        let payload_type = datagram[1] & 0x7f;
        let sequence = u16::from_be_bytes([datagram[2], datagram[3]]);
        let timestamp = u32::from_be_bytes([datagram[4], datagram[5], datagram[6], datagram[7]]);
        let ssrc = u32::from_be_bytes([datagram[8], datagram[9], datagram[10], datagram[11]]);

        let mut payload_offset = 12 + (csrc_count * 4);
        if datagram.len() < payload_offset {
            return Err(Error::Rtp(format!(
                "RTP packet too short for {csrc_count} CSRC entries"
            )));
        }

        if has_extension {
            if datagram.len() < payload_offset + 4 {
                return Err(Error::Rtp(
                    "RTP packet too short for extension header".to_string(),
                ));
            }

            let extension_len_words = usize::from(u16::from_be_bytes([
                datagram[payload_offset + 2],
                datagram[payload_offset + 3],
            ]));
            payload_offset += 4 + (extension_len_words * 4);
            if datagram.len() < payload_offset {
                return Err(Error::Rtp(format!(
                    "RTP packet too short for extension payload of {extension_len_words} words"
                )));
            }
        }

        Ok((
            RtpPacketInfo {
                payload_type,
                sequence,
                timestamp,
                ssrc,
                marker,
            },
            payload_offset,
        ))
    }

    /// Serialize this packet as RTP version 2 without CSRC or extension headers.
    pub fn write(&self) -> Vec<u8> {
        self.write_with_context(CopyContext::legacy())
            .expect("legacy policy permits RTP serialization")
    }

    /// Serialize into one final datagram, counting the encoded-payload transfer.
    /// The RTP header is computed metadata and is not counted as copied payload.
    pub fn write_with_context(&self, copies: &CopyContext) -> Result<Vec<u8>> {
        let attempt = copies
            .begin(CopyReason::PortableSerialization, self.payload.len() as u64)
            .map_err(|e| Error::Rtp(e.to_string()))?;
        let mut out = Vec::with_capacity(12 + self.payload.len());
        out.push(0x80);
        out.push(self.info.payload_type | if self.info.marker { 0x80 } else { 0 });
        out.extend_from_slice(&self.info.sequence.to_be_bytes());
        out.extend_from_slice(&self.info.timestamp.to_be_bytes());
        out.extend_from_slice(&self.info.ssrc.to_be_bytes());
        out.extend_from_slice(&self.payload);
        attempt.complete();
        Ok(out)
    }
}

/// Returns true when `candidate` is newer than `reference` in RTP sequence space.
pub fn sequence_is_newer(candidate: u16, reference: u16) -> bool {
    let delta = candidate.wrapping_sub(reference);
    delta != 0 && delta < 0x8000
}

/// How long a port rests after its call before another call gets it, while
/// others are free: the last caller may still be sending to it.
const PORT_REST: Duration = Duration::from_secs(60);

/// Allocates even RTP ports from a configured range, in turn.
#[derive(Debug, Clone)]
pub struct RtpPortAllocator {
    start: u16,
    end: u16,
    bind_ip: IpAddr,
    ports: Arc<Mutex<PortState>>,
}

#[derive(Debug, Default)]
struct PortState {
    in_use: BTreeSet<u16>,
    released: HashMap<u16, Instant>,
    /// Where the next search starts.
    next: u16,
}

impl RtpPortAllocator {
    /// Create a new allocator for an inclusive port range.
    pub fn new(start: u16, end: u16) -> Result<Self> {
        if start == 0 || end == 0 || start > end {
            return Err(Error::Rtp(format!("invalid RTP port range {start}-{end}")));
        }

        Ok(Self {
            start,
            end,
            bind_ip: IpAddr::V4(Ipv4Addr::UNSPECIFIED),
            ports: Arc::new(Mutex::new(PortState {
                next: start,
                ..PortState::default()
            })),
        })
    }

    /// Bind allocated ports on this address instead of all IPv4 addresses.
    pub fn with_bind_ip(mut self, bind_ip: IpAddr) -> Self {
        self.bind_ip = bind_ip;
        self
    }

    /// Allocate an even RTP port: the next free one that no recent call
    /// used, or else the free one that has rested longest.
    pub fn allocate(&self) -> Result<RtpPortLease> {
        let mut state = self
            .ports
            .lock()
            .map_err(|_| Error::Rtp("RTP port allocator lock poisoned".to_string()))?;
        let now = Instant::now();
        let mut rested_longest: Option<(Instant, u16)> = None;
        let mut found = None;
        for port in (state.next..=self.end).chain(self.start..state.next) {
            if port % 2 != 0 || state.in_use.contains(&port) {
                continue;
            }
            match state.released.get(&port) {
                Some(&released) if now.duration_since(released) < PORT_REST => {
                    if rested_longest.is_none_or(|(longest, _)| released < longest) {
                        rested_longest = Some((released, port));
                    }
                }
                _ => {
                    found = Some(port);
                    break;
                }
            }
        }
        let port = found
            .or(rested_longest.map(|(_, port)| port))
            .ok_or_else(|| {
                Error::Rtp(format!(
                    "no available RTP ports in range {}-{}",
                    self.start, self.end
                ))
            })?;
        state.in_use.insert(port);
        state.released.remove(&port);
        state.next = if port >= self.end {
            self.start
        } else {
            port + 1
        };
        Ok(RtpPortLease {
            port,
            bind_ip: self.bind_ip,
            ports: self.ports.clone(),
        })
    }
}

/// RAII lease for an allocated RTP port.
#[derive(Debug)]
pub struct RtpPortLease {
    port: u16,
    bind_ip: IpAddr,
    ports: Arc<Mutex<PortState>>,
}

/// RTP media session for one inbound audio stream.
#[derive(Debug)]
pub struct RtpMediaSession {
    copies: CopyContext,
    call_id: CallId,
    leg_id: CallLegId,
    participant_role: ParticipantRole,
    codec_map: CodecMap,
    jitter: JitterBuffer,
    opus: Option<OpusCodec>,
    plc_payload_type: u8,
    plc_sample_rate_hz: u32,
    plc_samples_per_frame: usize,
    telephone_event: Option<u8>,
    /// Silent frames already produced for audio that did not come
    /// ([`Self::fill_frame`]): the gap they belong to is not filled twice.
    filled: u32,
}

impl RtpMediaSession {
    /// Create a new inbound RTP media session.
    pub fn new(
        call_id: CallId,
        leg_id: CallLegId,
        participant_role: ParticipantRole,
        codec_map: CodecMap,
        jitter_depth_packets: usize,
    ) -> Self {
        let plc_payload = codec_map
            .get(0)
            .or_else(|| codec_map.get(8))
            .or_else(|| codec_map.get(111))
            .cloned();
        let plc_sample_rate_hz = plc_payload
            .as_ref()
            .map(|payload| payload.clock_rate_hz)
            .unwrap_or(8_000);
        let plc_samples_per_frame = (plc_sample_rate_hz / 50) as usize;
        Self {
            copies: CopyContext::legacy().clone(),
            call_id,
            leg_id,
            participant_role,
            codec_map,
            jitter: JitterBuffer::new(jitter_depth_packets),
            opus: OpusCodec::new(48_000, 1).ok(),
            plc_payload_type: plc_payload.map(|payload| payload.payload_type).unwrap_or(0),
            plc_sample_rate_hz,
            plc_samples_per_frame,
            telephone_event: None,
            filled: 0,
        }
    }

    /// The negotiated codec's payload type, used for concealed audio, and
    /// that of keypad digits, whose packets keep their place in the sequence
    /// but carry no audio.
    pub fn with_payload_types(mut self, audio: u8, telephone_event: Option<u8>) -> Self {
        self.set_payload_types(audio, telephone_event);
        self
    }

    pub(crate) fn set_payload_types(&mut self, audio: u8, telephone_event: Option<u8>) {
        if let Some(payload) = self.codec_map.get(audio) {
            self.plc_payload_type = audio;
            self.plc_sample_rate_hz = payload.clock_rate_hz;
            self.plc_samples_per_frame = (payload.clock_rate_hz / 50) as usize;
        }
        self.telephone_event = telephone_event;
    }

    pub(crate) fn set_codec_map(&mut self, codec_map: CodecMap) {
        self.codec_map = codec_map;
    }

    /// Sample rate of the decoded audio.
    pub fn sample_rate_hz(&self) -> u32 {
        self.plc_sample_rate_hz
    }

    /// What the jitter buffer has seen.
    pub fn jitter_stats(&self) -> JitterStats {
        self.jitter.stats()
    }

    /// True while packets wait behind a missing one.
    pub fn is_waiting(&self) -> bool {
        self.jitter.is_waiting()
    }

    /// Whether a datagram is RTP of this call: one of its codecs, a keypad
    /// digit or comfort noise.
    pub(crate) fn recognizes(&self, info: &RtpPacketInfo) -> bool {
        self.codec_map.get(info.payload_type).is_some() || self.carries_no_audio(info.payload_type)
    }

    /// The payload type is the call's telephone-event.
    pub(crate) fn is_telephone_event(&self, payload_type: u8) -> bool {
        self.telephone_event == Some(payload_type)
    }

    fn carries_no_audio(&self, payload_type: u8) -> bool {
        const COMFORT_NOISE: u8 = 13;
        self.is_telephone_event(payload_type)
            || (payload_type == COMFORT_NOISE && self.codec_map.get(COMFORT_NOISE).is_none())
    }

    /// Silence for a frame time in which nothing came from the caller, so
    /// the pipeline's clock goes on. Should packets for that time still be
    /// found missing, they are not concealed again.
    pub fn fill_frame(&mut self) -> TransportData {
        self.filled = self.filled.saturating_add(1);
        self.plc_transport_data(0)
    }

    /// Stop waiting for missing packets and return what came after them.
    pub fn give_up_waiting(&mut self) -> Result<Vec<TransportData>> {
        let mut frames = Vec::new();
        while let Some(gap) = self.jitter.skip_gap() {
            self.conceal(gap, &mut frames);
            self.drain_ready(&mut frames)?;
        }
        Ok(frames)
    }

    fn conceal(&mut self, gap: JitterGap, frames: &mut Vec<TransportData>) {
        // Silence in place of the lost audio keeps the caller's timing.
        let already = std::mem::take(&mut self.filled).min(gap.count);
        for offset in 0..(gap.count - already).min(MAX_CONCEALED_PACKETS) as u16 {
            frames.push(self.plc_transport_data(gap.first.wrapping_add(offset)));
        }
    }

    fn drain_ready(&mut self, frames: &mut Vec<TransportData>) -> Result<()> {
        while let Some(packet) = self.jitter.pop_ready() {
            if !self.carries_no_audio(packet.info.payload_type) {
                frames.push(self.packet_to_transport_data(packet)?);
            }
        }
        Ok(())
    }

    /// Admit an RTP datagram and return any in-order decoded audio frames.
    pub fn receive_datagram(&mut self, datagram: &[u8]) -> Result<Vec<TransportData>> {
        let packet = RtpPacket::parse_with_context(datagram, &self.copies)?;
        self.receive_packet(packet)
    }

    /// Bind borrowed-input compatibility materialization before admitting packets.
    pub fn with_copy_context(mut self, copies: CopyContext) -> Self {
        self.copies = copies;
        self
    }

    /// Admit an owning UDP datagram without a payload snapshot.
    pub fn receive_owned_datagram(&mut self, datagram: SharedBytes) -> Result<Vec<TransportData>> {
        self.receive_packet(RtpPacket::parse_owned(datagram)?)
    }

    pub(crate) fn receive_packet(&mut self, packet: RtpPacket) -> Result<Vec<TransportData>> {
        match self.jitter.push(packet) {
            JitterDecision::Accepted => {}
            JitterDecision::Duplicate | JitterDecision::Late | JitterDecision::Unconfirmed => {
                return Ok(Vec::new())
            }
        }

        let mut frames = Vec::new();
        self.drain_ready(&mut frames)?;
        while let Some(gap) = self.jitter.skip_gap_if_needed() {
            self.conceal(gap, &mut frames);
            self.drain_ready(&mut frames)?;
        }
        if !frames.is_empty() {
            self.filled = 0;
        }
        Ok(frames)
    }

    fn plc_transport_data(&self, sequence: u16) -> TransportData {
        let data = TransportData::new(RuntimeData::Audio {
            samples: AudioSamples::from(vec![0.0; self.plc_samples_per_frame]),
            sample_rate: self.plc_sample_rate_hz,
            channels: 1,
            stream_id: Some(self.leg_id.clone()),
            timestamp_us: None,
            arrival_ts_us: None,
            metadata: Some(serde_json::json!({ "plc": true })),
        })
        .with_sequence(u64::from(sequence))
        .with_metadata("telephony.plc".to_string(), "true".to_string());

        apply_frame_metadata(
            data,
            &self.call_id,
            &self.leg_id,
            self.participant_role,
            self.codec_map
                .get(self.plc_payload_type)
                .map(|payload| match payload.codec {
                    AudioCodec::Pcmu => "pcmu",
                    AudioCodec::Pcma => "pcma",
                    AudioCodec::Opus => "opus",
                })
                .unwrap_or("unknown"),
            self.plc_sample_rate_hz,
            None,
            Some(sequence),
        )
    }

    fn packet_to_transport_data(&mut self, packet: RtpPacket) -> Result<TransportData> {
        let payload = self
            .codec_map
            .get(packet.info.payload_type)
            .ok_or_else(|| {
                Error::Rtp(format!(
                    "unknown RTP payload type {} for call {}",
                    packet.info.payload_type, self.call_id
                ))
            })?;

        let samples = match payload.codec {
            AudioCodec::Pcmu | AudioCodec::Pcma => decode_g711(payload.codec, &packet.payload)?,
            AudioCodec::Opus => self
                .opus
                .as_mut()
                .ok_or_else(|| Error::Codec("Opus decoder is unavailable".to_string()))
                .and_then(|codec| codec.decode(&packet.payload))?,
        };

        let data = TransportData::new(RuntimeData::Audio {
            samples: AudioSamples::from(samples),
            sample_rate: payload.clock_rate_hz,
            channels: 1,
            stream_id: Some(self.leg_id.clone()),
            timestamp_us: None,
            arrival_ts_us: None,
            metadata: None,
        })
        .with_sequence(u64::from(packet.info.sequence));

        Ok(apply_frame_metadata(
            data,
            &self.call_id,
            &self.leg_id,
            self.participant_role,
            match payload.codec {
                AudioCodec::Pcmu => "pcmu",
                AudioCodec::Pcma => "pcma",
                AudioCodec::Opus => "opus",
            },
            payload.clock_rate_hz,
            Some(packet.info.timestamp),
            Some(packet.info.sequence),
        ))
    }
}

/// RTP media session for outbound audio packets.
#[derive(Debug)]
pub struct RtpOutboundMediaSession {
    copies: CopyContext,
    codec: AudioCodec,
    packetizer: RtpPacketizer,
    opus: Option<OpusCodec>,
    expected_samples_per_frame: usize,
    pcm: AudioPcmPacketizer,
    /// Conversion of the audio being queued, and whose it is.
    resampler: Option<(Resampler, Option<TurnTag>)>,
    /// Turn-tagged audio (and end marks) waiting behind `pcm`, whole inputs
    /// in order, so one turn can be dropped (openspec:
    /// add-ai-sdk-voice-library). Untagged audio bypasses it while it is
    /// empty, as before.
    waiting: std::collections::VecDeque<Waiting>,
    /// Samples in `waiting`.
    waiting_samples: usize,
    /// Tags of the PCM in `pcm`.
    segments: TurnSegments,
    dropped: DroppedTurns,
    released: ReleaseTracker,
    reports: Vec<ReleaseReport>,
    frame_duration: Duration,
}

/// One frame of agent audio, encoded and as it was before encoding.
#[derive(Debug)]
pub(crate) struct OutboundFrame {
    pub packet: RtpPacket,
    pub pcm: SharedBuffer<f32>,
    /// Audio in it, less than a frame at the end of speech.
    pub duration: Duration,
}

#[derive(Debug)]
enum Waiting {
    Audio(Option<TurnTag>, SharedBuffer<f32>),
    /// Everything of the tagged chunk is queued before this point.
    End(Option<TurnTag>),
}

impl RtpOutboundMediaSession {
    /// Create an outbound RTP media session.
    pub fn new(
        codec: AudioCodec,
        payload_type: u8,
        ssrc: u32,
        initial_sequence: u16,
        initial_timestamp: u32,
        frame_duration_ms: u16,
    ) -> Result<Self> {
        let sample_rate = codec.clock_rate_hz();
        let samples_per_frame = (sample_rate / 1000) * u32::from(frame_duration_ms);
        if samples_per_frame == 0 {
            return Err(Error::InvalidConfig(
                "RTP frame duration must be positive".into(),
            ));
        }
        Ok(Self {
            copies: CopyContext::legacy().clone(),
            codec,
            packetizer: RtpPacketizer::new(
                payload_type,
                ssrc,
                initial_sequence,
                initial_timestamp,
                samples_per_frame,
            )?,
            opus: if codec == AudioCodec::Opus {
                Some(OpusCodec::new(sample_rate, 1)?)
            } else {
                None
            },
            expected_samples_per_frame: samples_per_frame as usize,
            pcm: AudioPcmPacketizer::new(samples_per_frame as usize),
            resampler: None,
            waiting: Default::default(),
            waiting_samples: 0,
            segments: Default::default(),
            dropped: Default::default(),
            released: Default::default(),
            reports: Vec::new(),
            frame_duration: Duration::from_millis(u64::from(frame_duration_ms)),
        })
    }

    /// Change to another codec of the same clock rate (G.711 mu-law and
    /// A-law) without touching what is queued.
    pub(crate) fn switch_codec(&mut self, codec: AudioCodec, payload_type: u8) -> Result<()> {
        if codec.clock_rate_hz() != self.codec.clock_rate_hz() || payload_type > 127 {
            return Err(Error::Rtp(format!(
                "cannot change a running call from {:?} to {codec:?}",
                self.codec
            )));
        }
        self.codec = codec;
        self.packetizer.payload_type = payload_type;
        Ok(())
    }

    /// Audio waiting to be sent.
    pub fn queued(&self) -> Duration {
        let samples = (self.pcm.queued_samples() + self.waiting_samples) as u64;
        Duration::from_micros(samples * 1_000_000 / u64::from(self.codec.clock_rate_hz()))
    }

    /// Nothing was sent for `frames` frame times.
    pub(crate) fn skip_frames(&mut self, frames: u32) {
        self.packetizer.skip_frames(frames);
    }

    /// Samples of one RTP frame at the codec's clock rate.
    pub fn samples_per_frame(&self) -> usize {
        self.expected_samples_per_frame
    }

    /// Encode and packetize one f32 PCM audio frame.
    pub fn packetize_audio_frame(&mut self, samples: &[f32]) -> Result<RtpPacket> {
        if samples.len() != self.expected_samples_per_frame {
            return Err(Error::Rtp(format!(
                "expected {} samples for 20ms {:?} frame, got {}",
                self.expected_samples_per_frame,
                self.codec,
                samples.len()
            )));
        }
        let payload = match self.codec {
            AudioCodec::Pcmu | AudioCodec::Pcma => encode_g711(self.codec, samples)?,
            AudioCodec::Opus => self
                .opus
                .as_mut()
                .ok_or_else(|| Error::Codec("Opus encoder is unavailable".to_string()))?
                .encode(samples)?,
        };
        Ok(self.packetizer.packetize(payload))
    }

    /// Bind final RTP serialization to the pipeline session's transport authority.
    pub fn with_copy_context(mut self, copies: CopyContext) -> Self {
        self.copies = copies;
        self
    }

    /// Encode and serialize one audio frame using this session's fixed authority.
    pub fn packetize_audio_datagram(&mut self, samples: &[f32]) -> Result<Vec<u8>> {
        self.packetize_audio_frame(samples)?
            .write_with_context(&self.copies)
    }

    /// Queue an owning input. Matching mono PCM retains its original storage.
    /// Other rates are filtered and converted, which the session's copy policy
    /// governs for mono input; the last 3 ms then wait for what follows.
    pub fn queue_audio(
        &mut self,
        samples: SharedBuffer<f32>,
        sample_rate: u32,
        channels: u32,
    ) -> Result<()> {
        self.queue_audio_tagged(samples, sample_rate, channels, None)
    }

    /// [`Self::queue_audio`] for audio of a turn (`TurnTag::from_metadata`
    /// on the pipeline output). Each packet then knows its turn and text
    /// chunk, so the call reports what it released
    /// ([`Self::take_release_reports`]) and one turn can be dropped
    /// ([`Self::flush_turn`]). Audio of a refused turn is dropped here.
    pub fn queue_audio_tagged(
        &mut self,
        samples: SharedBuffer<f32>,
        sample_rate: u32,
        channels: u32,
        tag: Option<TurnTag>,
    ) -> Result<()> {
        if tag
            .as_ref()
            .is_some_and(|tag| self.dropped.contains(&tag.turn_id))
        {
            return Ok(());
        }
        let samples = self.convert(samples, sample_rate, channels, tag.as_ref())?;
        self.enqueue(samples, tag)
    }

    fn enqueue(&mut self, samples: SharedBuffer<f32>, tag: Option<TurnTag>) -> Result<()> {
        if samples.is_empty() {
            return Ok(());
        }
        if tag.is_none() && self.waiting.is_empty() {
            let count = samples.len();
            self.pcm
                .append(samples, &self.copies)
                .map_err(|error| Error::Rtp(error.to_string()))?;
            self.segments.push(None, count);
        } else {
            self.waiting_samples += samples.len();
            self.waiting.push_back(Waiting::Audio(tag, samples));
        }
        Ok(())
    }

    /// Mono audio at the codec's rate. A change of rate ends the last 3 ms of
    /// what came before; so do the end of a chunk and of a turn.
    fn convert(
        &mut self,
        samples: SharedBuffer<f32>,
        sample_rate: u32,
        channels: u32,
        tag: Option<&TurnTag>,
    ) -> Result<SharedBuffer<f32>> {
        let channels = usize::try_from(channels)
            .map_err(|_| Error::Rtp("PCM channel count overflow".into()))?;
        if sample_rate == 0 || channels == 0 || samples.len() % channels != 0 {
            return Err(Error::Rtp(
                "invalid PCM rate, channel count or interleaved length".into(),
            ));
        }
        let turn = |tag: Option<&TurnTag>| tag.map(|tag| tag.turn_id.clone());
        let continues = self.resampler.as_ref().is_some_and(|(resampler, of)| {
            resampler.source_rate == sample_rate && turn(of.as_ref()) == turn(tag)
        });
        if !continues {
            self.finish_conversion()?;
        }
        let target_rate = self.codec.clock_rate_hz();
        if sample_rate == target_rate {
            return Ok(match channels {
                1 => samples,
                _ => mixed(&samples, channels).collect::<Vec<_>>().into(),
            });
        }

        let (resampler, of) = self
            .resampler
            .get_or_insert_with(|| (Resampler::new(sample_rate, target_rate), None));
        let converted = if channels == 1 {
            let bytes = 4 * resampler.output_len(samples.len()) as u64;
            self.copies
                .materialize(CopyReason::VecMaterialization, bytes, || {
                    resampler.push(samples.iter().copied())
                })
                .map_err(|error| Error::Rtp(error.to_string()))?
        } else {
            resampler.push(mixed(&samples, channels))
        };
        *of = tag.cloned();
        Ok(converted.into())
    }

    /// Queue what the resampler still holds.
    fn finish_conversion(&mut self) -> Result<()> {
        match self.resampler.take() {
            Some((resampler, tag)) => self.enqueue(resampler.finish().into(), tag),
            None => Ok(()),
        }
    }

    /// The tagged text chunk's audio is all queued (a `speech_end`). Once the
    /// packets before this point have been taken, the chunk is reported as
    /// wholly released.
    pub fn mark_chunk_end(&mut self, tag: Option<TurnTag>) {
        if tag
            .as_ref()
            .is_some_and(|tag| self.dropped.contains(&tag.turn_id))
        {
            return;
        }
        if let Err(error) = self.finish_conversion() {
            tracing::warn!("end of speech lost: {error}");
        }
        self.waiting.push_back(Waiting::End(tag));
    }

    /// Move waiting inputs into the frame assembler until a frame is ready.
    fn feed(&mut self) -> Result<()> {
        while self.pcm.queued_samples() < self.expected_samples_per_frame {
            match self.waiting.pop_front() {
                Some(Waiting::Audio(tag, samples)) => {
                    let count = samples.len();
                    self.waiting_samples -= count;
                    self.pcm
                        .append(samples, &self.copies)
                        .map_err(|error| Error::Rtp(error.to_string()))?;
                    self.segments.push(tag.as_ref(), count);
                }
                Some(Waiting::End(tag)) => {
                    self.released
                        .chunk_end(tag.as_ref(), Instant::now(), &mut self.reports)
                }
                None => break,
            }
        }
        Ok(())
    }

    /// Encode the next complete frame. Fragment assembly rejection retains the
    /// queued owners; clear the queue when abandoning the failed stream.
    ///
    /// A packet counts as released for its turn when it is taken here: the
    /// caller's paced loop sends it next.
    pub fn next_audio_packet(&mut self) -> Result<Option<RtpPacket>> {
        Ok(self.next_frame(false)?.map(|frame| frame.packet))
    }

    /// The next frame to send. With `finish`, a last piece of audio shorter
    /// than a frame is sent too, filled up with silence, instead of waiting
    /// for more to follow it.
    pub(crate) fn next_frame(&mut self, finish: bool) -> Result<Option<OutboundFrame>> {
        self.feed()?;
        if finish && self.pcm.queued_samples() == 0 && self.resampler.is_some() {
            // Nothing follows at the moment: this was the end of it.
            self.finish_conversion()?;
            self.feed()?;
        }
        let frame = if finish {
            self.pcm.finish()
        } else {
            self.pcm
                .next_frame()
                .map(|frame| frame.map(|pcm| (pcm, self.expected_samples_per_frame)))
        }
        .map_err(|error| Error::Rtp(error.to_string()))?;
        let Some((pcm, real)) = frame else {
            self.released.drained(Instant::now(), &mut self.reports);
            return Ok(None);
        };
        let tag = self.segments.take(real);
        let packet = self.packetize_audio_frame(&pcm)?;
        let duration = if real == self.expected_samples_per_frame {
            self.frame_duration
        } else {
            Duration::from_micros(real as u64 * 1_000_000 / u64::from(self.codec.clock_rate_hz()))
        };
        self.released
            .frame_written(tag.as_ref(), duration, Instant::now(), &mut self.reports);
        Ok(Some(OutboundFrame {
            packet,
            pcm,
            duration,
        }))
    }

    /// Serialize a packet under the session policy.
    pub(crate) fn serialize(&self, packet: &RtpPacket) -> Result<Vec<u8>> {
        packet.write_with_context(&self.copies)
    }

    /// Targeted flush for this call: drop the queued audio of `turn_id`
    /// only. Audio of other turns stays queued, except that a partial frame
    /// (under one frame duration) sharing the assembler with the turn goes
    /// with it. With `drop_rest`, later audio of the turn is refused. The
    /// next [`Self::take_release_reports`] carries the turn's `flushed`
    /// report. Returns the number of samples dropped.
    pub fn flush_turn(&mut self, turn_id: &str, drop_rest: bool) -> usize {
        if drop_rest {
            self.dropped.drop_turn(turn_id);
        }
        let of_turn =
            |tag: &Option<TurnTag>| tag.as_ref().is_some_and(|tag| &*tag.turn_id == turn_id);
        let mut dropped = 0;
        self.waiting.retain(|waiting| match waiting {
            Waiting::Audio(tag, samples) if of_turn(tag) => {
                dropped += samples.len();
                false
            }
            Waiting::End(tag) if of_turn(tag) => false,
            _ => true,
        });
        self.waiting_samples -= dropped;
        self.resampler.take_if(|(_, tag)| of_turn(tag));
        if self.segments.has_turn(turn_id) {
            dropped += self.pcm.queued_samples();
            self.pcm.clear();
            self.segments.clear();
        }
        self.released
            .flushed(Some(turn_id), Instant::now(), &mut self.reports);
        dropped
    }

    /// Apply a session's targeted flush to this call if it names `member`
    /// (the call leg's participant id) or names nobody.
    pub fn apply_flush(&mut self, target: &FlushTarget, member: &str) -> Option<usize> {
        (target.members.is_empty() || target.members.iter().any(|m| m == member))
            .then(|| self.flush_turn(&target.turn_id, target.drop_rest))
    }

    /// The `audio_released` reports that became due since the last call, for
    /// `member` (the call leg's participant id): at most one per 100 ms while
    /// a turn's packets are taken, one after a flush, at an end mark and when
    /// the queue drains. Publish them with
    /// `SessionControl::publish_audio_released`.
    pub fn take_release_reports(&mut self, member: &str) -> Vec<AudioReleased> {
        self.reports
            .drain(..)
            .map(|report| report.for_member(member, None))
            .collect()
    }

    /// Encode and serialize the next complete frame under the session policy.
    pub fn next_audio_datagram(&mut self) -> Result<Option<Vec<u8>>> {
        self.next_audio_packet()?
            .map(|packet| packet.write_with_context(&self.copies))
            .transpose()
    }

    /// Discard incomplete or rejected audio and release its retained owners.
    pub fn clear_pending_audio(&mut self) {
        self.pcm.clear();
        self.resampler = None;
        self.waiting.clear();
        self.waiting_samples = 0;
        self.segments.clear();
        self.released
            .flushed(None, Instant::now(), &mut self.reports);
    }
}

/// Mono audio of an output, frame by frame.
fn mixed(samples: &[f32], channels: usize) -> impl Iterator<Item = f32> + '_ {
    samples
        .chunks_exact(channels)
        .map(move |frame| frame.iter().sum::<f32>() / channels as f32)
}

impl RtpPortLease {
    /// Allocated UDP port.
    pub fn port(&self) -> u16 {
        self.port
    }

    /// Socket address for binding this RTP port.
    pub fn socket_addr(&self) -> SocketAddr {
        SocketAddr::new(self.bind_ip, self.port)
    }
}

impl Drop for RtpPortLease {
    fn drop(&mut self) {
        if let Ok(mut state) = self.ports.lock() {
            state.in_use.remove(&self.port);
            state.released.insert(self.port, Instant::now());
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_minimal_packet() {
        let packet = RtpPacket::parse(&[
            0x80,
            0x80 | 111,
            0x12,
            0x34,
            0x01,
            0x02,
            0x03,
            0x04,
            0xaa,
            0xbb,
            0xcc,
            0xdd,
            1,
            2,
            3,
        ])
        .unwrap();

        assert_eq!(packet.info.payload_type, 111);
        assert!(packet.info.marker);
        assert_eq!(packet.info.sequence, 0x1234);
        assert_eq!(packet.info.timestamp, 0x0102_0304);
        assert_eq!(packet.info.ssrc, 0xaabb_ccdd);
        assert_eq!(packet.payload.as_slice(), &[1, 2, 3]);
    }

    #[test]
    fn writes_packet() {
        let packet = RtpPacket {
            info: RtpPacketInfo {
                payload_type: 0,
                sequence: 7,
                timestamp: 160,
                ssrc: 42,
                marker: false,
            },
            payload: vec![9, 8, 7].into(),
        };

        let encoded = packet.write();
        let reparsed = RtpPacket::parse(&encoded).unwrap();

        assert_eq!(reparsed, packet);
    }

    #[test]
    fn skips_csrc_and_extension() {
        let packet = RtpPacket::parse(&[
            0x90 | 1,
            111,
            0,
            1,
            0,
            0,
            0,
            2,
            0,
            0,
            0,
            3, // header with extension + 1 CSRC
            0xde,
            0xad,
            0xbe,
            0xef, // CSRC
            0x10,
            0x00,
            0x00,
            0x01, // extension profile + 1 32-bit word
            0xaa,
            0xbb,
            0xcc,
            0xdd, // extension payload
            0x44,
            0x55, // RTP payload
        ])
        .unwrap();

        assert_eq!(packet.info.payload_type, 111);
        assert_eq!(packet.payload.as_slice(), &[0x44, 0x55]);
    }

    #[test]
    fn rejects_bad_version() {
        let err = RtpPacket::parse(&[0x40, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0]).unwrap_err();
        assert!(matches!(err, Error::Rtp(_)));
    }

    #[test]
    fn compares_sequence_with_rollover() {
        assert!(sequence_is_newer(2, 1));
        assert!(sequence_is_newer(0, u16::MAX));
        assert!(!sequence_is_newer(u16::MAX, 0));
        assert!(!sequence_is_newer(5, 5));
    }

    #[test]
    fn packetizer_advances_sequence_and_timestamp() {
        let mut packetizer = RtpPacketizer::new(111, 99, u16::MAX, u32::MAX - 479, 480).unwrap();

        let first = packetizer.packetize(vec![1]);
        let second = packetizer.packetize(vec![2]);

        assert_eq!(first.info.sequence, u16::MAX);
        assert_eq!(first.info.timestamp, u32::MAX - 479);
        assert!(first.info.marker);
        assert_eq!(second.info.sequence, 0);
        assert_eq!(second.info.timestamp, 0);
        assert!(!second.info.marker);
        assert_eq!(packetizer.next_sequence(), 1);
        assert_eq!(packetizer.next_timestamp(), 480);
    }

    #[test]
    fn port_allocator_leases_even_ports_and_releases_on_drop() {
        let allocator = RtpPortAllocator::new(10_000, 10_003).unwrap();
        let a = allocator.allocate().unwrap();
        let b = allocator.allocate().unwrap();
        assert_eq!(a.port(), 10_000);
        assert_eq!(b.port(), 10_002);
        assert!(allocator.allocate().is_err());
        drop(a);
        let c = allocator.allocate().unwrap();
        assert_eq!(c.port(), 10_000);
    }

    #[test]
    fn media_session_decodes_g711_to_transport_data() {
        let mut codec_map = CodecMap::default();
        codec_map.insert(0, AudioCodec::Pcmu).unwrap();
        let mut session = RtpMediaSession::new(
            "call".into(),
            "caller".into(),
            ParticipantRole::User,
            codec_map,
            3,
        );
        let packet = RtpPacket {
            info: RtpPacketInfo {
                payload_type: 0,
                sequence: 7,
                timestamp: 1120,
                ssrc: 9,
                marker: false,
            },
            payload: vec![0xff; 160].into(),
        };

        let frames = session.receive_datagram(&packet.write()).unwrap();
        assert_eq!(frames.len(), 1);
        assert_eq!(frames[0].sequence, Some(7));
        assert_eq!(
            frames[0].metadata.get("telephony.rtp_timestamp").unwrap(),
            "1120"
        );
        match &frames[0].data {
            RuntimeData::Audio {
                sample_rate,
                channels,
                ..
            } => {
                assert_eq!(*sample_rate, 8_000);
                assert_eq!(*channels, 1);
            }
            _ => panic!("expected audio"),
        }
    }

    #[test]
    fn outbound_session_packetizes_g711_audio() {
        let mut session =
            RtpOutboundMediaSession::new(AudioCodec::Pcmu, 0, 44, 1, 160, 20).unwrap();
        let packet = session.packetize_audio_frame(&vec![0.0; 160]).unwrap();
        assert_eq!(packet.info.payload_type, 0);
        assert_eq!(packet.info.sequence, 1);
        assert_eq!(packet.info.timestamp, 160);
        assert_eq!(packet.payload.len(), 160);
    }

    #[test]
    fn outbound_session_packetizes_opus_audio() {
        let mut session =
            RtpOutboundMediaSession::new(AudioCodec::Opus, 111, 44, 1, 960, 20).unwrap();
        let packet = session.packetize_audio_frame(&vec![0.0; 960]).unwrap();
        assert_eq!(packet.info.payload_type, 111);
        assert_eq!(packet.info.timestamp, 960);
        assert!(!packet.payload.is_empty());
    }

    #[test]
    fn outbound_session_rejects_wrong_frame_size() {
        let mut session =
            RtpOutboundMediaSession::new(AudioCodec::Pcmu, 0, 44, 1, 160, 20).unwrap();
        assert!(session.packetize_audio_frame(&vec![0.0; 80]).is_err());
    }

    #[test]
    fn media_session_emits_plc_frame_for_missing_packet() {
        let mut codec_map = CodecMap::default();
        codec_map.insert(0, AudioCodec::Pcmu).unwrap();
        let mut session = RtpMediaSession::new(
            "call".into(),
            "caller".into(),
            ParticipantRole::User,
            codec_map,
            2,
        );
        let mut frames = Vec::new();
        for sequence in [1_u16, 3, 4] {
            let packet = RtpPacket {
                info: RtpPacketInfo {
                    payload_type: 0,
                    sequence,
                    timestamp: u32::from(sequence) * 160,
                    ssrc: 9,
                    marker: false,
                },
                payload: vec![0xff; 160].into(),
            };
            frames.extend(session.receive_datagram(&packet.write()).unwrap());
        }
        let packet = RtpPacket {
            info: RtpPacketInfo {
                payload_type: 0,
                sequence: 5,
                timestamp: 800,
                ssrc: 9,
                marker: false,
            },
            payload: vec![0xff; 160].into(),
        };
        frames.extend(session.receive_datagram(&packet.write()).unwrap());
        assert!(frames
            .iter()
            .any(|frame| frame.metadata.get("telephony.plc").is_some()));
    }

    #[test]
    fn caller_audio_goes_on_after_the_sequence_wraps() {
        let mut codecs = CodecMap::default();
        codecs.insert(0, AudioCodec::Pcmu).unwrap();
        let mut session = RtpMediaSession::new(
            "call".into(),
            "caller".into(),
            ParticipantRole::User,
            codecs,
            4,
        );
        let mut packetizer = RtpPacketizer::new(0, 7, 60_000, 0, 160).unwrap();
        // 50 minutes of 20 ms packets, two wraps.
        for index in 0..150_000 {
            let datagram = packetizer.packetize(vec![0xff; 160]).write();
            let frames = session.receive_datagram(&datagram).unwrap();
            assert_eq!(frames.len(), 1, "packet {index}");
        }
    }

    #[test]
    fn a_port_is_not_reused_right_after_its_call() {
        let allocator = RtpPortAllocator::new(20_000, 20_005).unwrap();
        let first = allocator.allocate().unwrap();
        assert_eq!(first.port(), 20_000);
        drop(first);
        // The last caller may still be sending to 20000.
        let second = allocator.allocate().unwrap();
        let third = allocator.allocate().unwrap();
        assert_eq!((second.port(), third.port()), (20_002, 20_004));
        // With nothing else free it is better than refusing the call.
        assert_eq!(allocator.allocate().unwrap().port(), 20_000);
        let _held = (second, third);
    }

    #[test]
    fn queued_audio_is_counted_and_a_short_tail_is_sent() {
        let mut session = RtpOutboundMediaSession::new(AudioCodec::Pcmu, 0, 1, 0, 0, 20).unwrap();
        let queue = |session: &mut RtpOutboundMediaSession, turn: &str, samples: usize| {
            session
                .queue_audio_tagged(
                    vec![0.1f32; samples].into(),
                    8_000,
                    1,
                    Some(TurnTag::new(turn, 0)),
                )
                .unwrap();
        };
        queue(&mut session, "t", 200);
        queue(&mut session, "u", 800);
        assert_eq!(session.queued(), Duration::from_millis(125));
        assert_eq!(session.flush_turn("u", false), 800);
        assert_eq!(session.queued(), Duration::from_millis(25));

        assert!(session.next_frame(true).unwrap().is_some());
        // 5 ms are left: not a frame, but the end of the speech.
        assert!(session.next_frame(false).unwrap().is_none());
        let tail = session.next_frame(true).unwrap().unwrap();
        assert_eq!(tail.duration, Duration::from_millis(5));
        assert_eq!(tail.pcm.len(), 160);
        assert_eq!(tail.pcm[40..], [0.0; 120]);
        assert!(session.next_frame(true).unwrap().is_none());
        assert_eq!(session.queued(), Duration::ZERO);
        let released = session
            .take_release_reports("m")
            .iter()
            .filter(|report| report.turn_id == "t")
            .map(|report| report.released_ms)
            .max();
        assert_eq!(released, Some(25));
    }

    #[test]
    fn a_gap_already_filled_with_silence_is_not_concealed_again() {
        let mut codecs = CodecMap::default();
        codecs.insert(0, AudioCodec::Pcmu).unwrap();
        let mut session = RtpMediaSession::new(
            "call".into(),
            "caller".into(),
            ParticipantRole::User,
            codecs,
            1,
        )
        .with_payload_types(0, Some(101));
        let mut packetizer = RtpPacketizer::new(0, 7, 1, 0, 160).unwrap();
        let mut next = |lost: u16| {
            for _ in 0..lost {
                packetizer.packetize(vec![0xff; 160]);
            }
            packetizer.packetize(vec![0xff; 160]).write()
        };
        assert_eq!(session.receive_datagram(&next(0)).unwrap().len(), 1);
        for _ in 0..3 {
            session.fill_frame();
        }
        // Five lost, three of them already filled.
        assert_eq!(session.receive_datagram(&next(5)).unwrap().len(), 2 + 1);
        assert_eq!(session.receive_datagram(&next(5)).unwrap().len(), 5 + 1);
    }

    #[test]
    fn digit_packets_leave_no_gap_and_no_audio() {
        let mut codecs = CodecMap::default();
        codecs.insert(0, AudioCodec::Pcmu).unwrap();
        let mut session = RtpMediaSession::new(
            "call".into(),
            "caller".into(),
            ParticipantRole::User,
            codecs,
            4,
        )
        .with_payload_types(0, Some(101));
        let mut packetizer = RtpPacketizer::new(0, 7, 1, 0, 160).unwrap();
        let mut frames = 0;
        for index in 0..10 {
            let mut packet = packetizer.packetize(vec![5, 10, 0, 160]);
            if (3..6).contains(&index) {
                packet.info.payload_type = 101;
            }
            frames += session.receive_datagram(&packet.write()).unwrap().len();
        }
        assert_eq!(frames, 7);
        assert_eq!(session.jitter_stats().lost, 0);
    }
}
