//! RTP media primitives.

#[cfg(test)]
#[path = "rtp_copy_tests.rs"]
mod copy_tests;

#[cfg(test)]
#[path = "rtp_turn_tests.rs"]
mod turn_tests;

use crate::codec::{decode_g711, encode_g711, CodecMap, OpusCodec};
use crate::jitter::{JitterBuffer, JitterDecision};
use crate::session::{apply_frame_metadata, CallId, CallLegId, ParticipantRole};
use crate::{AudioCodec, Error, Result};
use remotemedia_core::audio::pcm_frames::AudioPcmPacketizer;
use remotemedia_core::data::{AudioSamples, RuntimeData};
use remotemedia_core::transport::turn_audio::{
    AudioReleased, DroppedTurns, FlushTarget, ReleaseReport, ReleaseTracker, TurnSegments, TurnTag,
};
use remotemedia_core::transport::TransportData;
use remotemedia_types::{CopyContext, CopyReason, SharedBuffer, SharedBytes};
use std::collections::BTreeSet;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::sync::{Arc, Mutex};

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

/// Allocates even RTP ports from a configured range.
#[derive(Debug, Clone)]
pub struct RtpPortAllocator {
    start: u16,
    end: u16,
    bind_ip: IpAddr,
    allocated: Arc<Mutex<BTreeSet<u16>>>,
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
            allocated: Arc::new(Mutex::new(BTreeSet::new())),
        })
    }

    /// Allocate the next available even RTP port.
    pub fn allocate(&self) -> Result<RtpPortLease> {
        let mut allocated = self
            .allocated
            .lock()
            .map_err(|_| Error::Rtp("RTP port allocator lock poisoned".to_string()))?;
        for port in self.start..=self.end {
            if port % 2 != 0 || allocated.contains(&port) {
                continue;
            }
            allocated.insert(port);
            return Ok(RtpPortLease {
                port,
                bind_ip: self.bind_ip,
                allocated: self.allocated.clone(),
            });
        }

        Err(Error::Rtp(format!(
            "no available RTP ports in range {}-{}",
            self.start, self.end
        )))
    }
}

/// RAII lease for an allocated RTP port.
#[derive(Debug)]
pub struct RtpPortLease {
    port: u16,
    bind_ip: IpAddr,
    allocated: Arc<Mutex<BTreeSet<u16>>>,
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
        }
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

    fn receive_packet(&mut self, packet: RtpPacket) -> Result<Vec<TransportData>> {
        match self.jitter.push(packet) {
            JitterDecision::Accepted => {}
            JitterDecision::Duplicate | JitterDecision::Late | JitterDecision::Unconfirmed => {
                return Ok(Vec::new())
            }
        }

        let mut frames = Vec::new();
        while let Some(packet) = self.jitter.pop_ready() {
            frames.push(self.packet_to_transport_data(packet)?);
        }
        while let Some(gap) = self.jitter.skip_gap_if_needed() {
            // Silence in place of the lost audio keeps the caller's timing.
            for offset in 0..gap.count.min(MAX_CONCEALED_PACKETS) as u16 {
                frames.push(self.plc_transport_data(gap.first.wrapping_add(offset)));
            }
            while let Some(packet) = self.jitter.pop_ready() {
                frames.push(self.packet_to_transport_data(packet)?);
            }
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
    /// Turn-tagged audio (and end marks) waiting behind `pcm`, whole inputs
    /// in order, so one turn can be dropped (openspec:
    /// add-ai-sdk-voice-library). Untagged audio bypasses it while it is
    /// empty, as before.
    waiting: std::collections::VecDeque<Waiting>,
    /// Tags of the PCM in `pcm`.
    segments: TurnSegments,
    dropped: DroppedTurns,
    released: ReleaseTracker,
    reports: Vec<ReleaseReport>,
    frame_duration: std::time::Duration,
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
            waiting: Default::default(),
            segments: Default::default(),
            dropped: Default::default(),
            released: Default::default(),
            reports: Vec::new(),
            frame_duration: std::time::Duration::from_millis(u64::from(frame_duration_ms)),
        })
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
    /// Channel mixing computes directly into the resampled output; mono rate
    /// conversion copies selected elements and is governed by the session policy.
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
        let samples = prepare_pcm(
            samples,
            sample_rate,
            channels,
            self.codec.clock_rate_hz(),
            &self.copies,
        )?;
        if tag.is_none() && self.waiting.is_empty() {
            let count = samples.len();
            self.pcm
                .append(samples, &self.copies)
                .map_err(|error| Error::Rtp(error.to_string()))?;
            self.segments.push(None, count);
        } else {
            self.waiting.push_back(Waiting::Audio(tag, samples));
        }
        Ok(())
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
        self.waiting.push_back(Waiting::End(tag));
    }

    /// Move waiting inputs into the frame assembler until a frame is ready.
    fn feed(&mut self) -> Result<()> {
        while self.pcm.queued_samples() < self.expected_samples_per_frame {
            match self.waiting.pop_front() {
                Some(Waiting::Audio(tag, samples)) => {
                    let count = samples.len();
                    self.pcm
                        .append(samples, &self.copies)
                        .map_err(|error| Error::Rtp(error.to_string()))?;
                    self.segments.push(tag.as_ref(), count);
                }
                Some(Waiting::End(tag)) => self.released.chunk_end(
                    tag.as_ref(),
                    std::time::Instant::now(),
                    &mut self.reports,
                ),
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
        self.feed()?;
        let frame = self
            .pcm
            .next_frame()
            .map_err(|error| Error::Rtp(error.to_string()))?;
        let Some(frame) = frame else {
            self.released
                .drained(std::time::Instant::now(), &mut self.reports);
            return Ok(None);
        };
        let tag = self.segments.take(frame.len());
        let packet = self.packetize_audio_frame(&frame)?;
        self.released.frame_written(
            tag.as_ref(),
            self.frame_duration,
            std::time::Instant::now(),
            &mut self.reports,
        );
        Ok(Some(packet))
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
        if self.segments.has_turn(turn_id) {
            dropped += self.pcm.queued_samples();
            self.pcm.clear();
            self.segments.clear();
        }
        self.released
            .flushed(Some(turn_id), std::time::Instant::now(), &mut self.reports);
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
        self.waiting.clear();
        self.segments.clear();
        self.released
            .flushed(None, std::time::Instant::now(), &mut self.reports);
    }
}

fn prepare_pcm(
    samples: SharedBuffer<f32>,
    source_rate: u32,
    channels: u32,
    target_rate: u32,
    copies: &CopyContext,
) -> Result<SharedBuffer<f32>> {
    let channels =
        usize::try_from(channels).map_err(|_| Error::Rtp("PCM channel count overflow".into()))?;
    if source_rate == 0 || target_rate == 0 || channels == 0 || samples.len() % channels != 0 {
        return Err(Error::Rtp(
            "invalid PCM rate, channel count or interleaved length".into(),
        ));
    }
    if channels == 1 && source_rate == target_rate {
        return Ok(samples);
    }
    let frames = samples.len() / channels;
    let output_len =
        usize::try_from((frames as u128 * u128::from(target_rate)) / u128::from(source_rate))
            .map_err(|_| Error::Rtp("resampled PCM length overflow".into()))?;
    let generate = || {
        (0..output_len)
            .map(|index| {
                let frame =
                    ((index as u128 * u128::from(source_rate)) / u128::from(target_rate)) as usize;
                let start = frame * channels;
                if channels == 1 {
                    samples[start]
                } else {
                    samples[start..start + channels].iter().sum::<f32>() / channels as f32
                }
            })
            .collect::<Vec<f32>>()
    };
    let output = if channels == 1 {
        let bytes = u64::try_from(output_len)
            .ok()
            .and_then(|len| len.checked_mul(4))
            .ok_or_else(|| Error::Rtp("resampled PCM byte length overflow".into()))?;
        copies
            .materialize(CopyReason::VecMaterialization, bytes, generate)
            .map_err(|error| Error::Rtp(error.to_string()))?
    } else {
        generate()
    };
    Ok(output.into())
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
        if let Ok(mut allocated) = self.allocated.lock() {
            allocated.remove(&self.port);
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
}
