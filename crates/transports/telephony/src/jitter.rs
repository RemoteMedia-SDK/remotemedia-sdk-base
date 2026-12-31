//! Jitter-buffer primitives.

use crate::rtp::{sequence_is_newer, RtpPacket};
use std::collections::BTreeMap;

/// How far ahead of the next expected packet a packet may be and still be the
/// same sequence run: 3,000 packets, one minute at 20 ms (RFC 3550,
/// appendix A.1, `MAX_DROPOUT`). Everything between is counted as lost.
const MAX_AHEAD: i64 = 3_000;
/// How far behind the next expected packet a late packet can be. Further
/// behind, the sender is thought to have restarted its sequence (RFC 3550,
/// `MAX_MISORDER`).
const MAX_BEHIND: i64 = 100;
/// Packets in a row that all arrive behind the expected one before the
/// sequence is taken as restarted close behind itself (half a second).
const BEHIND_IN_A_ROW: u32 = 25;

/// Decision produced for an RTP packet after jitter-buffer admission.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum JitterDecision {
    /// Packet was accepted and may later be emitted in order.
    Accepted,
    /// Packet arrived too late to be useful.
    Late,
    /// Packet is a duplicate of one already observed.
    Duplicate,
    /// Packet belongs to another source or sequence run. It is kept aside:
    /// a second one like it makes the buffer switch to the new run, and
    /// both are then accepted.
    Unconfirmed,
}

/// What a jitter buffer has seen since it was created.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct JitterStats {
    /// Packets accepted for playing.
    pub accepted: u64,
    /// Packets that never arrived, or not in time.
    pub lost: u64,
    /// Packets that arrived after their place had been given up.
    pub late: u64,
    /// Packets that arrived more than once.
    pub duplicates: u64,
    /// Times the sender restarted its sequence or changed its SSRC.
    pub restarts: u64,
}

/// A run of packets given up as lost.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct JitterGap {
    /// Sequence number of the first missing packet.
    pub first: u16,
    /// How many packets in a row are missing.
    pub count: u32,
}

/// Sequence-oriented jitter buffer for the RTP packets of one stream.
///
/// Sequence numbers are extended to 64 bits internally, so a stream may run
/// for any length of time across any number of 16-bit wraps. Memory is
/// bounded by the packets waiting behind a gap.
#[derive(Debug, Clone)]
pub struct JitterBuffer {
    /// Extended sequence number of the next packet to emit.
    expected: Option<i64>,
    ssrc: u32,
    max_depth_packets: usize,
    buffered: BTreeMap<i64, RtpPacket>,
    /// Bit `n`: the packet `n + 1` before `expected` was emitted.
    emitted: u128,
    /// First packet of what may be a new sequence run.
    candidate: Option<RtpPacket>,
    behind_in_a_row: u32,
    stats: JitterStats,
}

impl JitterBuffer {
    /// Create a jitter buffer with a maximum number of queued packets.
    pub fn new(max_depth_packets: usize) -> Self {
        Self {
            expected: None,
            ssrc: 0,
            max_depth_packets: max_depth_packets.max(1),
            buffered: BTreeMap::new(),
            emitted: 0,
            candidate: None,
            behind_in_a_row: 0,
            stats: JitterStats::default(),
        }
    }

    /// Counters since the buffer was created.
    pub fn stats(&self) -> JitterStats {
        self.stats
    }

    /// True while packets wait behind a missing one.
    pub fn is_waiting(&self) -> bool {
        !self.buffered.is_empty()
    }

    /// Admit one packet into the buffer.
    pub fn push(&mut self, packet: RtpPacket) -> JitterDecision {
        let Some(expected) = self.expected else {
            self.start_run(&packet);
            return self.accept(packet);
        };

        if packet.info.ssrc != self.ssrc {
            return self.confirm_run(packet);
        }

        // The signed 16-bit distance is the shortest way around the wrap.
        let ahead = i64::from(packet.info.sequence.wrapping_sub(expected as u16) as i16);
        if !(-MAX_BEHIND..=MAX_AHEAD).contains(&ahead) {
            return self.confirm_run(packet);
        }

        if ahead < 0 {
            self.behind_in_a_row += 1;
            if self.behind_in_a_row > BEHIND_IN_A_ROW {
                self.stats.restarts += 1;
                self.start_run(&packet);
                return self.accept(packet);
            }
            let emitted = self.emitted >> (-ahead - 1) & 1 == 1;
            return if emitted {
                self.stats.duplicates += 1;
                JitterDecision::Duplicate
            } else {
                self.stats.late += 1;
                JitterDecision::Late
            };
        }

        self.candidate = None;
        self.behind_in_a_row = 0;
        if self.buffered.contains_key(&(expected + ahead)) {
            self.stats.duplicates += 1;
            return JitterDecision::Duplicate;
        }
        self.accept(packet)
    }

    /// Pop the next in-order packet if available.
    pub fn pop_ready(&mut self) -> Option<RtpPacket> {
        let expected = self.expected?;
        let packet = self.buffered.remove(&expected)?;
        self.advance(1, true);
        Some(packet)
    }

    /// Pop the next packet, skipping missing ones if the buffer is too deep.
    pub fn pop_or_skip_missing(&mut self) -> Option<RtpPacket> {
        if let Some(packet) = self.pop_ready() {
            return Some(packet);
        }
        self.skip_gap_if_needed()?;
        self.pop_ready()
    }

    /// Skip one missing sequence if the buffer is too deep.
    pub fn skip_missing_if_needed(&mut self) -> Option<u16> {
        if self.buffered.len() < self.max_depth_packets {
            return None;
        }
        let expected = self.expected?;
        if self.buffered.contains_key(&expected) {
            return None;
        }
        self.advance(1, false);
        self.stats.lost += 1;
        Some(expected as u16)
    }

    /// Give up every packet missing before the first one waiting, if the
    /// buffer is too deep. [`Self::pop_ready`] then has packets again.
    pub fn skip_gap_if_needed(&mut self) -> Option<JitterGap> {
        if self.buffered.len() < self.max_depth_packets {
            return None;
        }
        self.skip_gap()
    }

    /// Give up every packet missing before the first one waiting, however
    /// few wait: for a host that has waited long enough.
    pub fn skip_gap(&mut self) -> Option<JitterGap> {
        let expected = self.expected?;
        let (&next, _) = self.buffered.first_key_value()?;
        let count = u32::try_from(next - expected)
            .ok()
            .filter(|&count| count > 0)?;
        self.advance(count, false);
        self.stats.lost += u64::from(count);
        Some(JitterGap {
            first: expected as u16,
            count,
        })
    }

    fn accept(&mut self, packet: RtpPacket) -> JitterDecision {
        let expected = self.expected.unwrap_or_default();
        let ahead = packet.info.sequence.wrapping_sub(expected as u16);
        self.stats.accepted += 1;
        self.buffered.insert(expected + i64::from(ahead), packet);
        JitterDecision::Accepted
    }

    fn advance(&mut self, count: u32, emitted: bool) {
        if let Some(expected) = &mut self.expected {
            *expected += i64::from(count);
        }
        self.emitted = self.emitted.checked_shl(count).unwrap_or(0) | u128::from(emitted);
    }

    /// Follow a new sequence run from `packet` on. What still waits behind a
    /// gap of the old one is dropped.
    fn start_run(&mut self, packet: &RtpPacket) {
        self.stats.lost += self.buffered.len() as u64;
        self.stats.accepted -= self.buffered.len() as u64;
        self.buffered.clear();
        self.expected = Some(i64::from(packet.info.sequence));
        self.ssrc = packet.info.ssrc;
        self.emitted = 0;
        self.candidate = None;
        self.behind_in_a_row = 0;
    }

    /// A packet of another source, or far outside the current run: one alone
    /// is a stray, two that follow each other are a restarted sender.
    fn confirm_run(&mut self, packet: RtpPacket) -> JitterDecision {
        let follows = self.candidate.as_ref().is_some_and(|first| {
            let ahead = packet.info.sequence.wrapping_sub(first.info.sequence) as i16;
            packet.info.ssrc == first.info.ssrc
                && ahead != 0
                && i64::from(ahead).abs() <= MAX_BEHIND
        });
        if !follows {
            self.candidate = Some(packet);
            return JitterDecision::Unconfirmed;
        }
        let first = self.candidate.take().expect("checked above");
        let (first, second) = if sequence_is_newer(packet.info.sequence, first.info.sequence) {
            (first, packet)
        } else {
            (packet, first)
        };
        self.stats.restarts += 1;
        self.start_run(&first);
        self.accept(first);
        self.accept(second)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::rtp::{RtpPacket, RtpPacketInfo};

    fn pkt(sequence: u16) -> RtpPacket {
        RtpPacket {
            info: RtpPacketInfo {
                payload_type: 0,
                sequence,
                timestamp: u32::from(sequence) * 160,
                ssrc: 1,
                marker: false,
            },
            payload: vec![sequence as u8].into(),
        }
    }

    #[test]
    fn reorders_packets() {
        let mut jitter = JitterBuffer::new(3);
        assert_eq!(jitter.push(pkt(10)), JitterDecision::Accepted);
        assert_eq!(jitter.push(pkt(12)), JitterDecision::Accepted);
        assert_eq!(jitter.push(pkt(11)), JitterDecision::Accepted);
        assert_eq!(jitter.pop_ready().unwrap().info.sequence, 10);
        assert_eq!(jitter.pop_ready().unwrap().info.sequence, 11);
        assert_eq!(jitter.pop_ready().unwrap().info.sequence, 12);
    }

    #[test]
    fn skips_missing_when_buffer_is_full() {
        let mut jitter = JitterBuffer::new(2);
        jitter.push(pkt(1));
        jitter.push(pkt(3));
        assert_eq!(jitter.pop_ready().unwrap().info.sequence, 1);
        jitter.push(pkt(4));
        assert_eq!(jitter.skip_missing_if_needed(), Some(2));
        assert_eq!(jitter.pop_ready().unwrap().info.sequence, 3);
    }

    #[test]
    fn rejects_duplicates_and_late_packets() {
        let mut jitter = JitterBuffer::new(2);
        assert_eq!(jitter.push(pkt(1)), JitterDecision::Accepted);
        assert_eq!(jitter.push(pkt(1)), JitterDecision::Duplicate);
        assert_eq!(jitter.pop_ready().unwrap().info.sequence, 1);
        assert_eq!(jitter.push(pkt(1)), JitterDecision::Duplicate);
        assert_eq!(jitter.push(pkt(0)), JitterDecision::Late);
    }

    fn from_source(sequence: u16, ssrc: u32) -> RtpPacket {
        let mut packet = pkt(sequence);
        packet.info.ssrc = ssrc;
        packet
    }

    /// Small deterministic generator, so a failure repeats.
    struct Rng(u64);

    impl Rng {
        fn below(&mut self, n: u64) -> u64 {
            self.0 = self
                .0
                .wrapping_mul(6_364_136_223_846_793_005)
                .wrapping_add(1);
            (self.0 >> 33) % n
        }
    }

    /// Everything that comes out after one packet is pushed, as the media
    /// session drains it.
    fn receive(jitter: &mut JitterBuffer, packet: RtpPacket) -> Vec<u16> {
        jitter.push(packet);
        let mut out = Vec::new();
        loop {
            while let Some(packet) = jitter.pop_ready() {
                out.push(packet.info.sequence);
            }
            if jitter.skip_gap_if_needed().is_none() {
                return out;
            }
        }
    }

    #[test]
    fn runs_across_many_wraps_with_loss_reordering_and_duplicates() {
        const PACKETS: u64 = 5 * 65_536 + 1_234;
        let first = 65_000_u16;
        let mut rng = Rng(7);
        // The order of arrival: 2 % lost, 3 % sent twice, 5 % overtaken by
        // up to 3 later packets.
        let mut arrivals: Vec<(u64, u64)> = Vec::new();
        let mut lost_in_network = 0;
        for index in 0..PACKETS {
            if rng.below(100) < 2 {
                lost_in_network += 1;
                continue;
            }
            let late = if rng.below(100) < 5 {
                rng.below(3) + 1
            } else {
                0
            };
            arrivals.push((index + late, index));
            if rng.below(100) < 3 {
                arrivals.push((index + rng.below(40), index));
            }
        }
        arrivals.sort();

        let mut jitter = JitterBuffer::new(4);
        let mut emitted: Vec<u64> = Vec::new();
        for (_, index) in arrivals {
            for sequence in receive(&mut jitter, pkt(first.wrapping_add(index as u16))) {
                // Recover the full index: at most a few packets from this one.
                let behind = (first.wrapping_add(index as u16)).wrapping_sub(sequence) as i16;
                emitted.push((index as i64 - i64::from(behind)) as u64);
            }
            assert!(jitter.buffered.len() < 4, "unbounded buffer");
        }

        assert!(
            emitted.windows(2).all(|pair| pair[0] < pair[1]),
            "every packet comes out once, in order"
        );
        let stats = jitter.stats();
        assert_eq!(stats.restarts, 0);
        assert_eq!(stats.accepted, emitted.len() as u64);
        // Only packets the network lost, or that arrived after the depth of
        // the buffer had passed, are missing.
        assert_eq!(emitted.len() as u64 + stats.lost, PACKETS);
        assert_eq!(stats.lost, lost_in_network + stats.late);
        assert!(stats.late < PACKETS / 1_000, "{stats:?}");
        // The last minute of the stream still plays.
        assert!(*emitted.last().unwrap() > PACKETS - 5);
        assert!(
            emitted.windows(2).all(|pair| pair[1] - pair[0] < 20),
            "no stretch of the stream is dropped"
        );
    }

    #[test]
    fn a_long_gap_is_skipped_at_once() {
        let mut jitter = JitterBuffer::new(4);
        assert_eq!(receive(&mut jitter, pkt(65_530)), [65_530]);
        // 500 packets (10 s) never arrive, across the wrap.
        for sequence in [495, 496, 497] {
            assert!(receive(&mut jitter, pkt(sequence)).is_empty());
        }
        assert_eq!(receive(&mut jitter, pkt(498)), [495, 496, 497, 498]);
        assert_eq!(jitter.stats().lost, 500);
        assert_eq!(receive(&mut jitter, pkt(499)), [499]);
    }

    #[test]
    fn follows_a_sender_that_restarts_its_sequence() {
        // Far ahead, far behind, and just behind the running sequence.
        for restart in [40_000_u16, 2_000, 9_950] {
            let mut jitter = JitterBuffer::new(4);
            for sequence in 9_000..10_000 {
                assert_eq!(receive(&mut jitter, pkt(sequence)), [sequence]);
            }
            let mut emitted = Vec::new();
            for sequence in restart..restart + 200 {
                emitted.extend(receive(&mut jitter, pkt(sequence)));
            }
            assert_eq!(emitted.last(), Some(&(restart + 199)), "{restart}");
            assert!(emitted.len() >= 150, "{restart}: {}", emitted.len());
            assert!(jitter.stats().restarts <= 1);
        }
    }

    #[test]
    fn follows_a_new_ssrc_without_losing_its_first_packet() {
        let mut jitter = JitterBuffer::new(4);
        for sequence in 100..110 {
            receive(&mut jitter, from_source(sequence, 1));
        }
        assert_eq!(jitter.push(from_source(7, 2)), JitterDecision::Unconfirmed);
        assert_eq!(receive(&mut jitter, from_source(8, 2)), [7, 8]);
        assert_eq!(receive(&mut jitter, from_source(9, 2)), [9]);
        assert_eq!(jitter.stats().restarts, 1);
    }

    #[test]
    fn a_stray_packet_does_not_move_the_stream() {
        let mut jitter = JitterBuffer::new(4);
        for sequence in 100..200 {
            assert_eq!(receive(&mut jitter, pkt(sequence)), [sequence]);
            // Another source, and a sequence from nowhere, one at a time.
            assert!(receive(&mut jitter, from_source(sequence, 9)).is_empty());
            assert!(receive(&mut jitter, pkt(sequence.wrapping_mul(331) | 0x8000)).is_empty());
        }
        assert_eq!(jitter.stats().restarts, 0);
        assert_eq!(jitter.stats().lost, 0);
    }
}
