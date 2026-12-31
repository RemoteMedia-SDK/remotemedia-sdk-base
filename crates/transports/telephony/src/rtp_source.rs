//! Whose RTP is the caller's.
//!
//! A call's port is open to anyone who guesses it. The address in the
//! caller's SDP is the caller; behind a NAT the real source differs, and is
//! then accepted only from an address already known to belong to the call
//! (the SDP's, the one the call was signalled from, or a configured carrier
//! range). Once a source is found nobody else can take over while it is
//! heard.

use crate::rtp::RtpPacketInfo;
use ipnet::IpNet;
use std::net::{IpAddr, SocketAddr};
use std::time::{Duration, Instant};

/// Packets in a row from an address that is not exactly the one in the SDP
/// before it is taken as the caller.
const CONFIRM_PACKETS: u32 = 3;
/// How long the current source must have been silent before a known address
/// may continue the call from another port.
const TAKEOVER_SILENCE: Duration = Duration::from_secs(1);

/// The addresses a call's RTP may come from besides the one in its SDP.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct TrustedSources {
    /// Address the call was signalled from.
    pub signalling: Option<IpAddr>,
    /// Media ranges of carriers whose SDP does not name the real source.
    pub ranges: Vec<IpNet>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Admission {
    /// From the caller, known before.
    Current,
    /// From the caller, who is heard from this address from now on.
    New,
    /// Not (yet) the caller.
    Refused,
}

#[derive(Debug)]
pub(crate) struct RtpSource {
    /// Address in the caller's SDP.
    offered: Option<SocketAddr>,
    /// `None`: any address may be the first source.
    trusted: Option<TrustedSources>,
    current: Option<SocketAddr>,
    heard: Option<Instant>,
    candidate: Option<(SocketAddr, u32)>,
}

impl RtpSource {
    pub fn new(offered: Option<SocketAddr>, trusted: Option<TrustedSources>) -> Self {
        Self {
            offered,
            trusted,
            current: None,
            heard: None,
            candidate: None,
        }
    }

    /// Where to send: the caller's real source once known.
    pub fn destination(&self) -> Option<SocketAddr> {
        self.current.or(self.offered)
    }

    /// The caller named a new address (re-INVITE).
    pub fn set_offered(&mut self, offered: Option<SocketAddr>) {
        if offered != self.offered {
            *self = Self::new(offered, self.trusted.take());
        }
    }

    /// The caller named this very address.
    pub fn is_offered(&self, source: SocketAddr) -> bool {
        self.offered == Some(source)
    }

    /// Judge a valid RTP packet from `source`.
    pub fn admit(&mut self, source: SocketAddr, now: Instant) -> Admission {
        if self.current == Some(source) {
            self.heard = Some(now);
            self.candidate = None;
            return Admission::Current;
        }
        if self.offered == Some(source) {
            return self.take(source, now);
        }
        let current_is_heard = self.current.is_some()
            && self
                .heard
                .is_some_and(|heard| now.duration_since(heard) < TAKEOVER_SILENCE);
        if current_is_heard || !self.may_be_the_caller(source.ip()) {
            return Admission::Refused;
        }
        let count = match self.candidate {
            Some((candidate, count)) if candidate == source => count + 1,
            _ => 1,
        };
        if count >= CONFIRM_PACKETS {
            return self.take(source, now);
        }
        self.candidate = Some((source, count));
        Admission::Refused
    }

    fn take(&mut self, source: SocketAddr, now: Instant) -> Admission {
        self.current = Some(source);
        self.heard = Some(now);
        self.candidate = None;
        Admission::New
    }

    fn may_be_the_caller(&self, ip: IpAddr) -> bool {
        let Some(trusted) = &self.trusted else {
            // Without anything known about the caller the first source is
            // believed, and then only its address.
            return self.current.is_none_or(|current| current.ip() == ip);
        };
        self.offered.is_some_and(|offered| offered.ip() == ip)
            || trusted.signalling == Some(ip)
            || trusted.ranges.iter().any(|range| range.contains(&ip))
    }
}

/// Packets of one stream that show a caller who speaks to us: a forged
/// packet, or a handful of them at once, does not.
const STREAM_PACKETS: u32 = 10;
/// And the time they take at least; ten packets of 20 ms take 180 ms.
const STREAM_TIME: Duration = Duration::from_millis(150);
/// Packets that may be missing between two of them.
const STREAM_GAP: u16 = 25;

/// Tells a caller's audio stream from stray and forged packets. Fed with the
/// packets from the address the caller named, which it sends to the port our
/// answer named: a stream there shows that it has the answer.
#[derive(Debug, Default)]
pub(crate) struct StreamProof {
    stream: Option<Stream>,
}

#[derive(Debug)]
struct Stream {
    ssrc: u32,
    sequence: u16,
    timestamp: u32,
    since: Instant,
    packets: u32,
}

impl StreamProof {
    /// When the stream began, once it is one.
    pub fn packet(&mut self, packet: &RtpPacketInfo, now: Instant) -> Option<Instant> {
        if let Some(stream) = &mut self.stream {
            let ahead = packet.sequence.wrapping_sub(stream.sequence);
            if stream.ssrc == packet.ssrc && (ahead == 0 || ahead > u16::MAX / 2) {
                // Doubled or late: says nothing.
                return None;
            }
            let later = packet.timestamp.wrapping_sub(stream.timestamp);
            if stream.ssrc == packet.ssrc && ahead <= STREAM_GAP && later <= u32::MAX / 2 {
                stream.sequence = packet.sequence;
                stream.timestamp = packet.timestamp;
                stream.packets += 1;
                let shown = stream.packets >= STREAM_PACKETS
                    && now.duration_since(stream.since) >= STREAM_TIME;
                return shown.then_some(stream.since);
            }
        }
        self.stream = Some(Stream {
            ssrc: packet.ssrc,
            sequence: packet.sequence,
            timestamp: packet.timestamp,
            since: now,
            packets: 1,
        });
        None
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn addr(value: &str) -> SocketAddr {
        value.parse().unwrap()
    }

    fn source() -> RtpSource {
        RtpSource::new(
            Some(addr("10.0.0.5:4000")),
            Some(TrustedSources {
                signalling: Some("203.0.113.9".parse().unwrap()),
                ranges: vec!["198.51.100.0/24".parse().unwrap()],
            }),
        )
    }

    #[test]
    fn a_stranger_cannot_take_the_call_first_or_later() {
        let (mut source, now) = (source(), Instant::now());
        let stranger = addr("192.0.2.66:4000");
        for _ in 0..100 {
            assert_eq!(source.admit(stranger, now), Admission::Refused);
        }
        assert_eq!(source.destination(), Some(addr("10.0.0.5:4000")));
        assert_eq!(source.admit(addr("10.0.0.5:4000"), now), Admission::New);
        for wait in [0, 5, 60] {
            let later = now + Duration::from_secs(wait);
            assert_eq!(source.admit(stranger, later), Admission::Refused);
        }
        assert_eq!(source.destination(), Some(addr("10.0.0.5:4000")));
    }

    #[test]
    fn a_caller_behind_a_nat_is_found_at_the_signalling_address() {
        let (mut source, now) = (source(), Instant::now());
        let nat = addr("203.0.113.9:61000");
        assert_eq!(source.admit(nat, now), Admission::Refused);
        assert_eq!(source.admit(nat, now), Admission::Refused);
        assert_eq!(source.admit(nat, now), Admission::New);
        assert_eq!(source.admit(nat, now), Admission::Current);
        assert_eq!(source.destination(), Some(nat));

        // The binding moves to another port only once the old one is silent.
        let moved = addr("203.0.113.9:61002");
        for _ in 0..10 {
            assert_eq!(source.admit(moved, now), Admission::Refused);
        }
        let later = now + Duration::from_secs(2);
        source.admit(moved, later);
        source.admit(moved, later);
        assert_eq!(source.admit(moved, later), Admission::New);
    }

    #[test]
    fn a_configured_range_and_a_new_offer_are_followed() {
        let (mut source, now) = (source(), Instant::now());
        let carrier = addr("198.51.100.7:9000");
        source.admit(carrier, now);
        source.admit(carrier, now);
        assert_eq!(source.admit(carrier, now), Admission::New);

        source.set_offered(Some(addr("10.0.0.6:4100")));
        assert_eq!(source.destination(), Some(addr("10.0.0.6:4100")));
        assert_eq!(source.admit(addr("10.0.0.6:4100"), now), Admission::New);
    }

    #[test]
    fn without_known_addresses_the_first_source_is_kept() {
        let mut source = RtpSource::new(Some(addr("10.0.0.5:4000")), None);
        let now = Instant::now();
        for _ in 0..3 {
            source.admit(addr("203.0.113.9:61000"), now);
        }
        assert_eq!(source.destination(), Some(addr("203.0.113.9:61000")));
        let later = now + Duration::from_secs(60);
        for _ in 0..10 {
            assert_eq!(
                source.admit(addr("192.0.2.66:1"), later),
                Admission::Refused
            );
        }
    }

    fn packet(sequence: u16, ssrc: u32) -> RtpPacketInfo {
        RtpPacketInfo {
            payload_type: 0,
            sequence,
            timestamp: u32::from(sequence.wrapping_add(100)) * 160,
            ssrc,
            marker: false,
        }
    }

    #[test]
    fn a_stream_is_one_even_with_loss_and_reordering() {
        let start = Instant::now();
        let mut proof = StreamProof::default();
        // Every fourth packet is lost, every fifth comes twice, two swap.
        let mut sent: Vec<u16> = (65_530..65_535)
            .chain(0..20)
            .filter(|n| n % 4 != 1)
            .collect();
        sent.swap(2, 3);
        let mut shown = None;
        for sequence in sent {
            let at = start + Duration::from_millis(20) * u32::from(sequence.wrapping_sub(65_530));
            for _ in 0..1 + usize::from(sequence % 5 == 0) {
                shown = shown.or(proof.packet(&packet(sequence, 7), at));
            }
        }
        assert_eq!(shown, Some(start));
    }

    #[test]
    fn forged_packets_are_no_stream() {
        let start = Instant::now();
        let at = |ms| start + Duration::from_millis(ms);
        // A burst; one packet over and over; packets that do not belong
        // together.
        let mut burst = StreamProof::default();
        assert!((0..100).all(|n| burst.packet(&packet(n, 7), at(u64::from(n))).is_none()));
        let mut same = StreamProof::default();
        assert!((0..100).all(|n| same.packet(&packet(5, 7), at(20 * n)).is_none()));
        let mut mixed = StreamProof::default();
        assert!((0..100).all(|n| mixed
            .packet(&packet(n * 300, 7), at(20 * u64::from(n)))
            .is_none()));
        let mut senders = StreamProof::default();
        assert!((0..100).all(|n| senders
            .packet(&packet(n, u32::from(n)), at(20 * u64::from(n)))
            .is_none()));
    }
}
