//! Keypad digits: RFC 4733 telephone events in RTP, and SIP INFO bodies.

use std::collections::VecDeque;

/// Digits remembered so that a late or repeated packet is not a new press.
const REMEMBERED_EVENTS: usize = 16;

/// Turns the telephone-event packets of a call into one digit per press.
///
/// A press is sent as many packets with one RTP timestamp, the last one
/// three times. The digit is reported at the first packet that arrives,
/// whichever it is, so any loss short of the whole event is harmless and
/// repeats and late packets change nothing. Feed packets as they arrive, not
/// through a jitter buffer.
#[derive(Debug, Default)]
pub struct DtmfDetector {
    /// Timestamps of the presses reported, most recent last.
    reported: VecDeque<u32>,
    last: Option<Press>,
}

#[derive(Debug, Clone, Copy)]
struct Press {
    event: u8,
    duration: u16,
    ended: bool,
}

impl DtmfDetector {
    /// One telephone-event packet; returns the digit of a new press.
    pub fn packet(&mut self, rtp_timestamp: u32, marker: bool, payload: &[u8]) -> Option<char> {
        let &[event, flags, high, low, ..] = payload else {
            return None;
        };
        let digit = event_digit(event)?;
        let duration = u16::from_be_bytes([high, low]);
        let ended = flags & 0x80 != 0;

        if self.reported.contains(&rtp_timestamp) {
            if let Some(last) = &mut self.last {
                last.ended |= ended && last.event == event;
                last.duration = last.duration.max(duration);
            }
            return None;
        }
        // Some gateways advance the timestamp within one press: its duration
        // keeps growing and it has neither ended nor a new start marker.
        let same_press = !marker
            && self
                .last
                .is_some_and(|last| last.event == event && !last.ended && duration > last.duration);

        if self.reported.len() == REMEMBERED_EVENTS {
            self.reported.pop_front();
        }
        self.reported.push_back(rtp_timestamp);
        self.last = Some(Press {
            event,
            duration,
            ended,
        });
        (!same_press).then_some(digit)
    }
}

/// The key of a DTMF event code (RFC 4733, section 3.2).
fn event_digit(event: u8) -> Option<char> {
    b"0123456789*#ABCD"
        .get(usize::from(event))
        .map(|&key| char::from(key))
}

/// The digit in the body of a SIP INFO request: `application/dtmf-relay`
/// (`Signal=5`) or `application/dtmf` (`5`).
pub fn digit_from_info(content_type: &str, body: &str) -> Option<char> {
    let content_type = content_type
        .split(';')
        .next()
        .unwrap_or_default()
        .trim()
        .to_ascii_lowercase();
    let signal = match content_type.as_str() {
        "application/dtmf-relay" => body.lines().find_map(|line| {
            let (name, value) = line.split_once('=')?;
            name.trim()
                .eq_ignore_ascii_case("signal")
                .then(|| value.trim())
        })?,
        "application/dtmf" => body.trim(),
        _ => return None,
    };
    match signal {
        "10" => Some('*'),
        "11" => Some('#'),
        _ => {
            let mut chars = signal.chars();
            let key = chars.next()?.to_ascii_uppercase();
            (chars.next().is_none() && "0123456789*#ABCD".contains(key)).then_some(key)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The packets of one 100 ms press: five updates, then the end thrice.
    fn press(event: u8, timestamp: u32) -> Vec<(u32, bool, [u8; 4])> {
        let mut packets = Vec::new();
        for step in 1..=5u16 {
            let [high, low] = (step * 160).to_be_bytes();
            packets.push((timestamp, step == 1, [event, 10, high, low]));
        }
        for _ in 0..3 {
            packets.push((timestamp, false, [event, 0x80 | 10, 0x03, 0x20]));
        }
        packets
    }

    fn digits(packets: impl IntoIterator<Item = (u32, bool, [u8; 4])>) -> String {
        let mut detector = DtmfDetector::default();
        packets
            .into_iter()
            .filter_map(|(timestamp, marker, payload)| detector.packet(timestamp, marker, &payload))
            .collect()
    }

    #[test]
    fn one_digit_per_press_whatever_is_lost() {
        let presses = [press(5, 1_000), press(5, 4_000), press(11, 7_000)];
        // Any single surviving packet of each press is enough.
        for keep in 0..8 {
            let packets = presses.iter().map(|press| press[keep]);
            assert_eq!(digits(packets), "55#", "packet {keep} of each press");
        }
        assert_eq!(digits(presses.concat()), "55#");
    }

    #[test]
    fn duplicates_and_late_packets_are_not_new_presses() {
        let first = press(1, 1_000);
        let second = press(2, 4_000);
        let mut packets: Vec<_> = first.iter().chain(&first).copied().collect();
        packets.extend(&second[..4]);
        packets.extend(&first[5..]);
        packets.extend(&second[4..]);
        assert_eq!(digits(packets), "12");
    }

    #[test]
    fn a_press_whose_timestamp_advances_is_one_press() {
        let packets = (1..=6u16).map(|step| {
            let [high, low] = (step * 160).to_be_bytes();
            (u32::from(step) * 160, step == 1, [7, 10, high, low])
        });
        assert_eq!(digits(packets), "7");
    }

    #[test]
    fn ignores_what_is_not_a_key() {
        // Event 16 is a hook flash; a short payload is malformed.
        assert_eq!(digits([(1, true, [16, 0, 0, 160])]), "");
        assert_eq!(DtmfDetector::default().packet(1, true, &[5, 0]), None);
    }

    #[test]
    fn reads_sip_info_bodies() {
        let relay = "application/dtmf-relay";
        assert_eq!(
            digit_from_info(relay, "Signal= 5\r\nDuration=160"),
            Some('5')
        );
        assert_eq!(digit_from_info(relay, "signal=#\r\n"), Some('#'));
        assert_eq!(digit_from_info(relay, "Signal=11\r\n"), Some('#'));
        assert_eq!(digit_from_info("application/dtmf", "9\r\n"), Some('9'));
        assert_eq!(digit_from_info(relay, "Duration=160"), None);
        assert_eq!(digit_from_info("text/plain", "5"), None);
    }
}
