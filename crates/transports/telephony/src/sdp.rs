//! SDP negotiation primitives.

use crate::srtp::SdesKey;
use crate::{AudioCodec, Error, Result, TelephonyTransportConfig};
use std::collections::HashMap;
use std::net::{IpAddr, SocketAddr};

/// Negotiated media parameters for one RTP audio stream.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NegotiatedAudio {
    /// Selected codec.
    pub codec: AudioCodec,
    /// RTP payload type selected for the codec.
    pub payload_type: u8,
    /// RTP clock rate.
    pub clock_rate_hz: u32,
    /// Packetization time in milliseconds.
    pub ptime_ms: u16,
}

impl NegotiatedAudio {
    /// Create a negotiated audio description for a codec/payload pair.
    pub fn new(codec: AudioCodec, payload_type: u8, ptime_ms: u16) -> Self {
        Self {
            codec,
            payload_type,
            clock_rate_hz: codec.clock_rate_hz(),
            ptime_ms,
        }
    }
}

/// SDP audio media offer.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SdpAudioOffer {
    /// Remote RTP host.
    pub connection_address: String,
    /// Remote RTP port.
    pub port: u16,
    /// Offered RTP payload types.
    pub payload_types: Vec<u8>,
    /// RTP payload mappings.
    pub rtpmap: HashMap<u8, AudioCodec>,
    /// Packetization time in milliseconds.
    pub ptime_ms: Option<u16>,
    /// SDP media direction.
    pub direction: MediaDirection,
    /// Transport profile of the media line, such as `RTP/AVP`.
    pub protocol: String,
    /// Telephone-event (keypad digit) payload types and their clock rates.
    pub telephone_events: Vec<(u8, u32)>,
    /// Every media line of the description, in order, as `kind protocol
    /// formats`; an answer must have as many.
    pub media_lines: Vec<String>,
    /// Which of `media_lines` this is.
    pub media_index: usize,
    /// The keys offered for SRTP that can be used, preferred first.
    pub crypto: Vec<SdesKey>,
}

impl SdpAudioOffer {
    /// The audio is plain RTP.
    pub fn is_plain_rtp(&self) -> bool {
        is_plain_rtp(&self.protocol)
    }

    /// The audio is SRTP with its keys in the SDP.
    pub fn is_srtp(&self) -> bool {
        is_srtp(&self.protocol)
    }

    /// Where the other side wants its media, if it named an address now.
    /// `0.0.0.0` is how older equipment says "on hold".
    pub fn media_address(&self) -> Option<SocketAddr> {
        let ip: IpAddr = self.connection_address.parse().ok()?;
        (!ip.is_unspecified() && self.port != 0).then(|| SocketAddr::new(ip, self.port))
    }

    /// The payload type for keypad digits next to a codec of this rate.
    pub fn telephone_event(&self, clock_rate_hz: u32) -> Option<u8> {
        self.telephone_events
            .iter()
            .find(|(_, rate)| *rate == clock_rate_hz)
            .map(|(payload_type, _)| *payload_type)
    }
}

fn is_plain_rtp(protocol: &str) -> bool {
    ["RTP/AVP", "RTP/AVPF"]
        .iter()
        .any(|plain| protocol.eq_ignore_ascii_case(plain))
}

fn is_srtp(protocol: &str) -> bool {
    ["RTP/SAVP", "RTP/SAVPF"]
        .iter()
        .any(|secure| protocol.eq_ignore_ascii_case(secure))
}

/// This side of a call's audio, as an SDP offer or answer.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LocalAudio {
    /// Address RTP is received at.
    pub address: String,
    /// Port RTP is received at.
    pub port: u16,
    /// Session id of the origin line, constant for the call.
    pub session_id: u64,
    /// Version of the origin line, raised at each change.
    pub version: u64,
    /// Codecs and their payload types, preferred first.
    pub codecs: Vec<(AudioCodec, u8)>,
    /// Payload type for keypad digits.
    pub telephone_event: Option<u8>,
    /// Direction from this side.
    pub direction: MediaDirection,
    /// Our keys, for SRTP: one in an answer, those to choose from in an
    /// offer. The description then holds them, and is not for logs.
    pub crypto: Vec<SdesKey>,
}

impl LocalAudio {
    /// The description as an offer, or as the answer to `offer`.
    pub fn describe(&self, offer: Option<&SdpAudioOffer>) -> String {
        let family = if self.address.contains(':') {
            "IP6"
        } else {
            "IP4"
        };
        let address = &self.address;
        let mut sdp = format!(
            "v=0\r\no=remotemedia {} {} IN {family} {address}\r\ns=-\r\n\
             c=IN {family} {address}\r\nt=0 0\r\n",
            self.session_id, self.version
        );
        let lines = offer.map_or(1, |offer| offer.media_lines.len());
        for index in 0..lines {
            match offer {
                Some(offer) if index != offer.media_index => {
                    // Declined: port 0, the rest as offered.
                    let mut parts = offer.media_lines[index].splitn(2, ' ');
                    let kind = parts.next().unwrap_or("audio");
                    let rest = parts.next().unwrap_or("RTP/AVP 0");
                    sdp.push_str(&format!("m={kind} 0 {rest}\r\n"));
                }
                _ => self.write_audio(&mut sdp, offer),
            }
        }
        sdp
    }

    fn write_audio(&self, sdp: &mut String, offer: Option<&SdpAudioOffer>) {
        let protocol = match offer {
            Some(offer) => offer.protocol.as_str(),
            None if self.crypto.is_empty() => "RTP/AVP",
            None => "RTP/SAVP",
        };
        let formats: Vec<String> = self
            .codecs
            .iter()
            .map(|(_, payload_type)| *payload_type)
            .chain(self.telephone_event)
            .map(|payload_type| payload_type.to_string())
            .collect();
        sdp.push_str(&format!(
            "m=audio {} {protocol} {}\r\n",
            self.port,
            formats.join(" ")
        ));
        for (codec, payload_type) in &self.codecs {
            let encoding = match codec {
                AudioCodec::Pcmu => "PCMU/8000",
                AudioCodec::Pcma => "PCMA/8000",
                AudioCodec::Opus => "opus/48000/2",
            };
            sdp.push_str(&format!("a=rtpmap:{payload_type} {encoding}\r\n"));
        }
        if let Some(payload_type) = self.telephone_event {
            let rate = self
                .codecs
                .first()
                .map_or(8_000, |(codec, _)| codec.clock_rate_hz());
            sdp.push_str(&format!(
                "a=rtpmap:{payload_type} telephone-event/{rate}\r\na=fmtp:{payload_type} 0-15\r\n"
            ));
        }
        for key in &self.crypto {
            sdp.push_str(&format!("a=crypto:{}\r\n", key.sdp_value()));
        }
        sdp.push_str("a=ptime:20\r\n");
        sdp.push_str(match self.direction {
            MediaDirection::SendRecv => "a=sendrecv\r\n",
            MediaDirection::RecvOnly => "a=recvonly\r\n",
            MediaDirection::SendOnly => "a=sendonly\r\n",
            MediaDirection::Inactive => "a=inactive\r\n",
        });
    }
}

/// SDP media direction.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MediaDirection {
    /// Send and receive media.
    SendRecv,
    /// Receive only.
    RecvOnly,
    /// Send only.
    SendOnly,
    /// Inactive.
    Inactive,
}

impl MediaDirection {
    /// The answer to an offer of this direction, from a side that both
    /// sends and receives.
    pub fn answer(self) -> Self {
        match self {
            Self::SendRecv => Self::SendRecv,
            Self::RecvOnly => Self::SendOnly,
            Self::SendOnly => Self::RecvOnly,
            Self::Inactive => Self::Inactive,
        }
    }

    /// This side sends in this direction.
    pub fn sends(self) -> bool {
        matches!(self, Self::SendRecv | Self::SendOnly)
    }
}

impl Default for MediaDirection {
    fn default() -> Self {
        Self::SendRecv
    }
}

/// One `m=audio` section while parsing.
#[derive(Default)]
struct AudioSection {
    index: usize,
    port: u16,
    protocol: String,
    payload_types: Vec<u8>,
    connection: Option<String>,
    rtpmap: HashMap<u8, AudioCodec>,
    telephone_events: Vec<(u8, u32)>,
    ptime_ms: Option<u16>,
    direction: Option<MediaDirection>,
    crypto: Vec<SdesKey>,
}

/// Parse the audio offer of an SDP body: the first plain-RTP audio line in
/// use, or the first audio line if there is none.
pub fn parse_audio_offer(sdp: &str) -> Result<SdpAudioOffer> {
    parse_audio(sdp, |section| is_plain_rtp(&section.protocol))
}

/// [`parse_audio_offer`], but a line with SRTP that can be used comes first.
pub fn parse_secure_audio_offer(sdp: &str) -> Result<SdpAudioOffer> {
    parse_audio(sdp, |section| {
        is_srtp(&section.protocol) && !section.crypto.is_empty()
    })
}

fn parse_audio(sdp: &str, preferred: impl Fn(&AudioSection) -> bool) -> Result<SdpAudioOffer> {
    let mut session_connection: Option<String> = None;
    let mut session_direction = MediaDirection::SendRecv;
    let mut media_lines = Vec::new();
    let mut sections: Vec<AudioSection> = Vec::new();
    // The section being read: `None` before the first media line, and
    // `Some(false)` in one that is not audio.
    let mut in_audio: Option<bool> = None;

    for raw_line in sdp.lines() {
        let line = raw_line.trim();
        if let Some(rest) = line.strip_prefix("m=") {
            let parts: Vec<&str> = rest.split_whitespace().collect();
            if parts.len() < 4 {
                return Err(Error::Sdp(format!("invalid media line: {line}")));
            }
            media_lines.push(format!("{} {}", parts[0], parts[2..].join(" ")));
            let audio = parts[0].eq_ignore_ascii_case("audio");
            in_audio = Some(audio);
            if audio {
                sections.push(parse_audio_line(media_lines.len() - 1, &parts)?);
            }
            continue;
        }

        let section = match in_audio {
            Some(true) => sections.last_mut(),
            Some(false) => continue,
            None => None,
        };
        if let Some(rest) = line.strip_prefix("c=") {
            let address = parse_connection_address(rest)?;
            match section {
                Some(section) => section.connection = Some(address),
                None => session_connection = Some(address),
            }
            continue;
        }
        let direction = match line {
            "a=sendrecv" => Some(MediaDirection::SendRecv),
            "a=recvonly" => Some(MediaDirection::RecvOnly),
            "a=sendonly" => Some(MediaDirection::SendOnly),
            "a=inactive" => Some(MediaDirection::Inactive),
            _ => None,
        };
        let Some(section) = section else {
            session_direction = direction.unwrap_or(session_direction);
            continue;
        };
        if direction.is_some() {
            section.direction = direction;
        } else if let Some(rest) = line.strip_prefix("a=rtpmap:") {
            if let Some((payload_type, rate)) = parse_telephone_event(rest) {
                section.telephone_events.push((payload_type, rate));
                continue;
            }
            match parse_rtpmap(rest) {
                Ok((pt, codec)) => {
                    section.rtpmap.insert(pt, codec);
                }
                Err(Error::Sdp(message)) if message.starts_with("unsupported rtpmap codec") => {}
                Err(e) => return Err(e),
            }
        } else if let Some(rest) = line.strip_prefix("a=crypto:") {
            section.crypto.extend(SdesKey::parse(rest));
        } else if let Some(rest) = line.strip_prefix("a=ptime:") {
            section.ptime_ms = rest.trim().parse::<u16>().ok();
        }
    }

    let used = |section: &AudioSection| section.port != 0;
    let chosen = sections
        .iter()
        .position(|section| used(section) && preferred(section))
        .or_else(|| {
            sections
                .iter()
                .position(|section| used(section) && is_plain_rtp(&section.protocol))
        })
        .unwrap_or(0);
    if sections.is_empty() {
        return Err(Error::Sdp("missing SDP audio m-line".to_string()));
    }
    let section = sections.swap_remove(chosen);
    let connection_address = section
        .connection
        .or(session_connection)
        .ok_or_else(|| Error::Sdp("missing SDP connection address".to_string()))?;

    Ok(SdpAudioOffer {
        connection_address,
        port: section.port,
        payload_types: section.payload_types,
        rtpmap: section.rtpmap,
        ptime_ms: section.ptime_ms,
        direction: section.direction.unwrap_or(session_direction),
        protocol: section.protocol,
        telephone_events: section.telephone_events,
        media_lines,
        media_index: section.index,
        crypto: section.crypto,
    })
}

fn parse_audio_line(index: usize, parts: &[&str]) -> Result<AudioSection> {
    // `port/number of ports` is legal; one is used.
    let port = parts[1].split('/').next().unwrap_or_default();
    let mut section = AudioSection {
        index,
        port: port
            .parse::<u16>()
            .map_err(|e| Error::Sdp(format!("invalid audio media port '{}': {e}", parts[1])))?,
        protocol: parts[2].to_string(),
        ..AudioSection::default()
    };
    if !parts[2].to_ascii_uppercase().contains("RTP/") {
        // Fax and others: formats are not payload types.
        return Ok(section);
    }
    for payload_type in &parts[3..] {
        let payload_type = payload_type
            .parse::<u8>()
            .map_err(|e| Error::Sdp(format!("invalid payload type '{payload_type}': {e}")))?;
        section.payload_types.push(payload_type);
        match payload_type {
            0 => section.rtpmap.insert(0, AudioCodec::Pcmu),
            8 => section.rtpmap.insert(8, AudioCodec::Pcma),
            _ => None,
        };
    }
    Ok(section)
}

fn parse_telephone_event(rtpmap: &str) -> Option<(u8, u32)> {
    let (payload_type, encoding) = rtpmap.trim().split_once(char::is_whitespace)?;
    let (name, rate) = encoding.trim().split_once('/')?;
    name.eq_ignore_ascii_case("telephone-event").then_some(())?;
    Some((payload_type.parse().ok()?, rate.trim().parse().ok()?))
}

/// Packet times this transport can send.
const PACKET_TIMES_MS: [u16; 5] = [10, 20, 30, 40, 60];

/// Negotiate an audio codec from a plain RTP offer and transport preferences.
/// An encrypted one is an error: its answer would have to be, too.
pub fn negotiate_audio(
    offer: &SdpAudioOffer,
    config: &TelephonyTransportConfig,
) -> Result<NegotiatedAudio> {
    if !offer.is_plain_rtp() {
        return Err(Error::Sdp(format!(
            "media profile {} is not plain RTP",
            offer.protocol
        )));
    }
    for preferred in &config.codec_preferences {
        for payload_type in &offer.payload_types {
            if offer.rtpmap.get(payload_type) == Some(preferred) {
                return Ok(NegotiatedAudio::new(
                    *preferred,
                    *payload_type,
                    offer
                        .ptime_ms
                        .filter(|ptime| PACKET_TIMES_MS.contains(ptime))
                        .unwrap_or(config.frame_duration_ms),
                ));
            }
        }
    }

    Err(Error::Sdp(
        "no compatible audio codec in SDP offer".to_string(),
    ))
}

/// Build a minimal SDP answer for a negotiated audio stream.
pub fn build_audio_answer(
    media_address: &str,
    media_port: u16,
    negotiated: &NegotiatedAudio,
) -> String {
    let codec_name = match negotiated.codec {
        AudioCodec::Pcmu => "PCMU",
        AudioCodec::Pcma => "PCMA",
        AudioCodec::Opus => "opus",
    };
    format!(
        "v=0\r\n\
         o=remotemedia 0 0 IN IP4 {media_address}\r\n\
         s=RemoteMedia Telephony\r\n\
         c=IN IP4 {media_address}\r\n\
         t=0 0\r\n\
         m=audio {media_port} RTP/AVP {payload_type}\r\n\
         a=rtpmap:{payload_type} {codec_name}/{clock_rate}\r\n\
         a=ptime:{ptime}\r\n\
         a=sendrecv\r\n",
        payload_type = negotiated.payload_type,
        clock_rate = negotiated.clock_rate_hz,
        ptime = negotiated.ptime_ms
    )
}

fn parse_connection_address(value: &str) -> Result<String> {
    let parts: Vec<&str> = value.split_whitespace().collect();
    if parts.len() != 3 {
        return Err(Error::Sdp(format!("invalid connection line: c={value}")));
    }
    // A multicast address may carry a TTL.
    let address = parts[2].split('/').next().unwrap_or_default();
    Ok(address.to_string())
}

fn parse_rtpmap(value: &str) -> Result<(u8, AudioCodec)> {
    let (payload, encoding) = value
        .split_once(char::is_whitespace)
        .ok_or_else(|| Error::Sdp(format!("invalid rtpmap attribute: {value}")))?;
    let payload_type = payload
        .parse::<u8>()
        .map_err(|e| Error::Sdp(format!("invalid rtpmap payload type '{payload}': {e}")))?;
    let codec_name = encoding
        .split('/')
        .next()
        .unwrap_or_default()
        .to_ascii_lowercase();
    let codec = match codec_name.as_str() {
        "pcmu" => AudioCodec::Pcmu,
        "pcma" => AudioCodec::Pcma,
        "opus" => AudioCodec::Opus,
        _ => {
            return Err(Error::Sdp(format!(
                "unsupported rtpmap codec '{codec_name}'"
            )));
        }
    };
    Ok((payload_type, codec))
}

#[cfg(test)]
mod tests {
    use super::*;

    const OFFER: &str = "v=0\r\n\
o=alice 1 1 IN IP4 192.0.2.10\r\n\
s=-\r\n\
c=IN IP4 192.0.2.10\r\n\
t=0 0\r\n\
m=audio 49170 RTP/AVP 0 8 111\r\n\
a=rtpmap:111 opus/48000/2\r\n\
a=ptime:20\r\n\
a=sendrecv\r\n";

    const TWILIO_OFFER: &str = "v=0\r\n\
o=root 338139175 338139175 IN IP4 172.18.161.199\r\n\
s=Twilio Media Gateway\r\n\
c=IN IP4 168.86.138.173\r\n\
t=0 0\r\n\
m=audio 13924 RTP/AVP 0 8 101\r\n\
a=rtpmap:0 PCMU/8000\r\n\
a=rtpmap:8 PCMA/8000\r\n\
a=rtpmap:101 telephone-event/8000\r\n\
a=fmtp:101 0-16\r\n\
a=ptime:20\r\n\
a=maxptime:20\r\n\
a=sendrecv\r\n";

    #[test]
    fn parses_audio_offer() {
        let offer = parse_audio_offer(OFFER).unwrap();
        assert_eq!(offer.connection_address, "192.0.2.10");
        assert_eq!(offer.port, 49170);
        assert_eq!(offer.rtpmap.get(&0), Some(&AudioCodec::Pcmu));
        assert_eq!(offer.rtpmap.get(&111), Some(&AudioCodec::Opus));
        assert_eq!(offer.ptime_ms, Some(20));
    }

    #[test]
    fn ignores_unsupported_auxiliary_rtpmap_payloads() {
        let offer = parse_audio_offer(TWILIO_OFFER).unwrap();
        assert_eq!(offer.connection_address, "168.86.138.173");
        assert_eq!(offer.port, 13924);
        assert_eq!(offer.payload_types, vec![0, 8, 101]);
        assert_eq!(offer.rtpmap.get(&0), Some(&AudioCodec::Pcmu));
        assert_eq!(offer.rtpmap.get(&8), Some(&AudioCodec::Pcma));
        assert_eq!(offer.rtpmap.get(&101), None);
    }

    #[test]
    fn negotiates_preferred_codec() {
        let offer = parse_audio_offer(OFFER).unwrap();
        let negotiated = negotiate_audio(&offer, &TelephonyTransportConfig::default()).unwrap();
        assert_eq!(negotiated.codec, AudioCodec::Opus);
        assert_eq!(negotiated.payload_type, 111);
    }

    #[test]
    fn builds_answer() {
        let answer = build_audio_answer(
            "198.51.100.2",
            20_000,
            &NegotiatedAudio::new(AudioCodec::Pcmu, 0, 20),
        );
        assert!(answer.contains("m=audio 20000 RTP/AVP 0"));
        assert!(answer.contains("a=rtpmap:0 PCMU/8000"));
    }

    #[test]
    fn finds_keypad_digits_and_the_media_address() {
        let offer = parse_audio_offer(TWILIO_OFFER).unwrap();
        assert_eq!(offer.telephone_event(8_000), Some(101));
        assert_eq!(offer.telephone_event(48_000), None);
        assert_eq!(
            offer.media_address(),
            Some("168.86.138.173:13924".parse().unwrap())
        );
        let held = parse_audio_offer(&TWILIO_OFFER.replace("168.86.138.173", "0.0.0.0")).unwrap();
        assert_eq!(held.media_address(), None);
    }

    #[test]
    fn answers_every_media_line_and_uses_the_plain_one() {
        let offer = parse_audio_offer(
            "v=0\r\no=a 1 1 IN IP4 192.0.2.1\r\ns=-\r\nc=IN IP4 192.0.2.1\r\nt=0 0\r\n\
             a=sendonly\r\n\
             m=audio 4000 RTP/SAVP 0\r\na=crypto:1 AES_CM_128_HMAC_SHA1_80 inline:x\r\n\
             m=audio 4002 RTP/AVP 8 96\r\na=rtpmap:96 telephone-event/8000\r\n\
             m=video 4004 RTP/AVP 97\r\na=rtpmap:97 H264/90000\r\na=sendrecv\r\n",
        )
        .unwrap();
        assert_eq!((offer.port, offer.media_index), (4002, 1));
        assert_eq!(offer.direction, MediaDirection::SendOnly);
        let answer = LocalAudio {
            address: "198.51.100.1".into(),
            port: 5000,
            session_id: 7,
            version: 2,
            codecs: vec![(AudioCodec::Pcma, 8)],
            telephone_event: Some(96),
            direction: offer.direction.answer(),
            crypto: Vec::new(),
        }
        .describe(Some(&offer));
        let media: Vec<&str> = answer.lines().filter(|l| l.starts_with("m=")).collect();
        assert_eq!(
            media,
            [
                "m=audio 0 RTP/SAVP 0",
                "m=audio 5000 RTP/AVP 8 96",
                "m=video 0 RTP/AVP 97"
            ]
        );
        assert!(answer.contains("o=remotemedia 7 2 IN IP4 198.51.100.1\r\n"));
        assert!(answer.contains("a=rtpmap:96 telephone-event/8000\r\na=fmtp:96 0-15\r\n"));
        assert!(answer.contains("a=recvonly\r\nm=video"));
        // It parses as what it says.
        assert_eq!(parse_audio_offer(&answer).unwrap().port, 5000);
    }

    #[test]
    fn a_fax_or_encrypted_only_offer_has_no_usable_audio() {
        let fax = "c=IN IP4 192.0.2.1\r\nm=image 4000 udptl t38\r\n";
        assert!(parse_audio_offer(fax).is_err());
        let encrypted = "c=IN IP4 192.0.2.1\r\nm=audio 4000 RTP/SAVP 0\r\n";
        assert!(!parse_audio_offer(encrypted).unwrap().is_plain_rtp());
    }

    #[test]
    fn an_unusable_packet_time_is_ignored() {
        for (offered, used) in [("30", 30), ("0", 20), ("1000", 20), ("x", 20)] {
            let offer =
                parse_audio_offer(&OFFER.replace("ptime:20", &format!("ptime:{offered}"))).unwrap();
            let negotiated = negotiate_audio(&offer, &TelephonyTransportConfig::default()).unwrap();
            assert_eq!(negotiated.ptime_ms, used, "ptime {offered}");
        }
    }
}
