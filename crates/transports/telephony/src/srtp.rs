//! Encrypted audio: SRTP (RFC 3711) with the keys in the SDP, as carriers use
//! it (SDES, RFC 4568). The ciphers are those of the `webrtc-srtp` crate.
//!
//! Keys show neither in `Debug` output nor in errors.

use crate::{Error, Result};
use base64::engine::general_purpose::STANDARD;
use base64::engine::{DecodePaddingMode, GeneralPurpose, GeneralPurposeConfig};
use base64::{alphabet, Engine};
use rand::rngs::OsRng;
use rand::RngCore;
use std::fmt;
use webrtc_srtp::context::Context;
use webrtc_srtp::option::srtp_replay_protection;
use webrtc_srtp::protection_profile::ProtectionProfile;

/// Both suites have a 128 bit key and a 112 bit salt.
const KEY: usize = 16;
const KEY_AND_SALT: usize = 30;
/// Packets a late one may be behind, as RFC 3711 asks for at least.
const REPLAY_WINDOW: usize = 64;
/// Streams of one caller that are remembered. A phone has one, and a few
/// more when its operator moves the call around.
const MAX_STREAMS: usize = 32;

/// Some phones leave the padding out.
const LENIENT: GeneralPurpose = GeneralPurpose::new(
    &alphabet::STANDARD,
    GeneralPurposeConfig::new().with_decode_padding_mode(DecodePaddingMode::Indifferent),
);

/// How the packets are encrypted and authenticated.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SrtpSuite {
    /// `AES_CM_128_HMAC_SHA1_80`
    AesCm128HmacSha1_80,
    /// `AES_CM_128_HMAC_SHA1_32`
    AesCm128HmacSha1_32,
}

impl SrtpSuite {
    /// Every one there is, the stronger first.
    pub const ALL: [Self; 2] = [Self::AesCm128HmacSha1_80, Self::AesCm128HmacSha1_32];

    /// Its name in SDP.
    pub fn name(self) -> &'static str {
        match self {
            Self::AesCm128HmacSha1_80 => "AES_CM_128_HMAC_SHA1_80",
            Self::AesCm128HmacSha1_32 => "AES_CM_128_HMAC_SHA1_32",
        }
    }

    fn profile(self) -> ProtectionProfile {
        match self {
            Self::AesCm128HmacSha1_80 => ProtectionProfile::Aes128CmHmacSha1_80,
            Self::AesCm128HmacSha1_32 => ProtectionProfile::Aes128CmHmacSha1_32,
        }
    }
}

/// An `a=crypto` line: the key one side encrypts its packets with.
#[derive(Clone, PartialEq, Eq)]
pub struct SdesKey {
    /// Number of the line, by which an answer names the one it takes.
    pub tag: u32,
    /// The suite the key is for.
    pub suite: SrtpSuite,
    key_and_salt: [u8; KEY_AND_SALT],
    /// Key identifier in every packet of this side, if it uses one.
    mki: Vec<u8>,
}

impl fmt::Debug for SdesKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SdesKey")
            .field("tag", &self.tag)
            .field("suite", &self.suite)
            .finish_non_exhaustive()
    }
}

impl SdesKey {
    /// A new random key.
    pub fn generate(tag: u32, suite: SrtpSuite) -> Self {
        let mut key_and_salt = [0; KEY_AND_SALT];
        OsRng.fill_bytes(&mut key_and_salt);
        Self {
            tag,
            suite,
            key_and_salt,
            mki: Vec::new(),
        }
    }

    /// The same key for the same suite, whatever the number of its line.
    pub(crate) fn is_same(&self, other: &Self) -> bool {
        *self
            == Self {
                tag: self.tag,
                ..other.clone()
            }
    }

    /// Read the value of an `a=crypto` line. `None` if it asks for anything
    /// that is not done here.
    pub fn parse(value: &str) -> Option<Self> {
        let mut parts = value.split_whitespace();
        let tag = parts.next()?.parse().ok()?;
        let name = parts.next()?;
        let suite = SrtpSuite::ALL
            .into_iter()
            .find(|suite| suite.name().eq_ignore_ascii_case(name))?;
        let (method, info) = parts.next()?.split_once(':')?;
        // `;` begins a second key, for changing keys within the call.
        if !method.eq_ignore_ascii_case("inline") || info.contains(';') {
            return None;
        }
        // Session parameters may switch encryption off; those that may be
        // ignored say so.
        if !parts.all(|parameter| parameter.starts_with('-') || parameter.starts_with("WSH=")) {
            return None;
        }
        let mut info = info.split('|');
        let key_and_salt = LENIENT.decode(info.next()?).ok()?.try_into().ok()?;
        // A lifetime is for the side that has the key to keep.
        let mki = info.find_map(|part| part.split_once(':'));
        let mki = match mki {
            Some((id, length)) => {
                let length: usize = length.parse().ok().filter(|n| (1..=128).contains(n))?;
                let id = id.parse::<u64>().ok()?.to_be_bytes();
                let mut bytes = vec![0; length.saturating_sub(id.len())];
                let (over, id) = id.split_at(id.len().saturating_sub(length));
                if over.iter().any(|byte| *byte != 0) {
                    return None;
                }
                bytes.extend_from_slice(id);
                bytes
            }
            None => Vec::new(),
        };
        Some(Self {
            tag,
            suite,
            key_and_salt,
            mki,
        })
    }

    /// The value of the `a=crypto` line. Holds the key: not for logs.
    pub(crate) fn sdp_value(&self) -> String {
        format!(
            "{} {} inline:{}",
            self.tag,
            self.suite.name(),
            STANDARD.encode(self.key_and_salt)
        )
    }

    fn context(&self) -> Result<Context> {
        let (key, salt) = self.key_and_salt.split_at(KEY);
        Context::new(
            key,
            salt,
            self.suite.profile(),
            Some(srtp_replay_protection(REPLAY_WINDOW)),
            None,
        )
        .map_err(|error| Error::Rtp(format!("SRTP cannot start: {error}")))
    }
}

/// The keys of both directions of a call.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct SrtpKeys {
    pub ours: SdesKey,
    pub theirs: SdesKey,
}

/// Encrypts and decrypts the packets of one call.
pub(crate) struct Srtp {
    keys: SrtpKeys,
    outbound: Context,
    /// By SSRC. Only streams that sent a valid packet are here, so nobody
    /// without the key can fill it.
    inbound: Vec<(u32, Context)>,
}

impl Srtp {
    pub fn new(keys: SrtpKeys) -> Result<Self> {
        Ok(Self {
            outbound: keys.ours.context()?,
            inbound: Vec::new(),
            keys,
        })
    }

    /// Go on with these keys. A direction whose key stays goes on as it was.
    pub fn set_keys(&mut self, keys: SrtpKeys) -> Result<()> {
        if !self.keys.ours.is_same(&keys.ours) {
            self.outbound = keys.ours.context()?;
        }
        if !self.keys.theirs.is_same(&keys.theirs) {
            self.inbound.clear();
        }
        self.keys = keys;
        Ok(())
    }

    /// Encrypt an RTP packet.
    pub fn protect(&mut self, packet: &[u8]) -> Result<Vec<u8>> {
        self.outbound
            .encrypt_rtp(packet)
            .map(Into::into)
            .map_err(|error| Error::Rtp(format!("SRTP: {error}")))
    }

    /// Decrypt a packet of the caller. `None` if it is not from the caller,
    /// was changed on its way, or has been here before.
    pub fn unprotect(&mut self, mut packet: Vec<u8>) -> Option<Vec<u8>> {
        let mki = &self.keys.theirs.mki;
        if !mki.is_empty() {
            // Between the audio and its authentication, which leaves it out.
            let tag = self.keys.theirs.suite.profile().rtp_auth_tag_len();
            let end = packet.len().checked_sub(tag)?;
            let start = end.checked_sub(mki.len())?;
            if packet[start..end] != mki[..] {
                return None;
            }
            packet.drain(start..end);
        }
        let ssrc = u32::from_be_bytes(packet.get(8..12)?.try_into().ok()?);
        if let Some((_, context)) = self.inbound.iter_mut().find(|(known, _)| *known == ssrc) {
            return context.decrypt_rtp(&packet).ok().map(Into::into);
        }
        let mut context = self.keys.theirs.context().ok()?;
        let plain = context.decrypt_rtp(&packet).ok()?;
        if self.inbound.len() == MAX_STREAMS {
            self.inbound.remove(0);
        }
        self.inbound.push((ssrc, context));
        Some(plain.into())
    }
}

/// What protects a call's audio.
pub(crate) enum MediaSecurity {
    /// Nothing: plain RTP.
    Plain,
    /// It will be encrypted, but the caller's key has not come yet. Until
    /// then nothing is sent and nothing is believed.
    AwaitingKey,
    Srtp(Box<Srtp>),
}

impl MediaSecurity {
    /// Follow a new agreement. What was encrypted stays so.
    pub fn agree(&mut self, keys: Option<SrtpKeys>) -> Result<()> {
        match (&mut *self, keys) {
            (Self::Plain, None) => {}
            (Self::Srtp(srtp), Some(keys)) => srtp.set_keys(keys)?,
            (_, Some(keys)) => *self = Self::Srtp(Box::new(Srtp::new(keys)?)),
            (_, None) => return Err(Error::Rtp("encrypted audio cannot become plain".into())),
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn rtp(sequence: u16, ssrc: u32, payload: &[u8]) -> Vec<u8> {
        let mut packet = vec![0x80, 0];
        packet.extend(sequence.to_be_bytes());
        packet.extend((u32::from(sequence) * 160).to_be_bytes());
        packet.extend(ssrc.to_be_bytes());
        packet.extend(payload);
        packet
    }

    /// Both ends of a call.
    fn pair(suite: SrtpSuite) -> (Srtp, Srtp) {
        let (a, b) = (SdesKey::generate(1, suite), SdesKey::generate(1, suite));
        let keys = |ours: &SdesKey, theirs: &SdesKey| SrtpKeys {
            ours: ours.clone(),
            theirs: theirs.clone(),
        };
        (
            Srtp::new(keys(&a, &b)).unwrap(),
            Srtp::new(keys(&b, &a)).unwrap(),
        )
    }

    /// The published key derivation and cipher vectors (RFC 3711, appendix B)
    /// are the library's to check; this packet was made by libsrtp's
    /// `srtp_driver` test and checks that we use it as others do.
    #[test]
    fn agrees_with_a_packet_of_another_implementation() {
        let mut key_and_salt = [0; KEY_AND_SALT];
        let hex = "e1f97a0d3e018be0d64fa32c06de41390ec675ad498afeebb6960b3aabe6";
        for (at, byte) in key_and_salt.iter_mut().enumerate() {
            *byte = u8::from_str_radix(&hex[2 * at..2 * at + 2], 16).unwrap();
        }
        let key = SdesKey {
            tag: 1,
            suite: SrtpSuite::AesCm128HmacSha1_80,
            key_and_salt,
            mki: Vec::new(),
        };
        let mut plain = vec![
            0x80, 0x0f, 0x12, 0x34, 0xde, 0xca, 0xfb, 0xad, 0xca, 0xfe, 0xba, 0xbe,
        ];
        plain.extend([0xab; 16]);
        let cipher: [u8; 38] = [
            0x80, 0x0f, 0x12, 0x34, 0xde, 0xca, 0xfb, 0xad, 0xca, 0xfe, 0xba, 0xbe, 0x4e, 0x55,
            0xdc, 0x4c, 0xe7, 0x99, 0x78, 0xd8, 0x8c, 0xa4, 0xd2, 0x15, 0x94, 0x9d, 0x24, 0x02,
            0xb7, 0x8d, 0x6a, 0xcc, 0x99, 0xea, 0x17, 0x9b, 0x8d, 0xbb,
        ];
        let mut srtp = Srtp::new(SrtpKeys {
            ours: key.clone(),
            theirs: key,
        })
        .unwrap();
        assert_eq!(srtp.protect(&plain).unwrap(), cipher);
        assert_eq!(srtp.unprotect(cipher.to_vec()).unwrap(), plain);
    }

    #[test]
    fn a_long_call_survives_its_sequence_numbers() {
        let (mut us, mut caller) = pair(SrtpSuite::AesCm128HmacSha1_80);
        // Three times round, with every 50th packet lost and some late.
        let mut held = None;
        for index in 0..200_000_u32 {
            let packet = rtp(
                30_000_u16.wrapping_add(index as u16),
                9,
                &index.to_be_bytes(),
            );
            let sent = caller.protect(&packet).unwrap();
            match index % 50 {
                7 => continue,
                20 => held = Some((packet, sent)),
                _ => {
                    assert_eq!(us.unprotect(sent), Some(packet), "packet {index}");
                    if index % 50 == 22 {
                        let (packet, sent) = held.take().unwrap();
                        assert_eq!(us.unprotect(sent), Some(packet));
                    }
                }
            }
        }
    }

    #[test]
    fn refuses_what_is_not_the_callers() {
        for suite in SrtpSuite::ALL {
            let (mut us, mut caller) = pair(suite);
            let sent = caller.protect(&rtp(5, 9, b"hello")).unwrap();
            assert!(!sent.windows(5).any(|bytes| bytes == b"hello"));
            for at in 0..sent.len() {
                let mut changed = sent.clone();
                changed[at] ^= 1;
                assert_eq!(us.unprotect(changed), None, "byte {at}");
            }
            assert_eq!(us.unprotect(rtp(5, 9, b"plain, not encrypted")), None);
            for len in 0..sent.len() {
                assert_eq!(us.unprotect(sent[..len].to_vec()), None);
            }
            assert!(us.inbound.is_empty());
            assert!(us.unprotect(sent.clone()).is_some());
            assert_eq!(us.unprotect(sent), None, "again");
        }
    }

    #[test]
    fn keys_change_only_where_they_did() {
        let (mut us, mut caller) = pair(SrtpSuite::AesCm128HmacSha1_80);
        let old = caller.protect(&rtp(1, 9, b"one")).unwrap();
        assert!(us.unprotect(old.clone()).is_some());
        us.set_keys(us.keys.clone()).unwrap();
        assert_eq!(us.unprotect(old.clone()), None, "forgot what it had seen");

        let theirs = SdesKey::generate(2, SrtpSuite::AesCm128HmacSha1_32);
        us.set_keys(SrtpKeys {
            ours: us.keys.ours.clone(),
            theirs: theirs.clone(),
        })
        .unwrap();
        assert_eq!(us.unprotect(old), None, "the old key still counts");
        caller
            .set_keys(SrtpKeys {
                ours: theirs,
                theirs: caller.keys.theirs.clone(),
            })
            .unwrap();
        let new = caller.protect(&rtp(2, 9, b"two")).unwrap();
        assert_eq!(us.unprotect(new), Some(rtp(2, 9, b"two")));
        assert!(caller
            .unprotect(us.protect(&rtp(7, 3, b"x")).unwrap())
            .is_some());
    }

    const INLINE: &str = "inline:WVNfX19zZW1jdGwgKCkgewkyMjA7fQp9CnVubGVz";

    #[test]
    fn reads_and_writes_crypto_lines() {
        let line = format!("3 AES_CM_128_HMAC_SHA1_80 {INLINE}");
        let key = SdesKey::parse(&line).unwrap();
        assert_eq!((key.tag, key.suite), (3, SrtpSuite::AesCm128HmacSha1_80));
        assert_eq!(key.sdp_value(), line);
        let own = SdesKey::generate(1, SrtpSuite::AesCm128HmacSha1_32);
        assert_eq!(SdesKey::parse(&own.sdp_value()), Some(own));

        let parse = |suite: &str, rest: &str| SdesKey::parse(&format!("1 {suite} {INLINE}{rest}"));
        assert!(parse("AES_CM_128_HMAC_SHA1_32", "|2^31").is_some());
        assert!(parse("AES_CM_128_HMAC_SHA1_80", "|2^20|1:4 WSH=64 -FOO").is_some());
        // Unknown suites, encryption switched off, two keys, a key too long.
        assert!(parse("AES_256_CM_HMAC_SHA1_80", "").is_none());
        assert!(parse("AES_CM_128_HMAC_SHA1_80", " UNENCRYPTED_SRTP").is_none());
        assert!(parse("AES_CM_128_HMAC_SHA1_80", "|1:1;inline:AAAA|2:1").is_none());
        assert!(parse("AES_CM_128_HMAC_SHA1_80", "AAAA").is_none());
        assert!(parse("AES_CM_128_HMAC_SHA1_80", "|300:1").is_none());
        for broken in [
            "",
            "1",
            "x AES_CM_128_HMAC_SHA1_80",
            "1 AES_CM_128_HMAC_SHA1_80 inline:",
        ] {
            assert!(SdesKey::parse(broken).is_none(), "{broken}");
        }
    }

    #[test]
    fn key_identifiers_are_taken_out() {
        let line = format!("1 AES_CM_128_HMAC_SHA1_80 {INLINE}|2^31|258:3");
        let theirs = SdesKey::parse(&line).unwrap();
        let ours = SdesKey::generate(1, theirs.suite);
        let sender = SdesKey {
            mki: Vec::new(),
            ..theirs.clone()
        };
        let mut caller = Srtp::new(SrtpKeys {
            ours: sender,
            theirs: ours.clone(),
        })
        .unwrap();
        let mut us = Srtp::new(SrtpKeys { ours, theirs }).unwrap();
        let mut packet = caller.protect(&rtp(1, 9, b"hello")).unwrap();
        assert_eq!(us.unprotect(packet.clone()), None);
        let end = packet.len() - 10;
        packet.splice(end..end, [0, 1, 2]);
        assert_eq!(us.unprotect(packet), Some(rtp(1, 9, b"hello")));
    }

    #[test]
    fn keys_do_not_show() {
        let key = SdesKey::parse(&format!("1 AES_CM_128_HMAC_SHA1_80 {INLINE}")).unwrap();
        let shown = format!(
            "{:?} {:?}",
            key,
            SrtpKeys {
                ours: key.clone(),
                theirs: key.clone(),
            }
        );
        assert_eq!(shown.matches("AesCm128HmacSha1_80").count(), 3);
        assert!(
            !shown.contains("WVN") && !shown.contains("89, 83"),
            "{shown}"
        );
    }
}
