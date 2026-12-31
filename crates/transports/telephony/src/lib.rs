//! SIP/RTP telephony transport for RemoteMedia pipelines.
//!
//! This crate owns telephony network lifecycle: SIP signaling, SDP
//! negotiation, RTP sockets, jitter handling, SIPREC association, and
//! conference media routing. Pipeline nodes receive and emit decoded media
//! frames through `TransportData`; they do not bind SIP or RTP sockets.

#![warn(clippy::all)]

mod access;
pub mod call;
pub mod call_stream;
pub mod codec;
pub mod conference;
pub mod config;
pub mod dtmf;
pub mod error;
pub mod hermes;
pub mod jitter;
pub mod media_loop;
pub mod metrics;
pub mod plugin;
mod resample;
pub mod rtp;
mod rtp_source;
pub mod sdp;
pub mod server;
pub mod session;
pub mod sip;
mod sip_message;
pub mod siprec;
pub mod srtp;
pub mod tap;
mod tls;
pub mod transport;

pub use call::{
    ActiveCall, AnswerProof, CallEncryption, CallEvent, CallHandle, CallInfo, CallReport, EndCause,
};
pub use call_stream::SessionScope;
pub use config::{
    AudioCodec, ConferenceConfig, Encryption, HermesToolConfig, JitterConfig, SipAccessMode,
    SipRateLimitConfig, SipTlsConfig, TelephonyTransportConfig, TrunkConfig,
};
pub use error::{Error, Result};
pub use hermes::{CallControlCommand, HermesToolState, TelephonyHermesEvent};
pub use media_loop::{CallAudioSender, CallMedia, MediaEnd};
pub use metrics::{CallMetrics, CallStats, RtpCounters};
pub use plugin::TelephonyTransportPlugin;
pub use rtp::{RtpMediaSession, RtpOutboundMediaSession, RtpPacket};
pub use rtp_source::TrustedSources;
pub use sdp::NegotiatedAudio;
pub use server::{AcceptOptions, IncomingCall, SipServer};
pub use session::{CallDirection, CallId, CallLegId, CallSessionState, ParticipantRole};
pub use sip::{
    build_method_not_allowed, build_options_ok, build_response, extract_raw_method,
    extract_via_from_raw, parse_request, SipMethod, SipRequest, SipTransactionResponse,
    SUPPORTED_METHODS,
};
pub use tap::{CallTap, TapFrame};
pub use transport::{AcceptedCall, TelephonyTransport};

/// Get the version of this crate.
pub fn version() -> &'static str {
    env!("CARGO_PKG_VERSION")
}

#[cfg(test)]
mod tests {
    #[test]
    fn version_is_available() {
        assert!(!crate::version().is_empty());
    }
}
