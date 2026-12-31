//! The connection of a peer that joins, rather than hosts, a session.

use std::ops::Deref;
use std::sync::Arc;

use webrtc::peer_connection::RTCPeerConnection;

/// A connection that is closed when its owner goes. Dropping an
/// `RTCPeerConnection` does not close it: its ICE agent runs on and keeps the
/// sockets. That holds from the first candidate, so a join that fails half
/// way needs this as much as a client that is dropped.
pub(crate) struct ClientConnection {
    rtc: Arc<RTCPeerConnection>,
    close_on_drop: bool,
}

impl ClientConnection {
    /// The connection, which its new owner now has to close.
    #[cfg(feature = "ws-signaling")]
    pub(crate) fn release(mut self) -> Arc<RTCPeerConnection> {
        self.close_on_drop = false;
        Arc::clone(&self.rtc)
    }
}

impl From<RTCPeerConnection> for ClientConnection {
    fn from(rtc: RTCPeerConnection) -> Self {
        Self {
            rtc: Arc::new(rtc),
            close_on_drop: true,
        }
    }
}

impl Deref for ClientConnection {
    type Target = Arc<RTCPeerConnection>;

    fn deref(&self) -> &Self::Target {
        &self.rtc
    }
}

impl Drop for ClientConnection {
    fn drop(&mut self) {
        if !self.close_on_drop {
            return;
        }
        let rtc = Arc::clone(&self.rtc);
        if let Ok(handle) = tokio::runtime::Handle::try_current() {
            handle.spawn(async move {
                let _ = rtc.close().await;
            });
        }
    }
}
