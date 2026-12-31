//! Where a peer's data-channel outputs go, from the moment it is attached.
//!
//! A peer is attached to its session while its offer is answered, before the
//! connection exists. Its client has the channel open as soon as it has asked
//! for it, which is before this side has heard of it. What the session says in
//! between belongs to the peer, so it is held until the channel is open here.

use super::send_framed;
use crate::Result;
use bytes::Bytes;
use std::collections::VecDeque;
use std::sync::Arc;
use tokio::sync::RwLock;
use tracing::{error, trace, warn};
use webrtc::data_channel::RTCDataChannel;

/// How much is held for a channel that is not open yet. A connection that
/// never completes must not collect output without end.
const HELD_LIMIT: usize = 4 * 1024 * 1024;

/// Encoded outputs waiting for the channel, oldest first.
struct Held {
    frames: VecDeque<Bytes>,
    bytes: usize,
    limit: usize,
    dropped: usize,
}

impl Held {
    fn new(limit: usize) -> Self {
        Self {
            frames: VecDeque::new(),
            bytes: 0,
            limit,
            dropped: 0,
        }
    }

    /// Hold `frame`. Past the limit the oldest go, as the least useful to a
    /// peer that arrives late.
    fn push(&mut self, frame: Bytes) {
        self.bytes += frame.len();
        self.frames.push_back(frame);
        while self.bytes > self.limit {
            let Some(oldest) = self.frames.pop_front() else {
                break;
            };
            self.bytes -= oldest.len();
            if self.dropped == 0 {
                warn!(
                    "more than {} bytes of output wait for a data channel; dropping the oldest",
                    self.limit
                );
            }
            self.dropped += 1;
        }
    }
}

/// A peer's data channel, as the session's outputs see it.
pub(crate) struct DataOutlet {
    channel: Arc<RwLock<Option<Arc<RTCDataChannel>>>>,
    /// `None` once the channel has opened, or when none is expected. Locked
    /// before `channel`.
    held: RwLock<Option<Held>>,
}

impl DataOutlet {
    /// Sends to whatever `channel` holds. Without one, output is dropped.
    pub(crate) fn new(channel: Arc<RwLock<Option<Arc<RTCDataChannel>>>>) -> Self {
        Self {
            channel,
            held: RwLock::new(None),
        }
    }

    /// For a peer that offered a data channel: holds output until
    /// [`Self::opened`].
    pub(crate) fn awaiting_channel() -> Self {
        Self {
            channel: Default::default(),
            held: RwLock::new(Some(Held::new(HELD_LIMIT))),
        }
    }

    /// The channel is open: send what was held, in order and before anything
    /// newer. A later channel replaces an earlier one.
    pub(crate) async fn opened(&self, channel: Arc<RTCDataChannel>) {
        // Kept to the end, so that a concurrent `send` goes behind.
        let mut held = self.held.write().await;
        *self.channel.write().await = Some(Arc::clone(&channel));
        for frame in held.take().into_iter().flat_map(|held| held.frames) {
            if let Err(e) = send_framed(&channel, frame).await {
                error!("sending output held for the data channel failed: {e}");
            }
        }
    }

    /// Send one output, or hold it. `encode` runs only for output that is
    /// not dropped.
    pub(crate) async fn send(&self, encode: impl FnOnce() -> Result<Bytes>) -> Result<()> {
        if self.held.read().await.is_some() {
            // The channel may have opened since: look again.
            if let Some(held) = self.held.write().await.as_mut() {
                held.push(encode()?);
                return Ok(());
            }
        }
        let channel = self.channel.read().await;
        let Some(channel) = channel.as_ref() else {
            trace!("no data channel available; dropping output");
            return Ok(());
        };
        send_framed(channel, encode()?).await
    }
}

/// Whether an offer has a section for data channels.
pub(crate) fn offers_data_channel(sdp: &str) -> bool {
    sdp.lines().any(|line| line.starts_with("m=application"))
}

#[cfg(test)]
#[path = "data_outlet_tests.rs"]
mod tests;
