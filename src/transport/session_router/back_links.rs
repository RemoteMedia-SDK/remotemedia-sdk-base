//! Ending a session whose pipeline has back connections.
//!
//! A pipeline ends by itself from its sources on: once nothing can feed a
//! node any more its queue closes, the node finishes, and with it the queues
//! after it. Nodes in a circle would wait for each other, so a back
//! connection does not keep its target's queue open. The router does, until
//! nothing is under way: every frame carries a [`Trip`] while it waits in a
//! queue, while a node works on it, and through the outputs made from it.
//! When the last one is gone no result can still come back.

use super::{input_queue::InputQueue, tasks::TaskGroup};
use crate::manifest::Manifest;
use std::collections::HashSet;
use tokio::sync::mpsc;

/// Held while a frame is under way. Clones are further frames made from it.
#[derive(Debug, Clone)]
pub(crate) struct Trip(#[allow(dead_code)] mpsc::Sender<()>);

/// Starts the trips of a session with back connections.
#[derive(Debug, Clone)]
pub(crate) struct Trips(mpsc::WeakSender<()>);

impl Trips {
    /// `None` once the session has come to rest.
    pub(crate) fn start(&self) -> Option<Trip> {
        self.0.upgrade().map(Trip)
    }
}

pub(super) struct BackLinks {
    running: mpsc::Sender<()>,
    at_rest: mpsc::Receiver<()>,
    /// The input queues that back connections feed.
    held: Vec<InputQueue>,
}

impl BackLinks {
    /// `None` for a pipeline without back connections.
    pub(super) fn of(manifest: &Manifest) -> Option<Self> {
        manifest.connections.iter().any(|c| c.back).then(|| {
            let (running, at_rest) = mpsc::channel(1);
            BackLinks {
                running,
                at_rest,
                held: Vec::new(),
            }
        })
    }

    pub(super) fn trips(&self) -> Trips {
        Trips(self.running.downgrade())
    }

    /// `queue` as a back connection reaches it; it stays open until
    /// [`Self::finish`].
    pub(super) fn hold(&mut self, queue: &InputQueue) -> InputQueue {
        self.held.push(queue.clone());
        queue.back()
    }

    /// Input has ended: let the work under way finish, then close the queues
    /// that back connections feed.
    pub(super) async fn finish(self, tasks: &mut TaskGroup) {
        let BackLinks {
            running,
            mut at_rest,
            held,
        } = self;
        drop(running);
        let mut shutdown = tasks.shutdown_signal().subscribe();
        tokio::select! {
            _ = at_rest.recv() => {}
            _ = tasks.wait_for_failure() => {}
            _ = shutdown.wait_for(|stop| *stop) => {}
        }
        drop(held);
    }
}

/// The nodes that a back connection feeds.
pub(crate) fn fed_back(manifest: &Manifest) -> HashSet<&str> {
    let back = manifest.connections.iter().filter(|c| c.back);
    back.map(|c| c.to.as_str()).collect()
}
