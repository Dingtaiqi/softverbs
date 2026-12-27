//! SRD2 reliable software verbs over framed transports.
//!
//! Each Queue has an independent request PSN space, response PSN space and
//! receive CQ. Move separate queues to concurrent callers. A single worker
//! multiplexes them and advances heartbeats even with no application traffic.
mod client;
mod congestion;
mod metrics;
mod protocol;
pub mod simulation;
mod transport;
mod wire;
pub use client::{Client, Queue, TimedCompletion};
pub use congestion::{Config, Gradient};
pub use metrics::{Metrics, Observer};
pub use protocol::{RemoteSge, serve, serve_mode, serve_observed, serve_observed_mode, serve_with};
pub use soft_rdma_core::congestion::CcMode;
pub use soft_rdma_core::verbs::{Registry, Sge, Transport};
use soft_rdma_core::{
    Access, Opcode, RemoteRegion, Status, WorkCompletion, WorkRequest,
    verbs::{DEPTH, MAX_SGE, MAX_TRANSFER, Verbs},
};
use std::{
    collections::HashMap,
    io::{self, Error, ErrorKind},
    time::{Duration, Instant},
};
pub use transport::Stream;
use wire::{Frame, Lane};

/// Maximum simultaneously outstanding independent messages per QP.
pub const MAX_INFLIGHT: usize = 32;
/// The independent and ordinary data verbs have the same payload limit.
pub const MAX_INFLIGHT_BYTES: usize = MAX_TRANSFER;

const HEART: u32 = u32::MAX;
const BEAT: Duration = Duration::from_millis(250);
const IDLE: Duration = Duration::from_secs(3);
const OP_TIMEOUT: Duration = Duration::from_secs(15);

#[derive(Debug, Default, Clone, Copy)]
pub struct Stats {
    pub sent: u64,
    pub retransmits: u64,
    pub sack_hits: u64,
    pub duplicates: u64,
    pub reassembled: u64,
    pub max_rto_ms: u64,
    pub peak_window: usize,
    pub heartbeats: u64,
    /// Number of QPs with a request in progress (legacy counter).
    pub peak_pending: usize,
    /// Maximum data WRs in one uncompleted request on one QP.
    pub peak_batch: usize,
    pub batches: u64,
    /// Independent WR messages transmitted (client) or dispatched (server).
    pub inflight_requests: u64,
    pub inflight_windows: u64,
    /// Per-QP high-water mark after successful first sends and before reads.
    pub peak_inflight: usize,
    /// Server-side high-water mark of independently unacknowledged replies.
    pub peak_unacked_replies: usize,
    /// Replacements issued after initial fill without draining the QP.
    pub credit_refills: u64,
    /// Complete messages held behind an earlier hole in this direction.
    pub reordered_messages: u64,
    /// Immediate resends of cached replies in response to duplicate requests.
    pub replays: u64,
    pub operations: u64,
    pub receives: u64,
    /// MR count, bytes, QPs, posted receives and CQEs at FIN, before Drop.
    pub remaining: (usize, usize, usize, usize, usize),
    /// Final snapshot after the last transport frame.
    pub metrics: Metrics,
}

#[derive(Debug)]
pub enum Fault {
    Work(Status),
    Transport(io::Error),
}
pub type Result<T> = std::result::Result<T, Fault>;
impl From<Status> for Fault {
    fn from(s: Status) -> Self {
        Self::Work(s)
    }
}
impl From<io::Error> for Fault {
    fn from(e: io::Error) -> Self {
        Self::Transport(e)
    }
}
impl From<Fault> for io::Error {
    fn from(f: Fault) -> Self {
        match f {
            Fault::Transport(e) => e,
            Fault::Work(s) => Error::other(s.name()),
        }
    }
}

fn read_frame<'a>(
    io: &mut dyn Transport,
    buf: &'a mut [u8],
    wait: Duration,
) -> io::Result<Option<(Frame, &'a [u8])>> {
    match io.receive(buf, wait.max(Duration::from_micros(100))) {
        Ok(n) => Ok(buf.get(..n).and_then(Frame::decode)),
        Err(e)
            if matches!(
                e.kind(),
                ErrorKind::WouldBlock | ErrorKind::TimedOut | ErrorKind::Interrupted
            ) =>
        {
            Ok(None)
        }
        Err(e) => Err(e),
    }
}

fn tick(
    lanes: &mut HashMap<u32, Lane>,
    io: &mut dyn Transport,
    stats: &mut Stats,
) -> io::Result<Duration> {
    let mut wait = BEAT;
    for lane in lanes.values_mut() {
        lane.tick(io, stats, &mut wait)?;
    }
    Ok(wait)
}
