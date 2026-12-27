//! Two SPSC frame queues in a separate namespace from the SRD1 alias layout.
use super::{ZeroLayout, os::Mapping, ring::Ring};
use soft_rdma_core::verbs::Transport;
use std::{
    io::{self, ErrorKind},
    sync::atomic::{
        AtomicU32, AtomicUsize,
        Ordering::{Acquire, Relaxed, Release},
    },
    time::{Duration, Instant},
};

const VERSION: u32 = 0x53520002;
const LIMIT: usize = 1472;
static LIVE: AtomicUsize = AtomicUsize::new(0);

#[repr(C)]
#[derive(Clone, Copy)]
struct Packet {
    len: u32,
    bytes: [u8; LIMIT],
}

#[repr(C)]
struct Mailbox {
    version: AtomicU32,
    claim: AtomicU32,
    closed: [AtomicU32; 2],
    queues: [Ring<Packet>; 2],
}

impl Mailbox {
    fn attach(&self) -> io::Result<()> {
        if self.version.load(Acquire) != VERSION {
            return Err(ErrorKind::InvalidData.into());
        }
        self.claim
            .compare_exchange(0, 1, Acquire, Relaxed)
            .map_err(|_| ErrorKind::AlreadyExists)?;
        Ok(())
    }
}

// SAFETY: both rings start with equal counters. Only the unique producer
// publishes slots, and only the opposite endpoint consumes them.
unsafe impl ZeroLayout for Mailbox {}

pub struct Channel {
    map: Mapping<Mailbox>,
    side: usize,
}

// SAFETY: owning handles can move between threads. No operation retains
// pointers into a mapping beyond the unique &mut self borrow.
unsafe impl Send for Channel {}

impl Channel {
    pub fn live_mappings() -> usize {
        LIVE.load(Relaxed)
    }
    /// A single real shared mapping for every QP of a local SRD2 session.
    /// The responder owns the SRQ so neither a sender nor an attach can
    /// dequeue a descriptor by reading a stale mapped copy.
    pub fn pair(name: &str) -> io::Result<(Self, Self)> {
        let responder = Self::create(name)?;
        Ok((Self::open(name)?, responder))
    }

    pub fn create(name: &str) -> io::Result<Self> {
        Self::new(name, 0)
    }
    pub fn open(name: &str) -> io::Result<Self> {
        Self::new(name, 1)
    }
    fn new(name: &str, side: usize) -> io::Result<Self> {
        if name.is_empty()
            || name.len() > 96
            || !name.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_')
        {
            return Err(ErrorKind::InvalidInput.into());
        }
        let map = Mapping::<Mailbox>::map(&format!("v2-{name}"), side == 0)?;
        let layout = map.layout();
        if side == 0 {
            layout.version.store(VERSION, Release);
        } else {
            layout.attach()?;
        }
        LIVE.fetch_add(1, Relaxed);
        Ok(Self { map, side })
    }
}

impl Transport for Channel {
    fn transmit(&mut self, bytes: &[u8]) -> io::Result<()> {
        if bytes.is_empty() || bytes.len() > LIMIT {
            return Err(ErrorKind::InvalidInput.into());
        }
        let peer = self.side ^ 1;
        let layout = self.map.layout();
        if layout.closed[peer].load(Acquire) != 0 {
            return Err(ErrorKind::BrokenPipe.into());
        }
        let mut packet = Packet {
            len: bytes.len() as u32,
            bytes: [0; LIMIT],
        };
        packet.bytes[..bytes.len()].copy_from_slice(bytes);
        let queue = &layout.queues[peer];
        // As with UDP, allow the reliability loop to make progress in the
        // opposite direction under pressure instead of blocking both writers.
        if queue.push(packet) {
            self.map.signal(peer, &queue.tail);
        }
        Ok(())
    }
    fn receive(&mut self, into: &mut [u8], timeout: Duration) -> io::Result<usize> {
        let start = Instant::now();
        let layout = self.map.layout();
        let queue = &layout.queues[self.side];
        let mut spins = 0;
        loop {
            let expected = queue.tail.load(Acquire);
            let closed = layout.closed[self.side ^ 1].load(Acquire) != 0;
            if let Some(packet) = queue.pop() {
                let n = packet.len as usize;
                if n > LIMIT || n > into.len() {
                    return Err(ErrorKind::InvalidData.into());
                }
                into[..n].copy_from_slice(&packet.bytes[..n]);
                return Ok(n);
            }
            if closed {
                return Err(ErrorKind::UnexpectedEof.into());
            }
            let remaining = timeout
                .checked_sub(start.elapsed())
                .ok_or(ErrorKind::TimedOut)?;
            if spins < 64 {
                spins += 1;
                std::hint::spin_loop();
            } else {
                self.map.wait(
                    self.side,
                    &queue.tail,
                    expected,
                    remaining.min(Duration::from_millis(50)),
                )?;
            }
        }
    }
}

impl Drop for Channel {
    fn drop(&mut self) {
        let layout = self.map.layout();
        // A successful attach changes claim from 0 to 1. On Linux the
        // first closer atomically retires either state, excluding a late
        // attach and ensuring only one old endpoint can unlink the name.
        #[cfg(target_os = "linux")]
        let owns_name = {
            const RETIRED: u32 = 2;
            layout
                .claim
                .swap(RETIRED, std::sync::atomic::Ordering::AcqRel)
                != RETIRED
        };
        layout.closed[self.side].store(1, Release);
        let peer = self.side ^ 1;
        self.map.signal(peer, &layout.queues[peer].tail);
        #[cfg(target_os = "linux")]
        self.map.set_unlink_on_drop(owns_name);
        LIVE.fetch_sub(1, Relaxed);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[cfg(target_os = "linux")]
    #[test]
    fn opening_a_retired_mapping_cannot_claim_or_remove_a_reused_name() -> io::Result<()> {
        let name = format!("late_{}", std::process::id());
        let creator = Channel::create(&name)?;
        // Pause an opener after mmap but before it claims the channel.
        let late = Mapping::<Mailbox>::map(&format!("v2-{name}"), false)?;
        drop(creator);
        let _next = Channel::create(&name)?;
        assert_eq!(
            late.layout().attach().unwrap_err().kind(),
            ErrorKind::AlreadyExists
        );
        drop(late);
        let _fresh = Channel::open(&name)?;
        Ok(())
    }

    #[test]
    fn exclusive_attach_resume_and_eof() -> io::Result<()> {
        let name = format!("framed_{}", std::process::id());
        let mut a = Channel::create(&name)?;
        let mut b = Channel::open(&name)?;
        assert!(Channel::open(&name).is_err());
        let mut out = [0; 4];
        assert_eq!(
            a.receive(&mut out, Duration::from_millis(1))
                .unwrap_err()
                .kind(),
            ErrorKind::TimedOut
        );
        b.transmit(b"data")?;
        drop(b);
        assert_eq!(a.receive(&mut out, Duration::from_secs(1))?, 4);
        assert_eq!(&out, b"data");
        assert_eq!(
            a.receive(&mut out, Duration::from_secs(1))
                .unwrap_err()
                .kind(),
            ErrorKind::UnexpectedEof
        );
        Ok(())
    }
}
