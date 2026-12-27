// SPDX-License-Identifier: MIT OR Apache-2.0
//! Check both views of the same session using a deterministic duplex pipe.
use soft_rdma_core::{Access, Opcode::*, Status};
use soft_rdma_net::v2::{self, Client, Config, Observer, Registry, Transport};
use std::{
    io,
    sync::mpsc::{self, Receiver, RecvTimeoutError, Sender},
    thread,
    time::Duration,
};

struct Pipe {
    tx: Sender<Vec<u8>>,
    rx: Receiver<Vec<u8>>,
    held: Option<Vec<u8>>,
}

impl Transport for Pipe {
    fn transmit(&mut self, p: &[u8]) -> io::Result<()> {
        let request = p[4..6] == [0, 0] && p[16..20] == 1u32.to_be_bytes();
        if request && p[32..34] == [0, 0] && p[40] == 3 && p.len() == 1240 {
            self.held = Some(p.to_vec());
            return Ok(());
        }
        let closed = |_| io::Error::from(io::ErrorKind::BrokenPipe);
        self.tx.send(p.to_vec()).map_err(closed)?;
        if let Some(held) = self.held.take() {
            self.tx.send(held).map_err(closed)?;
        }
        // The duplicate is already queued when the first request executes.
        if request && p[32..34] == [0, 0] && p[40] == 15 {
            self.tx.send(p.to_vec()).map_err(closed)?;
        }
        Ok(())
    }

    fn receive(&mut self, p: &mut [u8], timeout: Duration) -> io::Result<usize> {
        let bytes = self.rx.recv_timeout(timeout).map_err(|e| match e {
            RecvTimeoutError::Timeout => io::ErrorKind::TimedOut,
            RecvTimeoutError::Disconnected => io::ErrorKind::BrokenPipe,
        })?;
        p[..bytes.len()].copy_from_slice(&bytes);
        Ok(bytes.len())
    }
}

#[test]
fn live_session_and_qp_snapshots_include_reorder_and_atomic_cache_hits() -> io::Result<()> {
    let (send, request) = mpsc::channel();
    let (reply, recv) = mpsc::channel();
    let server = Pipe {
        tx: reply,
        rx: request,
        held: None,
    };
    let requester = Pipe {
        tx: send,
        rx: recv,
        held: None,
    };
    let observer = Observer::default();
    let live = observer.clone();
    let config = Config {
        congestion_control: false,
    };
    let peer = thread::spawn(move || v2::serve_observed(server, Access::ALL, config, live));
    let c = Client::connect_with(requester, config)?;
    let mut q = c.open()?;
    let mut spare = c.open()?;
    let mut mem = Registry::default();
    let m = mem.register(8192, Access::ALL).unwrap();
    let r = c.register(8192, Access::ALL)?;
    let mut wr = m.request(1, RdmaWrite, 8192);
    wr.rkey = r.rkey;
    assert_eq!(
        q.submit(&mut mem, wr, &[m.sge(0, 8192)])?.status,
        Status::Success
    );
    let mut atomic = m.request(2, AtomicFetchAndAdd, 8);
    atomic.rkey = r.rkey;
    atomic.compare_add = 7;
    assert_eq!(
        q.submit(&mut mem, atomic, &[m.sge(0, 8)])?.status,
        Status::Success
    );
    let mut read = m.request(3, RdmaRead, 8);
    read.rkey = r.rkey;
    assert_eq!(
        q.submit(&mut mem, read, &[m.sge(0, 8)])?.status,
        Status::Success
    );
    assert_eq!(mem.gather(&[m.sge(0, 8)]).unwrap(), 7u64.to_le_bytes());
    let metrics = q.metrics();
    let peer_qp = observer.qp_metrics(q.id()).unwrap();
    assert!(metrics.sacks > 0 && metrics.sack_hits > 0);
    assert_eq!(peer_qp.atomic_replays, 1);
    assert_eq!(metrics.atomic_replays, 0);
    assert_eq!(metrics.cc_decreases, 0);
    assert!(metrics.tx_bytes > 8192 && metrics.tx_bytes < c.metrics().tx_bytes);
    assert!(metrics.rx_bytes > 0 && metrics.rx_bytes < c.metrics().rx_bytes);
    assert!(metrics.rate_bps > 0 && metrics.rtt_samples > 0);
    assert!(metrics.rtt_p50_us > 0 && metrics.rtt_p50_us <= metrics.rtt_p999_us);
    assert!(metrics.to_json().contains(r#""cwnd":32"#));
    assert_eq!(spare.metrics().tx_bytes, 0);
    assert_eq!(observer.qp_metrics(spare.id()).unwrap().rx_bytes, 0);
    q.close()?;
    spare.close()?;
    assert!(observer.qp_metrics(q.id()).is_none());
    assert_eq!(metrics, q.metrics());
    c.deregister(r.rkey)?;
    let client = c.finish()?;
    let server = peer.join().unwrap()?;
    assert_eq!(observer.metrics(), server.metrics);
    assert_eq!(server.metrics.atomic_replays, 1);
    assert_eq!(server.operations, 3);
    assert_eq!(server.metrics.tx_bytes, client.metrics.rx_bytes);
    // One extra 37-byte FAA request with its 40-byte header was injected
    // after the output-side accounting.
    assert_eq!(server.metrics.rx_bytes, client.metrics.tx_bytes + 77);
    for stats in [client, server] {
        assert_eq!(stats.metrics.tx_packets, stats.sent);
        assert_eq!(stats.metrics.retransmits, stats.retransmits);
        assert_eq!(stats.metrics.sack_hits, stats.sack_hits);
        assert_eq!(stats.metrics.cwnd, 32);
    }
    Ok(())
}
