// SPDX-License-Identifier: MIT OR Apache-2.0
//! Exhaustive small-state ordering and threaded checks of the real endpoints.
//! The model represents Acquire as a monotone choice of a released counter.
//! It does not attempt to enumerate hardware instruction reorderings.
use soft_rdma_core::{
    Access, CompletionQueue, Device, Opcode, Status, WorkCompletion, verbs::Transport,
};
use soft_rdma_shm::Channel;
use std::{
    collections::HashMap,
    io::{self, ErrorKind},
    sync::{Arc, Barrier, mpsc::sync_channel},
    thread,
    time::{Duration, Instant},
};

const SLOTS: usize = 2;
const N: u8 = 5;
const WAIT: Duration = Duration::from_secs(5);

#[derive(Clone, Copy, Hash, Eq, PartialEq, Debug, Default)]
enum Phase {
    #[default]
    Check,
    Own,
    Copied,
}

#[derive(Clone, Copy, Hash, Eq, PartialEq, Debug, Default)]
struct State {
    head: u8,
    tail: u8,
    seen_head: u8,
    seen_tail: u8,
    slots: [Option<u8>; SLOTS],
    producer: Phase,
    consumer: Phase,
    closed: bool,
}

fn counter(logical: u8) -> u32 {
    (u32::MAX - 2).wrapping_add(u32::from(logical))
}
fn slot(logical: u8) -> usize {
    counter(logical) as usize % SLOTS
}

fn explore(s: State, visited: &mut HashMap<State, u64>) -> u64 {
    use Phase::*;
    if let Some(&n) = visited.get(&s) {
        return n;
    }
    assert!(s.head <= s.tail && s.tail <= N && s.tail - s.head <= SLOTS as u8);
    assert!(s.seen_head <= s.head && s.seen_tail <= s.tail);
    for id in s.head..s.tail {
        assert_eq!(s.slots[slot(id)], Some(id));
    }
    if s.closed && s.head == N {
        assert_eq!(s.slots, [None; SLOTS]);
        assert_eq!((s.producer, s.consumer), (Check, Check));
        visited.insert(s, 1);
        return 1;
    }
    let mut paths = 0;
    if s.tail == N {
        if !s.closed {
            paths += explore(State { closed: true, ..s }, visited);
        }
    } else {
        let mut p = s;
        match s.producer {
            Check => {
                for observed in s.seen_head..=s.head {
                    p.seen_head = observed;
                    let full = counter(s.tail).wrapping_sub(counter(observed)) >= SLOTS as u32;
                    // A repeated full observation with no change is a stutter.
                    if full && observed == s.seen_head {
                        continue;
                    }
                    p.producer = if full { Check } else { Own };
                    paths += explore(p, visited);
                }
            }
            Own => {
                assert_eq!(p.slots[slot(s.tail)].replace(s.tail), None);
                p.producer = Copied;
                paths += explore(p, visited);
            }
            Copied => {
                p.tail += 1;
                p.producer = Check;
                paths += explore(p, visited);
            }
        }
    }
    let mut c = s;
    match s.consumer {
        Check => {
            for observed in s.seen_tail..=s.tail {
                // Acquire of closed happens after the final producer release.
                if s.closed && observed != s.tail {
                    continue;
                }
                c.seen_tail = observed;
                if observed == s.head && observed == s.seen_tail {
                    continue;
                }
                c.consumer = if observed == s.head { Check } else { Own };
                paths += explore(c, visited);
            }
        }
        Own => {
            assert_eq!(s.slots[slot(s.head)], Some(s.head));
            c.consumer = Copied;
            paths += explore(c, visited);
        }
        Copied => {
            assert_eq!(c.slots[slot(s.head)].take(), Some(s.head));
            c.head += 1;
            c.consumer = Check;
            paths += explore(c, visited);
        }
    }
    assert!(paths > 0, "stalled state: {s:?}");
    visited.insert(s, paths);
    paths
}

#[test]
fn exhaustive_spsc_reuse_full_wrap_and_close() {
    let mut seen = HashMap::new();
    let paths = explore(State::default(), &mut seen);
    assert_eq!((seen.len(), paths), (127, 1_118_040));
    assert!(seen.keys().any(|s| s.tail - s.head == SLOTS as u8));
    assert!(seen.keys().any(|s| s.closed && s.head < N));
    assert!(
        seen.keys()
            .any(|s| s.seen_head < s.head && s.tail - s.seen_head == SLOTS as u8)
    );
    println!(
        "SPSC slots={SLOTS} frames={N} distinct_states={} complete_paths={paths}",
        seen.len()
    );
}

fn payload(side: u64, seq: u64) -> [u8; 32] {
    let mut p = [0; 32];
    for (d, v) in
        p.as_chunks_mut::<8>()
            .0
            .iter_mut()
            .zip([side, seq, !seq, side ^ seq.rotate_left(19)])
    {
        *d = v.to_be_bytes();
    }
    p
}

#[test]
fn actual_two_rings_wrap_while_both_sides_send() -> io::Result<()> {
    let name = format!("duplex_{}", std::process::id());
    let creator = Channel::create(&name)?;
    let opener = Channel::open(&name)?;
    let (a_tx, a_rx) = sync_channel(1);
    let (b_tx, b_rx) = sync_channel(1);
    // No application-level overflow: neither producer can start the next
    // round until the peer consumed all 64 slots in its receive ring.
    let threads =
        [(0, creator, a_tx, b_rx), (1, opener, b_tx, a_rx)].map(|(side, mut endpoint, tx, rx)| {
            thread::spawn(move || -> io::Result<()> {
                let mut out = [0; 32];
                for round in 0..256 {
                    for i in 0..64 {
                        endpoint.transmit(&payload(side, round * 64 + i))?;
                        if i % 17 == 0 {
                            thread::yield_now();
                        }
                    }
                    for i in 0..64 {
                        assert_eq!(endpoint.receive(&mut out, WAIT)?, 32);
                        assert_eq!(out, payload(side ^ 1, round * 64 + i));
                    }
                    tx.send(round).unwrap();
                    assert_eq!(rx.recv_timeout(WAIT).unwrap(), round);
                }
                Ok(())
            })
        });
    for handle in threads {
        handle.join().unwrap()?;
    }
    println!("duplex published=32768 consumed=32768 full_rounds=256");
    Ok(())
}

#[test]
fn competing_attach_has_one_owner_and_a_drainable_close() -> io::Result<()> {
    let name = format!("single_claim_{}", std::process::id());
    let mut creator = Channel::create(&name)?;
    let opening = Arc::new(Barrier::new(8));
    let entrants: Vec<_> = (0..8)
        .map(|_| {
            let name = name.clone();
            let gate = opening.clone();
            thread::spawn(move || {
                gate.wait();
                Channel::open(&name)
            })
        })
        .collect();
    let mut winners = Vec::new();
    for job in entrants {
        match job.join().unwrap() {
            Ok(e) => winners.push(e),
            Err(e) => assert_eq!(e.kind(), ErrorKind::AlreadyExists),
        }
    }
    assert_eq!(winners.len(), 1);
    let mut receiver = winners.pop().unwrap();
    for i in 0..64 {
        creator.transmit(&payload(0, i))?;
    }
    drop(creator);
    let mut out = [0; 32];
    for i in 0..64 {
        assert_eq!(receiver.receive(&mut out, WAIT)?, out.len());
        assert_eq!(out, payload(0, i));
    }
    assert_eq!(
        receiver.receive(&mut out, WAIT).unwrap_err().kind(),
        ErrorKind::UnexpectedEof
    );
    assert_eq!(
        receiver.transmit(b"x").unwrap_err().kind(),
        ErrorKind::BrokenPipe
    );
    println!("attach contenders=8 owners=1 drained=64 eof=true");
    Ok(())
}

#[test]
fn shared_cq_retains_order_and_parallel_allocations_are_unique() {
    let cq = Arc::new(CompletionQueue::new(8));
    let gate = Arc::new(Barrier::new(5));
    let producers: Vec<_> = (0..4u32)
        .map(|side| {
            let cq = cq.clone();
            let gate = gate.clone();
            thread::spawn(move || {
                gate.wait();
                let mut ids = Vec::new();
                for i in 0..2048u32 {
                    let mr = Device.alloc_pd().register(8, Access::ALL);
                    ids.extend([mr.lkey(), mr.remote().rkey]);
                    let wc = WorkCompletion {
                        id: (u64::from(side) << 32) | u64::from(i),
                        opcode: Opcode::RdmaRead,
                        status: Status::Success,
                        bytes: 8,
                        immediate: None,
                    };
                    let start = Instant::now();
                    while let Err(status) = cq.push(wc) {
                        assert_eq!(status, Status::QueueFull);
                        assert!(start.elapsed() < WAIT);
                        thread::yield_now();
                    }
                }
                ids
            })
        })
        .collect();
    gate.wait();
    let mut next = [0; 4];
    for _ in 0..8192 {
        let wc = cq.wait_cq(WAIT).expect("consumer must wake");
        let lane = (wc.id >> 32) as usize;
        assert_eq!(wc.id as u32, next[lane]);
        next[lane] += 1;
    }
    assert_eq!(next, [2048; 4]);
    assert!(cq.poll().is_none());
    let mut keys = Vec::new();
    for producer in producers {
        keys.extend(producer.join().unwrap());
    }
    keys.sort_unstable();
    assert_ne!(keys[0], 0);
    assert!(keys.windows(2).all(|w| w[0] < w[1]));
    println!(
        "shared CQ producers=4 completions=8192 distinct_keys={}",
        keys.len()
    );
}
