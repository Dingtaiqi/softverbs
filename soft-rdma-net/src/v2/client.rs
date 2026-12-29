// SPDX-License-Identifier: MIT OR Apache-2.0
use super::{protocol::*, *};
use soft_rdma_core::verbs::ReadSnapshot;
use std::{
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicU64, Ordering},
        mpsc::{self, Receiver, RecvTimeoutError, SyncSender},
    },
    thread::{self, JoinHandle},
    time::{SystemTime, UNIX_EPOCH},
};

// Each independent reply travels to the submitter as soon as all earlier
// replies have arrived. The timestamp is captured at its own first send.
type Answer = SyncSender<(Instant, Vec<u8>)>;
enum Requests {
    One(Vec<u8>),
    Independent(Vec<Prepared>, usize),
}
const INDEPENDENT: u8 = u8::MAX; // local pending marker, never sent on the wire
struct Job {
    qp: u32,
    requests: Requests,
    answer: Answer,
}

struct Pending {
    sent: Instant,
    answer: Option<Answer>,
    opcode: u8,
    remove: u32,
}

fn run(
    mut io: impl Transport,
    jobs: Receiver<Job>,
    epoch: u64,
    config: CcMode,
    observer: Observer,
) -> io::Result<Stats> {
    let mut lanes = HashMap::from([0, HEART].map(|id| (id, Lane::new(observer.open(id, config)))));
    let mut pending: HashMap<u32, Pending> = HashMap::new();
    let mut stats = Stats::default();
    let mut buf = [0; wire::PACKET + 1];
    let mut last = Instant::now();
    loop {
        let mut job = if pending.is_empty() {
            match jobs.recv_timeout(BEAT) {
                Ok(job) => Some(job),
                Err(RecvTimeoutError::Disconnected) => return Err(ErrorKind::BrokenPipe.into()),
                Err(RecvTimeoutError::Timeout) => {
                    pending.insert(
                        HEART,
                        Pending {
                            sent: Instant::now(),
                            answer: None,
                            opcode: PING,
                            remove: 0,
                        },
                    );
                    lanes.get_mut(&HEART).unwrap().start(
                        epoch,
                        HEART,
                        false,
                        vec![PING],
                        &mut io,
                        &mut stats,
                    )?;
                    stats.heartbeats += 1;
                    None
                }
            }
        } else if pending.contains_key(&HEART) {
            None
        } else {
            jobs.try_recv().ok()
        };
        while let Some(j) = job {
            if pending.contains_key(&j.qp) {
                return Err(ErrorKind::InvalidData.into());
            }
            let lane = lanes.get_mut(&j.qp).ok_or(ErrorKind::InvalidData)?;
            let (opcode, remove) = match j.requests {
                Requests::One(bytes) => {
                    let opcode = bytes[0];
                    if opcode == BATCH {
                        stats.batches += 1;
                        stats.peak_batch = stats.peak_batch.max(bytes[1] as usize);
                    } else if matches!(opcode, 1 | 3..=5 | 14 | 15) {
                        stats.peak_batch = stats.peak_batch.max(1);
                    }
                    let remove = if opcode == CLOSE { word(&bytes, 1) } else { 0 };
                    lane.start(epoch, j.qp, false, bytes, &mut io, &mut stats)?;
                    (opcode, remove)
                }
                Requests::Independent(records, depth) => {
                    lane.issue(epoch, j.qp, records, depth, &mut io, &mut stats)?;
                    (INDEPENDENT, 0)
                }
            };
            pending.insert(
                j.qp,
                Pending {
                    sent: Instant::now(),
                    answer: Some(j.answer),
                    opcode,
                    remove,
                },
            );
            stats.peak_pending = stats.peak_pending.max(pending.len());
            job = jobs.try_recv().ok();
        }
        if last.elapsed() >= IDLE || pending.values().any(|j| j.sent.elapsed() >= OP_TIMEOUT) {
            return Err(Error::new(
                ErrorKind::TimedOut,
                "SRD2 peer stopped responding",
            ));
        }
        let wait = tick(&mut lanes, &mut io, &mut stats)?;
        let Some((f, body)) = read_frame(&mut io, &mut buf, wait)? else {
            continue;
        };
        if !f.reply || f.epoch != epoch {
            continue;
        }
        let Some(lane) = lanes.get_mut(&f.qp) else {
            continue;
        };
        if f.width != 0 {
            lane.accept_inflight(f, body, &mut io, &mut stats)?;
            last = Instant::now();
            while let Some((index, sent, bytes)) = lane.next_ready()? {
                let j = pending
                    .get_mut(&f.qp)
                    .filter(|j| j.opcode == INDEPENDENT)
                    .ok_or(ErrorKind::InvalidData)?;
                if bytes[0] == 0 {
                    stats.operations += 1;
                }
                // Spend this credit before handing off the completion. No
                // dependency on later replies or a caller-side resubmit.
                j.sent = Instant::now();
                lane.refill(epoch, f.qp, index, &mut io, &mut stats)?;
                if let Some(answer) = &j.answer {
                    let _ = answer.send((sent, bytes));
                }
            }
            if lane.retire_received() {
                pending.remove(&f.qp);
            }
            continue;
        }
        let message = lane.accept(f, body, &mut io, &mut stats)?;
        last = Instant::now();
        let Some(bytes) = message else {
            continue;
        };
        let j = pending.remove(&f.qp).ok_or(ErrorKind::InvalidData)?;
        if bytes[0] == 0 {
            match j.opcode {
                OPEN if bytes.len() == 5 => {
                    let id = word(&bytes, 1);
                    lanes.insert(id, Lane::new(observer.open(id, config)));
                }
                CLOSE => {
                    lanes.remove(&j.remove);
                    observer.close(j.remove);
                }
                1 | 3..=5 | 14 | 15 => stats.operations += 1,
                BATCH => {
                    let records = split_batch(&bytes).map_err(|_| ErrorKind::InvalidData)?;
                    stats.operations += records.iter().filter(|r| r[0] == 0).count() as u64;
                }
                POLL_BATCH if bytes.len() >= 2 => stats.receives += u64::from(bytes[1]),
                POLL => stats.receives += 1,
                _ => {}
            }
        }
        if let Some(answer) = j.answer {
            let _ = answer.send((j.sent, bytes));
        }
        if j.opcode == FIN {
            // Stay available for duplicate FIN replies if the final ACK was
            // lost. TCP/SHM normally report EOF as soon as the peer closes.
            let until = Instant::now() + Duration::from_millis(100);
            while let Some(remaining) = until.checked_duration_since(Instant::now()) {
                match read_frame(&mut io, &mut buf, remaining) {
                    Ok(Some((old, body)))
                        if old.reply
                            && old.epoch == epoch
                            && old.qp == 0
                            && old.start == f.start
                            && !old.ack =>
                    {
                        let _ = lanes
                            .get_mut(&0)
                            .unwrap()
                            .accept(old, body, &mut io, &mut stats);
                    }
                    Ok(_) => {}
                    Err(_) => break,
                }
            }
            stats.metrics = observer.metrics();
            return Ok(stats);
        }
    }
}

struct Shared {
    observer: Observer,
    tx: Option<SyncSender<Job>>,
    control: Mutex<()>,
    worker: Mutex<Option<JoinHandle<io::Result<Stats>>>>,
    dead: Arc<AtomicBool>,
}

impl Drop for Shared {
    fn drop(&mut self) {
        drop(self.tx.take());
        if let Some(t) = self.worker.get_mut().unwrap().take() {
            let _ = t.join();
        }
    }
}

#[derive(Clone)]
pub struct Client(Arc<Shared>);

fn encode_receive(mut p: Vec<u8>, id: u64, sg: &[RemoteSge]) -> Result<Vec<u8>> {
    if !(1..=MAX_SGE).contains(&sg.len()) {
        return Err(Status::LocalLengthErr.into());
    }
    p.extend_from_slice(&id.to_be_bytes());
    for s in sg {
        p.extend_from_slice(&s.rkey.to_be_bytes());
        p.extend_from_slice(&s.offset.to_be_bytes());
        p.extend_from_slice(&s.len.to_be_bytes());
    }
    Ok(p)
}

fn receive_batch_bytes(mut p: Vec<u8>, wrs: &[(u64, RemoteSge)]) -> Result<Vec<u8>> {
    if wrs.len() > DEPTH {
        return Err(Status::QueueFull.into());
    }
    p.reserve(1 + 24 * wrs.len());
    p.push(wrs.len() as u8);
    for (id, s) in wrs {
        p.extend_from_slice(&id.to_be_bytes());
        p.extend_from_slice(&s.rkey.to_be_bytes());
        p.extend_from_slice(&s.offset.to_be_bytes());
        p.extend_from_slice(&s.len.to_be_bytes());
    }
    Ok(p)
}

impl Client {
    pub fn connect(io: impl Transport + 'static) -> io::Result<Self> {
        Self::connect_with(io, Config::default())
    }

    pub fn connect_with(io: impl Transport + 'static, config: Config) -> io::Result<Self> {
        Self::connect_mode(io, config.into())
    }

    pub fn connect_mode(io: impl Transport + 'static, config: CcMode) -> io::Result<Self> {
        static NEXT: AtomicU64 = AtomicU64::new(1);
        let stamp = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_nanos() as u64;
        let epoch = (stamp
            ^ (u64::from(std::process::id()) << 32)
            ^ NEXT.fetch_add(1, Ordering::Relaxed).rotate_left(17))
        .max(1);
        let (tx, rx) = mpsc::sync_channel(32);
        let dead = Arc::new(AtomicBool::new(false));
        let failed = dead.clone();
        let observer = Observer::default();
        let live = observer.clone();
        let worker = thread::Builder::new().name("srd2".into()).spawn(move || {
            let result = run(io, rx, epoch, config, live);
            failed.store(true, Ordering::Release);
            if let Err(error) = &result
                && std::env::var_os("SOFTVERBS_TRACE").is_some()
            {
                eprintln!("SRD2 worker terminated: {error:?}");
            }
            result
        })?;
        let c = Self(Arc::new(Shared {
            tx: Some(tx),
            observer,
            dead,
            control: Mutex::new(()),
            worker: Mutex::new(Some(worker)),
        }));
        c.call(0, vec![HELLO])?;
        Ok(c)
    }
    /// Sample this endpoint without submitting work to the transport.
    pub fn metrics(&self) -> Metrics {
        self.0.observer.metrics()
    }
    pub fn is_closed(&self) -> bool {
        self.0.dead.load(Ordering::Acquire)
    }
    fn call(&self, qp: u32, bytes: Vec<u8>) -> Result<Vec<u8>> {
        let _guard = (qp == 0).then(|| self.0.control.lock().unwrap());
        let rx = self.enqueue(qp, Requests::One(bytes), 1)?;
        let (_, result) = self.next(&rx)?;
        response(&result)?;
        Ok(result)
    }
    fn enqueue(
        &self,
        qp: u32,
        requests: Requests,
        capacity: usize,
    ) -> io::Result<Receiver<(Instant, Vec<u8>)>> {
        if self.is_closed() {
            return Err(ErrorKind::BrokenPipe.into());
        }
        let (answer, rx) = mpsc::sync_channel(capacity);
        self.0
            .tx
            .as_ref()
            .unwrap()
            .send(Job {
                qp,
                requests,
                answer,
            })
            .map_err(|_| Error::from(ErrorKind::BrokenPipe))?;
        Ok(rx)
    }
    fn next(&self, rx: &Receiver<(Instant, Vec<u8>)>) -> io::Result<(Instant, Vec<u8>)> {
        rx.recv_timeout(OP_TIMEOUT + IDLE).map_err(|e| {
            // A partial window may have committed. Refuse further submissions
            // even if this thread wakes before the failing worker has exited.
            self.0.dead.store(true, Ordering::Release);
            Error::from(match e {
                RecvTimeoutError::Timeout => ErrorKind::TimedOut,
                RecvTimeoutError::Disconnected => ErrorKind::BrokenPipe,
            })
        })
    }
    pub fn register(&self, len: u32, access: Access) -> Result<RemoteRegion> {
        let mut p = vec![REGISTER];
        p.extend_from_slice(&len.to_be_bytes());
        p.extend_from_slice(&access.bits().to_be_bytes());
        let r = self.call(0, p)?;
        if r.len() != 5 {
            return Err(Error::from(ErrorKind::InvalidData).into());
        }
        Ok(RemoteRegion {
            rkey: word(&r, 1),
            len,
            access,
        })
    }
    pub fn deregister(&self, key: u32) -> Result<()> {
        let mut p = vec![REMOVE];
        p.extend_from_slice(&key.to_be_bytes());
        self.call(0, p)?;
        Ok(())
    }
    /// The returned number belongs to this session. A shared pool may be
    /// provisioned before any QP is attached.
    pub fn create_srq(&self, depth: u32, limit: u32) -> Result<u32> {
        let mut p = vec![CREATE_SRQ];
        p.extend_from_slice(&depth.to_be_bytes());
        p.extend_from_slice(&limit.to_be_bytes());
        let r = self.call(0, p)?;
        if r.len() != 5 || word(&r, 1) == 0 {
            return Err(Error::from(ErrorKind::InvalidData).into());
        }
        Ok(word(&r, 1))
    }

    pub fn post_srq_receive(&self, srq: u32, id: u64, sg: &[RemoteSge]) -> Result<()> {
        let mut p = vec![POST_SRQ];
        p.extend_from_slice(&srq.to_be_bytes());
        self.call(0, encode_receive(p, id, sg)?)?;
        Ok(())
    }

    /// Up to 64 single-SGE receives. A successful call appends the entire
    /// list, in order, to this pool. A peer without batch support replies
    /// BadOpcode without posting any entries.
    pub fn post_srq_recv_batch(&self, srq: u32, wrs: &[(u64, RemoteSge)]) -> Result<()> {
        if wrs.is_empty() {
            return Ok(());
        }
        let mut header = vec![POST_SRQ_BATCH];
        header.extend_from_slice(&srq.to_be_bytes());
        self.call(0, receive_batch_bytes(header, wrs)?)?;
        Ok(())
    }

    pub fn modify_srq(&self, srq: u32, limit: u32) -> Result<()> {
        let mut p = vec![MODIFY_SRQ];
        p.extend_from_slice(&srq.to_be_bytes());
        p.extend_from_slice(&limit.to_be_bytes());
        self.call(0, p)?;
        Ok(())
    }

    /// Consume one pending edge triggered by a successful dequeue.
    pub fn poll_srq_limit(&self, srq: u32) -> Result<bool> {
        let mut p = vec![POLL_SRQ_LIMIT];
        p.extend_from_slice(&srq.to_be_bytes());
        match self.call(0, p)?.as_slice() {
            [0, fired @ 0..=1] => Ok(*fired != 0),
            _ => Err(Error::from(ErrorKind::InvalidData).into()),
        }
    }

    /// Requires all attached QPs to be closed. Remaining receives unpin
    /// their MRs together with removal of the queue.
    pub fn destroy_srq(&self, srq: u32) -> Result<()> {
        let mut p = vec![DESTROY_SRQ];
        p.extend_from_slice(&srq.to_be_bytes());
        self.call(0, p)?;
        Ok(())
    }

    pub fn open_srq(&self, srq: u32) -> Result<Queue> {
        let mut p = vec![OPEN];
        p.extend_from_slice(&srq.to_be_bytes());
        self.open_queue(p)
    }

    pub fn open(&self) -> Result<Queue> {
        self.open_queue(vec![OPEN])
    }

    fn open_queue(&self, p: Vec<u8>) -> Result<Queue> {
        let r = self.call(0, p)?;
        if r.len() != 5 {
            return Err(Error::from(ErrorKind::InvalidData).into());
        }
        let id = word(&r, 1);
        Ok(Queue {
            client: self.clone(),
            metrics: self
                .0
                .observer
                .lookup(id)
                .ok_or_else(|| Error::from(ErrorKind::InvalidData))?,
            id,
            closed: false,
        })
    }
    /// After joining all submitters, close the entire session and join its worker.
    pub fn finish(self) -> io::Result<Stats> {
        self.call(0, vec![FIN])?;
        self.0
            .worker
            .lock()
            .unwrap()
            .take()
            .ok_or(ErrorKind::BrokenPipe)?
            .join()
            .map_err(|_| Error::other("SRD2 worker panicked"))?
    }
}

/// Latency covers this message's first transmission through in-order result
/// scatter on the submitting thread. Local rejections have zero wire time.
#[derive(Debug, Clone, Copy)]
pub struct TimedCompletion {
    pub completion: WorkCompletion,
    pub elapsed: Duration,
}

/// A queue is deliberately not Clone. Mutating operations serialize a single
/// QP, but different queues run concurrently on the same transport.
pub struct Queue {
    client: Client,
    metrics: Arc<metrics::Counters>,
    id: u32,
    closed: bool,
}

impl Queue {
    /// The counters remain available after close through this queue handle.
    pub fn metrics(&self) -> Metrics {
        self.metrics.snapshot()
    }
    pub fn id(&self) -> u32 {
        self.id
    }
    pub fn close(&mut self) -> Result<()> {
        let mut p = vec![CLOSE];
        p.extend_from_slice(&self.id.to_be_bytes());
        self.client.call(0, p)?;
        self.closed = true;
        Ok(())
    }
    fn call(&self, p: Vec<u8>) -> Result<Vec<u8>> {
        if self.closed {
            return Err(Status::InvalidState.into());
        }
        self.client.call(self.id, p)
    }
    pub fn post_receive(&mut self, id: u64, sg: &[RemoteSge]) -> Result<()> {
        self.call(encode_receive(vec![POST], id, sg)?)?;
        Ok(())
    }

    /// Discard only private, unconsumed receives. Already published WCs
    /// remain available. Shared pools keep serving other attached QPs.
    pub fn flush_receives(&mut self) -> Result<usize> {
        match self.call(vec![FLUSH_RECV])?.as_slice() {
            [0, n] if (*n as usize) <= DEPTH => Ok(*n as usize),
            _ => Err(Error::from(ErrorKind::InvalidData).into()),
        }
    }
    pub fn poll_receive(&mut self) -> Result<WorkCompletion> {
        let r = self.call(vec![POLL])?;
        if !matches!(r.len(), 13 | 17) {
            return Err(Error::from(ErrorKind::InvalidData).into());
        }
        Ok(WorkCompletion {
            id: long(&r, 1),
            opcode: Opcode::Recv,
            status: Status::Success,
            bytes: word(&r, 9),
            immediate: (r.len() == 17).then(|| word(&r, 13)),
        })
    }
    /// Post one remote SGE per receive. Validation and admission are all-or-none.
    pub fn post_recv_batch(&mut self, wrs: &[(u64, RemoteSge)]) -> Result<()> {
        if wrs.is_empty() {
            return Ok(());
        }
        self.call(receive_batch_bytes(vec![POST_BATCH], wrs)?)?;
        Ok(())
    }
    /// Drain up to max remote receive completions in FIFO order.
    pub fn poll_cq_batch(&mut self, max: usize) -> Result<Vec<WorkCompletion>> {
        if max == 0 {
            return Ok(Vec::new());
        }
        let p = self.call(vec![POLL_BATCH, max.min(DEPTH) as u8])?;
        if p.len() < 2 || p[1] as usize > max.min(DEPTH) || p.len() != 2 + 17 * p[1] as usize {
            return Err(Error::from(ErrorKind::InvalidData).into());
        }
        let mut out = Vec::with_capacity(p[1] as usize);
        for r in p[2..].as_chunks::<17>().0 {
            if r[12] > 1 {
                return Err(Error::from(ErrorKind::InvalidData).into());
            }
            out.push(WorkCompletion {
                id: long(r, 0),
                opcode: Opcode::Recv,
                status: Status::Success,
                bytes: word(r, 8),
                immediate: (r[12] == 1).then(|| word(r, 13)),
            });
        }
        Ok(out)
    }

    /// Send up to 32 independent messages on one QP. Each request uses its
    /// own ordered response, retry state and timing. Inputs are gathered
    /// before sending. Each WR can transfer up to 4 MiB from one SGE.
    /// On a transport error an ordered prefix may have already executed or
    /// been scattered. Discard that session and reconcile with the peer.
    pub fn post_send_inflight(
        &mut self,
        memory: &mut Registry,
        wrs: &[WorkRequest],
    ) -> io::Result<Vec<TimedCompletion>> {
        if wrs.len() > MAX_INFLIGHT {
            return Err(ErrorKind::InvalidInput.into());
        }
        self.post_send_sliding(memory, wrs, MAX_INFLIGHT)
    }

    /// Slide a 1..=32-message credit window over an arbitrary ordered list.
    /// Local errors consume no credit. Readable inputs are snapshotted at
    /// submission. Up to depth payloads are materialized for transmission.
    /// Each contiguous completed reply frees its own slot immediately.
    /// Result buffers are scattered in issue order. As with submit, failure
    /// invalidates the session and may leave a completed prefix visible.
    pub fn post_send_sliding(
        &mut self,
        memory: &mut Registry,
        wrs: &[WorkRequest],
        depth: usize,
    ) -> io::Result<Vec<TimedCompletion>> {
        self.post_send_traced(memory, wrs, depth, |_| {})
    }

    /// Like post_send_sliding. The observer runs after each wire result is
    /// scattered in order. Local validation failures have no wire timestamp.
    pub fn post_send_traced(
        &mut self,
        memory: &mut Registry,
        wrs: &[WorkRequest],
        depth: usize,
        mut completed: impl FnMut(&TimedCompletion),
    ) -> io::Result<Vec<TimedCompletion>> {
        if !(1..=MAX_INFLIGHT).contains(&depth) {
            return Err(ErrorKind::InvalidInput.into());
        }
        if self.closed || self.client.is_closed() {
            return Err(ErrorKind::BrokenPipe.into());
        }
        let mut out = Vec::with_capacity(wrs.len());
        let mut records = Vec::with_capacity(wrs.len());
        let mut slots = Vec::with_capacity(wrs.len());
        for (i, &wr) in wrs.iter().enumerate() {
            let sg = Sge {
                lkey: wr.lkey,
                offset: wr.local_offset,
                len: wr.len,
            };
            let result = Prepared::new(memory, wr, sg);
            let status = match result {
                Ok(p) => {
                    records.push(p);
                    slots.push((i, sg));
                    Status::Success
                }
                Err(s) => s,
            };
            out.push(TimedCompletion {
                completion: completion(wr, status),
                elapsed: Duration::ZERO,
            });
        }
        if !records.is_empty() {
            let rx = self.client.enqueue(
                self.id,
                Requests::Independent(records, depth),
                slots.len().min(depth),
            )?;
            for (i, sg) in slots {
                let (sent, reply) = self.client.next(&rx)?;
                let wr = wrs[i];
                let result = response(&reply).and_then(|data| scatter(memory, wr, &[sg], data));
                out[i] = TimedCompletion {
                    completion: completion(wr, status(result)?),
                    elapsed: sent.elapsed(),
                };
                completed(&out[i]);
            }
        }
        Ok(out)
    }

    /// Snapshot all inputs, send one ordered multi-WR transaction on this QP,
    /// then scatter successful results in issue order. Each WR uses its own
    /// single local SGE. Do not depend on earlier local outputs within a list.
    pub fn post_send_batch(
        &mut self,
        memory: &mut Registry,
        wrs: &[WorkRequest],
    ) -> io::Result<Vec<WorkCompletion>> {
        if wrs.len() > DEPTH {
            return Err(ErrorKind::InvalidInput.into());
        }
        let mut out = Vec::with_capacity(wrs.len());
        let mut slots = Vec::with_capacity(wrs.len());
        let mut p = vec![BATCH, 0];
        let mut reply_len = 2;
        for (i, &wr) in wrs.iter().enumerate() {
            let s = Sge {
                lkey: wr.lkey,
                offset: wr.local_offset,
                len: wr.len,
            };
            let status = match encode(memory, wr, std::slice::from_ref(&s)) {
                Err(e) => e,
                Ok(record) => {
                    reply_len += 5 + if wr.opcode.returns_data() {
                        wr.len as usize
                    } else {
                        0
                    };
                    if p.len() + 4 + record.len() > MAX_MESSAGE || reply_len > MAX_MESSAGE {
                        return Err(ErrorKind::InvalidInput.into());
                    }
                    append_record(&mut p, &record);
                    slots.push((i, s));
                    Status::Success
                }
            };
            out.push(completion(wr, status));
        }
        if !slots.is_empty() {
            p[1] = slots.len() as u8;
            let reply = self.call(p)?;
            let records = split_batch(&reply).map_err(|_| ErrorKind::InvalidData)?;
            if records.len() != slots.len() {
                return Err(ErrorKind::InvalidData.into());
            }
            for ((i, s), record) in slots.into_iter().zip(records) {
                let wr = wrs[i];
                let result =
                    response(record).and_then(|payload| scatter(memory, wr, &[s], payload));
                out[i] = completion(wr, status(result)?);
            }
        }
        Ok(out)
    }

    /// The SGE list replaces the single lkey/local_offset fields. Its total
    /// must match wr.len. A transport error invalidates the entire session.
    pub fn submit(
        &mut self,
        memory: &mut Registry,
        wr: WorkRequest,
        sg: &[Sge],
    ) -> io::Result<WorkCompletion> {
        let outcome = (|| -> Result<()> {
            let p = encode(memory, wr, sg)?;
            let reply = self.call(p)?;
            scatter(memory, wr, sg, &reply[1..])
        })();
        Ok(completion(wr, status(outcome)?))
    }
}

pub(super) struct Prepared {
    wr: WorkRequest,
    input: Option<ReadSnapshot>,
}

impl Prepared {
    fn new(memory: &Registry, wr: WorkRequest, sg: Sge) -> std::result::Result<Self, Status> {
        if wr.opcode == Opcode::Recv {
            return Err(Status::BadOpcode);
        }
        let input = if wr.opcode.returns_data() {
            memory.validate(&[sg], wr.opcode)?;
            None
        } else {
            Some(memory.snapshot(sg)?)
        };
        Ok(Self { wr, input })
    }
    /// A read/atomic request has no inline payload. For write-like requests
    /// conservatively include the longest header in the fragment budget.
    pub(super) fn fits_one_fragment(&self) -> bool {
        self.input.is_none() || self.wr.len as usize <= wire::CHUNK - 37
    }

    pub(super) fn encode(self) -> Vec<u8> {
        let mut p = encode_header(self.wr);
        if let Some(input) = self.input {
            p.extend_from_slice(input.as_ref());
        }
        p
    }
}

pub(super) fn encode(
    memory: &Registry,
    wr: WorkRequest,
    sg: &[Sge],
) -> std::result::Result<Vec<u8>, Status> {
    if wr.opcode == Opcode::Recv {
        return Err(Status::BadOpcode);
    }
    let len = memory.validate(sg, wr.opcode)?;
    if len != wr.len as usize {
        return Err(Status::LocalLengthErr);
    }
    let mut p = encode_header(wr);
    if !wr.opcode.returns_data() {
        p.extend_from_slice(&memory.gather(sg)?);
    }
    Ok(p)
}

fn encode_header(wr: WorkRequest) -> Vec<u8> {
    let mut p = Vec::with_capacity(
        37 + if wr.opcode.returns_data() {
            0
        } else {
            wr.len as usize
        },
    );
    p.push(wr.opcode as u8);
    p.extend_from_slice(&wr.rkey.to_be_bytes());
    p.extend_from_slice(&wr.remote_offset.to_be_bytes());
    p.extend_from_slice(&wr.len.to_be_bytes());
    p.extend_from_slice(&wr.immediate.to_be_bytes());
    if wr.opcode.is_atomic() {
        p.extend_from_slice(&wr.compare_add.to_be_bytes());
        p.extend_from_slice(&wr.swap.to_be_bytes());
    }
    p
}

fn scatter(memory: &mut Registry, wr: WorkRequest, sg: &[Sge], data: &[u8]) -> Result<()> {
    if data.len()
        != if wr.opcode.returns_data() {
            wr.len as usize
        } else {
            0
        }
    {
        return Err(Error::from(ErrorKind::InvalidData).into());
    }
    if wr.opcode.returns_data() {
        memory.scatter(sg, data)?;
    }
    Ok(())
}

fn status(outcome: Result<()>) -> io::Result<Status> {
    match outcome {
        Ok(()) => Ok(Status::Success),
        Err(Fault::Work(s)) => Ok(s),
        Err(Fault::Transport(e)) => Err(e),
    }
}

fn completion(wr: WorkRequest, status: Status) -> WorkCompletion {
    WorkCompletion {
        id: wr.id,
        opcode: wr.opcode,
        status,
        bytes: if status == Status::Success { wr.len } else { 0 },
        immediate: None,
    }
}
