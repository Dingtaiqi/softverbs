//! One caller at a time mutates an SRD2 client and its local registry.
//! Distinct contexts progress independently, including during shutdown.
use crate::{ARG, HANDLE, IO, Id, PANIC, Result, Sge, Wc, Wr, catch, cq::Cq, next_id};
use crate::{
    metrics::Snapshot,
    transport::{Params, Peer},
};
use soft_rdma_core::{
    Access, MemoryRegion, Opcode, Status, WorkCompletion, WorkRequest,
    verbs::{MAX_QPS, Registry, Sge as LocalSge},
};
use soft_rdma_net::v2::{Client, Fault, Queue, RemoteSge};
use std::{
    collections::HashMap,
    io,
    sync::{Arc, LazyLock, Mutex},
};

use crate::{events::Channel, srq::Limit};
use std::{
    sync::mpsc::{self, SyncSender},
    thread::{self, JoinHandle},
};

#[derive(Default)]
pub(crate) struct Resources {
    cqs: Mutex<HashMap<Id, Arc<Cq>>>,
    channels: Mutex<HashMap<Id, Arc<Channel>>>,
    limits: Mutex<HashMap<Id, Arc<Limit>>>,
}

impl Resources {
    pub fn create_channel(&self, session: &Session) -> Result<Id> {
        let mut channels = self.channels.lock().unwrap();
        if channels.len() >= 2 * MAX_QPS {
            return Err(Status::QueueFull as i32);
        }
        let id = next_id()?;
        channels.insert(id, Arc::new(Channel::new(&session.client)));
        Ok(id)
    }

    pub fn destroy_channel(&self, id: Id) -> Result<()> {
        let mut channels = self.channels.lock().unwrap();
        channels.get(&id).ok_or(HANDLE)?.destroy()?;
        channels.remove(&id);
        Ok(())
    }

    fn channel(&self, id: Id) -> Result<Arc<Channel>> {
        self.channels
            .lock()
            .unwrap()
            .get(&id)
            .cloned()
            .ok_or(HANDLE)
    }
}
pub fn channel(ctx: Id, id: Id) -> Result<Arc<Channel>> {
    context(ctx)?.resources.channel(id)
}

struct Submission {
    context: Arc<Context>,
    qp: Id,
    wrs: Vec<Wr>,
    depth: usize,
    admission: SyncSender<Result<()>>,
}

struct Worker {
    sender: SyncSender<Submission>,
    thread: JoinHandle<()>,
}

impl Worker {
    fn start() -> Result<Self> {
        let (sender, tasks) = mpsc::sync_channel::<Submission>(1);
        let thread = thread::Builder::new()
            .name("sv-submit".into())
            .spawn(move || {
                while let Ok(task) = tasks.recv() {
                    let result = task.context.run(|s, _| {
                        s.submit(
                            task.qp,
                            &task.wrs,
                            None,
                            Some(task.depth),
                            Some(&task.admission),
                        )
                    });
                    if let Err(code) = result {
                        // A post-admission failure is observed by CQ/event waiters.
                        // Never replace an admission result or block on its caller.
                        let _ = task.admission.try_send(Err(code));
                    }
                }
            })
            .map_err(|_| IO)?;
        Ok(Self { sender, thread })
    }
}

#[derive(Default)]
struct Progress {
    closed: bool,
    worker: Option<Worker>,
}

struct Context {
    session: Mutex<Option<Session>>,
    resources: Resources,
    progress: Mutex<Progress>,
    terminal: Mutex<Option<String>>,
}
static CONTEXTS: LazyLock<Mutex<HashMap<Id, Arc<Context>>>> = LazyLock::new(Mutex::default);

fn context(id: Id) -> Result<Arc<Context>> {
    CONTEXTS.lock().unwrap().get(&id).cloned().ok_or(HANDLE)
}

pub fn limit(ctx: Id, id: Id) -> Result<Arc<Limit>> {
    context(ctx)?
        .resources
        .limits
        .lock()
        .unwrap()
        .get(&id)
        .cloned()
        .ok_or(HANDLE)
}

pub fn cq(ctx: Id, id: Id) -> Result<Arc<Cq>> {
    context(ctx)?
        .resources
        .cqs
        .lock()
        .unwrap()
        .get(&id)
        .cloned()
        .ok_or(HANDLE)
}

impl Context {
    fn retire(&self, reason: i32) {
        for (_, limit) in self
            .resources
            .limits
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .drain()
        {
            limit.stop(reason);
        }
        for (_, channel) in self
            .resources
            .channels
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .drain()
        {
            channel.stop(reason);
        }
        for (_, cq) in self
            .resources
            .cqs
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .drain()
        {
            cq.stop(reason);
        }
    }
}

pub fn open(name: Option<&str>) -> Result<Id> {
    connect(&Params::shm(name)?)
}

pub fn connect(params: &Params) -> Result<Id> {
    let id = next_id()?;
    let memory = Registry::default();
    let (client, server) = params.connect()?;
    let session = Session {
        client,
        server,
        memory,
        local: HashMap::new(),
        remote: HashMap::new(),
        qps: HashMap::new(),
        srqs: HashMap::new(),
        async_admitted: 0,
        async_completed: 0,
        mode: params.config(),
    };
    CONTEXTS.lock().unwrap().insert(
        id,
        Arc::new(Context {
            session: Mutex::new(Some(session)),
            resources: Resources::default(),
            progress: Mutex::default(),
            terminal: Mutex::default(),
        }),
    );
    Ok(id)
}

pub fn serve(name: &str, access: Access) -> Result<()> {
    Params::shm(Some(name))?.serve(access)
}

pub fn close(id: Id) -> Result<()> {
    let ctx = CONTEXTS.lock().unwrap().remove(&id).ok_or(HANDLE)?;
    // Stop admission before joining the worker. All accepted work runs to
    // completion while the transport and CQ subscriptions are still live.
    let worker = {
        let mut progress = ctx.progress.lock().unwrap_or_else(|e| e.into_inner());
        progress.closed = true;
        progress.worker.take()
    };
    let failed = worker.is_some_and(|worker| {
        drop(worker.sender);
        worker.thread.join().is_err()
    });
    let mut guard = ctx.session.lock().unwrap_or_else(|e| e.into_inner());
    let session = guard.take();
    ctx.retire(HANDLE);
    drop(guard);
    if let Some(s) = session {
        s.finish(HANDLE)?;
    }
    if failed {
        return Err(PANIC);
    }
    Ok(())
}

pub fn submit_async(ctx: Id, qp: Id, wrs: &[Wr], depth: usize) -> Result<()> {
    let context = context(ctx)?;
    let (admission, result) = mpsc::sync_channel(1);
    {
        let mut progress = context.progress.lock().unwrap();
        if progress.closed {
            return Err(HANDLE);
        }
        if progress.worker.is_none() {
            progress.worker = Some(Worker::start()?);
        }
        progress
            .worker
            .as_ref()
            .unwrap()
            .sender
            .send(Submission {
                context: context.clone(),
                qp,
                wrs: wrs.to_vec(),
                depth,
                admission,
            })
            .map_err(|_| IO)?;
    }
    // The worker has validated every descriptor and reserved the required
    // CQ capacity. Mutations to MRs and QPs remain serialized until publish.
    result.recv().map_err(|_| IO)?
}

pub fn trace(id: Id) -> Result<String> {
    let ctx = context(id)?;
    let guard = ctx.session.lock().unwrap();
    if let Some(s) = guard.as_ref() {
        Ok(s.trace(&ctx.resources, None))
    } else {
        ctx.terminal.lock().unwrap().clone().ok_or(HANDLE)
    }
}

pub fn with<T>(id: Id, call: impl FnOnce(&mut Session, &Resources) -> Result<T>) -> Result<T> {
    context(id)?.run(call)
}

impl Context {
    fn run<T>(&self, call: impl FnOnce(&mut Session, &Resources) -> Result<T>) -> Result<T> {
        let mut guard = self.session.lock().unwrap();
        let session = guard.as_mut().ok_or(HANDLE)?;
        let result = catch(|| call(session, &self.resources));
        if let Err(code @ (IO | PANIC)) = result {
            // An indeterminate transaction must never be retried in this session.
            self.retire(code);
            if let Some(session) = guard.take() {
                if code == IO {
                    *self.terminal.lock().unwrap() =
                        Some(session.trace(&self.resources, Some(code)));
                }
                let _ = session.finish(code);
            }
        }
        result
    }
}

fn fault(e: Fault) -> i32 {
    match e {
        Fault::Work(status) => status as i32,
        Fault::Transport(_) => IO,
    }
}

struct Qp {
    queue: Queue,
    tx: Arc<Cq>,
    rx: Arc<Cq>,
    posted: usize,
    srq: Option<Id>,
}

struct Srq {
    remote: u32,
    posted: usize,
    limit: Arc<Limit>,
}

pub struct Session {
    client: Client,
    server: Option<Peer>,
    memory: Registry,
    local: HashMap<Id, MemoryRegion>,
    remote: HashMap<Id, u32>,
    qps: HashMap<Id, Qp>,
    srqs: HashMap<Id, Srq>,
    async_admitted: u64,
    async_completed: u64,
    mode: soft_rdma_net::v2::CcMode,
}

impl Session {
    pub fn metrics(&self, qp: Id) -> Result<Snapshot> {
        if qp == 0 {
            return Ok(self.client.metrics().into());
        }
        Ok(self.qps.get(&qp).ok_or(HANDLE)?.queue.metrics().into())
    }

    fn trace(&self, resources: &Resources, error: Option<i32>) -> String {
        let cqs = resources.cqs.lock().unwrap();
        let channels = resources.channels.lock().unwrap();
        let mut cq_pending = 0;
        let mut published = 0u64;
        let mut batch_polls = 0u64;
        for cq in cqs.values() {
            let (n, p, b) = cq.counters();
            cq_pending += n;
            published = published.saturating_add(p);
            batch_polls = batch_polls.saturating_add(b);
        }
        let mut events_pending = 0;
        let mut delivered = 0u64;
        let mut unacked = 0u64;
        for ch in channels.values() {
            let (n, d, u) = ch.counters();
            events_pending += n;
            delivered = delivered.saturating_add(d);
            unacked = unacked.saturating_add(u);
        }
        let pending = self.qps.values().map(|q| q.posted).sum::<usize>()
            + self.srqs.values().map(|s| s.posted).sum::<usize>();
        let active = usize::from(error.is_none());
        let retired = pending * (1 - active);
        let failed = if error.is_some() {
            self.async_admitted - self.async_completed
        } else {
            0
        };
        format!(
            concat!(
                r#"{{"version":1,"error":{},"cc":"{:?}","qps":{},"srqs":{},"cqs":{},"channels":{},"mrs":{},"#,
                r#""posted_receives":{},"retired_receives":{},"cq_pending":{},"cq_published":{},"batch_polls":{},"#,
                r#""events_pending":{},"events_delivered":{},"events_unacked":{},"#,
                r#""async_admitted":{},"async_completed":{},"async_aborted":{},"transport":{}}}"#
            ),
            error.unwrap_or(0),
            self.mode,
            self.qps.len() * active,
            self.srqs.len() * active,
            cqs.len(),
            channels.len(),
            (self.remote.len() + self.local.len()) * active,
            pending * active,
            retired,
            cq_pending,
            published,
            batch_polls,
            events_pending,
            delivered,
            unacked,
            self.async_admitted,
            self.async_completed,
            failed,
            self.client.metrics().to_json()
        )
    }

    fn drain(&mut self) -> Result<()> {
        for q in self.qps.values_mut() {
            if q.posted > 0 {
                match q.queue.flush_receives() {
                    Ok(n) if n == q.posted => q.posted = 0,
                    // Older responders support only whole-session FIN.
                    Err(Fault::Work(Status::BadOpcode)) => return Ok(()),
                    _ => return Err(IO),
                }
            }
            q.queue.close().map_err(fault)?;
        }
        for s in self.srqs.values() {
            self.client.destroy_srq(s.remote).map_err(fault)?;
        }
        for &key in self.remote.values() {
            self.client.deregister(key).map_err(fault)?;
        }
        Ok(())
    }

    fn finish(mut self, reason: i32) -> Result<()> {
        let drain = if reason == HANDLE && !self.client.is_closed() {
            self.drain()
        } else {
            Ok(())
        };
        self.qps.clear();
        self.srqs.clear();
        let client = self.client.finish();
        if let Some(server) = self.server {
            server.join().map_err(|_| PANIC)?.map_err(|_| IO)?;
        }
        client.map(|_| ()).map_err(|_| IO)?;
        drain
    }

    pub fn register(&mut self, len: u32, access: Access, peer: bool) -> Result<Id> {
        let id = next_id()?;
        if peer {
            let mr = self.client.register(len, access).map_err(fault)?;
            self.remote.insert(id, mr.rkey);
        } else {
            let mr = self.memory.register(len, access).map_err(|e| e as i32)?;
            self.local.insert(id, mr);
        }
        Ok(id)
    }

    pub fn deregister(&mut self, id: Id) -> Result<()> {
        if let Some(&mr) = self.local.get(&id) {
            self.memory.deregister(mr).map_err(|e| e as i32)?;
            self.local.remove(&id);
        } else {
            let key = *self.remote.get(&id).ok_or(HANDLE)?;
            self.client.deregister(key).map_err(fault)?;
            self.remote.remove(&id);
        }
        Ok(())
    }

    pub fn write(&mut self, id: Id, offset: u64, bytes: &[u8]) -> Result<()> {
        let sg = self
            .local
            .get(&id)
            .ok_or(HANDLE)?
            .sge(offset, bytes.len() as u32);
        self.memory.scatter(&[sg], bytes).map_err(|e| e as i32)
    }

    pub fn read(&self, id: Id, offset: u64, len: u32) -> Result<Vec<u8>> {
        let sg = self.local.get(&id).ok_or(HANDLE)?.sge(offset, len);
        self.memory.gather(&[sg]).map_err(|e| e as i32)
    }

    pub fn create_cq(&self, resources: &Resources, depth: u32) -> Result<Id> {
        self.create_cq_ex(resources, depth, None)
    }
    pub fn create_cq_ex(
        &self,
        resources: &Resources,
        depth: u32,
        subscription: Option<(Id, u64)>,
    ) -> Result<Id> {
        if !(1..=4096).contains(&depth) {
            return Err(ARG);
        }
        let mut cqs = resources.cqs.lock().unwrap();
        if cqs.len() >= 2 * MAX_QPS {
            return Err(Status::QueueFull as i32);
        }
        let id = next_id()?;
        let binding = subscription
            .map(|(ch, cookie)| resources.channel(ch)?.subscribe(id, cookie))
            .transpose()?;
        cqs.insert(id, Arc::new(Cq::new(depth as usize, binding)));
        Ok(id)
    }

    pub fn destroy_cq(&self, resources: &Resources, id: Id) -> Result<()> {
        let mut cqs = resources.cqs.lock().unwrap();
        let cq = cqs.get(&id).ok_or(HANDLE)?;
        if self
            .qps
            .values()
            .any(|q| Arc::ptr_eq(&q.tx, cq) || Arc::ptr_eq(&q.rx, cq))
        {
            return Err(Status::InvalidState as i32);
        }
        cq.detach()?;
        cq.stop(HANDLE);
        cqs.remove(&id);
        Ok(())
    }

    pub fn create_srq(&mut self, resources: &Resources, depth: u32, limit: u32) -> Result<Id> {
        if !(1..=soft_rdma_core::verbs::DEPTH as u32).contains(&depth) || limit > depth {
            return Err(ARG);
        }
        let id = next_id()?;
        let remote = self.client.create_srq(depth, limit).map_err(fault)?;
        let event = Arc::new(Limit::new(&self.client, limit));
        resources.limits.lock().unwrap().insert(id, event.clone());
        self.srqs.insert(
            id,
            Srq {
                remote,
                posted: 0,
                limit: event,
            },
        );
        Ok(id)
    }

    pub fn modify_srq(&self, id: Id, limit: u32) -> Result<()> {
        let srq = self.srqs.get(&id).ok_or(HANDLE)?;
        self.client.modify_srq(srq.remote, limit).map_err(fault)?;
        srq.limit.modify(limit);
        Ok(())
    }

    pub fn post_srq(&mut self, id: Id, wr: &Wr) -> Result<()> {
        if wr.reserved != 0 {
            return Err(ARG);
        }
        if wr.opcode != Opcode::Recv as u32 {
            return Err(Status::BadOpcode as i32);
        }
        let sg = self.remote_sge(wr.remote_mr, wr.remote_offset, wr.len);
        let s = self.srqs.get_mut(&id).ok_or(HANDLE)?;
        self.client
            .post_srq_receive(s.remote, wr.wr_id, &[sg])
            .map_err(fault)?;
        s.posted += 1;
        Ok(())
    }

    pub fn destroy_srq(&mut self, resources: &Resources, id: Id) -> Result<()> {
        let s = self.srqs.get(&id).ok_or(HANDLE)?;
        if self.qps.values().any(|q| q.srq == Some(id)) {
            return Err(Status::InvalidState as i32);
        }
        self.client.destroy_srq(s.remote).map_err(fault)?;
        s.limit.stop(HANDLE);
        resources.limits.lock().unwrap().remove(&id);
        self.srqs.remove(&id);
        Ok(())
    }

    pub fn create_qp(&mut self, resources: &Resources, tx: Id, rx: Id) -> Result<Id> {
        self.create_qp_with(resources, tx, rx, None)
    }

    pub fn create_qp_with(
        &mut self,
        resources: &Resources,
        tx: Id,
        rx: Id,
        srq: Option<Id>,
    ) -> Result<Id> {
        let (tx, rx) = {
            let cqs = resources.cqs.lock().unwrap();
            (
                cqs.get(&tx).ok_or(HANDLE)?.clone(),
                cqs.get(&rx).ok_or(HANDLE)?.clone(),
            )
        };
        let id = next_id()?;
        let queue = match srq {
            Some(key) => self
                .client
                .open_srq(self.srqs.get(&key).ok_or(HANDLE)?.remote),
            None => self.client.open(),
        }
        .map_err(fault)?;
        self.qps.insert(
            id,
            Qp {
                queue,
                tx,
                rx,
                posted: 0,
                srq,
            },
        );
        Ok(id)
    }

    pub fn destroy_qp(&mut self, id: Id) -> Result<()> {
        let q = self.qps.get_mut(&id).ok_or(HANDLE)?;
        if q.posted != 0 || q.tx.contains(id) || q.rx.contains(id) {
            return Err(Status::InvalidState as i32);
        }
        q.queue.close().map_err(fault)?;
        self.qps.remove(&id);
        Ok(())
    }

    fn local_sge(&self, mr: Id, offset: u64, len: u32) -> LocalSge {
        let lkey = self.local.get(&mr).map_or(0, |m| m.lkey());
        LocalSge { lkey, offset, len }
    }

    fn remote_sge(&self, mr: Id, offset: u64, len: u32) -> RemoteSge {
        let rkey = self.remote.get(&mr).copied().unwrap_or(0);
        RemoteSge { rkey, offset, len }
    }

    pub fn recv(&mut self, id: Id, wrs: &[Wr]) -> Result<()> {
        let mut entries = Vec::with_capacity(wrs.len());
        for w in wrs {
            if w.reserved != 0 {
                return Err(ARG);
            }
            if w.opcode != Opcode::Recv as u32 {
                return Err(Status::BadOpcode as i32);
            }
            entries.push((
                w.wr_id,
                self.remote_sge(w.remote_mr, w.remote_offset, w.len),
            ));
        }
        let q = self.qps.get_mut(&id).ok_or(HANDLE)?;
        q.queue.post_recv_batch(&entries).map_err(fault)?;
        q.posted += entries.len();
        Ok(())
    }

    pub fn recvv(&mut self, id: Id, wr_id: u64, list: &[Sge]) -> Result<()> {
        let sg: Vec<_> = list
            .iter()
            .map(|s| self.remote_sge(s.mr, s.offset, s.len))
            .collect();
        let q = self.qps.get_mut(&id).ok_or(HANDLE)?;
        q.queue.post_receive(wr_id, &sg).map_err(fault)?;
        q.posted += 1;
        Ok(())
    }

    fn request(&self, w: &Wr) -> Result<WorkRequest> {
        if w.reserved != 0 {
            return Err(ARG);
        }
        let opcode = match w.opcode {
            1 => Opcode::Send,
            3 => Opcode::RdmaWrite,
            4 => Opcode::RdmaWriteWithImm,
            5 => Opcode::RdmaRead,
            14 => Opcode::AtomicCmpAndSwp,
            15 => Opcode::AtomicFetchAndAdd,
            _ => return Err(Status::BadOpcode as i32),
        };
        Ok(WorkRequest {
            id: w.wr_id,
            opcode,
            len: w.len,
            lkey: self.local_sge(w.local_mr, w.local_offset, w.len).lkey,
            local_offset: w.local_offset,
            rkey: self.remote_sge(w.remote_mr, w.remote_offset, w.len).rkey,
            remote_offset: w.remote_offset,
            immediate: w.immediate,
            compare_add: w.compare_add,
            swap: w.swap,
        })
    }

    pub fn send(&mut self, id: Id, wrs: &[Wr], list: Option<&[Sge]>) -> Result<()> {
        self.submit(id, wrs, list, None, None)
    }

    pub fn send_sliding(&mut self, id: Id, wrs: &[Wr], depth: usize) -> Result<()> {
        self.submit(id, wrs, None, Some(depth), None)
    }

    fn submit(
        &mut self,
        id: Id,
        wrs: &[Wr],
        list: Option<&[Sge]>,
        depth: Option<usize>,
        admission: Option<&SyncSender<Result<()>>>,
    ) -> Result<()> {
        let requests = wrs
            .iter()
            .map(|w| self.request(w))
            .collect::<Result<Vec<_>>>()?;
        let list = list.map(|l| {
            l.iter()
                .map(|s| self.local_sge(s.mr, s.offset, s.len))
                .collect::<Vec<_>>()
        });
        let q = self.qps.get_mut(&id).ok_or(HANDLE)?;
        let two_sided = |op| matches!(op, Opcode::Send | Opcode::RdmaWriteWithImm);
        let posted = q.srq.map_or(q.posted, |key| self.srqs[&key].posted);
        let potential = posted.min(requests.iter().filter(|w| two_sided(w.opcode)).count());
        if Arc::ptr_eq(&q.tx, &q.rx) {
            q.tx.reserve(wrs.len() + potential)?;
        } else {
            q.tx.reserve(wrs.len())?;
            q.rx.reserve(potential)?;
        }
        if let Some(ready) = admission {
            self.async_admitted = self.async_admitted.saturating_add(wrs.len() as u64);
            let _ = ready.send(Ok(()));
        }
        let tx = if let Some(depth) = depth {
            q.queue
                .post_send_sliding(&mut self.memory, &requests, depth)
                .map_err(|_| IO)?
                .into_iter()
                .map(|timed| timed.completion)
                .collect()
        } else if let Some(list) = list {
            vec![
                q.queue
                    .submit(&mut self.memory, requests[0], &list)
                    .map_err(|_| IO)?,
            ]
        } else {
            // SRD2 rejects oversize aggregate requests before transmitting.
            q.queue
                .post_send_batch(&mut self.memory, &requests)
                .map_err(|e| {
                    if e.kind() == io::ErrorKind::InvalidInput {
                        Status::LocalLengthErr as i32
                    } else {
                        IO
                    }
                })?
        };
        let count = tx
            .iter()
            .filter(|w| w.status == Status::Success && two_sided(w.opcode))
            .count();
        if count > potential {
            return Err(IO);
        }
        let rx = q.queue.poll_cq_batch(count).map_err(|_| IO)?;
        if rx.len() != count {
            return Err(IO);
        }
        if let Some(key) = q.srq {
            let srq = self.srqs.get_mut(&key).ok_or(IO)?;
            srq.posted -= count;
            srq.limit.consume(posted, srq.posted);
        } else {
            q.posted -= count;
        }
        let wc = |w: WorkCompletion| Wc {
            wr_id: w.id,
            qp: id,
            opcode: w.opcode as u32,
            status: w.status as i32,
            bytes: w.bytes,
            flags: u32::from(w.immediate.is_some()),
            immediate: w.immediate.unwrap_or(0),
            reserved: 0,
        };
        q.tx.publish(tx.into_iter().map(wc));
        if !rx.is_empty() {
            q.rx.publish(rx.into_iter().map(wc));
        }
        if admission.is_some() {
            self.async_completed = self.async_completed.saturating_add(wrs.len() as u64);
        }
        Ok(())
    }
}
