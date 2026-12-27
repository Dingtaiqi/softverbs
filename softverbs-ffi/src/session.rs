//! One caller at a time mutates an SRD2 client and its local registry.
//! Distinct contexts progress independently, including during shutdown.
use crate::{ARG, HANDLE, IO, Id, PANIC, Result, Sge, Wc, Wr, catch, cq::Cq, next_id};
use soft_rdma_core::{
    Access, MemoryRegion, Opcode, Status, WorkCompletion, WorkRequest,
    verbs::{MAX_QPS, Registry, Sge as LocalSge},
};
use soft_rdma_net::v2::{self, Client, Fault, Queue, RemoteSge};
use soft_rdma_shm::Channel;
use std::{
    collections::HashMap,
    io, process,
    sync::{Arc, LazyLock, Mutex},
    thread::{Builder, JoinHandle},
    time::{SystemTime, UNIX_EPOCH},
};

type Peer = JoinHandle<io::Result<v2::Stats>>;
type Cqs = HashMap<Id, Arc<Cq>>;
struct Context {
    session: Mutex<Option<Session>>,
    cqs: Mutex<Cqs>,
}
static CONTEXTS: LazyLock<Mutex<HashMap<Id, Arc<Context>>>> = LazyLock::new(Mutex::default);

fn context(id: Id) -> Result<Arc<Context>> {
    CONTEXTS.lock().unwrap().get(&id).cloned().ok_or(HANDLE)
}

pub fn cq(ctx: Id, id: Id) -> Result<Arc<Cq>> {
    context(ctx)?
        .cqs
        .lock()
        .unwrap()
        .get(&id)
        .cloned()
        .ok_or(HANDLE)
}

impl Context {
    fn retire(&self, reason: i32) {
        for (_, cq) in self.cqs.lock().unwrap_or_else(|e| e.into_inner()).drain() {
            cq.stop(reason);
        }
    }
}

pub fn open(name: Option<&str>) -> Result<Id> {
    let id = next_id()?;
    let memory = Registry::default();
    let (channel, server) = if let Some(name) = name {
        (Channel::open(name).map_err(|_| IO)?, None)
    } else {
        let stamp = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_nanos();
        let name = format!("ffi_{}_{}_{}", process::id(), id, stamp);
        let server = Channel::create(&name).map_err(|_| IO)?;
        let client = Channel::open(&name).map_err(|_| IO)?;
        let thread = Builder::new()
            .name("sv-peer".into())
            .spawn(move || v2::serve(server, Access::ALL))
            .map_err(|_| IO)?;
        (client, Some(thread))
    };
    let client = match Client::connect(channel) {
        Ok(client) => client,
        Err(_) => {
            if let Some(t) = server {
                let _ = t.join();
            }
            return Err(IO);
        }
    };
    let session = Session {
        client,
        server,
        memory,
        local: HashMap::new(),
        remote: HashMap::new(),
        qps: HashMap::new(),
    };
    CONTEXTS.lock().unwrap().insert(
        id,
        Arc::new(Context {
            session: Mutex::new(Some(session)),
            cqs: Mutex::default(),
        }),
    );
    Ok(id)
}

pub fn serve(name: &str, access: Access) -> Result<()> {
    let channel = Channel::create(name).map_err(|_| IO)?;
    v2::serve(channel, access).map(|_| ()).map_err(|_| IO)
}

pub fn close(id: Id) -> Result<()> {
    let ctx = CONTEXTS.lock().unwrap().remove(&id).ok_or(HANDLE)?;
    let mut guard = ctx.session.lock().unwrap_or_else(|e| e.into_inner());
    let session = guard.take();
    ctx.retire(HANDLE);
    drop(guard);
    if let Some(s) = session {
        s.finish()?;
    }
    Ok(())
}

pub fn with<T>(id: Id, call: impl FnOnce(&mut Session, &Mutex<Cqs>) -> Result<T>) -> Result<T> {
    let ctx = context(id)?;
    let mut guard = ctx.session.lock().unwrap();
    let session = guard.as_mut().ok_or(HANDLE)?;
    let result = catch(|| call(session, &ctx.cqs));
    if let Err(code @ (IO | PANIC)) = result {
        // An indeterminate transaction must never be retried in this session.
        ctx.retire(code);
        if let Some(session) = guard.take() {
            let _ = session.finish();
        }
    }
    result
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
}

pub struct Session {
    client: Client,
    server: Option<Peer>,
    memory: Registry,
    local: HashMap<Id, MemoryRegion>,
    remote: HashMap<Id, u32>,
    qps: HashMap<Id, Qp>,
}

impl Session {
    fn finish(mut self) -> Result<()> {
        self.qps.clear();
        let client = self.client.finish();
        if let Some(server) = self.server {
            server.join().map_err(|_| PANIC)?.map_err(|_| IO)?;
        }
        client.map(|_| ()).map_err(|_| IO)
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

    pub fn create_cq(&self, cqs: &Mutex<Cqs>, depth: u32) -> Result<Id> {
        if !(1..=4096).contains(&depth) {
            return Err(ARG);
        }
        let mut cqs = cqs.lock().unwrap();
        if cqs.len() >= 2 * MAX_QPS {
            return Err(Status::QueueFull as i32);
        }
        let id = next_id()?;
        cqs.insert(id, Arc::new(Cq::new(depth as usize)));
        Ok(id)
    }

    pub fn destroy_cq(&self, cqs: &Mutex<Cqs>, id: Id) -> Result<()> {
        let mut cqs = cqs.lock().unwrap();
        let cq = cqs.get(&id).ok_or(HANDLE)?;
        if self
            .qps
            .values()
            .any(|q| Arc::ptr_eq(&q.tx, cq) || Arc::ptr_eq(&q.rx, cq))
        {
            return Err(Status::InvalidState as i32);
        }
        cq.stop(HANDLE);
        cqs.remove(&id);
        Ok(())
    }

    pub fn create_qp(&mut self, cqs: &Mutex<Cqs>, tx: Id, rx: Id) -> Result<Id> {
        let (tx, rx) = {
            let cqs = cqs.lock().unwrap();
            (
                cqs.get(&tx).ok_or(HANDLE)?.clone(),
                cqs.get(&rx).ok_or(HANDLE)?.clone(),
            )
        };
        let id = next_id()?;
        let queue = self.client.open().map_err(fault)?;
        self.qps.insert(
            id,
            Qp {
                queue,
                tx,
                rx,
                posted: 0,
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
        let potential = q
            .posted
            .min(requests.iter().filter(|w| two_sided(w.opcode)).count());
        if Arc::ptr_eq(&q.tx, &q.rx) {
            q.tx.reserve(wrs.len() + potential)?;
        } else {
            q.tx.reserve(wrs.len())?;
            q.rx.reserve(potential)?;
        }
        let tx = if let Some(list) = list {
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
        q.posted -= count;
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
        Ok(())
    }
}
