use super::*;
use std::result::Result as StdResult;

pub(super) const HELLO: u8 = 0;
pub(super) const FIN: u8 = 6;
pub(super) const REGISTER: u8 = 7;
pub(super) const REMOVE: u8 = 8;
pub(super) const OPEN: u8 = 9;
pub(super) const CLOSE: u8 = 10;
pub(super) const POST: u8 = 11;
pub(super) const POLL: u8 = 12;
pub(super) const PING: u8 = 13;

#[derive(Clone, Copy)]
pub struct RemoteSge {
    pub rkey: u32,
    pub offset: u64,
    pub len: u32,
}

pub(super) fn word(p: &[u8], i: usize) -> u32 {
    u32::from_be_bytes(p[i..i + 4].try_into().unwrap())
}
pub(super) fn long(p: &[u8], i: usize) -> u64 {
    u64::from_be_bytes(p[i..i + 8].try_into().unwrap())
}
pub(super) fn response(p: &[u8]) -> Result<&[u8]> {
    let err = match p.first() {
        Some(0) => return Ok(&p[1..]),
        Some(1) => Status::LocalAccessErr,
        Some(2) => Status::RemAccessErr,
        Some(3) => Status::InvalidState,
        Some(4) => Status::ReceiverNotReady,
        Some(5) => Status::LocalLengthErr,
        Some(6) => Status::QueueFull,
        Some(7) => Status::BadOpcode,
        _ => return Err(Error::from(ErrorKind::InvalidData).into()),
    };
    Err(err.into())
}

struct Server {
    verbs: Verbs,
    access: Access,
    lanes: HashMap<u32, Lane>,
    stats: Stats,
}

impl Server {
    fn execute(&mut self, qp: u32, p: &[u8]) -> StdResult<Vec<u8>, Status> {
        let mut answer = vec![0];
        let n = p.len();
        let v = &mut self.verbs;
        match (qp, p[0]) {
            (0, HELLO | FIN) if n == 1 => {}
            (HEART, PING) if n == 1 => {
                self.stats.heartbeats += 1;
            }
            (0, OPEN) if n == 1 => {
                let id = v.open()?;
                self.lanes.insert(id, Lane::default());
                answer.extend_from_slice(&id.to_be_bytes());
            }
            (0, CLOSE) if n == 5 => {
                let id = word(p, 1);
                v.close(id)?;
                self.lanes.remove(&id);
            }
            (0, REGISTER) if n == 9 => {
                let access = Access::from_bits(word(p, 5)).ok_or(Status::RemAccessErr)?;
                if !self.access.contains(access) {
                    return Err(Status::RemAccessErr);
                }
                let mr = v.register(word(p, 1), access)?;
                answer.extend_from_slice(&mr.rkey.to_be_bytes());
            }
            (0, REMOVE) if n == 5 => v.deregister(word(p, 1))?,
            (0 | HEART, _) => return Err(Status::BadOpcode),
            (_, POST) if (25..=9 + 16 * MAX_SGE).contains(&n) && (n - 9).is_multiple_of(16) => {
                let mut sg = Vec::new();
                for entry in p[9..].as_chunks::<16>().0 {
                    sg.push(v.receive_sge(word(entry, 0), long(entry, 4), word(entry, 12))?);
                }
                v.post_receive(qp, long(p, 1), sg)?;
            }
            (_, POLL) if n == 1 => {
                let wc = v.poll(qp)?;
                answer.extend_from_slice(&wc.id.to_be_bytes());
                answer.extend_from_slice(&wc.bytes.to_be_bytes());
                if let Some(imm) = wc.immediate {
                    answer.extend_from_slice(&imm.to_be_bytes());
                }
            }
            (_, 1 | 3..=5) if n >= 21 => {
                let opcode = match p[0] {
                    1 => Opcode::Send,
                    3 => Opcode::RdmaWrite,
                    4 => Opcode::RdmaWriteWithImm,
                    _ => Opcode::RdmaRead,
                };
                let wr = WorkRequest {
                    id: 0,
                    opcode,
                    lkey: 0,
                    local_offset: 0,
                    rkey: word(p, 1),
                    remote_offset: long(p, 5),
                    len: word(p, 13),
                    immediate: word(p, 17),
                    compare_add: 0,
                    swap: 0,
                };
                let result = v.execute(qp, wr, &p[21..])?;
                self.stats.operations += 1;
                if matches!(opcode, Opcode::Send | Opcode::RdmaWriteWithImm) {
                    self.stats.receives += 1;
                }
                answer.extend_from_slice(&result);
            }
            _ => return Err(Status::BadOpcode),
        }
        Ok(answer)
    }
}

/// Serve one session. The peer may provision bounded MRs and receive queues
/// within the supplied access ceiling. Only use on trusted transports.
pub fn serve(mut io: impl Transport, access: Access) -> io::Result<Stats> {
    let mut server = Server {
        verbs: Verbs::default(),
        access,
        stats: Stats::default(),
        lanes: HashMap::from([(0, Lane::default()), (HEART, Lane::default())]),
    };
    let mut epoch = 0;
    let mut last = Instant::now();
    let mut closing = false;
    let mut buf = [0u8; wire::PACKET + 1];
    loop {
        if closing && !server.lanes[&0].busy() {
            server.stats.remaining = server.verbs.allocated();
            return Ok(server.stats);
        }
        if last.elapsed()
            >= if epoch == 0 {
                Duration::from_secs(30)
            } else {
                IDLE
            }
        {
            return Err(Error::new(ErrorKind::TimedOut, "SRD2 session expired"));
        }
        let wait = tick(&mut server.lanes, &mut io, &mut server.stats)?;
        let Some((f, body)) = read_frame(&mut io, &mut buf, wait)? else {
            continue;
        };
        if f.reply {
            continue;
        }
        if epoch == 0 && !f.ack && f.qp == 0 && f.start == 0 && body == [HELLO] {
            epoch = f.epoch;
        }
        if epoch != f.epoch {
            continue;
        }
        let Some(lane) = server.lanes.get_mut(&f.qp) else {
            continue;
        };
        let packet = lane.accept(f, body, &mut io, &mut server.stats)?;
        last = Instant::now();
        let Some(p) = packet else {
            continue;
        };
        if closing {
            return Err(ErrorKind::InvalidData.into());
        }
        closing = f.qp == 0 && p == [FIN];
        let reply = server.execute(f.qp, &p).unwrap_or_else(|s| vec![s as u8]);
        server.lanes.get_mut(&f.qp).unwrap().start(
            epoch,
            f.qp,
            true,
            reply,
            &mut io,
            &mut server.stats,
        )?;
    }
}
