//! Connected datagram software RDMA. Single-flight requests, ACK on completion.
//! IPv4 only. Use on trusted networks. CRC32 detects accidental corruption.
#[cfg(windows)]
pub mod rio;
mod wire;

use soft_rdma_core::{Access, Device, Opcode, Status, WorkCompletion};
use std::{
    io::{self, Error, ErrorKind},
    net::{Ipv4Addr, SocketAddr, SocketAddrV4, UdpSocket},
    time::Duration,
};
use wire::{CLIENT, Frame, HEADER, Op, SERVER};
pub const MAX_PAYLOAD: usize = 16384;
pub const MAX_PACKET: usize = MAX_PAYLOAD + HEADER;

pub trait Datagram {
    fn send(&mut self, packet: &[u8]) -> io::Result<usize>;
    fn recv(&mut self, buffer: &mut [u8]) -> io::Result<usize>;
}

pub enum Socket {
    Udp(UdpSocket),
    #[cfg(windows)]
    Rio(Box<rio::Rio>),
}
impl Socket {
    pub fn bind(backend: &str, local: SocketAddrV4) -> io::Result<Self> {
        match backend {
            "udp" => {
                let sock = UdpSocket::bind(local)?;
                let timeout = Some(Duration::from_secs(3));
                sock.set_read_timeout(timeout)?;
                sock.set_write_timeout(timeout)?;
                Ok(Self::Udp(sock))
            }
            #[cfg(windows)]
            "rio" => Ok(Self::Rio(Box::new(rio::Rio::bind(local)?))),
            _ => Err(Error::new(
                ErrorKind::Unsupported,
                format!("unavailable backend {backend}"),
            )),
        }
    }
    pub fn local_addr(&self) -> io::Result<SocketAddrV4> {
        match self {
            Self::Udp(s) => match s.local_addr()? {
                SocketAddr::V4(a) => Ok(a),
                _ => Err(ErrorKind::InvalidInput.into()),
            },
            #[cfg(windows)]
            Self::Rio(s) => s.local_addr(),
        }
    }
    pub fn connect(&mut self, peer: SocketAddrV4) -> io::Result<()> {
        match self {
            Self::Udp(s) => s.connect(peer),
            #[cfg(windows)]
            Self::Rio(s) => s.connect(peer),
        }
    }
    pub fn server_timeout(&self) -> io::Result<()> {
        match self {
            Self::Udp(s) => s.set_read_timeout(Some(Duration::from_secs(30))),
            #[cfg(windows)]
            Self::Rio(_) => Ok(()),
        }
    }
    pub fn pair(backend: &str) -> io::Result<(Self, Self)> {
        let local = SocketAddrV4::new(Ipv4Addr::LOCALHOST, 0);
        let mut a = Self::bind(backend, local)?;
        let mut b = Self::bind(backend, local)?;
        a.connect(b.local_addr()?)?;
        b.connect(a.local_addr()?)?;
        Ok((a, b))
    }
}
impl Datagram for Socket {
    fn send(&mut self, packet: &[u8]) -> io::Result<usize> {
        match self {
            Self::Udp(s) => UdpSocket::send(s, packet),
            #[cfg(windows)]
            Self::Rio(s) => s.send(packet),
        }
    }
    fn recv(&mut self, buffer: &mut [u8]) -> io::Result<usize> {
        match self {
            Self::Udp(s) => UdpSocket::recv(s, buffer),
            #[cfg(windows)]
            Self::Rio(s) => s.recv(buffer),
        }
    }
}

fn transmit(socket: &mut impl Datagram, packet: &[u8]) -> io::Result<()> {
    if socket.send(packet)? != packet.len() {
        return Err(ErrorKind::WriteZero.into());
    }
    Ok(())
}

pub struct Client<D> {
    socket: D,
    psn: u32,
    key: u32,
    packet: Vec<u8>,
}

impl<D: Datagram> Client<D> {
    pub fn start(socket: D) -> io::Result<Self> {
        let mut c = Self {
            socket,
            psn: 0,
            key: 0,
            packet: vec![0; MAX_PACKET + 1],
        };
        let hello = c.exchange(Op::Hello, 0, 0, &mut [], 0)?;
        if hello.status != Status::Success || hello.key == 0 {
            return Err(ErrorKind::InvalidData.into());
        }
        c.key = hello.key;
        Ok(c)
    }
    pub fn rkey(&self) -> u32 {
        self.key
    }
    pub fn request(
        &mut self,
        op: Opcode,
        key: u32,
        offset: u64,
        bytes: &mut [u8],
        imm: u32,
    ) -> io::Result<Status> {
        let op = match op {
            Opcode::Send => Op::Send,
            Opcode::RdmaRead => Op::Read,
            Opcode::RdmaWrite => Op::Write,
            Opcode::RdmaWriteWithImm => Op::Immediate,
            Opcode::Recv => return Err(ErrorKind::InvalidInput.into()),
        };
        Ok(self.exchange(op, key, offset, bytes, imm)?.status)
    }
    pub fn finish(mut self) -> io::Result<()> {
        if self.exchange(Op::Close, 0, 0, &mut [], 0)?.status != Status::Success {
            return Err(ErrorKind::InvalidData.into());
        }
        Ok(())
    }
    fn exchange(
        &mut self,
        op: Op,
        key: u32,
        offset: u64,
        bytes: &mut [u8],
        imm: u32,
    ) -> io::Result<Frame> {
        if bytes.len() > MAX_PAYLOAD {
            return Err(ErrorKind::InvalidInput.into());
        }
        let req = Frame {
            op,
            qp: SERVER,
            status: Status::Success,
            psn: self.psn,
            key,
            offset,
            len: bytes.len() as u32,
            imm,
        };
        let payload = if op == Op::Read { &[][..] } else { &bytes[..] };
        let packet = req.encode(payload, &mut self.packet)?;
        transmit(&mut self.socket, packet)?;
        let n = self.socket.recv(&mut self.packet)?;
        let (ack, data) = Frame::decode(&self.packet[..n], CLIENT, self.psn)?;
        if ack.op != op
            || ack.len != req.len
            || ack.offset != offset
            || ack.imm != imm
            || (op != Op::Hello && ack.key != key)
        {
            return Err(ErrorKind::InvalidData.into());
        }
        if op == Op::Read && ack.status == Status::Success {
            bytes.copy_from_slice(data)
        }
        self.psn = self.psn.wrapping_add(1);
        Ok(ack)
    }
}

#[derive(Debug)]
pub struct Report {
    pub operations: u64,
    pub receives: u64,
    pub last_receive: Option<WorkCompletion>,
    pub data: Vec<u8>,
}

/// The responder maintains one posted receive, synchronously drained and
/// reposted after every SEND or WRITE_WITH_IMM. A close request ends the session.
pub fn serve(mut socket: impl Datagram, access: Access) -> io::Result<Report> {
    let pd = Device.alloc_pd();
    let mr = pd.register(MAX_PAYLOAD as u32, access);
    let mut qp = pd.queue_pair(1);
    qp.activate().map_err(|e| Error::other(e.name()))?;
    let mut report = Report {
        operations: 0,
        receives: 0,
        last_receive: None,
        data: vec![0; MAX_PAYLOAD],
    };
    let mut input = vec![0; MAX_PACKET + 1]; // detect truncated oversized UDP packets
    let mut output = vec![0; MAX_PACKET];
    let mut psn = 0;
    let mut opened = false;
    let mut posted = mr.request(0, Opcode::Recv, MAX_PAYLOAD as u32);
    loop {
        let n = socket.recv(&mut input)?;
        let (req, data) = Frame::decode(&input[..n], SERVER, psn)?;
        if opened == (req.op == Op::Hello) {
            return Err(ErrorKind::InvalidData.into());
        }
        let mut ack = Frame { qp: CLIENT, ..req };
        let mut payload = &[][..];
        match req.op {
            Op::Hello => {
                ack.key = mr.remote().rkey;
                opened = true;
            }
            Op::Close => {}
            op => {
                let result = (|| {
                    let remote = match op {
                        Op::Send => None,
                        Op::Read => Some(Opcode::RdmaRead),
                        Op::Write => Some(Opcode::RdmaWrite),
                        _ => Some(Opcode::RdmaWriteWithImm),
                    }
                    .map(|opcode| mr.remote().check(opcode, req.key, req.offset, req.len))
                    .transpose()?;
                    if matches!(op, Op::Send | Op::Immediate) {
                        qp.validate(mr, &posted)?;
                        if op == Op::Send && req.len > posted.len {
                            return Err(Status::LocalLengthErr);
                        }
                    }
                    let range = remote.unwrap_or(0..req.len as usize);
                    Ok::<_, Status>(range)
                })();
                match result {
                    Ok(range) => {
                        if op == Op::Read {
                            payload = &report.data[range]
                        } else {
                            report.data[range].copy_from_slice(data)
                        }
                        if matches!(op, Op::Send | Op::Immediate) {
                            report.last_receive = Some(WorkCompletion {
                                id: posted.id,
                                opcode: Opcode::Recv,
                                status: Status::Success,
                                bytes: req.len,
                                immediate: (op == Op::Immediate).then_some(req.imm),
                            });
                            report.receives += 1;
                            posted.id = report.receives;
                        }
                        report.operations += 1;
                    }
                    Err(e) => ack.status = e,
                }
            }
        }
        transmit(&mut socket, ack.encode(payload, &mut output)?)?;
        if req.op == Op::Close {
            return Ok(report);
        }
        psn = psn.wrapping_add(1);
    }
}
