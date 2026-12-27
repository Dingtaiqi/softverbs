// SPDX-License-Identifier: MIT OR Apache-2.0
//! A fixed-layout transport description, with no implicit DNS resolution and
//! no borrowed endpoint after open. Private sessions use the selected transport
//! on both sides of an actual SRD2 connection, including Windows RIO.
use crate::{ARG, IO, Result, TIMEOUT, UNSUPPORTED, name, next_id};
use soft_rdma_core::{Access, verbs::Transport};
use soft_rdma_net::{
    Socket,
    v2::{self, CcMode, Client},
};
use soft_rdma_shm::Channel;
use std::{
    io,
    net::{Ipv4Addr, SocketAddrV4, TcpListener, TcpStream},
    thread::{self, JoinHandle},
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

const SHM: u32 = 1;
const UDP: u32 = 2;
const RIO: u32 = 3;
const TCP: u32 = 4;
const PRIVATE: u32 = 1;
const NO_CC: u32 = 2;
const CC_V5: u32 = 4;

#[repr(C)]
#[derive(Clone, Copy)]
pub(crate) struct Params {
    pub backend: u32,
    pub flags: u32,
    pub local_ipv4: [u8; 4],
    pub peer_ipv4: [u8; 4],
    pub local_port: u16,
    pub peer_port: u16,
    pub name_len: u32,
    pub name: [u8; 96],
    pub timeout_ms: u32,
    pub reserved: u32,
}

const _: () = {
    use std::mem::offset_of;
    assert!(size_of::<Params>() == 128);
    assert!(offset_of!(Params, local_port) == 16);
    assert!(offset_of!(Params, name_len) == 20);
    assert!(offset_of!(Params, name) == 24);
    assert!(offset_of!(Params, timeout_ms) == 120);
};

pub(crate) type Peer = JoinHandle<io::Result<v2::Stats>>;

struct Endpoint(Box<dyn Transport>);
impl Endpoint {
    fn new(io: impl Transport + 'static) -> Self {
        Self(Box::new(io))
    }
}
impl Transport for Endpoint {
    fn transmit(&mut self, p: &[u8]) -> io::Result<()> {
        self.0.transmit(p)
    }
    fn receive(&mut self, b: &mut [u8], timeout: Duration) -> io::Result<usize> {
        self.0.receive(b, timeout)
    }
}

fn status(e: io::Error) -> i32 {
    match e.kind() {
        io::ErrorKind::Unsupported => UNSUPPORTED,
        io::ErrorKind::TimedOut => TIMEOUT,
        _ => IO,
    }
}

impl Params {
    pub fn shm(label: Option<&str>) -> Result<Self> {
        let bytes = label.unwrap_or_default().as_bytes();
        if bytes.len() > 96 || label == Some("") {
            return Err(ARG);
        }
        let mut p = Self {
            backend: SHM,
            flags: if label.is_none() { PRIVATE } else { 0 },
            local_ipv4: [0; 4],
            peer_ipv4: [0; 4],
            local_port: 0,
            peer_port: 0,
            name_len: bytes.len() as u32,
            name: [0; 96],
            timeout_ms: 0,
            reserved: 0,
        };
        p.name[..bytes.len()].copy_from_slice(bytes);
        Ok(p)
    }

    pub(crate) fn config(&self) -> CcMode {
        match self.flags & (NO_CC | CC_V5) {
            NO_CC => CcMode::Fixed,
            CC_V5 => CcMode::V5,
            _ => CcMode::V4,
        }
    }

    fn label(&self) -> Result<&str> {
        // SAFETY: the inline name array holds all 96 readable bytes, and
        // name checks the count before forming a slice.
        unsafe { name(self.name.as_ptr().cast(), self.name_len) }
    }
    fn validate(&self, serving: bool) -> Result<()> {
        let private = self.flags & PRIVATE != 0;
        if self.reserved != 0
            || self.flags & !(PRIVATE | NO_CC | CC_V5) != 0
            || self.flags & (NO_CC | CC_V5) == (NO_CC | CC_V5)
            || !matches!(self.backend, SHM | UDP | RIO | TCP)
            || (private && serving)
            || self.timeout_ms > 60000
            || ((private || self.backend != TCP) && self.timeout_ms != 0)
        {
            return Err(ARG);
        }
        let local = self.local_ipv4 != [0; 4] && self.local_port != 0;
        let peer = self.peer_ipv4 != [0; 4] && self.peer_port != 0;
        let no_local = self.local_ipv4 == [0; 4] && self.local_port == 0;
        let no_peer = self.peer_ipv4 == [0; 4] && self.peer_port == 0;
        if self.backend == SHM && !private {
            self.label()?;
        } else if self.name_len != 0 {
            return Err(ARG);
        }
        if private || self.backend == SHM {
            if !(no_local && no_peer) {
                return Err(ARG);
            }
        } else if self.backend == TCP {
            if !(if serving {
                local && no_peer
            } else {
                no_local && peer
            }) {
                return Err(ARG);
            }
        } else if !local
            || !peer
            || (self.local_ipv4 == self.peer_ipv4 && self.local_port == self.peer_port)
        {
            return Err(ARG);
        }
        if self.backend == RIO && !cfg!(windows) {
            return Err(UNSUPPORTED);
        }
        Ok(())
    }

    fn backend(&self) -> &'static str {
        if self.backend == RIO { "rio" } else { "udp" }
    }
    fn pair(&self) -> io::Result<(Endpoint, Endpoint)> {
        let addr = SocketAddrV4::new(Ipv4Addr::LOCALHOST, 0);
        match self.backend {
            SHM => {
                let stamp = SystemTime::now()
                    .duration_since(UNIX_EPOCH)
                    .unwrap_or_default()
                    .as_nanos();
                let nonce = next_id().map_err(|_| io::Error::other("handle space exhausted"))?;
                let label = format!("ffi_{}_{nonce}_{stamp}", std::process::id());
                let (client, server) = Channel::pair(&label)?;
                Ok((Endpoint::new(client), Endpoint::new(server)))
            }
            TCP => {
                let listener = TcpListener::bind(addr)?;
                let stream =
                    TcpStream::connect_timeout(&listener.local_addr()?, Duration::from_secs(5))?;
                let (other, source) = listener.accept()?;
                if source != stream.local_addr()? {
                    return Err(io::ErrorKind::ConnectionAborted.into());
                }
                Ok((
                    Endpoint::new(v2::Stream::new(stream)?),
                    Endpoint::new(v2::Stream::new(other)?),
                ))
            }
            _ => {
                let (client, peer) = Socket::pair(self.backend())?;
                Ok((Endpoint::new(client), Endpoint::new(peer)))
            }
        }
    }
    fn endpoint(&self, serving: bool) -> Result<Endpoint> {
        let local = SocketAddrV4::new(self.local_ipv4.into(), self.local_port);
        let peer = SocketAddrV4::new(self.peer_ipv4.into(), self.peer_port);
        match self.backend {
            SHM => {
                let label = self.label()?;
                let ch = if serving {
                    Channel::create(label)
                } else {
                    Channel::open(label)
                };
                Ok(Endpoint::new(ch.map_err(status)?))
            }
            TCP => {
                let timeout = Duration::from_millis(if self.timeout_ms == 0 {
                    5000
                } else {
                    u64::from(self.timeout_ms)
                });
                let socket = if serving {
                    let listener = TcpListener::bind(local).map_err(status)?;
                    listener.set_nonblocking(true).map_err(status)?;
                    let start = Instant::now();
                    loop {
                        match listener.accept() {
                            Ok((s, _)) => {
                                s.set_nonblocking(false).map_err(status)?;
                                break s;
                            }
                            Err(e) if e.kind() == io::ErrorKind::WouldBlock => {
                                if start.elapsed() >= timeout {
                                    return Err(TIMEOUT);
                                }
                                thread::sleep(Duration::from_millis(1));
                            }
                            Err(e) => return Err(status(e)),
                        }
                    }
                } else {
                    TcpStream::connect_timeout(&peer.into(), timeout).map_err(status)?
                };
                Ok(Endpoint::new(v2::Stream::new(socket).map_err(status)?))
            }
            _ => {
                let mut socket = Socket::bind(self.backend(), local).map_err(status)?;
                socket.connect(peer).map_err(status)?;
                Ok(Endpoint::new(socket))
            }
        }
    }
    pub fn connect(&self) -> Result<(Client, Option<Peer>)> {
        self.validate(false)?;
        let config = self.config();
        let (io, peer) = if self.flags & PRIVATE != 0 {
            let (client, server) = self.pair().map_err(status)?;
            let task = thread::Builder::new()
                .name("sv-peer".into())
                .spawn(move || v2::serve_mode(server, Access::ALL, config))
                .map_err(status)?;
            (client, Some(task))
        } else {
            (self.endpoint(false)?, None)
        };
        match Client::connect_mode(io, config) {
            Ok(c) => Ok((c, peer)),
            Err(e) => {
                if let Some(t) = peer {
                    let _ = t.join();
                }
                Err(status(e))
            }
        }
    }
    pub fn serve(&self, access: Access) -> Result<()> {
        self.validate(true)?;
        v2::serve_mode(self.endpoint(true)?, access, self.config())
            .map(|_| ())
            .map_err(status)
    }
}
