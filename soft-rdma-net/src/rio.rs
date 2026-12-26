//! Connected IPv4 Winsock Registered I/O. A single synchronous caller owns the
//! request queue. No queue or pinned bytes are shared with another endpoint.
use crate::{Datagram, MAX_PACKET};
use std::{
    io::{self, Error, ErrorKind},
    mem::{size_of, size_of_val},
    net::{SocketAddr, SocketAddrV4, UdpSocket},
    os::windows::io::{AsRawSocket, FromRawSocket},
    ptr::{null, null_mut},
    time::{Duration, Instant},
};
use windows_sys::Win32::Networking::WinSock::*;

const INVALID_ID: RIO_BUFFERID = u32::MAX as isize;
const TIMEOUT: Duration = Duration::from_secs(3);

pub struct Rio {
    socket: Option<UdpSocket>,
    api: RIO_EXTENSION_FUNCTION_TABLE,
    tx: Channel,
    rx: Channel,
    rq: RIO_RQ,
}

struct Channel {
    cq: RIO_CQ,
    id: RIO_BUFFERID,
    storage: Vec<u8>,
    pending: bool,
}

fn wsa_error(stage: &'static str) -> Error {
    let err = Error::from_raw_os_error(unsafe { WSAGetLastError() });
    Error::new(err.kind(), format!("{stage}: {err}"))
}

impl Rio {
    pub fn bind(local: SocketAddrV4) -> io::Result<Self> {
        // Initialize Winsock via std's process-wide, reference-counted startup.
        drop(UdpSocket::bind((std::net::Ipv4Addr::LOCALHOST, 0))?);
        let addr = SOCKADDR_IN {
            sin_family: AF_INET,
            sin_port: local.port().to_be(),
            sin_addr: IN_ADDR {
                S_un: IN_ADDR_0 {
                    S_addr: u32::from_ne_bytes(local.ip().octets()),
                },
            },
            ..Default::default()
        };
        // SAFETY: Winsock is initialized, the handle is immediately transferred
        // to exactly one owning UdpSocket, and both ioctl buffers have ABI sizes.
        unsafe {
            let fd = WSASocketW(
                AF_INET.into(),
                SOCK_DGRAM,
                IPPROTO_UDP,
                null(),
                0,
                WSA_FLAG_REGISTERED_IO | WSA_FLAG_OVERLAPPED | WSA_FLAG_NO_HANDLE_INHERIT,
            );
            if fd == INVALID_SOCKET {
                return Err(wsa_error("WSASocketW(REGISTERED_IO)"));
            }
            let socket = UdpSocket::from_raw_socket(fd as _);
            if bind(fd, (&raw const addr).cast(), size_of_val(&addr) as i32) == SOCKET_ERROR {
                return Err(wsa_error("bind"));
            }
            let mut api = RIO_EXTENSION_FUNCTION_TABLE {
                cbSize: size_of::<RIO_EXTENSION_FUNCTION_TABLE>() as u32,
                ..Default::default()
            };
            let guid = WSAID_MULTIPLE_RIO;
            let mut bytes = 0;
            if WSAIoctl(
                fd,
                SIO_GET_MULTIPLE_EXTENSION_FUNCTION_POINTER,
                (&raw const guid).cast(),
                size_of_val(&guid) as u32,
                (&raw mut api).cast(),
                size_of_val(&api) as u32,
                &mut bytes,
                null_mut(),
                None,
            ) == SOCKET_ERROR
            {
                return Err(wsa_error("WSAIoctl(WSAID_MULTIPLE_RIO)"));
            }
            if bytes < size_of_val(&api) as u32
                || api.RIOCreateCompletionQueue.is_none()
                || api.RIOCreateRequestQueue.is_none()
                || api.RIODequeueCompletion.is_none()
                || api.RIORegisterBuffer.is_none()
                || api.RIODeregisterBuffer.is_none()
                || api.RIOCloseCompletionQueue.is_none()
                || api.RIOSend.is_none()
                || api.RIOReceive.is_none()
            {
                return Err(Error::new(
                    ErrorKind::Unsupported,
                    "incomplete Winsock RIO function table",
                ));
            }
            let mut this = Self {
                socket: Some(socket),
                api,
                rq: 0,
                tx: Channel::empty(),
                rx: Channel::empty(),
            };
            this.tx.init(&api)?;
            this.rx.init(&api)?;
            Ok(this)
        }
    }

    pub fn local_addr(&self) -> io::Result<SocketAddrV4> {
        match self.socket.as_ref().unwrap().local_addr()? {
            SocketAddr::V4(v4) => Ok(v4),
            _ => Err(Error::new(ErrorKind::Unsupported, "IPv4 required")),
        }
    }

    pub fn connect(&mut self, peer: SocketAddrV4) -> io::Result<()> {
        if self.rq != 0 {
            return Err(ErrorKind::AlreadyExists.into());
        }
        let sock = self.socket.as_ref().unwrap();
        sock.connect(peer)?;
        // Exactly one outstanding operation per direction. CQ capacity exceeds
        // the sum of send and receive limits, and each request uses one SGE.
        self.rq = unsafe {
            self.api.RIOCreateRequestQueue.unwrap()(
                sock.as_raw_socket() as SOCKET,
                1,
                1,
                1,
                1,
                self.rx.cq,
                self.tx.cq,
                null(),
            )
        };
        if self.rq == 0 {
            return Err(wsa_error("RIOCreateRequestQueue"));
        }
        // RIO UDP may drop packets that arrive without a posted receive.
        self.rx.post(&self.api, self.rq, MAX_PACKET, false)
    }

    fn ready(&self) -> io::Result<()> {
        if self.rq == 0 {
            return Err(ErrorKind::NotConnected.into());
        }
        if self.tx.pending || !self.rx.pending {
            return Err(Error::new(
                ErrorKind::BrokenPipe,
                "RIO endpoint timed out; reopen it",
            ));
        }
        Ok(())
    }
}
impl Channel {
    fn empty() -> Self {
        Self {
            cq: 0,
            id: INVALID_ID,
            storage: vec![0; MAX_PACKET],
            pending: false,
        }
    }
    fn init(&mut self, api: &RIO_EXTENSION_FUNCTION_TABLE) -> io::Result<()> {
        // Fixed-size heap storage is never resized during the registration.
        self.cq = unsafe { api.RIOCreateCompletionQueue.unwrap()(4, null()) };
        if self.cq == 0 {
            return Err(wsa_error("RIOCreateCompletionQueue"));
        }
        self.id =
            unsafe { api.RIORegisterBuffer.unwrap()(self.storage.as_mut_ptr(), MAX_PACKET as u32) };
        if self.id == INVALID_ID {
            return Err(wsa_error("RIORegisterBuffer"));
        }
        Ok(())
    }
    fn post(
        &mut self,
        api: &RIO_EXTENSION_FUNCTION_TABLE,
        rq: RIO_RQ,
        len: usize,
        send: bool,
    ) -> io::Result<()> {
        let buf = RIO_BUF {
            BufferId: self.id,
            Offset: 0,
            Length: len as u32,
        };
        let op = if send { api.RIOSend } else { api.RIOReceive };
        // SAFETY: caller has checked ready(), the slice is within storage and
        // remains inaccessible until the single request has been dequeued.
        if unsafe { op.unwrap()(rq, &buf, 1, 0, null()) } == 0 {
            return Err(wsa_error(if send { "RIOSend" } else { "RIOReceive" }));
        }
        self.pending = true;
        Ok(())
    }
    fn wait(&mut self, api: &RIO_EXTENSION_FUNCTION_TABLE, timeout: Duration) -> io::Result<usize> {
        let start = Instant::now();
        let mut result = RIORESULT::default();
        let mut spins = 0u32;
        loop {
            match unsafe { api.RIODequeueCompletion.unwrap()(self.cq, &mut result, 1) } {
                1 => {
                    self.pending = false;
                    return if result.Status == 0 {
                        Ok(result.BytesTransferred as usize)
                    } else {
                        Err(Error::from_raw_os_error(result.Status))
                    };
                }
                0 => {
                    spins = spins.wrapping_add(1);
                    if spins & 127 == 0 {
                        if start.elapsed() >= timeout {
                            return Err(ErrorKind::TimedOut.into());
                        }
                        std::thread::yield_now();
                    } else {
                        std::hint::spin_loop();
                    }
                }
                _ => return Err(Error::other("RIO_CORRUPT_CQ")),
            }
        }
    }
}

impl Datagram for Rio {
    fn send(&mut self, packet: &[u8]) -> io::Result<usize> {
        self.ready()?;
        if packet.is_empty() || packet.len() > MAX_PACKET {
            return Err(ErrorKind::InvalidInput.into());
        }
        self.tx.storage[..packet.len()].copy_from_slice(packet);
        self.tx.post(&self.api, self.rq, packet.len(), true)?;
        let n = self.tx.wait(&self.api, TIMEOUT)?;
        if n != packet.len() {
            return Err(ErrorKind::WriteZero.into());
        }
        Ok(n)
    }
    fn recv(&mut self, buffer: &mut [u8]) -> io::Result<usize> {
        self.ready()?;
        let n = self.rx.wait(&self.api, TIMEOUT)?;
        if n > buffer.len() || n > MAX_PACKET {
            self.rx.post(&self.api, self.rq, MAX_PACKET, false)?;
            return Err(ErrorKind::InvalidData.into());
        }
        buffer[..n].copy_from_slice(&self.rx.storage[..n]);
        self.rx.post(&self.api, self.rq, MAX_PACKET, false)?;
        Ok(n)
    }
}

impl Drop for Rio {
    fn drop(&mut self) {
        // Closing the socket destroys its RQ and cancels outstanding requests.
        drop(self.socket.take());
        self.tx.close(&self.api);
        self.rx.close(&self.api);
    }
}
impl Channel {
    fn close(&mut self, api: &RIO_EXTENSION_FUNCTION_TABLE) {
        if self.pending {
            let _ = self.wait(api, Duration::from_millis(500));
            if self.pending {
                // A corrupt CQ gives no proof of cancellation. Quarantine this
                // allocation until process exit instead of freeing live I/O.
                std::mem::forget(std::mem::take(&mut self.storage));
                return;
            }
        }
        unsafe {
            if self.id != INVALID_ID {
                api.RIODeregisterBuffer.unwrap()(self.id);
            }
            if self.cq != 0 {
                api.RIOCloseCompletionQueue.unwrap()(self.cq);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn registered_datagrams_are_bidirectional_and_bounded() -> io::Result<()> {
        let mut a = Rio::bind(SocketAddrV4::new(std::net::Ipv4Addr::LOCALHOST, 0))?;
        let mut b = Rio::bind(SocketAddrV4::new(std::net::Ipv4Addr::LOCALHOST, 0))?;
        assert_eq!(a.send(b"x").unwrap_err().kind(), ErrorKind::NotConnected);
        a.connect(b.local_addr()?)?;
        b.connect(a.local_addr()?)?;
        assert_eq!(
            a.send(&vec![1; MAX_PACKET + 1]).unwrap_err().kind(),
            ErrorKind::InvalidInput
        );
        for size in [1, 64, 4096, MAX_PACKET] {
            let payload: Vec<_> = (0..size).map(|i| i as u8).collect();
            let mut dst = vec![0; size];
            assert_eq!(a.send(&payload)?, size);
            assert_eq!(b.recv(&mut dst)?, size);
            assert_eq!(dst, payload);
            assert_eq!(b.send(&dst)?, size);
            dst.fill(0);
            assert_eq!(a.recv(&mut dst)?, size);
            assert_eq!(dst, payload);
        }
        Ok(())
    }
}
