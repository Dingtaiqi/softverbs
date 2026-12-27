//! Connected IPv4 Winsock Registered I/O. A single synchronous caller owns the
//! request queue. No queue or pinned bytes are shared with another endpoint.
use crate::{Datagram, MAX_PACKET};
use std::{
    io::{self, Error, ErrorKind},
    mem::{size_of, size_of_val},
    net::{SocketAddr, SocketAddrV4, UdpSocket},
    os::windows::io::{AsRawHandle, AsRawSocket, FromRawHandle, FromRawSocket, OwnedHandle},
    ptr::{null, null_mut},
    sync::atomic::{AtomicUsize, Ordering::Relaxed},
    time::{Duration, Instant},
};
use windows_sys::Win32::{
    Foundation::{WAIT_OBJECT_0, WAIT_TIMEOUT},
    Networking::WinSock::*,
    System::Threading::{CreateEventW, WaitForSingleObject},
};

const INVALID_ID: RIO_BUFFERID = u32::MAX as isize;
const TIMEOUT: Duration = Duration::from_secs(3);

// Keep at least a burst of selective-ACK fragments posted at all times.
const RX_DEPTH: usize = 64;
const RX_FULL: u64 = u64::MAX;
const _: () = assert!(RX_DEPTH == u64::BITS as usize && RX_DEPTH * MAX_PACKET <= u32::MAX as usize);
static REGISTRATIONS: AtomicUsize = AtomicUsize::new(0);
static QUEUES: AtomicUsize = AtomicUsize::new(0);
static QUARANTINED: AtomicUsize = AtomicUsize::new(0);

/// Process counters for active buffer registrations, CQs, and allocations
/// quarantined for safety after a missing or corrupt cancellation completion.
/// Read at quiescent points; snapshots across concurrent drops are approximate.
pub fn resources() -> (usize, usize, usize) {
    (
        REGISTRATIONS.load(Relaxed),
        QUEUES.load(Relaxed),
        QUARANTINED.load(Relaxed),
    )
}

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
    pending: u64,
    event: Option<OwnedHandle>,
    armed: bool,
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
                || api.RIONotify.is_none()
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
            this.tx.init(&api, 1)?;
            this.rx.init(&api, RX_DEPTH)?;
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
        // One synchronous send, one independently posted receive per slot.
        // Each direction owns its CQ and a fixed, disjoint registration.
        self.rq = unsafe {
            self.api.RIOCreateRequestQueue.unwrap()(
                sock.as_raw_socket() as SOCKET,
                RX_DEPTH as u32,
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
        for slot in 0..RX_DEPTH {
            self.rx.post(&self.api, self.rq, slot, MAX_PACKET, false)?;
        }
        Ok(())
    }

    fn ready(&self) -> io::Result<()> {
        if self.rq == 0 {
            return Err(ErrorKind::NotConnected.into());
        }
        if self.tx.pending != 0 || self.rx.pending != RX_FULL {
            return Err(Error::new(
                ErrorKind::BrokenPipe,
                "incomplete RIO queue; reopen endpoint",
            ));
        }
        Ok(())
    }

    /// Wait at most this long for a datagram. A timeout leaves every receive
    /// posted, allowing retransmission and heartbeat timers to advance safely.
    /// Duration::ZERO performs exactly one poll.
    pub fn recv_timeout(&mut self, out: &mut [u8], timeout: Duration) -> io::Result<usize> {
        self.ready()?;
        let (slot, result) = self.rx.wait(&self.api, timeout)?;
        let n = result.BytesTransferred as usize;
        let received = if result.Status != 0 {
            Err(Error::from_raw_os_error(result.Status))
        } else if n > out.len() || n > MAX_PACKET {
            Err(ErrorKind::InvalidData.into())
        } else {
            // SAFETY: the dequeue retires this slot alone. Only copy from
            // the completed range; do not borrow the full pending allocation.
            unsafe {
                std::ptr::copy_nonoverlapping(
                    self.rx.storage.as_ptr().add(slot * MAX_PACKET),
                    out.as_mut_ptr(),
                    n,
                );
            }
            Ok(n)
        };
        self.rx.post(&self.api, self.rq, slot, MAX_PACKET, false)?;
        received
    }
}

impl Channel {
    fn empty() -> Self {
        Self {
            cq: 0,
            id: INVALID_ID,
            storage: Vec::new(),
            pending: 0,
            event: None,
            armed: false,
        }
    }

    fn init(&mut self, api: &RIO_EXTENSION_FUNCTION_TABLE, depth: usize) -> io::Result<()> {
        self.storage = vec![0; MAX_PACKET * depth];
        // SAFETY: one private auto-reset event per CQ. OwnedHandle outlives
        // the completion queue, including a pending one-shot notification.
        let handle = unsafe { CreateEventW(null(), 0, 0, null()) };
        if handle.is_null() {
            return Err(Error::last_os_error());
        }
        self.event = Some(unsafe { OwnedHandle::from_raw_handle(handle) });
        let notification = RIO_NOTIFICATION_COMPLETION {
            Type: RIO_EVENT_COMPLETION,
            Anonymous: RIO_NOTIFICATION_COMPLETION_0 {
                Event: RIO_NOTIFICATION_COMPLETION_0_0 {
                    EventHandle: handle,
                    NotifyReset: 0,
                },
            },
        };
        // SAFETY: the descriptor references the private event owned above.
        self.cq = unsafe { api.RIOCreateCompletionQueue.unwrap()(depth as u32 + 2, &notification) };
        if self.cq == 0 {
            return Err(wsa_error("RIOCreateCompletionQueue"));
        }
        QUEUES.fetch_add(1, Relaxed);
        // Fixed-size storage is never resized or freed while registered.
        self.id = unsafe {
            api.RIORegisterBuffer.unwrap()(self.storage.as_mut_ptr(), self.storage.len() as u32)
        };
        if self.id == INVALID_ID {
            return Err(wsa_error("RIORegisterBuffer"));
        }
        REGISTRATIONS.fetch_add(1, Relaxed);
        Ok(())
    }

    fn post(
        &mut self,
        api: &RIO_EXTENSION_FUNCTION_TABLE,
        rq: RIO_RQ,
        slot: usize,
        len: usize,
        send: bool,
    ) -> io::Result<()> {
        if slot >= self.storage.len() / MAX_PACKET
            || len > MAX_PACKET
            || self.pending & (1 << slot) != 0
        {
            return Err(ErrorKind::InvalidInput.into());
        }
        let buf = RIO_BUF {
            BufferId: self.id,
            Offset: (slot * MAX_PACKET) as u32,
            Length: len as u32,
        };
        let op = if send { api.RIOSend } else { api.RIOReceive };
        // The opaque, non-null cookie is never dereferenced. Winsock returns
        // it verbatim even if completions arrive out of posting order.
        let cookie = std::ptr::without_provenance(slot + 1);
        if unsafe { op.unwrap()(rq, &buf, 1, 0, cookie) } == 0 {
            return Err(wsa_error(if send { "RIOSend" } else { "RIOReceive" }));
        }
        self.pending |= 1 << slot;
        Ok(())
    }

    #[cold]
    fn sleep_until_completion(
        &mut self,
        api: &RIO_EXTENSION_FUNCTION_TABLE,
        left: Duration,
    ) -> io::Result<()> {
        // RIONotify signals even if the CQ became nonempty between dequeue
        // and arming. A timed-out wait leaves that notification outstanding.
        // Consume the auto-reset event once before arming another one.
        if !self.armed {
            // SAFETY: the owning thread has a live, event-backed RIO CQ.
            let code = unsafe { api.RIONotify.unwrap()(self.cq) };
            if code != 0 {
                return Err(Error::from_raw_os_error(code));
            }
            self.armed = true;
        }
        let millis = left
            .as_nanos()
            .div_ceil(1_000_000)
            .clamp(1, u32::MAX as u128 - 1) as u32;
        let event = self.event.as_ref().unwrap().as_raw_handle();
        // SAFETY: the event remains live through the synchronous wait.
        match unsafe { WaitForSingleObject(event, millis) } {
            WAIT_OBJECT_0 => {
                self.armed = false;
                Ok(())
            }
            WAIT_TIMEOUT => Err(ErrorKind::TimedOut.into()),
            _ => Err(Error::last_os_error()),
        }
    }

    fn wait(
        &mut self,
        api: &RIO_EXTENSION_FUNCTION_TABLE,
        timeout: Duration,
    ) -> io::Result<(usize, RIORESULT)> {
        let start = Instant::now();
        let mut result = RIORESULT::default();
        let mut spins = 0u32;
        loop {
            match unsafe { api.RIODequeueCompletion.unwrap()(self.cq, &mut result, 1) } {
                1 => {
                    let slot = result.RequestContext.wrapping_sub(1);
                    if slot >= RX_DEPTH as u64 || self.pending & (1 << slot) == 0 {
                        return Err(Error::other("unexpected RIO completion cookie"));
                    }
                    self.pending &= !(1 << slot);
                    return Ok((slot as usize, result));
                }
                0 => {
                    spins = spins.wrapping_add(1);
                    if timeout.is_zero() {
                        return Err(ErrorKind::TimedOut.into());
                    }
                    // Preserve the short, ready-to-ready path. Checking the
                    // clock every 128 polls avoids paying for it on each miss.
                    if spins & 127 == 0 {
                        let elapsed = start.elapsed();
                        if elapsed >= timeout {
                            return Err(ErrorKind::TimedOut.into());
                        }
                        if elapsed >= Duration::from_micros(64) {
                            self.sleep_until_completion(api, timeout - elapsed)?;
                            continue;
                        }
                    }
                    std::hint::spin_loop();
                }
                _ => return Err(Error::other("RIO_CORRUPT_CQ")),
            }
        }
    }

    fn close(&mut self, api: &RIO_EXTENSION_FUNCTION_TABLE) {
        let start = Instant::now();
        while self.pending != 0 {
            let remaining = Duration::from_millis(500).saturating_sub(start.elapsed());
            if self.wait(api, remaining).is_err() {
                // A corrupt CQ gives no proof of cancellation. Never free live
                // I/O memory. Expose this as an explicit resource-test failure.
                QUARANTINED.fetch_add(1, Relaxed);
                std::mem::forget(std::mem::take(&mut self.storage));
                std::mem::forget(self.event.take());
                return;
            }
        }
        unsafe {
            if self.id != INVALID_ID {
                api.RIODeregisterBuffer.unwrap()(self.id);
                REGISTRATIONS.fetch_sub(1, Relaxed);
            }
            if self.cq != 0 {
                api.RIOCloseCompletionQueue.unwrap()(self.cq);
                QUEUES.fetch_sub(1, Relaxed);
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
        self.tx.post(&self.api, self.rq, 0, packet.len(), true)?;
        let (_, result) = self.tx.wait(&self.api, TIMEOUT)?;
        if result.Status != 0 {
            return Err(Error::from_raw_os_error(result.Status));
        }
        let n = result.BytesTransferred as usize;
        if n != packet.len() {
            return Err(ErrorKind::WriteZero.into());
        }
        Ok(n)
    }

    fn recv(&mut self, buffer: &mut [u8]) -> io::Result<usize> {
        self.recv_timeout(buffer, TIMEOUT)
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

    #[test]
    fn timeout_keeps_receives_posted_across_bursts_and_short_buffers() -> io::Result<()> {
        let local = SocketAddrV4::new(std::net::Ipv4Addr::LOCALHOST, 0);
        let mut a = Rio::bind(local)?;
        let mut b = Rio::bind(local)?;
        a.connect(b.local_addr()?)?;
        b.connect(a.local_addr()?)?;
        let mut dst = [0; 1024];
        // Multiple expirations must keep a single RIONotify outstanding.
        for timeout in [
            Duration::ZERO,
            Duration::from_millis(3),
            Duration::from_millis(4),
        ] {
            assert_eq!(
                b.recv_timeout(&mut dst, timeout).unwrap_err().kind(),
                ErrorKind::TimedOut
            );
        }
        assert!(b.rx.armed);
        a.send(b"abcdefgh")?;
        assert_eq!(
            b.recv(&mut dst[..2]).unwrap_err().kind(),
            ErrorKind::InvalidData
        );
        // A successful hot dequeue can leave a signalled event. A later
        // wait must consume it and rearm, without reporting a phantom packet.
        assert_eq!(
            b.recv_timeout(&mut dst, Duration::from_millis(3))
                .unwrap_err()
                .kind(),
            ErrorKind::TimedOut
        );
        assert!(b.rx.armed);
        for batch in 0..8 {
            let mut seen = [false; RX_DEPTH];
            for i in 0..RX_DEPTH {
                let mut data = [batch; 1024];
                data[0] = i as u8;
                a.send(&data)?;
            }
            for _ in 0..RX_DEPTH {
                assert_eq!(b.recv(&mut dst)?, dst.len());
                let slot = dst[0] as usize;
                assert!(!seen[slot]);
                seen[slot] = true;
                assert!(dst[1..].iter().all(|byte| *byte == batch));
            }
            assert_eq!(b.rx.pending, RX_FULL);
        }
        drop(a);
        drop(b);
        assert_eq!(resources().2, 0, "lost RIO completion on close");
        Ok(())
    }
}
