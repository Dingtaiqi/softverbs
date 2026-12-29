use super::*;
use crate::Socket;
use std::{
    io::{Read, Write},
    net::TcpStream,
};

fn timeout_ms(t: Duration) -> Duration {
    Duration::from_millis(t.as_millis().clamp(1, u32::MAX as u128 - 1) as u64)
}

impl Transport for Socket {
    fn transmit(&mut self, packet: &[u8]) -> io::Result<()> {
        crate::transmit(self, packet)
    }
    fn receive(&mut self, into: &mut [u8], timeout: Duration) -> io::Result<usize> {
        match self {
            Socket::Udp(sock) => {
                sock.set_read_timeout(Some(timeout_ms(timeout)))?;
                sock.recv(into)
            }
            #[cfg(windows)]
            Socket::Rio(rio) => rio.recv_timeout(into, timeout),
        }
    }
}

const WRITE_BUDGET: Duration = Duration::from_secs(2);

fn remaining(start: Instant, limit: Duration) -> io::Result<Duration> {
    limit
        .checked_sub(start.elapsed())
        .filter(|left| !left.is_zero())
        .ok_or_else(|| ErrorKind::TimedOut.into())
}

// A timeout on a blocking Winsock stream can leave the connection state
// indeterminate. A readiness timeout has no pending I/O or borrowed buffer.
#[cfg(windows)]
fn wait_ready(socket: &TcpStream, write: bool, left: Duration) -> io::Result<bool> {
    use std::os::windows::io::AsRawSocket;
    use windows_sys::Win32::Networking::WinSock::{
        POLLERR, POLLHUP, POLLNVAL, POLLOUT, POLLRDNORM, WSAGetLastError, WSAPOLLFD, WSAPoll,
    };
    let events = if write { POLLOUT } else { POLLRDNORM };
    let mut entry = WSAPOLLFD {
        fd: socket.as_raw_socket() as _,
        events,
        revents: 0,
    };
    let ms = left
        .as_nanos()
        .div_ceil(1_000_000)
        .clamp(1, i32::MAX as u128) as i32;
    // SAFETY: the owner keeps the connected socket and one initialized
    // entry alive until this synchronous wait returns. No pointer escapes.
    match unsafe { WSAPoll(&mut entry, 1, ms) } {
        0 => Err(ErrorKind::TimedOut.into()),
        1 if entry.revents & POLLNVAL != 0 => Err(ErrorKind::InvalidInput.into()),
        // Even a hangup may have readable tail bytes. Let recv/send report
        // its own final status once, and never spin on a sticky indication.
        1 if entry.revents & (POLLERR | POLLHUP) != 0 => Ok(true),
        1 if entry.revents & events != 0 => Ok(false),
        -1 => {
            // SAFETY: reads the immediately preceding error on this thread.
            Err(Error::from_raw_os_error(unsafe { WSAGetLastError() }))
        }
        _ => Err(ErrorKind::InvalidData.into()),
    }
}

// Attempt I/O first. Only WouldBlock guarantees no bytes were transferred.
// Progress and spurious readiness cannot restart the caller's deadline.
#[cfg(any(windows, test))]
fn nonblocking(
    start: Instant,
    limit: Duration,
    mut operation: impl FnMut() -> io::Result<usize>,
    mut wait: impl FnMut(Duration) -> io::Result<bool>,
) -> io::Result<usize> {
    let mut hangup = false;
    loop {
        match operation() {
            Err(e) if e.kind() == ErrorKind::WouldBlock => {
                if hangup {
                    return Err(ErrorKind::ConnectionAborted.into());
                }
                match wait(remaining(start, limit)?) {
                    Ok(terminal) => hangup = terminal,
                    Err(e) if e.kind() == ErrorKind::Interrupted => {}
                    Err(e) => return Err(e),
                }
                // A wait rounded up to the next millisecond may return
                // readiness after the original deadline.
                remaining(start, limit)?;
            }
            Err(e) if e.kind() == ErrorKind::Interrupted => {
                remaining(start, limit)?;
            }
            outcome => return outcome,
        }
    }
}

#[cfg(any(windows, test))]
fn send_frame(
    mut bytes: &[u8],
    mut write: impl FnMut(&[u8]) -> io::Result<usize>,
    mut wait: impl FnMut(Duration) -> io::Result<bool>,
) -> io::Result<()> {
    let start = Instant::now();
    while !bytes.is_empty() {
        let n = nonblocking(start, WRITE_BUDGET, || write(bytes), &mut wait)?;
        if n == 0 {
            return Err(ErrorKind::WriteZero.into());
        }
        bytes = &bytes[n..];
        if !bytes.is_empty() {
            remaining(start, WRITE_BUDGET)?;
        }
    }
    Ok(())
}

/// Length-prefix frames over TCP. Retain incomplete headers and payloads if a
/// receive deadline expires. A partial write always poisons the entire session.
/// The peer worker owns all I/O. Do not read or write through a second handle.
pub struct Stream {
    socket: TcpStream,
    // A single read can contain a prefix, payload and multiple following
    // frames. Preserve leftovers across timeout boundaries. At most one
    // incomplete wire frame ever needs to be compacted.
    buffer: Box<[u8; 16 * 1024]>,
    head: usize,
    end: usize,
    #[cfg(not(windows))]
    timeout: Option<Duration>,
    failed: bool,
}

impl Stream {
    pub fn new(socket: TcpStream) -> io::Result<Self> {
        socket.set_nodelay(true)?;
        #[cfg(windows)]
        socket.set_nonblocking(true)?;
        #[cfg(not(windows))]
        socket.set_write_timeout(Some(WRITE_BUDGET))?;
        Ok(Self {
            socket,
            buffer: Box::new([0; 16 * 1024]),
            head: 0,
            end: 0,
            #[cfg(not(windows))]
            timeout: None,
            failed: false,
        })
    }

    fn transmit_with(
        &mut self,
        packet: &[u8],
        write: impl FnOnce(&mut TcpStream, &[u8]) -> io::Result<()>,
    ) -> io::Result<()> {
        if self.failed {
            return Err(ErrorKind::BrokenPipe.into());
        }
        if !(1..=wire::PACKET).contains(&packet.len()) {
            return Err(ErrorKind::InvalidInput.into());
        }
        let mut buf = [0; wire::PACKET + 2];
        buf[..2].copy_from_slice(&(packet.len() as u16).to_be_bytes());
        buf[2..2 + packet.len()].copy_from_slice(packet);
        let frame = &buf[..packet.len() + 2];
        // If a write fails midway the peer now has part of a length or
        // body. No later SRD2 message may be appended to that prefix.
        let result = write(&mut self.socket, frame);
        self.failed = result.is_err();
        result
    }
}

impl Transport for Stream {
    fn transmit(&mut self, packet: &[u8]) -> io::Result<()> {
        self.transmit_with(packet, |socket, frame| {
            #[cfg(windows)]
            {
                let mut output = &*socket;
                send_frame(
                    frame,
                    |bytes| output.write(bytes),
                    |left| wait_ready(socket, true, left),
                )
            }
            #[cfg(not(windows))]
            {
                socket.write_all(frame)
            }
        })
    }
    fn receive(&mut self, into: &mut [u8], timeout: Duration) -> io::Result<usize> {
        if self.failed {
            return Err(ErrorKind::BrokenPipe.into());
        }
        let started = Instant::now();
        loop {
            let unread = &self.buffer[self.head..self.end];
            if unread.len() >= 2 {
                let n = u16::from_be_bytes([unread[0], unread[1]]) as usize;
                if !(1..=wire::PACKET).contains(&n) || n > into.len() {
                    return Err(ErrorKind::InvalidData.into());
                }
                if unread.len() >= n + 2 {
                    into[..n].copy_from_slice(&unread[2..n + 2]);
                    self.head += n + 2;
                    return Ok(n);
                }
            }
            #[cfg(windows)]
            remaining(started, timeout)?;
            #[cfg(not(windows))]
            {
                let period = timeout_ms(remaining(started, timeout)?);
                if self.timeout != Some(period) {
                    self.socket.set_read_timeout(Some(period))?;
                    self.timeout = Some(period);
                }
            }
            if self.head != 0 {
                self.buffer.copy_within(self.head..self.end, 0);
                self.end -= self.head;
                self.head = 0;
            }
            let target = &mut self.buffer[self.end..];
            #[cfg(not(windows))]
            let n = self.socket.read(target)?;
            #[cfg(windows)]
            let n = nonblocking(
                started,
                timeout,
                || (&self.socket).read(target),
                |duration| wait_ready(&self.socket, false, duration),
            )?;
            if n == 0 {
                return Err(ErrorKind::UnexpectedEof.into());
            }
            self.end += n;
        }
    }
}

#[cfg(test)]
mod stream_tests {
    use super::*;
    use std::{
        net::{Shutdown, TcpListener},
        thread,
    };

    fn pair() -> io::Result<(TcpStream, Stream)> {
        let listen = TcpListener::bind(("127.0.0.1", 0))?;
        let peer = TcpStream::connect(listen.local_addr()?)?;
        peer.set_nodelay(true)?;
        peer.set_read_timeout(Some(Duration::from_secs(3)))?;
        let stream = Stream::new(listen.accept()?.0)?;
        Ok((peer, stream))
    }

    #[test]
    fn tcp_half_close_drains_all_queued_frames() -> io::Result<()> {
        let (mut peer, mut stream) = pair()?;
        let writer = thread::spawn(move || -> io::Result<()> {
            thread::sleep(Duration::from_millis(10));
            peer.write_all(b"\x00\x03abc\x00\x02de")?;
            peer.shutdown(Shutdown::Write)?;
            let mut back = [0u8; 4];
            peer.read_exact(&mut back)?;
            assert_eq!(&back, b"\x00\x02ok");
            Ok(())
        });
        let mut data = [0u8; 8];
        let limit = Duration::from_secs(2);
        assert_eq!(stream.receive(&mut data, limit)?, 3);
        assert_eq!(&data[..3], b"abc");
        assert_eq!(stream.receive(&mut data, limit)?, 2);
        assert_eq!(&data[..2], b"de");
        assert_eq!(
            stream.receive(&mut data, limit).unwrap_err().kind(),
            ErrorKind::UnexpectedEof
        );
        stream.transmit(b"ok")?;
        writer.join().unwrap()
    }

    #[test]
    fn tcp_timeouts_share_one_budget_and_recover_split_payload() -> io::Result<()> {
        let (mut peer, mut stream) = pair()?;
        let mut out = [0xc3; 8];
        for partial in [&[0][..], b"\x05xy", b"z"] {
            peer.write_all(partial)?;
            for _ in 0..2 {
                let error = stream
                    .receive(&mut out, Duration::from_millis(4))
                    .unwrap_err();
                assert!(matches!(
                    error.kind(),
                    ErrorKind::WouldBlock | ErrorKind::TimedOut
                ));
                assert_eq!(out, [0xc3; 8]);
            }
        }
        peer.write_all(b"12")?;
        assert_eq!(stream.receive(&mut out, Duration::from_secs(2))?, 5);
        assert_eq!(&out[..5], b"xyz12");
        Ok(())
    }

    #[test]
    fn tcp_sticky_hangup_is_not_a_spin_loop() {
        let mut calls = 0;
        let mut waits = 0;
        let result = nonblocking(
            Instant::now(),
            Duration::from_secs(1),
            || {
                calls += 1;
                Err(ErrorKind::WouldBlock.into())
            },
            |_| {
                waits += 1;
                assert_eq!(waits, 1);
                Ok(true)
            },
        );
        assert_eq!(result.unwrap_err().kind(), ErrorKind::ConnectionAborted);
        assert_eq!((calls, waits), (2, 1));
        // A terminal readiness result must still allow reading tail bytes.
        let mut sequence = [Err(ErrorKind::WouldBlock.into()), Ok(5)].into_iter();
        let n = nonblocking(
            Instant::now(),
            Duration::from_secs(1),
            || sequence.next().unwrap(),
            |_| Ok(true),
        );
        assert_eq!(n.unwrap(), 5);
    }

    #[test]
    fn tcp_partial_writes_advance_exactly_once() {
        let bytes = b"\0\x05hello";
        let mut chunks = [
            Ok::<usize, io::Error>(1),
            Err(ErrorKind::Interrupted.into()),
            Ok(2),
            Err(ErrorKind::WouldBlock.into()),
            Err(ErrorKind::WouldBlock.into()),
            Ok(4),
        ]
        .into_iter();
        let mut waits = [Err(ErrorKind::Interrupted.into()), Ok(false)].into_iter();
        let mut written = Vec::new();
        send_frame(
            bytes,
            |tail| {
                assert_eq!(tail, &bytes[written.len()..]);
                let count = chunks.next().unwrap()?;
                written.extend_from_slice(&tail[..count]);
                Ok(count)
            },
            |left| {
                assert!(left <= WRITE_BUDGET && !left.is_zero());
                waits.next().unwrap()
            },
        )
        .unwrap();
        assert_eq!(written, bytes);
        assert_eq!((chunks.len(), waits.len()), (0, 0));
        assert_eq!(
            send_frame(bytes, |_| Ok(0), |_| unreachable!())
                .unwrap_err()
                .kind(),
            ErrorKind::WriteZero
        );
    }

    #[test]
    fn tcp_failed_partial_write_poisoned() -> io::Result<()> {
        let (_peer, mut stream) = pair()?;
        let mut submitted = Vec::new();
        let error = stream
            .transmit_with(b"hello", |_, frame| {
                send_frame(
                    frame,
                    |bytes| {
                        if submitted.is_empty() {
                            submitted.extend_from_slice(&bytes[..3]);
                            Ok(3)
                        } else {
                            assert_eq!(bytes, b"ello");
                            Err(ErrorKind::WouldBlock.into())
                        }
                    },
                    |_| Err(ErrorKind::TimedOut.into()),
                )
            })
            .unwrap_err();
        assert_eq!(error.kind(), ErrorKind::TimedOut);
        assert_eq!(submitted, b"\0\x05h");
        assert_eq!(
            stream.transmit(b"later").unwrap_err().kind(),
            ErrorKind::BrokenPipe
        );
        assert_eq!(
            stream
                .receive(&mut [0; 8], Duration::ZERO)
                .unwrap_err()
                .kind(),
            ErrorKind::BrokenPipe
        );
        Ok(())
    }

    #[test]
    fn tcp_ambiguous_pending_io_is_never_resubmitted() -> io::Result<()> {
        let mut attempts = 0;
        let e = nonblocking(
            Instant::now(),
            Duration::from_secs(1),
            || {
                attempts += 1;
                Err(Error::from_raw_os_error(997))
            },
            |_| unreachable!(),
        )
        .unwrap_err();
        assert_eq!((attempts, e.raw_os_error()), (1, Some(997)));
        let (_peer, mut stream) = pair()?;
        let mut issued = 0;
        let e = stream
            .transmit_with(b"data", |_, frame| {
                send_frame(
                    frame,
                    |_| {
                        issued += 1;
                        if issued == 1 {
                            Ok(2)
                        } else {
                            Err(Error::from_raw_os_error(997))
                        }
                    },
                    |_| unreachable!(),
                )
            })
            .unwrap_err();
        assert_eq!((issued, e.raw_os_error()), (2, Some(997)));
        assert_eq!(
            stream.transmit(b"data").unwrap_err().kind(),
            ErrorKind::BrokenPipe
        );
        Ok(())
    }

    #[test]
    fn tcp_spurious_readiness_does_not_extend_deadline() {
        let mut called = 0;
        let e = nonblocking(
            Instant::now(),
            Duration::from_millis(5),
            || {
                called += 1;
                assert_eq!(called, 1);
                Err(ErrorKind::WouldBlock.into())
            },
            |left| {
                thread::sleep(left + Duration::from_millis(5));
                Ok(false)
            },
        )
        .unwrap_err();
        assert_eq!(e.kind(), ErrorKind::TimedOut);
        assert_eq!(called, 1);
    }

    #[test]
    fn tcp_rejects_empty_or_oversize_before_writing() -> io::Result<()> {
        let (mut peer, mut stream) = pair()?;
        for packet in [&[][..], &[1; wire::PACKET + 1]] {
            assert_eq!(
                stream.transmit(packet).unwrap_err().kind(),
                ErrorKind::InvalidInput
            );
        }
        stream.transmit(&[23; wire::PACKET])?;
        let mut frame = [0; wire::PACKET + 2];
        peer.read_exact(&mut frame)?;
        assert_eq!(
            u16::from_be_bytes([frame[0], frame[1]]) as usize,
            wire::PACKET
        );
        assert!(frame[2..].iter().all(|b| *b == 23));
        Ok(())
    }
}
