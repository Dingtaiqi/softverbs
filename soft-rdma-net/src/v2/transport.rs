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

/// Length-prefix frames over TCP. Retain incomplete headers and payloads if a
/// receive deadline expires. A partial write always poisons the entire session.
pub struct Stream {
    socket: TcpStream,
    // A single read can contain a prefix, payload and multiple following
    // frames. Preserve leftovers across timeout boundaries. At most one
    // incomplete wire frame ever needs to be compacted.
    buffer: Box<[u8; 16 * 1024]>,
    head: usize,
    end: usize,
    timeout: Option<Duration>,
}

impl Stream {
    pub fn new(socket: TcpStream) -> io::Result<Self> {
        socket.set_nodelay(true)?;
        socket.set_write_timeout(Some(Duration::from_secs(2)))?;
        Ok(Self {
            socket,
            buffer: Box::new([0; 16 * 1024]),
            head: 0,
            end: 0,
            timeout: None,
        })
    }
}

impl Transport for Stream {
    fn transmit(&mut self, packet: &[u8]) -> io::Result<()> {
        if packet.len() > wire::PACKET {
            return Err(ErrorKind::InvalidInput.into());
        }
        let mut buf = [0; wire::PACKET + 2];
        buf[..2].copy_from_slice(&(packet.len() as u16).to_be_bytes());
        buf[2..2 + packet.len()].copy_from_slice(packet);
        self.socket.write_all(&buf[..packet.len() + 2])
    }
    fn receive(&mut self, into: &mut [u8], timeout: Duration) -> io::Result<usize> {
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
            let remain = timeout
                .checked_sub(started.elapsed())
                .ok_or(ErrorKind::TimedOut)?;
            let period = timeout_ms(remain);
            if self.timeout != Some(period) {
                self.socket.set_read_timeout(Some(period))?;
                self.timeout = Some(period);
            }
            if self.head != 0 {
                self.buffer.copy_within(self.head..self.end, 0);
                self.end -= self.head;
                self.head = 0;
            }
            let n = self.socket.read(&mut self.buffer[self.end..])?;
            if n == 0 {
                return Err(ErrorKind::UnexpectedEof.into());
            }
            self.end += n;
        }
    }
}
