// SPDX-License-Identifier: MIT OR Apache-2.0
use super::MAX_PAYLOAD;
use soft_rdma_core::Status;
use std::io::{self, ErrorKind};

pub const HEADER: usize = 40;
pub const CLIENT: u32 = 1;
pub const SERVER: u32 = 2;

#[repr(u8)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Op {
    Hello = 0,
    Send = 1,
    Write = 3,
    Immediate = 4,
    Read = 5,
    Close = 6,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Frame {
    pub op: Op,
    pub status: Status,
    pub psn: u32,
    pub qp: u32,
    pub key: u32,
    pub offset: u64,
    pub len: u32,
    pub imm: u32,
}
fn checksum(packet: &[u8]) -> u32 {
    let mut crc = crc32fast::Hasher::new();
    crc.update(&packet[..36]);
    crc.update(&packet[HEADER..]);
    crc.finalize()
}
impl Frame {
    fn expected(self) -> io::Result<usize> {
        if self.len as usize > MAX_PAYLOAD
            || (self.qp == SERVER && self.status != Status::Success)
            || (matches!(self.op, Op::Hello | Op::Close) && self.len != 0)
        {
            return Err(ErrorKind::InvalidData.into());
        }
        let payload = matches!(
            (self.qp, self.op),
            (CLIENT, Op::Read) | (SERVER, Op::Send | Op::Write | Op::Immediate)
        );
        Ok(if payload && self.status == Status::Success {
            self.len as usize
        } else {
            0
        })
    }
    pub fn encode<'a>(self, payload: &[u8], buffer: &'a mut [u8]) -> io::Result<&'a [u8]> {
        if self.expected()? != payload.len() || buffer.len() < HEADER + payload.len() {
            return Err(ErrorKind::InvalidInput.into());
        }
        let p = &mut buffer[..HEADER + payload.len()];
        p[..4].copy_from_slice(b"SRD1");
        p[4] = self.op as u8;
        p[5] = u8::from(self.qp == CLIENT);
        p[6] = self.status as u8;
        p[7] = 0;
        p[8..12].copy_from_slice(&self.psn.to_be_bytes());
        p[12..16].copy_from_slice(&self.qp.to_be_bytes());
        p[16..20].copy_from_slice(&self.key.to_be_bytes());
        p[20..28].copy_from_slice(&self.offset.to_be_bytes());
        p[28..32].copy_from_slice(&self.len.to_be_bytes());
        p[32..36].copy_from_slice(&self.imm.to_be_bytes());
        p[HEADER..].copy_from_slice(payload);
        let crc = checksum(p);
        p[36..40].copy_from_slice(&crc.to_be_bytes());
        Ok(p)
    }
    pub fn decode(p: &[u8], qp: u32, psn: u32) -> io::Result<(Self, &[u8])> {
        if !(HEADER..=HEADER + MAX_PAYLOAD).contains(&p.len())
            || &p[..4] != b"SRD1"
            || p[5] != u8::from(qp == CLIENT)
            || p[7] != 0
        {
            return Err(ErrorKind::InvalidData.into());
        }
        let word = |i: usize| u32::from_be_bytes(p[i..i + 4].try_into().unwrap());
        if word(8) != psn || word(12) != qp || word(36) != checksum(p) {
            return Err(ErrorKind::InvalidData.into());
        }
        let op = match p[4] {
            0 => Op::Hello,
            1 => Op::Send,
            3 => Op::Write,
            4 => Op::Immediate,
            5 => Op::Read,
            6 => Op::Close,
            _ => return Err(ErrorKind::InvalidData.into()),
        };
        let status = match p[6] {
            0 => Status::Success,
            1 => Status::LocalAccessErr,
            2 => Status::RemAccessErr,
            3 => Status::InvalidState,
            4 => Status::ReceiverNotReady,
            5 => Status::LocalLengthErr,
            6 => Status::QueueFull,
            7 => Status::BadOpcode,
            _ => return Err(ErrorKind::InvalidData.into()),
        };
        let header = Self {
            op,
            status,
            psn,
            qp,
            key: word(16),
            offset: u64::from_be_bytes(p[20..28].try_into().unwrap()),
            len: word(28),
            imm: word(32),
        };
        if header.expected()? != p.len() - HEADER {
            return Err(ErrorKind::InvalidData.into());
        }
        Ok((header, &p[HEADER..]))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    fn request() -> Frame {
        Frame {
            op: Op::Write,
            qp: SERVER,
            status: Status::Success,
            psn: 42,
            key: 11,
            offset: 32,
            len: 3,
            imm: 123,
        }
    }
    #[test]
    fn exact_frame_and_replay_rejection() {
        let mut p = [0; 43];
        let frame = request();
        let bytes = frame.encode(b"abc", &mut p).unwrap();
        assert_eq!(
            Frame::decode(bytes, SERVER, 42).unwrap(),
            (frame, &b"abc"[..])
        );
        assert!(Frame::decode(bytes, SERVER, 43).is_err());
        assert!(Frame::decode(bytes, CLIENT, 42).is_err());
        for i in 0..43 {
            assert!(Frame::decode(&bytes[..i], SERVER, 42).is_err())
        }
        for i in 0..43 {
            let mut corrupt = p;
            corrupt[i] ^= 1;
            assert!(Frame::decode(&corrupt, SERVER, 42).is_err())
        }
    }
    #[test]
    fn reject_invalid_lengths_and_controls_with_valid_crc() {
        for (i, v) in [(28, 1), (4, 2), (6, 99), (6, 2), (4, 6)] {
            let mut p = [0; 43];
            request().encode(b"abc", &mut p).unwrap();
            p[i] = v;
            let crc = checksum(&p);
            p[36..40].copy_from_slice(&crc.to_be_bytes());
            assert!(Frame::decode(&p, SERVER, 42).is_err())
        }
    }
}

#[cfg(test)]
#[path = "../../proto-proptest/src/srd1.rs"]
mod contracts;
