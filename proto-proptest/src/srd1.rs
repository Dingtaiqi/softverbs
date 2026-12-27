// SPDX-License-Identifier: MIT OR Apache-2.0
include!(concat!(env!("OUT_DIR"), "/srd1.rs"));

pub(crate) fn roundtrips(n: u64) -> u64 {
    let mut seed = crate::SEED;
    let mut digest = 0u64;
    let mut data = [0u8; MAX_PAYLOAD];
    let mut bytes = [0u8; HEADER + MAX_PAYLOAD];
    let ops = [
        Op::Hello,
        Op::Send,
        Op::Write,
        Op::Immediate,
        Op::Read,
        Op::Close,
    ];
    let statuses = [
        Status::Success,
        Status::LocalAccessErr,
        Status::RemAccessErr,
        Status::InvalidState,
        Status::ReceiverNotReady,
        Status::LocalLengthErr,
        Status::QueueFull,
        Status::BadOpcode,
    ];
    for i in 0..n {
        let x = crate::step(&mut seed);
        let qp = if i & 1 == 0 { SERVER } else { CLIENT };
        let op = ops[(i as usize / 2) % ops.len()];
        let transfer = !matches!(op, Op::Hello | Op::Close);
        let status = if qp == SERVER || !transfer || (i / 12).is_multiple_of(2) {
            Status::Success
        } else {
            statuses[(i as usize / 24) % statuses.len()]
        };
        let len = if !transfer {
            0
        } else if (i / 12).is_multiple_of(4096) {
            MAX_PAYLOAD
        } else {
            1 + (x >> 57) as usize
        };
        let frame = Frame {
            op,
            status,
            qp,
            psn: i as u32,
            key: 1 + (x >> 34) as u32,
            offset: x & 0x7fff,
            len: len as u32,
            imm: if op == Op::Immediate { x as u32 } else { 0 },
        };
        let send = matches!(
            (qp, op),
            (SERVER, Op::Send | Op::Write | Op::Immediate) | (CLIENT, Op::Read)
        ) && status == Status::Success;
        let payload = if send {
            &mut data[..len]
        } else {
            &mut data[..0]
        };
        payload.fill((x >> 34) as u8);
        let packet = frame.encode(payload, &mut bytes).unwrap();
        assert_eq!(packet.len(), HEADER + payload.len());
        assert_eq!(&packet[..4], b"SRD1");
        assert_eq!(&packet[20..28], &frame.offset.to_be_bytes());
        let (got, content) = Frame::decode(packet, qp, i as u32).unwrap();
        assert_eq!(got, frame);
        assert_eq!(content, payload);
        digest =
            digest.rotate_left(9) ^ u64::from(got.key) ^ u64::from(got.len) ^ content.len() as u64;
    }
    digest
}

#[test]
fn all_supported_opcodes_and_statuses() {
    roundtrips(257);
}
