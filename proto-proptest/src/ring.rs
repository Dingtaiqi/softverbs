// SPDX-License-Identifier: MIT OR Apache-2.0
include!("../../soft-rdma-shm/src/ring.rs");

pub(crate) fn roundtrips(n: u64) -> u64 {
    let mut seed = crate::SEED;
    let q = Ring {
        head: AtomicU32::new(u32::MAX - 1),
        tail: AtomicU32::new(u32::MAX - 1),
        slots: std::array::from_fn(|_| UnsafeCell::new((0u64, 0u64))),
    };
    let mut sent = 0;
    let mut group = 0;
    let mut digest = 0u64;
    let mut expected = [(0, 0); DEPTH];
    while sent < n {
        let count = ((n - sent) as usize).min(1 + group % DEPTH);
        assert_eq!(q.available(), DEPTH);
        for (i, entry) in expected[..count].iter_mut().enumerate() {
            *entry = (sent + i as u64, crate::step(&mut seed));
            assert!(q.push(*entry));
            assert_eq!(q.available(), DEPTH - i - 1);
        }
        if count == DEPTH {
            assert!(q.full());
            assert!(!q.push((0, 0)));
        }
        for &entry in &expected[..count] {
            assert_eq!(q.peek(), Some(entry));
            let got = q.pop().unwrap();
            assert_eq!(got, entry);
            digest = digest.rotate_left(9) ^ got.0 ^ got.1;
        }
        assert!(q.pop().is_none());
        sent += count as u64;
        group += 1;
    }
    digest
}

#[test]
fn wrap_with_partial_groups() {
    roundtrips(4097);
}
