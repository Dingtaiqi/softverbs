//! A delayed response must be retransmitted from the first READ snapshot,
//! even if a second QP has since overwritten the same remote bytes.
use soft_rdma_core::Access;
use soft_rdma_core::Opcode::{RdmaRead, RdmaWrite};
use soft_rdma_net::{
    Socket,
    v2::{self, Client, Registry, Transport},
};
use std::{
    io,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering::SeqCst},
        mpsc,
    },
    thread,
    time::Duration,
};
struct HoldRead {
    sock: Socket,
    hold: Arc<AtomicBool>,
    notify: Option<mpsc::Sender<()>>,
}
impl Transport for HoldRead {
    fn transmit(&mut self, p: &[u8]) -> io::Result<()> {
        if self.hold.load(SeqCst)
            && p[4..6] == [1, 0]
            && p[16..20] == 1u32.to_be_bytes()
            && p[28..32] == 4_194_305u32.to_be_bytes()
        {
            if let Some(t) = self.notify.take() {
                t.send(()).unwrap()
            }
            return Ok(());
        }
        self.sock.transmit(p)
    }
    fn receive(&mut self, out: &mut [u8], t: Duration) -> io::Result<usize> {
        self.sock.receive(out, t)
    }
}
#[test]
fn read_snapshot_survives_other_qp_overwrite() -> io::Result<()> {
    let (a, b) = Socket::pair("udp")?;
    let (tx, rx) = mpsc::channel();
    let hold = Arc::new(AtomicBool::new(false));
    let transport = HoldRead {
        sock: b,
        hold: hold.clone(),
        notify: Some(tx),
    };
    let peer = thread::spawn(move || v2::serve(transport, Access::ALL));
    let c = Client::connect(a)?;
    let mut q1 = c.open()?;
    let mut q2 = c.open()?;
    assert_eq!(q1.id(), 1);
    let n = 4_194_304;
    let r = c.register(n + 9, Access::ALL)?;
    let mut reg = Registry::default();
    let mrs: Vec<_> = (0..32)
        .map(|_| reg.register(n / 32 + 10, Access::ALL).unwrap())
        .collect();
    let sg: Vec<_> = mrs.iter().map(|m| m.sge(3, n / 32)).collect();
    let content: Vec<_> = (0..n)
        .map(|j| (j.wrapping_mul(100003) >> 12) as u8)
        .collect();
    reg.scatter(&sg, &content).unwrap();
    let mut wr = mrs[0].request(1, RdmaWrite, n);
    wr.rkey = r.rkey;
    wr.remote_offset = 7;
    assert_eq!(q1.submit(&mut reg, wr, &sg)?.bytes, n);
    reg.scatter(&sg, &vec![0; n as usize]).unwrap();
    wr.opcode = RdmaRead;
    hold.store(true, SeqCst);
    let worker = thread::spawn(move || -> io::Result<()> {
        assert_eq!(q1.submit(&mut reg, wr, &sg)?.bytes, n);
        let actual = reg.gather(&sg).unwrap();
        assert_eq!(actual.iter().zip(&content).position(|(x, y)| x != y), None);
        assert_eq!(actual.len(), content.len());
        q1.close()?;
        Ok(())
    });
    rx.recv_timeout(Duration::from_secs(2)).unwrap();
    let mut reg2 = Registry::default();
    let local = reg2.register(8, Access::ALL).unwrap();
    let dst = [local.sge(0, 8)];
    let mut update = local.request(3, RdmaWrite, 8);
    update.rkey = r.rkey;
    update.remote_offset = 7;
    reg2.scatter(&dst, b"replaced").unwrap();
    assert_eq!(q2.submit(&mut reg2, update, &dst)?.bytes, 8);
    hold.store(false, SeqCst);
    update.opcode = RdmaRead;
    reg2.scatter(&dst, b"poisoned").unwrap();
    assert_eq!(q2.submit(&mut reg2, update, &dst)?.bytes, 8);
    assert_eq!(reg2.gather(&dst).unwrap(), b"replaced");
    worker.join().unwrap()?;
    q2.close()?;
    c.deregister(r.rkey)?;
    let client = c.finish()?;
    let server = peer.join().unwrap()?;
    assert!(client.peak_pending >= 2);
    assert!(server.retransmits >= 12);
    assert_eq!((client.operations, server.operations), (4, 4));
    assert_eq!(server.remaining, (0, 0, 0, 0, 0));
    eprintln!("snapshot client={client:?} server={server:?}");
    Ok(())
}
