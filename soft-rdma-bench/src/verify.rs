use super::*;
use soft_rdma_core::{Status, WorkCompletion, WorkRequest};
use std::{process::Command, time::Duration};

const N: u32 = 32;
const WORD: u32 = 0xface_beef;

fn receive(ep: &mut Endpoint, id: u64, n: u32) -> io::Result<()> {
    ep.post_receive(ep.mr().request(id, Opcode::Recv, n))
        .map_err(status)
}

fn wait(ep: &mut Endpoint, id: u64, n: u32) -> io::Result<WorkCompletion> {
    let wc = ep.wait_receive(Duration::from_secs(5))?;
    check(
        wc.id == id && wc.bytes == n && wc.status == Status::Success && wc.opcode == Opcode::Recv,
        "receive completion mismatch",
    )?;
    Ok(wc)
}
fn issue(ep: &mut Endpoint, wr: WorkRequest, want: Status) -> io::Result<()> {
    ep.post(wr).map_err(status)?;
    let wc = ep
        .poll()
        .ok_or_else(|| io::Error::other("missing local completion"))?;
    if wc.status != want
        || wc.id != wr.id
        || wc.opcode != wr.opcode
        || wc.bytes != if want == Status::Success { wr.len } else { 0 }
    {
        return Err(io::Error::other(format!("expected {want:?}, got {wc:?}")));
    }
    Ok(())
}
fn signal(ep: &mut Endpoint) -> io::Result<()> {
    issue(ep, ep.mr().request(0, Opcode::Send, 0), Status::Success)
}
fn validate(ep: &Endpoint, want: &[u8]) -> io::Result<()> {
    let mut bytes = [0; N as usize];
    ep.load(0, &mut bytes).map_err(status)?;
    check(bytes == want, "mapped payload mismatch")
}

pub fn worker(name: &str, deny: bool) -> io::Result<()> {
    let access = if deny {
        Access::LOCAL_WRITE | Access::REMOTE_READ
    } else {
        Access::ALL
    };
    let mut ep = Endpoint::open(name, N, access)?;
    receive(&mut ep, 1, N)?;
    if !deny {
        receive(&mut ep, 2, N)?
    }
    signal(&mut ep)?;
    let wc = wait(&mut ep, 1, N)?;
    check(wc.immediate.is_none(), "unexpected immediate")?;
    validate(&ep, &[0x11; 32])?;
    check(
        ep.aliased().map_err(status)?,
        "SEND did not publish an alias",
    )?;
    if deny {
        return Ok(());
    }
    ep.store(0, &[0x22; 32]).map_err(status)?;
    signal(&mut ep)?;
    let wc = wait(&mut ep, 2, 4)?;
    check(wc.immediate == Some(WORD), "bad immediate")?;
    let mut expected = [0x33; 32];
    expected[4..8].fill(0x44);
    validate(&ep, &expected)
}

fn initiator(ep: &mut Endpoint, deny: bool) -> io::Result<()> {
    wait(ep, 0, 0)?;
    let key = ep
        .peer()
        .ok_or_else(|| io::Error::other("missing peer"))?
        .rkey;
    let mut wr = ep.mr().request(70, Opcode::RdmaWrite, N);
    wr.rkey = key;
    ep.store(0, &[0x11; 32]).map_err(status)?;
    if deny {
        issue(ep, wr, Status::RemAccessErr)?;
        wr.opcode = Opcode::RdmaRead;
        issue(ep, wr, Status::Success)?;
        validate(ep, &[0; 32])?;
        ep.store(0, &[0x11; 32]).map_err(status)?;
        return issue(ep, ep.mr().request(71, Opcode::Send, N), Status::Success);
    }
    receive(ep, 3, 0)?;
    issue(ep, ep.mr().request(71, Opcode::Send, N), Status::Success)?;
    wait(ep, 3, 0)?;
    validate(ep, &[0x11; 32])?;
    wr.opcode = Opcode::RdmaRead;
    issue(ep, wr, Status::Success)?;
    validate(ep, &[0x22; 32])?;
    check(
        ep.aliased().map_err(status)?,
        "READ did not publish an alias",
    )?;
    wr.opcode = Opcode::RdmaWrite;
    ep.store(0, &[0x33; 32]).map_err(status)?;
    issue(ep, wr, Status::Success)?;
    check(
        ep.aliased().map_err(status)?,
        "WRITE did not publish an alias",
    )?;
    ep.store(0, &[0x44; 4]).map_err(status)?;
    wr.rkey = key ^ 1;
    issue(ep, wr, Status::RemAccessErr)?;
    wr.rkey = key;
    wr.local_offset = 1;
    issue(ep, wr, Status::LocalLengthErr)?;
    wr.local_offset = 0;
    wr.lkey ^= 1;
    issue(ep, wr, Status::LocalAccessErr)?;
    wr.lkey ^= 1;
    for op in [
        Opcode::RdmaRead,
        Opcode::RdmaWrite,
        Opcode::RdmaWriteWithImm,
    ] {
        wr.opcode = op;
        for bad in [1, u64::MAX] {
            wr.remote_offset = bad;
            issue(ep, wr, Status::RemAccessErr)?;
        }
    }
    wr.remote_offset = 4;
    wr.len = 4;
    wr.immediate = WORD;
    issue(ep, wr, Status::Success)
}

pub fn shm() -> io::Result<()> {
    for process in [false, true] {
        for deny in [false, true] {
            let name = unique();
            let mut ep = Endpoint::create(&name, N, Access::ALL)?;
            receive(&mut ep, 0, 0)?;
            if process {
                let mut child = Command::new(std::env::current_exe()?)
                    .args(["shm-peer", &name, if deny { "deny" } else { "all" }])
                    .spawn()?;
                let result = initiator(&mut ep, deny);
                if result.is_err() {
                    let _ = child.kill();
                }
                let code = child.wait()?;
                result?;
                check(code.success(), "shared-memory child failed")?;
            } else {
                let peer = std::thread::spawn(move || worker(&name, deny));
                let result = initiator(&mut ep, deny);
                let peer_result = join(peer);
                result?;
                peer_result?;
            }
        }
        let kind = if process {
            "two-process"
        } else {
            "single-process"
        };
        println!(
            "PASS backend=shm scope={kind} SEND RECV WRITE WRITE_WITH_IMM READ COW lkey rkey bounds permissions WC_REM_ACCESS_ERR"
        );
    }
    Ok(())
}

pub fn network(backend: &str) -> io::Result<()> {
    let (a, b) = Socket::pair(backend)?;
    let peer = std::thread::spawn(move || serve(b, Access::ALL));
    let mut c = Client::start(a)?;
    let key = c.rkey();
    let mut data = [0x31; 64];
    for (i, op) in [Opcode::Send, Opcode::RdmaWrite, Opcode::RdmaWriteWithImm]
        .into_iter()
        .enumerate()
    {
        data.fill(0xa1 + i as u8);
        let offset = if op == Opcode::Send { 0 } else { 123 };
        let expected = data;
        check(
            c.request(op, key, offset, &mut data, WORD)? == Status::Success,
            "network transfer failed",
        )?;
        data.fill(0);
        check(
            c.request(Opcode::RdmaRead, key, offset, &mut data, 0)? == Status::Success
                && data == expected,
            "network readback mismatch",
        )?;
    }
    data.fill(0);
    for (k, addr) in [
        (key ^ 1, 123),
        (key, u64::MAX),
        (key, MAX_PAYLOAD as u64 - 1),
    ] {
        check(
            c.request(Opcode::RdmaWrite, k, addr, &mut data, 0)? == Status::RemAccessErr,
            "network access check failed",
        )?;
    }
    c.finish()?;
    let r = join(peer)?;
    check(
        r.operations == 6
            && r.receives == 2
            && r.last_receive.and_then(|wc| wc.immediate) == Some(WORD)
            && r.data[123..187] == [0xa3; 64],
        "network responder mismatch",
    )?;
    println!(
        "PASS backend={backend} SEND RECV WRITE WRITE_WITH_IMM READ rkey bounds WC_REM_ACCESS_ERR operations={} receives={}",
        r.operations, r.receives
    );
    Ok(())
}
