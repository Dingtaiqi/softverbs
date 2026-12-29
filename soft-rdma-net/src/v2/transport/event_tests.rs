// SPDX-License-Identifier: MIT OR Apache-2.0
use super::*;
use std::cell::Cell;

fn budget() -> io::Result<Duration> {
    Ok(Duration::from_secs(1))
}

#[test]
fn tcp_event_classification_uses_only_signaled_slots() {
    use ReadEnd::*;
    for (close, read, expected) in [
        ((false, 10054), (false, 10053), None),
        ((false, 10054), (true, 0), None),
        ((false, 10054), (true, 10053), Some(Os(10053))),
        ((true, 0), (false, 10053), Some(Eof)),
        ((true, 0), (true, 0), Some(Eof)),
        ((true, 0), (true, 10053), Some(Os(10053))),
        ((true, 10054), (true, 10053), Some(Os(10054))),
    ] {
        assert_eq!(terminal_from_events(close, read), expected);
    }
}

#[test]
fn tcp_event_drains_tail_across_deadline_and_preserves_original_error() {
    for last in [Ok(0), Err(ErrorKind::WouldBlock.into())] {
        let mut state = ReadState::default();
        let expired = Cell::new(false);
        let e = state
            .read(
                || {
                    if expired.get() {
                        Err(ErrorKind::TimedOut.into())
                    } else {
                        budget()
                    }
                },
                || Err(ErrorKind::WouldBlock.into()),
                |_| {
                    expired.set(true);
                    Ok(Some(ReadEnd::Os(10054)))
                },
            )
            .unwrap_err();
        assert_eq!(e.kind(), ErrorKind::TimedOut);
        for count in [16_384, 6] {
            assert_eq!(
                state
                    .read(budget, || Ok(count), |_| panic!("lost close event"))
                    .unwrap(),
                count
            );
        }
        let mut last = Some(last);
        let e = state
            .read(budget, || last.take().unwrap(), |_| unreachable!())
            .unwrap_err();
        assert_eq!(e.raw_os_error(), Some(10054));
        let e = state
            .read(|| unreachable!(), || unreachable!(), |_| unreachable!())
            .unwrap_err();
        assert_eq!(e.raw_os_error(), Some(10054));
    }
    let mut state = ReadState::Tail(ReadEnd::Eof);
    assert_eq!(
        state
            .read(
                budget,
                || Err(ErrorKind::WouldBlock.into()),
                |_| unreachable!()
            )
            .unwrap_err()
            .kind(),
        ErrorKind::UnexpectedEof
    );
}

#[test]
fn tcp_read_error_997_wins_and_never_retries() {
    for mut state in [ReadState::default(), ReadState::Tail(ReadEnd::Os(10054))] {
        let mut attempts = 0;
        for _ in 0..2 {
            let e = state
                .read(
                    budget,
                    || {
                        attempts += 1;
                        Err(Error::from_raw_os_error(997))
                    },
                    |_| unreachable!(),
                )
                .unwrap_err();
            assert_eq!(e.raw_os_error(), Some(997));
        }
        assert_eq!(attempts, 1);
    }
}

#[test]
fn tcp_terminal_timeout_is_fatal_but_wait_timeout_is_retryable() {
    let mut state = ReadState::default();
    let empty = || Err(ErrorKind::WouldBlock.into());
    let e = state
        .read(budget, empty, |_| Err(ErrorKind::TimedOut.into()))
        .unwrap_err();
    assert_eq!(e.kind(), ErrorKind::TimedOut);
    let mut reads = [
        Err(ErrorKind::WouldBlock.into()),
        Err(ErrorKind::Interrupted.into()),
        Ok(7),
    ]
    .into_iter();
    assert_eq!(
        state
            .read(budget, || reads.next().unwrap(), |_| Ok(None))
            .unwrap(),
        7
    );
    let e = state
        .read(budget, empty, |_| Ok(Some(ReadEnd::Os(10060))))
        .unwrap_err();
    for error in [
        e,
        state
            .read(budget, || unreachable!(), |_| unreachable!())
            .unwrap_err(),
    ] {
        assert_eq!(error.kind(), ErrorKind::ConnectionAborted);
        assert_eq!(
            error
                .get_ref()
                .unwrap()
                .downcast_ref::<Error>()
                .unwrap()
                .raw_os_error(),
            Some(10060)
        );
    }
}

#[cfg(windows)]
mod windows {
    use super::*;
    use std::{
        net::{Shutdown, TcpListener},
        process::Command,
        thread,
    };

    const WAIT: Duration = Duration::from_secs(3);
    fn pair() -> io::Result<(TcpStream, Stream)> {
        let listener = TcpListener::bind(("127.0.0.1", 0))?;
        let peer = TcpStream::connect(listener.local_addr()?)?;
        peer.set_nodelay(true)?;
        peer.set_read_timeout(Some(WAIT))?;
        peer.set_write_timeout(Some(WAIT))?;
        Ok((peer, Stream::new(listener.accept()?.0)?))
    }

    #[test]
    fn tcp_windows_rearm_after_stale_event_and_fragment_waits() -> io::Result<()> {
        let (mut peer, mut s) = pair()?;
        let mut buf = [0; 8];
        for round in 0..8 {
            // Let FD_READ become signaled and consume its data on the direct
            // recv path before asking for another frame.
            peer.write_all(&[0, 1, round])?;
            s.readable.wait_signal(WAIT)?;
            assert_eq!(s.receive(&mut buf, WAIT)?, 1);
            assert_eq!(buf[0], round);
            assert_eq!(
                s.receive(&mut buf, Duration::from_millis(5))
                    .unwrap_err()
                    .kind(),
                ErrorKind::TimedOut
            );
            // The previous indication was actually cleared. Otherwise a
            // stale manual-reset event would hide a busy loop here.
            assert_eq!(
                s.readable
                    .wait_signal(Duration::from_millis(2))
                    .unwrap_err()
                    .kind(),
                ErrorKind::TimedOut
            );
            assert!(!wait_writable(&s.socket, WAIT)?);
            peer.write_all(&[0])?;
            s.readable.wait_signal(WAIT)?;
            assert_eq!(
                s.receive(&mut buf, Duration::from_millis(5))
                    .unwrap_err()
                    .kind(),
                ErrorKind::TimedOut
            );
            assert_eq!(
                s.readable
                    .wait_signal(Duration::from_millis(2))
                    .unwrap_err()
                    .kind(),
                ErrorKind::TimedOut
            );
            peer.write_all(&[2, round, 99])?;
            s.readable.wait_signal(WAIT)?;
            assert_eq!(s.receive(&mut buf, WAIT)?, 2);
            assert_eq!(&buf[..2], &[round, 99]);
        }
        Ok(())
    }

    #[test]
    fn tcp_windows_close_signal_wakes_idle_reader() -> io::Result<()> {
        let (peer, mut s) = pair()?;
        peer.shutdown(Shutdown::Write)?;
        let end = s.readable.wait(&s.socket, WAIT)?;
        assert_eq!(end, Some(ReadEnd::Eof));
        for _ in 0..2 {
            assert_eq!(
                s.receive(&mut [0; 4], WAIT).unwrap_err().kind(),
                ErrorKind::UnexpectedEof
            );
        }
        Ok(())
    }

    #[test]
    fn tcp_windows_half_close_drains_multiple_buffers_then_reports_eof() -> io::Result<()> {
        let (mut peer, mut s) = pair()?;
        let child = thread::spawn(move || -> io::Result<()> {
            let mut bytes = Vec::new();
            for i in 0..48 {
                bytes.extend_from_slice(&900u16.to_be_bytes());
                bytes.extend_from_slice(&[i; 900]);
            }
            bytes.push(0);
            peer.write_all(&bytes)?;
            peer.shutdown(Shutdown::Write)?;
            let mut ack = [0; 4];
            peer.read_exact(&mut ack)?;
            assert_eq!(&ack, b"\x00\x02ok");
            Ok(())
        });
        let mut frame = [0; 900];
        for i in 0..48 {
            assert_eq!(s.receive(&mut frame, WAIT)?, 900);
            assert!(frame.iter().all(|b| *b == i));
        }
        assert_eq!(
            s.receive(&mut frame, WAIT).unwrap_err().kind(),
            ErrorKind::UnexpectedEof
        );
        s.transmit(b"ok")?;
        child.join().unwrap()
    }

    fn handles() -> io::Result<u32> {
        use windows_sys::Win32::System::Threading::{GetCurrentProcess, GetProcessHandleCount};
        let mut count = 0;
        // SAFETY: a process pseudo-handle and one writable counter are valid
        // for this synchronous query. The pseudo-handle is never closed.
        if unsafe { GetProcessHandleCount(GetCurrentProcess(), &mut count) } == 0 {
            return Err(Error::last_os_error());
        }
        Ok(count)
    }

    #[test]
    fn tcp_windows_event_handles_are_released() -> io::Result<()> {
        // Isolate process-wide counts from concurrent Rust tests.
        const NAME: &str =
            "v2::transport::event_tests::windows::tcp_windows_event_handles_are_released";
        let args = ["--exact", NAME, "--test-threads=1", "--nocapture"];
        if !std::env::args().skip(1).eq(args) {
            let out = Command::new(std::env::current_exe()?).args(args).output()?;
            let receipt = String::from_utf8_lossy(&out.stdout);
            assert!(
                out.status.success() && receipt.contains("PASS event_lifetimes=128"),
                "{receipt} {}",
                String::from_utf8_lossy(&out.stderr)
            );
            println!("{receipt}");
            return Ok(());
        }
        let cycle = || -> io::Result<()> {
            let (mut peer, mut s) = pair()?;
            peer.write_all(b"\x00\x03abc")?;
            s.readable.wait_signal(WAIT)?;
            let mut body = [0; 3];
            assert_eq!(s.receive(&mut body, WAIT)?, 3);
            assert_eq!(&body, b"abc");
            Ok(())
        };
        for _ in 0..8 {
            cycle()?;
        }
        let baseline = handles()?;
        for _ in 0..128 {
            cycle()?;
        }
        let after = handles()?;
        assert_eq!(baseline, after);
        println!("PASS event_lifetimes=128 handles={baseline}->{after}");
        Ok(())
    }
}
