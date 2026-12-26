"""Loopback-only interoperability fixture for hosts without a shared IP route.

One SRD1 session per child. Exchange bounded datagrams with this repository's
Linux responder. The SSH stream is exclusively a test fixture, never a benchmark.
"""
from pathlib import Path
import socket
import subprocess
import sys

BIN = Path(__file__).resolve().parents[1] / "target/release/soft-rdma-bench"
inp = sys.stdin.buffer


def reply(data):
    sys.stdout.buffer.write(len(data).to_bytes(2,"little") + data)
    sys.stdout.buffer.flush()


def exercise():
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sock:
        sock.bind(("127.0.0.1",0))
        sock.settimeout(5)
        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as reservation:
            reservation.bind(("127.0.0.1",0))
            dest = reservation.getsockname()
        sock.connect(dest)
        args = [BIN,"serve","udp","127.0.0.1:%d" % dest[1],
                "127.0.0.1:%d" % sock.getsockname()[1]]
        child = subprocess.Popen(args, stdin=subprocess.DEVNULL, stdout=subprocess.PIPE)
        try:
            ready = child.stdout.readline()
            if not ready.startswith(b"READY"):
                raise RuntimeError("responder could not bind")
            reply(b"READY")
            for _ in range(128):
                n = int.from_bytes(inp.read(2), "little")
                if not 40 <= n <= 16424:
                    raise ValueError("bad packet size")
                packet = inp.read(n)
                if len(packet) != n or packet[:4] != b"SRD1":
                    raise ValueError("bad packet")
                sock.send(packet)
                reply(sock.recv(16425))
                if packet[4] == 6:
                    break
            status = child.wait(timeout=5)
            report = child.stdout.readline().strip()
            if status or not report.startswith(b"PASS"):
                raise RuntimeError("responder failed")
            reply(report)
        finally:
            if child.poll() is None:
                child.terminate()
                child.wait(timeout=5)


if __name__ == "__main__":
    for _ in range(8):
        exercise()
