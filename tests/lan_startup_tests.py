"""Portable subprocess integration tests; no third-party Python packages."""
import re
import socket
import subprocess
import sys
import time


def ports(count):
    sockets = [socket.socket() for _ in range(count)]
    try:
        for sock in sockets:
            sock.bind(("127.0.0.1", 0))
        return [sock.getsockname()[1] for sock in sockets]
    finally:
        for sock in sockets:
            sock.close()


def exercise(executable, count, missing=False, absent_p0=False, blocked_data=False):
    allocated = ports(count * 2 + 2)
    children = []
    blocker = None
    try:
        if blocked_data:
            blocker = socket.socket()
            blocker.bind(("127.0.0.1", allocated[3]))
            blocker.listen()
        for i in range(count):
            if absent_p0 and i == 0:
                continue
            args = [executable, "p0" if i == 0 else "worker", "--ip", "127.0.0.1",
                    "--membership-port", str(allocated[2*i]), "--data-port", str(allocated[2*i+1]),
                    "--local-test", "--timeout-ms", "3000" if (missing or absent_p0 or blocked_data) else "20000"]
            args += (["--count", str(count + int(missing))] if i == 0 else
                     ["--bootstrap", f"127.0.0.1:{allocated[0]}"])
            children.append(subprocess.Popen(args, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                                             text=True, creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0)))
        outputs = []
        for child in children:
            output, _ = child.communicate(timeout=35)
            outputs.append(output)
            if missing or absent_p0 or blocked_data:
                assert child.returncode != 0 and "LAN failure:" in output, output
                assert "PASS rank=" not in output, output
            else:
                assert child.returncode == 0 and "PASS rank=" in output, output
        if not (missing or absent_p0 or blocked_data):
            reports = [re.search(r"RUNNING rank=(\d+) run=(\S+) digest=(\S+)", o).groups() for o in outputs]
            assert {int(r[0]) for r in reports} == set(range(count)), reports
            assert len({(r[1], r[2]) for r in reports}) == 1, reports
        print(f"PASS processes={count} missing={missing} absent_p0={absent_p0} blocked_data={blocked_data}")
    finally:
        for child in children:
            if child.poll() is None:
                child.kill()
            child.wait()
        if blocker:
            blocker.close()


def process_loss(executable, victim):
    """Loss during FORMING must terminate survivors without self-election."""
    allocated = ports(4)
    children = []
    try:
        for i in range(2):
            args = [executable, "p0" if i == 0 else "worker", "--ip", "127.0.0.1",
                    "--membership-port", str(allocated[2*i]), "--data-port", str(allocated[2*i+1]),
                    "--local-test", "--timeout-ms", "2500"]
            args += (["--count", "3"] if i == 0 else ["--bootstrap", f"127.0.0.1:{allocated[0]}"])
            children.append(subprocess.Popen(args, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                                             text=True, creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0)))
        # Wait until both listeners accept TCP before injecting a process crash.
        end = time.monotonic() + 2
        for port in allocated[::2]:
            while True:
                try:
                    with socket.create_connection(("127.0.0.1", port), timeout=0.1):
                        break
                except OSError:
                    if time.monotonic() > end:
                        raise AssertionError("membership listener did not start")
                    time.sleep(0.02)
        children[victim].kill()
        survivor = children[1-victim]
        output, _ = survivor.communicate(timeout=12)
        assert survivor.returncode != 0 and "LAN failure:" in output, output
        assert "RUNNING" not in output and "PASS rank=" not in output, output
        print(f"PASS loss during startup: {'p0' if victim == 0 else 'worker'}")
    finally:
        for child in children:
            if child.poll() is None:
                child.kill()
            child.wait()


if __name__ == "__main__":
    exercise(sys.argv[1], 1)
    exercise(sys.argv[1], 3)
    exercise(sys.argv[1], 2, missing=True)
    exercise(sys.argv[1], 2, absent_p0=True)
    exercise(sys.argv[1], 2, blocked_data=True)
    process_loss(sys.argv[1], 0)
    process_loss(sys.argv[1], 1)
