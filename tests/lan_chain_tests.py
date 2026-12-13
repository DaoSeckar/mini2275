"""Six real processes on loopback; no firewall changes or external packages."""
import queue
import re
import socket
import subprocess
import sys
import threading
import time


def free_ports(count):
    sockets = [socket.socket() for _ in range(count)]
    try:
        for sock in sockets:
            sock.bind(("127.0.0.1", 0))
        return [sock.getsockname()[1] for sock in sockets]
    finally:
        for sock in sockets:
            sock.close()


class Child:
    def __init__(self, args):
        self.lines = []
        self.events = queue.Queue()
        self.process = subprocess.Popen(
            args, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True,
            creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0))
        self.reader = threading.Thread(target=self.read, daemon=True)
        self.reader.start()

    def read(self):
        for line in self.process.stdout:
            self.lines.append(line)
            self.events.put(line)
        self.events.put(None)

    def registered(self, rank):
        deadline = time.monotonic() + 10
        while True:
            try:
                line = self.events.get(timeout=max(0.01, deadline - time.monotonic()))
            except queue.Empty:
                raise AssertionError("registration timed out: " + "".join(self.lines))
            if line is None:
                raise AssertionError("process exited before registration: " + "".join(self.lines))
            if line.startswith(f"REGISTERED rank={rank} "):
                return

    def finish(self):
        code = self.process.wait(timeout=30)
        self.reader.join(timeout=2)
        assert not self.reader.is_alive(), "output reader did not finish"
        return code, "".join(self.lines)

    def close(self):
        if self.process.poll() is None:
            self.process.kill()
        self.process.wait(timeout=5)
        self.reader.join(timeout=2)
        self.process.stdout.close()


def exercise(executable, case):
    count = 6 if case == "chain" else 2
    ports = free_ports(2 * count)
    children = []
    try:
        for rank in range(1 if case == "missing" else count):
            args = [executable, "p0" if rank == 0 else "worker", "--ip", "127.0.0.1",
                    "--membership-port", str(ports[rank * 2]), "--data-port", str(ports[rank * 2 + 1]),
                    "--expect-rank", str(2 if case == "wrong-rank" and rank == 1 else rank),
                    "--local-test", "--timeout-ms", "2000" if case == "missing" else "20000"]
            args += ["--count", str(count)] if rank == 0 else ["--bootstrap", f"127.0.0.1:{ports[0]}"]
            child = Child(args)
            children.append(child)
            if not (case == "wrong-rank" and rank == 1):
                child.registered(rank)
        reports = []
        for rank, child in enumerate(children):
            code, output = child.finish()
            if case != "chain":
                assert code != 0 and "CHAIN failure:" in output and "PASS rank=" not in output, output
                if case == "wrong-rank" and rank == 1:
                    assert "expected rank p2 but assigned p1" in output, output
                continue
            assert code == 0, output
            assert f"PASS rank={rank} final_counter=5 verified_blocks=6" in output, output
            assert f"BLOCK process=p{rank} name=process/{rank}/memory handle={rank+1} owner=p{rank} size=4096" in output, output
            assert f"endpoint=127.0.0.1:{ports[rank * 2 + 1]} replicas=p{rank} version=0" in output, output
            if rank == 0:
                assert 'SENT from=p0 to=p1 message="Hello Word" counter=0' in output, output
            else:
                assert (f'RECEIVED process=p{rank} from=p{rank-1} message="Hello Word" '
                        f'received_counter={rank-1} counter={rank}') in output, output
            if 0 < rank < 5:
                assert f'SENT from=p{rank} to=p{rank+1} message="Hello Word" counter={rank}' in output, output
            if rank == 5:
                assert "SENT from=p5" not in output, output
            states = re.findall(r"STATE observer=p(\d+) peer=p(\d+) endpoint=(\S+) status=(\w+) failure=(\w+) successes=(\d+) failures=(\d+)", output)
            assert len(states) == 6 and {int(s[1]) for s in states} == set(range(6)), output
            for observer, peer, endpoint, status, failure, successes, failures in states:
                assert (int(observer) == rank and endpoint == f"127.0.0.1:{ports[2*int(peer)+1]}" and
                        status == "healthy" and failure == "none" and int(successes) > 0 and failures == "0"), output
            reports.append(re.search(r"RUNNING rank=\d+ run=(\S+) digest=(\S+)", output).groups())
        if case == "chain":
            assert len(set(reports)) == 1, reports
        print(f"PASS {case}")
    finally:
        for child in children:
            child.close()


if __name__ == "__main__":
    for scenario in ("chain", "wrong-rank", "missing"):
        exercise(sys.argv[1], scenario)
