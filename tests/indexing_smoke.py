"""Exercise five real processes and validate the actual sharded index."""
import argparse
import subprocess
import tempfile
import sys
import socket
from pathlib import Path

parser = argparse.ArgumentParser()
parser.add_argument('executable')
parser.add_argument('--records', type=int, default=100003)
args = parser.parse_args()
exe = str(Path(args.executable).resolve())
generator = Path(__file__).resolve().parents[1] / 'examples' / 'indexing_data.py'
with tempfile.TemporaryDirectory(prefix='pgas-index-') as directory:
    root = Path(directory)
    subprocess.run([sys.executable, str(generator), 'generate', '--directory', str(root),
                    '--records', str(args.records), '--keys', '1000'], check=True)
    sockets = [socket.socket() for _ in range(10)]
    for s in sockets:
        s.bind(('127.0.0.1', 0))
    ports = [s.getsockname()[1] for s in sockets]
    for s in sockets:
        s.close()
    children = []
    try:
        for rank in range(5):
            cmd = [exe, 'worker' if rank else 'p0', '--ip', '127.0.0.1',
                   '--membership-port', str(ports[rank*2]), '--data-port', str(ports[rank*2+1]),
                   '--expect-rank', str(rank), '--keys', '1000', '--input', str(root/f'part-{rank}.bin'),
                   '--output', str(root/f'p{rank}'), '--local-test']
            if rank:
                cmd += ['--bootstrap', f'127.0.0.1:{ports[0]}']
            p = subprocess.Popen(cmd, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True,
                                 creationflags=getattr(subprocess, 'CREATE_NO_WINDOW', 0))
            children.append(p)
            # Registration is the explicit signal that the next rank may start.
            line = p.stdout.readline()
            assert line.strip() == f'REGISTERED rank={rank}', line
        for p in children:
            out, _ = p.communicate(timeout=120)
            print(out.strip())
            assert p.returncode == 0 and 'PASS rank=' in out, out
        subprocess.run([sys.executable, str(generator), 'verify', '--manifest', str(root/'manifest.json'),
                        '--directory', str(root)], check=True)
        import csv
        for rank in range(5):
            rows = list(csv.DictReader((root/f'p{rank}.metrics.csv').open()))
            assert rows and int(rows[-1]['queue_bytes']) == 0
            for scope in ('local', 'remote'):
                for operation in ('read', 'write'):
                    p95 = float(rows[-1][f'{scope}_{operation}_p95_us'])
                    p99 = float(rows[-1][f'{scope}_{operation}_p99_us'])
                    assert 0 <= p95 <= p99
            if args.records > 1000:
                assert int(rows[-1]['remote_writes']) > 0
                assert int(rows[-1]['local_writes']) > 0
        print('PASS: final queue depths and read/write telemetry')
    finally:
        for p in children:
            if p.poll() is None:
                p.kill()
            p.wait()
