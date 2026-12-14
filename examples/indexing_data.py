"""Generate five streaming input shards or verify their aggregate indexes."""
import argparse
import csv
import json
import struct
from pathlib import Path

MASK = (1 << 64) - 1

def mix(x):
    x = ((x ^ (x >> 30)) * 0xbf58476d1ce4e5b9) & MASK
    x = ((x ^ (x >> 27)) * 0x94d049bb133111eb) & MASK
    return x ^ (x >> 31)

def owner(key):
    return max(range(5), key=lambda rank: mix(key ^ mix(rank + 0x9e3779b97f4a7c15)))

def generate(args):
    root = Path(args.directory)
    root.mkdir(parents=True, exist_ok=True)
    if any(root.glob('part-*.bin')) or (root / 'manifest.json').exists():
        raise SystemExit('Use a new empty dataset directory; existing dataset will not be overwritten')
    counts = []
    event = 0
    for rank in range(5):
        count = args.records // 5 + (rank < args.records % 5)
        counts.append(count)
        with (root / f'part-{rank}.bin').open('wb') as out:
            buffer = bytearray()
            for _ in range(count):
                # Modulo only generates repeated dataset keys; ownership uses rendezvous hashing.
                key = event % args.keys
                buffer.extend(struct.pack('<QQQQ224s', key, event, event + 1000, event + 1, b'x' * 224))
                event += 1
                if len(buffer) >= 1024 * 1024:
                    out.write(buffer)
                    buffer.clear()
            out.write(buffer)
        print(f'part-{rank}.bin: {count} records', flush=True)
    (root / 'manifest.json').write_text(json.dumps(dict(records=args.records, keys=args.keys,
        record_bytes=256, parts=counts), indent=2))

def verify(args):
    manifest = json.loads(Path(args.manifest).read_text())
    total, keys = manifest['records'], manifest['keys']
    seen = bytearray(keys)
    rows = 0
    for rank in range(5):
        path = Path(args.directory) / f'p{rank}.index.csv'
        with path.open(newline='') as source:
            for row in csv.DictReader(source):
                key = int(row['key'])
                if not 0 <= key < keys or seen[key] or owner(key) != rank:
                    raise SystemExit(f'Invalid, duplicate, or misplaced key in {path}: {key}')
                seen[key] = 1
                count = (total - 1 - key) // keys + 1 if key < total else 0
                last = key + (count - 1) * keys
                expected = (count, count * (2 * (key + 1) + (count - 1) * keys) // 2, key + 1000, last + 1000)
                actual = tuple(int(row[name]) for name in ('count','value_sum','first_timestamp','last_timestamp'))
                if actual != expected:
                    raise SystemExit(f'Aggregate mismatch for key {key}: {actual} != {expected}')
                rows += 1
    if rows != min(total, keys):
        raise SystemExit(f'Missing keys: got {rows}')
    print(f'PASS: all {total} records accounted for across {rows} correctly owned keys')

if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest='command', required=True)
    gen = sub.add_parser('generate')
    gen.add_argument('--directory', required=True)
    gen.add_argument('--records', type=int, default=100000)
    gen.add_argument('--keys', type=int, default=1000000)
    check = sub.add_parser('verify')
    check.add_argument('--manifest', required=True)
    check.add_argument('--directory', required=True)
    args = parser.parse_args()
    if args.command == 'generate':
        if args.records < 0 or not 1 <= args.keys <= 10000000:
            parser.error('records must be nonnegative; keys must be 1..10000000')
        generate(args)
    else:
        verify(args)
