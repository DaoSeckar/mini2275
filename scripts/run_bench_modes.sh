#!/bin/sh
# Run pgaslite_bench for Mode A (grpc_only) and Mode B (shared_memory) on loopback.
# Usage: run_bench_modes.sh [path-to-pgaslite_bench] [output-dir]
# Defaults: build/pgaslite_bench and ./bench_out
set -eu

root=$(CDPATH= cd -- "$(dirname "$0")/.." && pwd)
bench=${1:-"$root/build/pgaslite_bench"}
out=${2:-"$root/bench_out"}

if [ ! -x "$bench" ]; then
    echo "benchmark binary not found: $bench" >&2
    echo "build first: cmake -S . -B build && cmake --build build -j" >&2
    exit 1
fi

rm -rf "$out"
mkdir -p "$out"
port=$((40000 + $$ % 20000))
job="ex$$"

echo "== Mode A: grpc_only (3 processes, 1 per host → local + remote) =="
peers="127.0.0.1:$port,127.0.0.1:$((port + 1)),127.0.0.1:$((port + 2))"
pids=""
for self in 0 1 2; do
    "$bench" --peers "$peers" --self "$self" --bind 127.0.0.1 \
        --mode grpc_only --procs-per-host 1 --local 50 --same-host 0 \
        --op mixed --mix 95 --size 64 --ops 2000 --warmup 200 \
        --csv "$out/mode_a-p$self.csv" >"$out/mode_a-p$self.log" 2>&1 &
    pids="$pids $!"
done
for pid in $pids; do
    if ! wait "$pid"; then
        echo "Mode A failed; see $out/mode_a-p*.log" >&2
        exit 1
    fi
done
echo "wrote $out/mode_a-p0.csv (and p1, p2)"
head -n 5 "$out/mode_a-p0.csv"

port=$((port + 10))
echo
echo "== Mode B: shared_memory (4 processes, 2 per host → local + same_host + remote) =="
peers="127.0.0.1:$port,127.0.0.1:$((port + 1)),127.0.0.1:$((port + 2)),127.0.0.1:$((port + 3))"
pids=""
for self in 0 1 2 3; do
    "$bench" --peers "$peers" --self "$self" --bind 127.0.0.1 \
        --mode shared_memory --procs-per-host 2 --job "$job" \
        --local 50 --same-host 25 \
        --op mixed --mix 95 --size 64 --ops 2000 --warmup 200 \
        --csv "$out/mode_b-p$self.csv" >"$out/mode_b-p$self.log" 2>&1 &
    pids="$pids $!"
done
for pid in $pids; do
    if ! wait "$pid"; then
        echo "Mode B failed; see $out/mode_b-p*.log" >&2
        exit 1
    fi
done
echo "wrote $out/mode_b-p0.csv (and p1–p3)"
head -n 8 "$out/mode_b-p0.csv"

echo
echo "Done. CSVs are under $out"
