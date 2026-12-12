#!/bin/sh
# Smoke test for pgaslite_bench: Mode A (three-way via --procs-per-host 1) and
# Mode B (same-host memcpy + split nodes). Each process appends to its own CSV.
# Usage: bench_smoke.sh <path to pgaslite_bench> <output directory>
set -eu

bench=$1
out=$2
header='mode,strategy,processes,self,op,locality,size,ops,p50_us,p99_us,mean_us,ops_per_s'

rm -rf "$out"
mkdir -p "$out"
port=$((40000 + $$ % 20000))
job="bs$$"

run_group() {
    # args: label mode processes procs_per_host local same_host extra_flags...
    label=$1
    mode=$2
    n=$3
    pph=$4
    local_pct=$5
    same_pct=$6
    shift 6

    peers=""
    i=0
    while [ "$i" -lt "$n" ]; do
        [ -n "$peers" ] && peers="$peers,"
        peers="$peers"127.0.0.1:$((port + i))
        i=$((i + 1))
    done

    for op in read write cas mixed; do
        pids=""
        self=0
        while [ "$self" -lt "$n" ]; do
            "$bench" --peers "$peers" --self "$self" --bind 127.0.0.1 \
                --mode "$mode" --procs-per-host "$pph" --local "$local_pct" \
                --same-host "$same_pct" --job "$job" --segment-size 4194304 \
                --op "$op" --ops 200 --warmup 20 \
                --csv "$out/${label}-p$self.csv" \
                "$@" >"$out/${label}-$op-p$self.log" 2>&1 &
            pids="$pids $!"
            self=$((self + 1))
        done
        for pid in $pids; do
            if ! wait "$pid"; then
                echo "pgaslite_bench ($label --op $op) failed:"
                cat "$out/${label}-$op"-p*.log
                exit 1
            fi
        done
    done
    port=$((port + n + 8))
}

check_csv() {
    # args: csv mode processes self required localities (space-separated via $5+)
    csv=$1
    mode=$2
    processes=$3
    self=$4
    shift 4

    if [ "$(head -n 1 "$csv")" != "$header" ] || [ "$(grep -c '^mode,' "$csv")" != 1 ]; then
        echo "$csv: expected exactly one header line"
        exit 1
    fi
    for op in read write cas; do
        for where in "$@"; do
            if ! grep -q "^$mode,baseline,$processes,$self,$op,$where," "$csv"; then
                echo "$csv: no $op/$where row"
                exit 1
            fi
        done
        if ! grep -q "^$mode,baseline,$processes,$self,$op,all,[0-9]*,200," "$csv"; then
            echo "$csv: no $op/all row with 200 operations"
            exit 1
        fi
    done
}

# Mode A: one process per "host" so non-local traffic is remote (gRPC).
run_group mode_a grpc_only 3 1 50 0
self=0
while [ "$self" -lt 3 ]; do
    check_csv "$out/mode_a-p$self.csv" grpc_only 3 "$self" local remote
    self=$((self + 1))
done

# Mode B: two processes on one node — local + same_host (0 RPCs path).
job="bb$$"
run_group mode_b_same shared_memory 2 2 50 50
self=0
while [ "$self" -lt 2 ]; do
    check_csv "$out/mode_b_same-p$self.csv" shared_memory 2 "$self" local same_host
    self=$((self + 1))
done

# Mode B: four processes, two hosts of two — all three localities.
job="bt$$"
run_group mode_b_three shared_memory 4 2 50 25
self=0
while [ "$self" -lt 4 ]; do
    check_csv "$out/mode_b_three-p$self.csv" shared_memory 4 "$self" local same_host remote
    self=$((self + 1))
done

cat "$out/mode_a-p0.csv"
echo "---"
cat "$out/mode_b_same-p0.csv"
echo "---"
cat "$out/mode_b_three-p0.csv"
echo "pgaslite_bench smoke test passed"
