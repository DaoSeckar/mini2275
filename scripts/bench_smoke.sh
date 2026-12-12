#!/bin/sh
# Smoke test for pgaslite_bench: 3 processes on loopback run read, write, cas and
# mixed with --ops 200; each process appends to its own CSV, which is then checked.
# Usage: bench_smoke.sh <path to pgaslite_bench> <output directory>
set -eu

bench=$1
out=$2
header='mode,strategy,processes,self,op,locality,size,ops,p50_us,p99_us,mean_us,ops_per_s'

rm -rf "$out"
mkdir -p "$out"
port=$((40000 + $$ % 20000))

for op in read write cas mixed; do
    peers="127.0.0.1:$port,127.0.0.1:$((port + 1)),127.0.0.1:$((port + 2))"
    pids=""
    for self in 0 1 2; do
        "$bench" --peers "$peers" --self "$self" --bind 127.0.0.1 --op "$op" --local 50 \
            --ops 200 --warmup 20 --csv "$out/bench-p$self.csv" >"$out/$op-p$self.log" 2>&1 &
        pids="$pids $!"
    done
    for pid in $pids; do
        if ! wait "$pid"; then
            echo "pgaslite_bench --op $op failed:"
            cat "$out/$op"-p*.log
            exit 1
        fi
    done
    port=$((port + 10))
done

for self in 0 1 2; do
    csv="$out/bench-p$self.csv"
    if [ "$(head -n 1 "$csv")" != "$header" ] || [ "$(grep -c '^mode,' "$csv")" != 1 ]; then
        echo "$csv: expected exactly one header line"
        exit 1
    fi
    for op in read write cas; do
        for where in local remote; do
            if ! grep -q "^grpc_only,baseline,3,$self,$op,$where," "$csv"; then
                echo "$csv: no $op/$where row"
                exit 1
            fi
        done
        if ! grep -q "^grpc_only,baseline,3,$self,$op,all,[0-9]*,200," "$csv"; then
            echo "$csv: no $op/all row with 200 operations"
            exit 1
        fi
    done
done

cat "$out/bench-p0.csv"
echo "pgaslite_bench smoke test passed"
