#!/usr/bin/env bash
# PGO release build: instrument -> train on every face of the server -> rebuild
# with the profile. What is not trained gains nothing, and trained on RESP alone
# the other faces LOSE (vector sets took 2.8x the cycles): a new hot path needs
# a workload in bench/workloads.sh. Check with bench/pgo-compare.sh.
#
# Trained: RESP (data types, pub/sub, Lua, JSON, full text, vectors), MQTT,
# AMQP 0-9-1, Kafka and SQS at 1 shard and at 4; the AOF, written and replayed;
# a 3-node raft cluster. Not trained: TLS, AMQP 1.0, the dashboard.
#
# Usage: bench/pgo.sh [port] [extra dub args]      result: bin/dreads
#   SERVER_CPUS (default 0-3), CLIENT_CPUS (default 4-7): physical cores
# Needs ldc-profdata (or llvm-profdata), compiler-rt of LDC's LLVM version (the
# profile runtime; PGO_RT=path overrides), redis-cli, redis-benchmark, python3.
# The profile fits this source tree only: it is not committed.
set -euo pipefail
PORT=${1:-7791}; shift || true
ROOT=$(cd "$(dirname "$0")/.." && pwd)
P=$ROOT/bin/pgo
SERVER_CPUS=${SERVER_CPUS:-0-3}
HOST_CPUS=${CLIENT_CPUS:-4-7}
GEN=$P/gen
. "$ROOT/bench/workloads.sh"
cd "$ROOT"

LLVM=$(ldc2 --version | sed -n 's/.*LLVM \([0-9][0-9]*\).*/\1/p' | head -1)
RT=${PGO_RT:-$(ls /usr/lib/llvm"$LLVM"/lib/clang/*/lib/linux/libclang_rt.profile-x86_64.a \
  /usr/lib/llvm-"$LLVM"/lib/clang/*/lib/linux/libclang_rt.profile-x86_64.a \
  /usr/lib/clang/"$LLVM"/lib/linux/libclang_rt.profile-x86_64.a 2>/dev/null | head -1 || true)}
[ -n "$RT" ] || { echo "profile runtime of LLVM $LLVM not found (install compiler-rt, or set PGO_RT)"; exit 1; }
PROFDATA=$(command -v ldc-profdata || command -v llvm-profdata)

# dub reads DFLAGS as the whole build type: the release one, spelled out
REL="-release -enable-inlining -Hkeep-all-bodies -O3 -w -mcpu=x86-64-v3"

step() { printf '== %s\n' "$*"; }
SRVS=()
cleanup() { [ ${#SRVS[@]} = 0 ] || kill -9 "${SRVS[@]}" 2>/dev/null || true; }
trap cleanup EXIT

stop() { # clean exit writes the profile
  kill -TERM "$1"; wait "$1" || { echo "instrumented server $1 exited with $?"; exit 1; }
}
boot() { # NAME SHARDS PORT CPUS [args]: instrumented server
  export LLVM_PROFILE_FILE=$RUN/$1.profraw
  local name=$1 sh=$2 port=$3 cpus=$4; shift 4
  wl_boot "$P/dreads-gen" "$cpus" "$sh" "$port" "$RUN/${name%-*}" "$@"
  SRVS+=("$SRV")
}
train() { # PORT SCALE workloads...
  local port=$1 sc=$2 w n; shift 2
  for w in "$@"; do
    wl_setup "$w" "$port" "$sc" && n=$(wl_run "$w" "$port" "$sc" 1 2>/dev/null) && [ "${n:-0}" -gt 0 ] \
      || { echo "training workload $w failed"; exit 1; }
    printf '   %-8s %12d ops\n' "$w" "$n"
  done
}

step "1/4 tools and instrumented build"
mkdir -p "$P"
wl_tools "$GEN"
DFLAGS="$REL -fprofile-generate -L-u__llvm_profile_runtime -L$RT" dub build --compiler=ldc2 "$@"
mv bin/dreads "$P/dreads-gen"
RUN=$(mktemp -d "$P/run.XXXXXX") # profiles and data directories of this training

step "2/4 training: 1 shard, then 4"
boot s1-a 1 "$PORT" "${SERVER_CPUS%%[-,]*}"
# shellcheck disable=SC2086
train "$PORT" 1 $WL_ALL
WL_PIPE=1 train "$PORT" 1 get set
stop "$SRV"
boot s4-a 4 "$PORT" "$SERVER_CPUS"
# no lua: under --shards a script only sees shard 0's keyspace (known gap)
train "$PORT" 1 get set incr hset types json ft ftvec vset pubsub mqtt mqttsub amqp kafka sqs
stop "$SRV"

step "3/4 training: AOF (write, replay), raft"
boot aof-a 1 "$PORT" "${SERVER_CPUS%%[-,]*}" --appendonly yes
train "$PORT" 1 types set amqp
stop "$SRV"
boot aof-b 1 "$PORT" "${SERVER_CPUS%%[-,]*}" --appendonly yes
stop "$SRV"
SRVS=()
declare -A RP=([1]=$((PORT + 10)) [2]=$((PORT + 20)) [3]=$((PORT + 30)))
for i in 1 2 3; do
  peers=
  for j in 1 2 3; do [ $j = $i ] || peers+="${peers:+,}$j@127.0.0.1:$((RP[$j] + 5))"; done
  boot "raft$i-a" 1 "${RP[$i]}" "$SERVER_CPUS" --raft-node-id $i --raft-port $((RP[$i] + 5)) --raft-peers "$peers"
done
lead=
for _ in $(seq 100); do
  for i in 1 2 3; do redis-cli -p "${RP[$i]}" set lead 1 2>/dev/null | grep -q '^OK' && lead=${RP[$i]} && break 2; done
  sleep 0.1
done
[ -n "$lead" ] || { echo "raft: no leader"; exit 1; }
train "$lead" 1 set types
for i in "${SRVS[@]}"; do stop "$i"; done
SRVS=()

step "4/4 optimized build"
"$PROFDATA" merge -o "$P/dreads.profdata" "$RUN"/*.profraw
# --pgso=false: code the training missed keeps its -O3. Without it LLVM optimises
# it for size (geo, bitmaps, HyperLogLog: +20% cycles per op); trained paths do
# not change.
DFLAGS="$REL -fprofile-use=$P/dreads.profdata --pgso=false" dub build --compiler=ldc2 "$@"
find "$RUN" -delete
echo "PGO build ready: $ROOT/bin/dreads"
