#!/usr/bin/env bash
# Compare server binaries on every workload the PGO build is trained on, plus
# `holdout` (commands it never saw). One shard; user-space cycles and
# instructions per operation, counted only while the load runs (perf's control
# fifo), with a seed the training did not use. One binary per lane (an L3
# domain: server core + client cores), all lanes at once; the binaries rotate
# through the lanes, so every binary is measured on every lane.
#
#   bench/pgo-compare.sh BIN BIN [BIN]    first = the baseline
#   LANES="0:1-3 4:5-7 12:13-15"   WL="get set mqtt"   SCALE=1   PORT=7800
# The host must allow perf for your user (perf_event_paranoid <= 2).
set -uo pipefail
ROOT=$(cd "$(dirname "$0")/.." && pwd)
GEN=${GEN:-$ROOT/bin/pgo/gen}
. "$ROOT/bench/workloads.sh"
read -ra LANE <<<"${LANES:-0:1-3 4:5-7 12:13-15}"
read -ra W <<<"${WL:-$WL_ALL holdout}"
SCALE=${SCALE:-1}; PORT=${PORT:-7800}
B=("$@"); K=${#B[@]}
[ "$K" -ge 1 ] && [ "$K" -le ${#LANE[@]} ] || { echo "1 to ${#LANE[@]} binaries"; exit 2; }
wl_tools "$GEN" || exit 1
T=$(mktemp -d "${TMPDIR:-/tmp}/pgocmp.XXXXXX")
trap 'find "$T" -delete' EXIT

one() { # LANE BIN-INDEX WORKLOAD ROUND
  local l=$1 b=$2 w=$3 r=$4 d=$T/$1-$3-$4 port=$((PORT + 10 * $1)) ops ack
  local srv=${LANE[$l]%%:*} HOST_CPUS=${LANE[$l]##*:} SRV
  mkdir -p "$d"; mkfifo "$d/ctl" "$d/ack"
  exec 8<>"$d/ctl" 9<>"$d/ack"
  WL_WRAP="perf stat -x, -D -1 --control fifo:$d/ctl,$d/ack -e instructions:u,cycles:u -o $d/perf --" \
    wl_boot "${B[$b]}" "$srv" 1 "$port" "$d/data" || return
  local pid; pid=$(pgrep -P "$SRV" | head -1)
  wl_setup "$w" "$port" "$SCALE" 2>"$d/err"
  echo enable >&8; read -r ack <&9
  ops=$(wl_run "$w" "$port" "$SCALE" 7 2>>"$d/err")
  echo disable >&8; read -r ack <&9
  kill -TERM "$pid"; wait "$SRV"
  exec 8>&- 9>&-
  if [ "${ops:-0}" -gt 0 ]; then
    awk -F, -v w="$w" -v b="$b" -v r="$r" -v n="$ops" '/instructions/{i=$1} /cycles/{c=$1} END{printf "%s %s %s %.2f %.2f\n",w,b,r,i/n,c/n}' "$d/perf" >>"$T/out.$l"
  else
    echo "$w: FAILED on ${B[$b]}: $(tail -1 "$d/err")" >&2
  fi
}

for w in "${W[@]}"; do
  for r in $(seq 0 $((K - 1))); do
    p=()
    for l in $(seq 0 $((K - 1))); do one "$l" $(((l + r) % K)) "$w" "$r" & p+=($!); done
    wait "${p[@]}"
  done
done
cat "$T"/out.* | awk -v k="$K" -v order="${W[*]}" '
  { i[$1,$2]+=$4; c[$1,$2]+=$5; n[$1,$2]++ }
  END {
    m=split(order,o," ")
    for (x=1;x<=m;x++) { w=o[x]; printf "%-9s",w
      for (b=0;b<k;b++) { N=n[w,b]; if (!N) { printf " |        (failed)       "; continue }
        printf " | ins %8.0f cyc %8.0f", i[w,b]/N, c[w,b]/N
        if (b) printf " %+6.1f%%", 100*((c[w,b]/N)/(c[w,0]/n[w,0])-1) }
      print "" } }'
