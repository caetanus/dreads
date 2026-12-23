# shellcheck shell=bash
# The workloads a PGO build is trained on (bench/pgo.sh) and compared with
# (bench/pgo-compare.sh). Source it with GEN = the directory of the built load
# generators, HOST_CPUS = the cpus the clients may use.
#
#   wl_boot BIN CPUS SHARDS PORT DIR [server args]   every protocol on, sets SRV
#   wl_setup NAME PORT SCALE                         data the workload needs
#   wl_run NAME PORT SCALE SEED                      prints the operations done
#
# SCALE multiplies the operation counts (1 = about a second at one shard).
# Protocol ports: RESP PORT, AMQP +1, MQTT +2, Kafka +3, SQS +4.

WL_ALL="get set incr lpush sadd hset types lua json ft ftvec vset pubsub mqtt mqttsub amqp kafka sqs"
WL_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
WL_CLIENTS=${WL_CLIENTS:-3}

wl_tools() { # DIR: build the generators there
  local f p=()
  mkdir -p "$1"
  for f in respload mqttload amqpload kafkaload sqsload; do
    [ "$1/$f" -nt "$WL_DIR/$f.d" ] && continue
    ldc2 -O3 -release -mcpu=native "$WL_DIR/$f.d" -of "$1/$f" -od="$1/o-$f" & p+=($!)
  done
  for f in "${p[@]}"; do wait "$f" || return 1; done
}

wl_boot() {
  local bin=$1 cpus=$2 shards=$3 port=$4 dir=$5; shift 5
  mkdir -p "$dir"
  # shellcheck disable=SC2086
  ${WL_WRAP:-} taskset -c "$cpus" "$bin" --port "$port" --shards "$shards" \
    --amqp-port $((port + 1)) --mqtt-port $((port + 2)) --kafka-port $((port + 3)) \
    --sqs-port $((port + 4)) --dir "$dir" "$@" >"$dir/log" 2>&1 &
  SRV=$!
  wl_up "$port"
}
wl_up() {
  local i
  for i in $(seq 100); do redis-cli -p "$1" ping 2>/dev/null | grep -q PONG && return 0; sleep 0.1; done
  echo "server on $1 did not come up" >&2; return 1
}

c_() { taskset -c "$HOST_CPUS" "$@"; }
resp_() { # CMD PORT SCALE PIPELINE -> operations (respload reports a rate)
  local s=$((2 * $3))
  c_ "$GEN/respload" -p "$2" -r 200000 --cmd "$1" -t "$WL_CLIENTS" -c 16 -P "$4" -s $s --warmup 0 --cpus "$HOST_CPUS" 2>/dev/null \
    | tail -1 | awk -v s=$s '{printf "%d\n", $8 * s}'
}
cmd_() { c_ python3 "$WL_DIR/cmdload.py" "$@" </dev/null; }

wl_setup() {
  case $1 in
    get | set | incr) c_ "$GEN/respload" -p "$2" -r 200000 --populate -s 0 >/dev/null 2>&1; redis-cli -p "$2" flushall >/dev/null
      [ "$1" = incr ] || c_ "$GEN/respload" -p "$2" -r 200000 --populate -s 0 >/dev/null 2>&1 ;;
    types | holdout | lua | json | ft | ftvec | vset) cmd_ "$2" "$1" setup ;;
    sqs) c_ "$GEN/sqsload" create 127.0.0.1 $(($2 + 4)) wlq 1 ;;
  esac
}

# N clients of one protocol, each on its own topic/queue; fails if one does
fan_() { # COUNT cmd... ; "%i" in an argument becomes the client's number
  local n=$1 i p=() a; shift
  for i in $(seq "$n"); do
    a=("${@//%i/$i}"); c_ "${a[@]}" >/dev/null & p+=($!)
  done
  for i in "${p[@]}"; do wait "$i" || return 1; done
}

wl_run() {
  local w=$1 port=$2 sc=$3 seed=$4 k=$WL_CLIENTS n
  case $w in
    get | set | incr) resp_ "$w" "$port" "$sc" "${WL_PIPE:-64}" ;;
    lpush | sadd | hset) resp_ "$w" "$port" "$sc" "${WL_PIPE:-32}" ;;
    types | holdout) n=$((400000 * sc)); cmd_ "$port" $w run --ops $n --procs "$k" --seed "$seed" >&2 && echo $((n / k * k)) ;;
    lua) n=$((40000 * sc)); cmd_ "$port" lua run --ops $n --procs "$k" --seed "$seed" >&2 && echo $((n / k * k)) ;;
    json) n=$((300000 * sc)); cmd_ "$port" json run --ops $n --procs "$k" --seed "$seed" >&2 && echo $((n / k * k)) ;;
    ft) n=$((3000 * sc)); cmd_ "$port" ft run --ops $n --procs "$k" --seed "$seed" >&2 && echo $((n / k * k)) ;;
    ftvec | vset) n=$((21000 * sc)); cmd_ "$port" $w run --ops $n --procs "$k" --seed "$seed" >&2 && echo $((n / k * k)) ;;
    pubsub)
      local i s=()
      for i in 1 2 3; do c_ redis-cli -p "$port" subscribe wlch >/dev/null & s+=($!); done
      sleep 0.3; n=$((300000 * sc))
      c_ redis-benchmark -p "$port" -n $n -c 12 -P 16 -q publish wlch hello-hello-hello >/dev/null 2>&1; i=$?
      kill "${s[@]}" 2>/dev/null; wait "${s[@]}" 2>/dev/null
      [ $i = 0 ] && echo $n ;;
    mqtt) n=$((2000000 * sc)); fan_ "$k" "$GEN/mqttload" pub 127.0.0.1 $((port + 2)) "wl/%i" $n 64 && echo $((n * k)) ;;
    mqttsub) # half the clients deliver to: one subscriber per publisher
      local s=() i
      n=$((400000 * sc))
      for i in 1 2; do c_ "$GEN/mqttload" sub 127.0.0.1 $((port + 2)) "ws/$i/+" $n 0 400 >/dev/null & s+=($!); done
      sleep 0.3
      fan_ 2 "$GEN/mqttload" pub 127.0.0.1 $((port + 2)) "ws/%i/x" $n 64 && wait "${s[@]}" && echo $((n * 2)) ;;
    amqp) n=$((250000 * sc))
      fan_ "$k" "$GEN/amqpload" pub 127.0.0.1 $((port + 1)) "wq%i" $n 64 \
        && fan_ "$k" "$GEN/amqpload" suback 127.0.0.1 $((port + 1)) "wq%i" $n && echo $((n * k)) ;;
    kafka) n=$((1600000 * sc))
      fan_ "$k" "$GEN/kafkaload" pub 127.0.0.1 $((port + 3)) "wt$seed-%i" $n 64 \
        && fan_ "$k" "$GEN/kafkaload" sub 127.0.0.1 $((port + 3)) "wt$seed-%i" $n && echo $((n * k)) ;;
    sqs) n=$((10000 * sc))
      c_ "$GEN/sqsload" send 127.0.0.1 $((port + 4)) wlq $n 8 >/dev/null \
        && c_ "$GEN/sqsload" sendbatch 127.0.0.1 $((port + 4)) wlq $((n * 4)) 8 >/dev/null \
        && c_ "$GEN/sqsload" recv 127.0.0.1 $((port + 4)) wlq $((n * 5)) 8 >/dev/null && echo $((n * 5)) ;;
    *) echo "unknown workload $w" >&2; return 1 ;;
  esac
}
