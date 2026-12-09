#!/usr/bin/env bash
# bench.sh - compare Chord and the Chord+Kademlia hybrid on the same machine.
#
#   ./bench.sh <chord-folder> <kademlia-folder>        e.g. ./bench.sh ~/tda596/lab3 ~/tda596/lab3-kad
#
# For each ring size (SIZES) it starts that many nodes of each version locally, lets the ring
# settle, runs `bench LOOKUPS` on one node and saves the numbers. The hybrid is run once per k in KS.
# Output: a table on screen and results.csv (one row per run) for the report.
#
# Options: SIZES="8 16 32"  KS="2 4 8"  ALPHA=3  LOOKUPS=200  SETTLE=8  BASE=6000  CHORD_TFF=50  KAD_TFF=1000

set -u
CHORD=$(cd "${1:?chord folder}" && pwd); KAD=$(cd "${2:?kademlia folder}" && pwd)
SIZES=${SIZES:-"8 16 32"}; KS=${KS:-"2 4 8"}; ALPHA=${ALPHA:-3}
LOOKUPS=${LOOKUPS:-200}; SETTLE=${SETTLE:-8}; BASE=${BASE:-6000}
FLAGS="--ts 300 --tcp 300 -r 4"
CHORD_TFF=${CHORD_TFF:-50}     # Chord: fix_fingers period (fast, so fingers settle in a few seconds)
KAD_TFF=${KAD_TFF:-1000}       # hybrid: bucket-refresh period (a full lookup each time, so not too often)
TMP=$(mktemp -d /tmp/chordbench.XXXXXX)
OUT=${OUT:-results.csv}
declare -a PIDS=()

cleanup() { for p in "${PIDS[@]}"; do kill -9 "$p" 2>/dev/null; done; PIDS=(); }
trap 'cleanup; rm -rf "$TMP"' EXIT

echo "building both versions..."
(cd "$CHORD" && go build -o "$TMP/chord_bin" .) || exit 1
(cd "$KAD" && go build -o "$TMP/kad_bin" .) || exit 1

start_ring() {  # start_ring BIN N EXTRA_FLAGS
  local bin=$1 n=$2 extra=$3 i p
  for ((i = 0; i < n; i++)); do
    p=$((BASE + i)); rm -f "$TMP/in$p" "$TMP/log$p"; mkfifo "$TMP/in$p"
    if [ $i = 0 ]; then "$bin" -a 127.0.0.1 -p $p $FLAGS $extra < "$TMP/in$p" > "$TMP/log$p" 2>&1 &
    else "$bin" -a 127.0.0.1 -p $p --ja 127.0.0.1 --jp $((BASE + RANDOM % i)) $FLAGS $extra < "$TMP/in$p" > "$TMP/log$p" 2>&1 &
    fi
    PIDS+=($!); disown $!
    sleep infinity > "$TMP/in$p" & PIDS+=($!); disown $!
    sleep 0.25
  done
}

run_bench() {   # prints the BENCH line from node BASE
  echo "bench $LOOKUPS" > "$TMP/in$BASE"
  for _ in $(seq 1 120); do
    grep -q "^.*BENCH" "$TMP/log$BASE" && break; sleep 0.5
  done
  grep -o "BENCH.*" "$TMP/log$BASE" | tail -1
}

field() { echo "$1" | tr ' ' '\n' | grep "^$2=" | cut -d= -f2; }

echo "nodes,version,k,alpha,lookups,failed,hops_avg,hops_max,walk_avg,walk_p95,walk_max,seq_avg,seq_max,msgs_avg,msgs_max,ms_avg,ms_p95,walk_hist" > "$OUT"
printf "\n%-6s %-10s %-3s | %-15s | %-15s | %-12s | %-9s | %s\n" nodes version k "hops avg/max" "walk avg/max" "msgs avg" "ms avg" "walk lengths (steps:count)"
for n in $SIZES; do
  for cfg in chord $(for k in $KS; do echo "kad:$k"; done); do
    if [ "$cfg" = chord ]; then start_ring "$TMP/chord_bin" "$n" "--tff $CHORD_TFF"
    else start_ring "$TMP/kad_bin" "$n" "--tff $KAD_TFF --k ${cfg#kad:} --alpha $ALPHA"; fi
    sleep "$SETTLE"
    line=$(run_bench); cleanup; sleep 0.5
    [ -z "$line" ] && { echo "  no BENCH output for $n nodes, $cfg"; continue; }
    v=$(field "$line" version); k=$(field "$line" k)
    printf "%-6s %-10s %-3s | %6s / %-6s | %6s / %-6s | %-12s | %-9s | %s\n" "$n" "$v" "$k" \
      "$(field "$line" hops_avg)" "$(field "$line" hops_max)" "$(field "$line" walk_avg)" "$(field "$line" walk_max)" \
      "$(field "$line" msgs_avg)" "$(field "$line" ms_avg)" "$(field "$line" walk_hist)"
    echo "$n,$v,$k,$(field "$line" alpha),$(field "$line" lookups),$(field "$line" failed),$(field "$line" hops_avg),$(field "$line" hops_max),$(field "$line" walk_avg),$(field "$line" walk_p95),$(field "$line" walk_max),$(field "$line" seq_avg),$(field "$line" seq_max),$(field "$line" msgs_avg),$(field "$line" msgs_max),$(field "$line" ms_avg),$(field "$line" ms_p95),\"$(field "$line" walk_hist)\"" >> "$OUT"
  done
done
echo; echo "saved $OUT"
