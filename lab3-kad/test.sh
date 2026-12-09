#!/usr/bin/env bash
# test.sh - automatic tests for the Chord lab (TDA596 Lab 3).
#
# Starts real chord processes in the background, types commands into them
# through named pipes, reads what they print, and checks it against what the
# ring SHOULD look like (worked out here with sha1sum, from the ports).
#
# Usage:   ./test.sh            run every test
#          ./test.sh ring       only ring + lookups + fingers
#          ./test.sh fail       only node failures + rejoin
#          ./test.sh files      only StoreFile / Lookup / handoff on join
#          ./test.sh repl       only robust storage (copies survive owners dying)
# Basic part only (no replication yet)? Run with BASIC=1: then a dead owner must mean "not found".
# Options: BASE=5170 ./test.sh  use other ports (default 4170..4177)
#          KEEP=1 ./test.sh     keep the node logs afterwards (path is printed)
#
# What it expects your program to print (change the patterns below if yours differ):
#   printstate: a line with "Predecessor:" and a line with "Successor[0]:", each
#               containing <ip>:<port>; and the names of the stored files somewhere
#   lookup:     a line with "Owner of <name>" containing the owner's <ip>:<port>,
#               then the file contents, or "not found"
#   storefile:  anything (the test only checks lookups afterwards)

set -u
BASE=${BASE:-4170}
IP=127.0.0.1
FLAGS="--ts 200 --tff 20 --tcp 200 -r 4"
TMP=$(mktemp -d /tmp/chordtest.XXXXXX)
BIN="$TMP/chord"
declare -A PID WRITER          # port -> pid of the node / of the process holding its pipe open
PASS=0; FAIL=0

# ---------- helpers ----------
red()   { printf '\033[31m%s\033[0m\n' "$*"; }
green() { printf '\033[32m%s\033[0m\n' "$*"; }
ok()    { PASS=$((PASS+1)); green "  PASS  $*"; }
bad()   { FAIL=$((FAIL+1)); red   "  FAIL  $*"; }

cleanup() {
  for p in "${!PID[@]}"; do kill -9 "${PID[$p]}" "${WRITER[$p]}" 2>/dev/null; done
  if [ "${KEEP:-0}" = 1 ]; then echo "logs kept in $TMP"; else rm -rf "$TMP"; fi
}
trap cleanup EXIT

hash() { printf '%s' "$1" | sha1sum | cut -c1-40; }          # 40 hex digits, like %040x
nid()  { hash "$IP:$1"; }                                     # node id of a port

start_node() {   # start_node PORT [JOINPORT]
  local p=$1 j=${2:-}
  rm -f "$TMP/in$p"; mkfifo "$TMP/in$p"
  if [ -n "$j" ]; then
    "$BIN" -a $IP -p "$p" --ja $IP --jp "$j" $FLAGS < "$TMP/in$p" >> "$TMP/log$p" 2>&1 &
  else
    "$BIN" -a $IP -p "$p" $FLAGS < "$TMP/in$p" >> "$TMP/log$p" 2>&1 &
  fi
  PID[$p]=$!
  sleep infinity > "$TMP/in$p" &            # keeps the pipe open so the node never sees end-of-input
  WRITER[$p]=$!
  disown "${PID[$p]}" "${WRITER[$p]}"       # so bash doesn't print "Killed" when we stop them
  sleep 0.3
}

kill_node() {    # like Ctrl+C, but harder: the node gets no chance to clean up
  kill -9 "${PID[$1]}" "${WRITER[$1]}" 2>/dev/null
  sleep 0.1
  unset "PID[$1]" "WRITER[$1]"
}

stop_all() { for p in "${!PID[@]}"; do kill_node "$p"; done; }

run() {          # run PORT "command": prints only what the node printed for this command
  local p=$1 before
  if [ -z "${PID[$p]:-}" ] || ! kill -0 "${PID[$p]}" 2>/dev/null; then echo "(node $p is not running)"; return; fi
  before=$(wc -l < "$TMP/log$p")
  echo "$2" > "$TMP/in$p"
  sleep "${3:-0.4}"
  tail -n +$((before + 1)) "$TMP/log$p"
}

alive() { printf '%s\n' "${!PID[@]}" | sort -n; }

ring_order() {   # ports of the given nodes, sorted by node id
  for p in "$@"; do echo "$(nid "$p") $p"; done | sort | awk '{print $2}'
}

owner_of() {     # owner_of KEYHEX PORT... : the first node id >= key, wrapping to the smallest
  local key=$1; shift
  local first="" line h p
  while read -r h p; do
    [ -z "$first" ] && first=$p
    if [[ ! "$h" < "$key" ]]; then echo "$p"; return; fi
  done < <(for p in "$@"; do echo "$(nid "$p") $p"; done | sort)
  echo "$first"
}

addr_on() { grep -m1 -F "$1" | grep -oE '[0-9]+(\.[0-9]+){3}:[0-9]+' | head -1 | sed 's/.*://'; }

check_ring() {   # check_ring LABEL: every alive node's pred + succ[0] match the sorted order
  local label=$1 order n i p want_s want_p out got_s got_p allok=1
  mapfile -t order < <(ring_order $(alive))
  n=${#order[@]}
  for ((i = 0; i < n; i++)); do
    p=${order[$i]}
    want_s=${order[$(((i + 1) % n))]}
    want_p=${order[$(((i - 1 + n) % n))]}
    out=$(run "$p" printstate)
    got_s=$(echo "$out" | addr_on "Successor[0]")
    got_p=$(echo "$out" | addr_on "Predecessor")
    if [ "$got_s" != "$want_s" ] || [ "$got_p" != "$want_p" ]; then
      bad "$label: node $p has pred=${got_p:-?} succ=${got_s:-?}, expected pred=$want_p succ=$want_s"
      allok=0
    fi
  done
  [ $allok = 1 ] && ok "$label: ring is $(echo "${order[@]}" | sed 's/ / -> /g') -> back"
}

check_lookups() { # check_lookups LABEL FROMPORT name...
  local label=$1 from=$2 name want got; shift 2
  for name in "$@"; do
    want=$(owner_of "$(hash "$name")" $(alive))
    got=$(run "$from" "lookup $name" | addr_on "Owner of $name")
    if [ "$got" = "$want" ]; then ok "$label: lookup $name from $from -> $got"
    else bad "$label: lookup $name from $from -> ${got:-nothing}, expected $want"; fi
  done
}

check_no_dead() { # check_no_dead LABEL DEADPORT...: no alive node mentions them in printstate
  local label=$1 p d out found=""; shift
  for p in $(alive); do
    out=$(run "$p" printstate)
    for d in "$@"; do echo "$out" | grep -q "$IP:$d\b" && found="$found $p(still has $d)"; done
  done
  if [ -z "$found" ]; then ok "$label: no node refers to $* any more"
  else bad "$label:$found"; fi
}

check_logs() {
  if grep -lE "DATA RACE|panic:" "$TMP"/log* >/dev/null 2>&1; then
    bad "race detector / panic output in: $(grep -lE 'DATA RACE|panic:' "$TMP"/log* | xargs -n1 basename | tr '\n' ' ')"
    [ "${KEEP:-0}" = 1 ] || echo "        (run with KEEP=1 to read the logs)"
  else ok "no DATA RACE or panic in any node log"; fi
}

check_fingers() { # needs python3 (for the 160-bit maths); skipped without it
  local p=$1 want got
  command -v python3 >/dev/null || { echo "  skip  fingers (no python3)"; return; }
  want=$(python3 - "$p" $(alive) <<'EOF'
import hashlib, sys
h = lambda s: int(hashlib.sha1(s.encode()).hexdigest(), 16)
me, ports = int(sys.argv[1]), [int(x) for x in sys.argv[2:]]
nodes = sorted((h("127.0.0.1:%d" % q), q) for q in ports)
def owner(k):
    k %= 2**160
    for x, q in nodes:
        if x >= k: return q
    return nodes[0][1]
prev, out = None, []
for i in range(1, 161):
    o = owner(h("127.0.0.1:%d" % me) + 2**(i - 1))
    if o != prev: out.append("%d:%d" % (i, o)); prev = o
print(" ".join(out))
EOF
)
  if ! run "$p" printstate | grep -qi "finger\["; then echo "  skip  fingers of $p (no finger table - Kademlia buckets instead)"; return; fi
  got=$(run "$p" printstate | grep -i "finger\[" | sed -E 's/.*\[([0-9]+)\].*:([0-9]+).*/\1:\2/' | tr '\n' ' ' | sed 's/ $//')
  if [ "$got" = "$want" ]; then ok "fingers of $p: $got"
  else bad "fingers of $p: got [$got], expected [$want]"; fi
}

# ---------- tests ----------
test_ring() {
  echo "== ring formation, lookups, fingers (8 nodes)"
  start_node $BASE
  for i in 1 2 3 4 5 6 7; do start_node $((BASE + i)) $((BASE + (i - 1) / 2)); done   # join via different nodes
  sleep 5
  check_ring "ring"
  check_lookups "lookup" $((BASE + 5)) a b hello.txt cat.jpg
  check_lookups "lookup" $BASE a b hello.txt cat.jpg
  check_fingers $BASE
  check_fingers $((BASE + 7))
  stop_all
}

test_fail() {
  echo "== failures: kill two neighbours, then rejoin one"
  local order d1 d2
  start_node $BASE
  for i in 1 2 3 4 5 6 7; do start_node $((BASE + i)) $BASE; done
  sleep 5
  mapfile -t order < <(ring_order $(alive))
  d1=${order[1]}; d2=${order[2]}                 # two nodes that are next to each other on the ring
  echo "  killing $d1 and $d2 (neighbours)"
  kill_node "$d1"; kill_node "$d2"
  sleep 6
  check_ring "after kill"
  check_no_dead "after kill" "$d1" "$d2"
  check_lookups "after kill" "${order[4]}" a b hello.txt cat.jpg
  echo "  restarting $d1"
  start_node "$d1" "${order[5]}"
  sleep 4
  check_ring "after rejoin"
  stop_all
}

test_files() {
  echo "== files: StoreFile, Lookup, handoff when the owner joins later"
  local name=hello.txt all=() o first rest p got out
  for i in 0 1 2 3 4 5 6 7; do all+=($((BASE + i))); done
  o=$(owner_of "$(hash $name)" "${all[@]}")               # who owns hello.txt once all 8 are up
  first=""
  for p in "${all[@]}"; do
    [ "$p" = "$o" ] && continue
    if [ -z "$first" ]; then start_node "$p"; first=$p; else start_node "$p" "$first"; fi
  done
  sleep 5
  echo "hello from the test script" > "$TMP/$name"
  run "$first" "storefile $TMP/$name" >/dev/null
  local before; before=$(owner_of "$(hash $name)" $(alive))
  got=$(run "$first" "lookup $name")
  echo "$got" | grep -q "hello from the test script" \
    && ok "stored $name, lookup returns its contents (owner $before)" \
    || bad "after storefile, lookup $name did not print the contents: $(echo "$got" | tr '\n' ' ')"

  echo "  starting $o, which should take over $name"
  start_node "$o" "$first"
  local misses=0
  for i in 1 2 3 4 5 6 7 8; do
    run "$first" "lookup $name" 0.25 | grep -q "hello from the test script" || misses=$((misses + 1))
  done
  [ $misses = 0 ] && ok "content found on every lookup while $o joined" \
                  || bad "$misses of 8 lookups during the join did not return the contents"
  sleep 6
  got=$(run "$first" "lookup $name")
  [ "$(echo "$got" | addr_on "Owner of $name")" = "$o" ] && echo "$got" | grep -q "hello from the test script" \
    && ok "after the handoff: owner is $o and the contents are there" \
    || bad "after the handoff: expected owner $o with contents, got: $(echo "$got" | tr '\n' ' ')"
  run "$o" printstate | grep -q "$name" && ok "$o lists $name in printstate" \
                                       || bad "$o does not list $name in printstate"
  if [ "${BASIC:-0}" = 1 ]; then
    run "$before" printstate | grep -q "$name" && bad "$before still lists $name 6 s after handing it over" \
                                              || ok "$before dropped its copy after the handoff"
    kill_node "$o"; sleep 3
    got=$(run "$first" "lookup $name")
    echo "$got" | grep -qi "not found" && ok "owner killed -> lookup says not found (allowed in the basic part)" \
                                       || bad "owner killed -> expected 'not found', got: $(echo "$got" | tr '\n' ' ')"
  fi
  got=$(run "$first" "lookup nothere.txt")
  echo "$got" | grep -qi "not found" && ok "lookup of a file nobody stored -> not found" \
                                     || bad "lookup nothere.txt -> expected 'not found', got: $(echo "$got" | tr '\n' ' ')"
  stop_all
}


holders() {      # holders NAME: alive nodes whose printstate lists the file
  local p; for p in $(alive); do run "$p" printstate 0.3 | grep -q "$1" && printf '%s ' "$p"; done
}

expected_holders() {  # owner + its r successors (r=4 from FLAGS), as a sorted list
  local key=$1 order n i o out=""
  mapfile -t order < <(ring_order $(alive)); n=${#order[@]}
  o=$(owner_of "$key" $(alive))
  for ((i = 0; i < n; i++)); do [ "${order[$i]}" = "$o" ] && break; done
  for ((j = 0; j <= 4 && j < n; j++)); do out="$out ${order[$(((i + j) % n))]}"; done
  echo $out | tr ' ' '\n' | sort -n | tr '\n' ' '
}

test_repl() {
  echo "== robust storage: copies on the owner's successors survive owners dying"
  local name=hello.txt o got want have order
  start_node $BASE
  for i in 1 2 3 4 5 6 7; do start_node $((BASE + i)) $BASE; done
  sleep 5
  echo "replicated contents" > "$TMP/$name"
  run $BASE "storefile $TMP/$name" >/dev/null
  have=$(holders $name | tr ' ' '\n' | sort -n | tr '\n' ' '); want=$(expected_holders "$(hash $name)")
  [ "$have" = "$want" ] && ok "right after storefile: held by owner + 4 successors ($have)" \
                        || bad "right after storefile: held by [$have], expected [$want]"
  o=$(owner_of "$(hash $name)" $(alive))
  echo "  killing the owner $o"
  kill_node "$o"; sleep 3
  got=$(run "$(alive | head -1)" "lookup $name")
  echo "$got" | grep -q "replicated contents" && ok "owner dead -> lookup still returns the contents (new owner $(owner_of "$(hash $name)" $(alive)))" \
                                              || bad "owner dead -> contents gone: $(echo "$got" | tr '\n' ' ')"
  o=$(owner_of "$(hash $name)" $(alive)); mapfile -t order < <(ring_order $(alive))
  local nxt; for ((i = 0; i < ${#order[@]}; i++)); do [ "${order[$i]}" = "$o" ] && nxt=${order[$(((i + 1) % ${#order[@]}))]}; done
  echo "  killing the new owner $o and its successor $nxt at the same time"
  kill_node "$o"; kill_node "$nxt"; sleep 4
  local cl; cl=$(alive | head -1)
  got=$(run "$cl" "lookup $name")
  echo "$got" | grep -q "replicated contents" && ok "two more dead (3 in total) -> still there" \
                                              || bad "after 3 deaths the contents are gone: $(echo "$got" | tr '\n' ' ')"
  sleep 3
  have=$(holders $name | tr ' ' '\n' | sort -n | tr '\n' ' '); want=$(expected_holders "$(hash $name)")
  [ "$have" = "$want" ] && ok "copies refilled: owner + successors hold it again ($have)" \
                        || bad "after the deaths: held by [$have], expected [$want]"
  echo "  restarting the killed nodes"
  local via; via=$(alive | head -1)
  for p in $(seq $BASE $((BASE + 7))); do [ -z "${PID[$p]:-}" ] && start_node "$p" "$via"; done
  sleep 6
  have=$(holders $name | tr ' ' '\n' | sort -n | tr '\n' ' '); want=$(expected_holders "$(hash $name)")
  [ "$have" = "$want" ] && ok "after rejoins, stale copies expired: exactly owner + 4 successors ($have)" \
                        || bad "after rejoins: held by [$have], expected [$want] (stale copies not cleaned up?)"
  stop_all

  echo "== robust storage: copies exist at once, not one stabilize later (slow --ts 4000)"
  local SAVED=$FLAGS; FLAGS="--ts 4000 --tff 50 --tcp 1000 -r 4"
  start_node $BASE; start_node $((BASE + 1)) $BASE; start_node $((BASE + 2)) $BASE
  sleep 14
  run $BASE "storefile $TMP/$name" >/dev/null
  o=$(owner_of "$(hash $name)" $(alive))
  local c; c=$(holders $name | wc -w)
  [ "$c" = 3 ] && ok "within a second of storefile all 3 nodes hold it (pushed by Store, not by stabilize)" \
               || bad "right after storefile only $c of 3 nodes hold it"
  kill_node "$o"; sleep 0.5
  local other; for p in $(alive); do other=$p; done
  got=$(run "$other" "lookup $name" 1)
  echo "$got" | grep -q "replicated contents" && ok "owner killed right away -> still found" \
                                              || echo "  note  lookup right after killing the owner: $(echo "$got" | tr '\n' ' ' | cut -c1-120) (ring needs a stabilize round to route around it)"
  FLAGS=$SAVED
  stop_all
}

# ---------- main ----------
echo "building with the race detector..."
go build -race -o "$BIN" . || { red "build failed"; exit 1; }
case "${1:-all}" in
  ring)  test_ring ;;
  fail)  test_fail ;;
  files) test_files ;;
  repl)  test_repl ;;
  all)   test_ring; test_fail; test_files; [ "${BASIC:-0}" = 1 ] || test_repl ;;
  *)     echo "usage: $0 [ring|fail|files|repl]"; exit 2 ;;
esac
check_logs
echo
[ $FAIL = 0 ] && green "all $PASS checks passed" || red "$FAIL failed, $PASS passed"
[ $FAIL = 0 ]
