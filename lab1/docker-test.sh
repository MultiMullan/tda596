#!/usr/bin/env bash
# docker-test.sh - builds the Docker image, starts a container and tests the
# whole lab against it (file server + pub-sub broker + concurrency rules).
#
# Usage (from the lab folder, the one with the Dockerfile):
#   ./docker-test.sh              full run (~1 min, includes the slow timeout tests)
#   ./docker-test.sh --quick      skip the slow tests (10 s deadline, 30 s long poll)
#   ./docker-test.sh --no-docker  test a server you already started yourself
#                                 (./http_server 8080), no image build
# Env: PORT=8080 (host port to use)
#
# Needs: bash, curl, docker (unless --no-docker), sha256sum.

set -u

PORT="${PORT:-8080}"
CPORT=9090                 # port INSIDE the container (different on purpose,
                           # proves the port argument isn't hard-coded)
IMAGE="lab1-http-server"
NAME="lab1-test"
URL="http://127.0.0.1:$PORT"
QUICK=0
DOCKER=1
for arg in "$@"; do
  case "$arg" in
    --quick) QUICK=1 ;;
    --no-docker) DOCKER=0 ;;
    *) echo "unknown option: $arg"; exit 2 ;;
  esac
done

TMP="$(mktemp -d)"
pass=0
fail=0

# ---------- helpers ----------
ok()   { echo "  PASS  $1"; pass=$((pass + 1)); }
bad()  { echo "  FAIL  $1"; fail=$((fail + 1)); }
# check NAME EXPECTED ACTUAL
check() { if [ "$2" = "$3" ]; then ok "$1"; else bad "$1 (expected $2, got $3)"; fi; }
# check_in NAME ACTUAL ALLOWED...   (passes if ACTUAL is any of the ALLOWED values)
check_in() {
  local name="$1" actual="$2"; shift 2
  for a in "$@"; do [ "$actual" = "$a" ] && { ok "$name ($actual)"; return; }; done
  bad "$name (expected one of: $*, got $actual)"
}
# code ARGS... -> prints only the HTTP status code
code() { curl -s -o /dev/null -w '%{http_code}' --max-time 40 "$@"; }
# now_ms -> current time in milliseconds
now_ms() { echo $(( $(date +%s%N) / 1000000 )); }
# raw "BYTES" -> sends raw bytes over TCP (bash built-in /dev/tcp) and prints
# the status line of the reply. For requests curl refuses to send.
raw() {
  exec 3<>"/dev/tcp/127.0.0.1/$PORT" || { echo "no-connection"; return; }
  printf '%b' "$1" >&3
  local line; IFS= read -r -t 15 line <&3; echo "${line%$'\r'}"
  exec 3<&-
}
# subscribe TOPIC -> prints the subscriber id (digits from the JSON reply)
subscribe() { curl -s --max-time 5 -X POST "$URL/subscribe?topic=$1" | grep -o '[0-9]\+' | head -n1; }

cleanup() {
  jobs -p | xargs -r kill 2>/dev/null
  if [ "$DOCKER" = 1 ]; then
    if [ "$fail" -gt 0 ]; then
      echo; echo "---- last 20 lines of the container log ----"
      docker logs --tail 20 "$NAME" 2>&1
    fi
    docker rm -f "$NAME" >/dev/null 2>&1
  fi
  rm -rf "$TMP"
}
trap cleanup EXIT

# ---------- 0. build + start ----------
if [ "$DOCKER" = 1 ]; then
  # The Dockerfile builds with Go 1.24. If go.mod asks for a newer Go, the
  # build has to download that version first (slow, fails without internet).
  need="$(awk '$1 == "go" {print $2}' go.mod)"
  if [ -n "$need" ] && [ "$(printf '%s\n1.24\n' "$need" | sort -V | tail -n1)" != "1.24" ]; then
    echo "WARNING: go.mod says 'go $need' but the image uses Go 1.24."
    echo "         Change that line to 'go 1.22' (enough for this code)."
  fi
  echo "== Building image $IMAGE"
  if ! docker build -t "$IMAGE" . ; then echo "docker build failed"; exit 1; fi
  docker rm -f "$NAME" >/dev/null 2>&1
  echo "== Starting container: host port $PORT -> container port $CPORT"
  docker run -d --name "$NAME" -p "$PORT:$CPORT" "$IMAGE" "$CPORT" >/dev/null || exit 1
fi

echo "== Waiting for the server on $URL"
for i in $(seq 1 20); do
  [ "$(code "$URL/does-not-exist.txt")" != "000" ] && break
  sleep 0.5
done
[ "$(code "$URL/does-not-exist.txt")" = "000" ] && { echo "server never answered"; exit 1; }

if [ "$DOCKER" = 1 ]; then
  echo; echo "== 0. Container"
  check "binary is called http_server" "yes" "$(docker exec "$NAME" sh -c 'test -x /app/http_server && echo yes')"
  check "runs as a non-root user" "app" "$(docker exec "$NAME" whoami)"
  check "www/ was created" "yes" "$(docker exec "$NAME" sh -c 'test -d /app/www && echo yes')"
fi

# Start the slow "nothing arrives -> 204" poll now so it runs in the background
if [ "$QUICK" = 0 ]; then
  SLOW_ID="$(subscribe quiet)"
  curl -s -o /dev/null -w '%{http_code} %{time_total}' --max-time 45 \
    "$URL/events?topic=quiet&id=$SLOW_ID" > "$TMP/slowpoll" &
  SLOW_PID=$!
fi

# ---------- 1. file server ----------
echo; echo "== 1. File server"
check "POST /test.txt stores a file" 200 "$(code -X POST --data-binary 'hello lab1' "$URL/test.txt")"
check "GET /test.txt returns what was posted" "hello lab1" "$(curl -s --max-time 5 "$URL/test.txt")"

for pair in html:text/html txt:text/plain gif:image/gif jpeg:image/jpeg jpg:image/jpeg css:text/css; do
  ext="${pair%%:*}"; want="${pair#*:}"
  curl -s -o /dev/null --max-time 5 -X POST --data-binary "x" "$URL/ctype.$ext"
  got="$(curl -s -o /dev/null -w '%{content_type}' --max-time 5 "$URL/ctype.$ext")"
  check "Content-Type for .$ext" "$want" "$got"
done

check "GET missing file -> 404"            404 "$(code "$URL/missing.txt")"
check "GET unsupported extension -> 400"   400 "$(code "$URL/notes.pdf")"
check "POST unsupported extension -> 400"  400 "$(code -X POST -d x "$URL/evil.sh")"
check "PUT -> 501"                         501 "$(code -X PUT -d x "$URL/test.txt")"
check "DELETE -> 501"                      501 "$(code -X DELETE "$URL/test.txt")"
check "garbage request -> 400"             "HTTP/1.1 400 Bad Request" "$(raw 'HELLO THERE\r\n\r\n')"
t="$(code --path-as-is "$URL/../main.go")"
if [ "$t" != 200 ]; then ok "path traversal /../main.go blocked ($t)"; else bad "path traversal /../main.go returned 200!"; fi

# ---------- 2. atomic POST ----------
echo; echo "== 2. Atomic POST (2 big uploads racing with 20 GETs)"
head -c 2000000 /dev/urandom > "$TMP/A"
head -c 2000000 /dev/urandom > "$TMP/B"
HA="$(sha256sum < "$TMP/A" | cut -d' ' -f1)"
HB="$(sha256sum < "$TMP/B" | cut -d' ' -f1)"
curl -s -o /dev/null --max-time 20 -X POST --data-binary @"$TMP/A" "$URL/big.txt"
for i in $(seq 1 6); do
  f=A; [ $((i % 2)) = 0 ] && f=B
  curl -s -o /dev/null --max-time 20 -X POST --data-binary @"$TMP/$f" "$URL/big.txt" &
done
for i in $(seq 1 20); do
  curl -s --max-time 20 "$URL/big.txt" -o "$TMP/get$i" &
done
wait_bg() { for p in $(jobs -p); do [ "${SLOW_PID:-}" = "$p" ] && continue; wait "$p" 2>/dev/null; done; }
wait_bg
mixed=0
for i in $(seq 1 20); do
  h="$(sha256sum < "$TMP/get$i" | cut -d' ' -f1)"
  [ "$h" = "$HA" ] || [ "$h" = "$HB" ] || mixed=$((mixed + 1))
done
check "every GET returned one complete version" 0 "$mixed"

# ---------- 3. pub-sub ----------
echo; echo "== 3. Pub-sub broker"
ID="$(subscribe news)"
if [ -n "$ID" ]; then ok "subscribe returns an id ($ID)"; else bad "subscribe returned no id"; fi
check_in "subscribe status" "$(code -X POST "$URL/subscribe?topic=news")" 200 201

check "subscribe without topic -> 400"    400 "$(code -X POST "$URL/subscribe")"
check "publish without topic -> 400"      400 "$(code -X POST -d hi "$URL/publish")"
check "events with id=abc -> 400"         400 "$(code "$URL/events?topic=news&id=abc")"
check "events without id -> 400"          400 "$(code "$URL/events?topic=news")"
check_in "events with unknown id"         "$(code "$URL/events?topic=news&id=999999")" 400 404
check "GET /subscribe (wrong method) -> 501"   501 "$(code "$URL/subscribe?topic=news")"
check "GET /publish (wrong method) -> 501"     501 "$(code "$URL/publish?topic=news")"
check "GET /unsubscribe (wrong method) -> 501" 501 "$(code "$URL/unsubscribe?topic=news&id=$ID")"
check "POST /events (wrong method) -> 501"     501 "$(code -X POST "$URL/events?topic=news&id=$ID")"

# long poll gets a message published while it waits
curl -s --max-time 40 "$URL/events?topic=news&id=$ID" -w '\n%{http_code}' > "$TMP/poll1" &
P=$!; sleep 1
check "publish -> 200" 200 "$(code -X POST --data-binary 'breaking news' "$URL/publish?topic=news")"
wait "$P"
check "waiting poll receives it (200)" 200 "$(tail -n1 "$TMP/poll1")"
if grep -q 'breaking news' "$TMP/poll1"; then ok "message body delivered"; else bad "message body missing: $(head -n1 "$TMP/poll1")"; fi

# order: 5 publishes, then 5 polls -> bodies in order, sequence numbers rising
for i in 1 2 3 4 5; do code -X POST --data-binary "msg$i" "$URL/publish?topic=news" >/dev/null; done
order="" last=0 rising=yes
for i in 1 2 3 4 5; do
  body="$(curl -s --max-time 5 "$URL/events?topic=news&id=$ID")"
  order="$order$(echo "$body" | grep -o 'msg[0-9]')"
  seq="$(echo "$body" | grep -o '"sequence":[0-9]*' | grep -o '[0-9]*$')"
  [ -n "$seq" ] && [ "$seq" -gt "$last" ] || rising=no
  last="${seq:-0}"
done
check "messages arrive in publish order" "msg1msg2msg3msg4msg5" "$order"
check "sequence numbers rise" yes "$rising"

# a new subscriber only gets messages published AFTER it subscribed
code -X POST --data-binary "old" "$URL/publish?topic=late" >/dev/null
ID2="$(subscribe late)"
code -X POST --data-binary "new" "$URL/publish?topic=late" >/dev/null
b="$(curl -s --max-time 5 "$URL/events?topic=late&id=$ID2")"
if echo "$b" | grep -q 'new'; then
  if echo "$b" | grep -q 'old'; then bad "late subscriber got an old message: $b"; else ok "late subscriber only gets new messages"; fi
else bad "late subscriber got: $b"; fi

# publishing never blocks, even when a subscriber's queue is full
ID3="$(subscribe full)"
start="$(now_ms)"
for i in $(seq 1 30); do code -X POST -d "m$i" "$URL/publish?topic=full" >/dev/null; done
el=$(( $(now_ms) - start ))
if [ "$el" -lt 5000 ]; then ok "30 publishes to a never-polling subscriber don't block (${el} ms)"; else bad "publishes took ${el} ms"; fi

# unsubscribe while a poll is waiting -> the poll ends quickly
curl -s -o /dev/null -w '%{http_code} %{time_total}' --max-time 40 \
  "$URL/events?topic=news&id=$ID" > "$TMP/poll2" &
P=$!; sleep 1
check "unsubscribe -> 200" 200 "$(code -X POST "$URL/unsubscribe?topic=news&id=$ID")"
wait "$P"
read -r pc pt < "$TMP/poll2"
check_in "waiting poll ends when unsubscribed" "$pc" 400 404 410
pt="${pt:-99}"; if [ "${pt%%.*}" -lt 5 ]; then ok "...and it ends right away (${pt}s)"; else bad "...but only after ${pt}s"; fi
check_in "unsubscribe again"              "$(code -X POST "$URL/unsubscribe?topic=news&id=$ID")" 400 404
check_in "poll after unsubscribe"         "$(code "$URL/events?topic=news&id=$ID")" 400 404

# ---------- 4. concurrency limit ----------
echo; echo "== 4. Concurrency"
# 10 long polls must NOT use up the 10 slots
for i in $(seq 1 10); do
  idw="$(subscribe waiting)"
  curl -s -o /dev/null --max-time 40 "$URL/events?topic=waiting&id=$idw" &
done
sleep 1
r="$(curl -s -o /dev/null -w '%{http_code} %{time_total}' --max-time 20 "$URL/test.txt")"
check "GET while 10 long polls wait -> 200" 200 "${r%% *}"
t="${r#* }"
if [ "${t%%.*}" -lt 2 ]; then ok "...answered right away (${t}s)"; else bad "...took ${t}s (long polls hold slots?)"; fi

if [ "$QUICK" = 0 ]; then
  # 10 idle connections hold all slots -> the 11th waits until the deadline frees them
  fds=()
  for i in $(seq 1 10); do exec {fd}<>"/dev/tcp/127.0.0.1/$PORT"; fds+=("$fd"); done
  sleep 1
  r="$(curl -s -o /dev/null -w '%{http_code} %{time_total}' --max-time 25 "$URL/test.txt")"
  for fd in "${fds[@]}"; do exec {fd}<&-; done
  t="${r#* }"
  check "GET with 10 idle clients is still answered" 200 "${r%% *}"
  if [ "${t%%.*}" -ge 5 ]; then ok "...but had to wait for a free slot (${t}s), so the limit of 10 holds"
  else bad "...answered after ${t}s, the limit of 10 doesn't seem to apply"; fi

  echo; echo "== 5. Long-poll timeout (waiting for the background poll, up to 30 s)"
  wait "$SLOW_PID"
  read -r sc st < "$TMP/slowpoll"
  check "poll with no messages -> 204" 204 "$sc"
  echo "        (it took ${st}s)"
fi

if [ "$DOCKER" = 1 ]; then
  echo; echo "== Container health"
  if docker logs "$NAME" 2>&1 | grep -qi 'panic'; then bad "server log contains a panic"; else ok "no panic in the server log"; fi
  check "container still running" "true" "$(docker inspect -f '{{.State.Running}}' "$NAME")"
fi

echo
echo "======== $pass passed, $fail failed ========"
[ "$fail" = 0 ]
