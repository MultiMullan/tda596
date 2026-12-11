#!/usr/bin/env bash
# demo.sh - one tmux window with 8 Kademlia nodes, locally or on AWS EC2.
#
#   ./demo.sh local            8 panes, nodes on this machine (127.0.0.1)
#   ./demo.sh aws              8 panes, each node runs in Docker on an EC2 host (over SSH)
#   ./demo.sh aws-setup        once per instance: install Docker, pull the image, copy node.sh + demo.txt
#   ./demo.sh aws-check        test SSH, Docker image, private IP, node.sh and ~/files on every host
#   ./demo.sh aws-put <file>   copy a file into ~/files on every host (so StoreFile can read it there)
#   ./demo.sh aws-stop         remove every node container on every host
#   ./demo.sh stop             close the tmux session (local nodes die with it)
#
# Add --start to start all nodes straight away. Without it, every pane just has
# `start` typed in and waiting: click a pane and press Enter to start that node,
# which is how the TAs want to see it ("start the nodes one by one").
#
# Inside every pane:
#   start      start this node: it joins the first node that is alive, or starts a new network
#   Ctrl+C     kill this node (a crash: no goodbye to anyone)
#   restart    same as start (it always finds a live node to join)
#   info       show this pane's node, host and join candidates
# tmux: click a pane to select it (mouse is on), Ctrl+b z = zoom pane in/out,
#       Ctrl+b d = detach (nodes keep running), `tmux attach -t kad` = back in.

set -euo pipefail
cd "$(dirname "$0")"                     # demo/ folder
LAB=$(cd .. && pwd)                       # the folder with the Go code
SESSION=kad
N=${N:-8}                                 # number of nodes / panes
BASEPORT=${BASEPORT:-4170}
FLAGS=${FLAGS:-"--ts 500 --tff 100 --tcp 500 -r 4"}   # spec flags: accepted (and ignored) by the Kademlia code

AUTOSTART=0
for a in "$@"; do [ "$a" = "--start" ] && AUTOSTART=1; done

need() { command -v "$1" >/dev/null || { echo "missing: $1  (install it: sudo apt install $1)"; exit 1; }; }

# ---------- AWS config ----------
load_aws() {
  [ -f aws.conf ] || { echo "no demo/aws.conf - copy aws.conf.example to aws.conf and fill it in"; exit 1; }
  # shellcheck disable=SC1091
  source aws.conf                         # sets KEY, SSHUSER, IMAGE, HOSTS
  case "$IMAGE" in yourdockerhubname/*) echo "IMAGE in demo/aws.conf is still the example name - set it to your Docker Hub image"; exit 1;; esac
  KEY=${KEY/#\~/$HOME}
  [ -f "$KEY" ] || { echo "key not found: $KEY"; exit 1; }
  perms=$(stat -c %a "$KEY")
  if [ "$perms" != 400 ] && [ "$perms" != 600 ]; then
    echo "your key $KEY has permissions $perms - ssh refuses keys others can read."
    echo "fix: chmod 400 $KEY   (and keep it inside WSL, e.g. ~/.ssh, NOT under /mnt/c)"
    exit 1
  fi
  [ "${#HOSTS[@]}" -gt 0 ] || { echo "HOSTS is empty in aws.conf"; exit 1; }
}

SSHOPTS="-o StrictHostKeyChecking=accept-new -o ConnectTimeout=8 -o ServerAliveInterval=15"

pub()  { echo "${HOSTS[$(( $1 % ${#HOSTS[@]} ))]}" | awk '{print $1}'; }   # node i -> public IP of its host
priv() { echo "${HOSTS[$(( $1 % ${#HOSTS[@]} ))]}" | awk '{print $2}'; }   # node i -> private IP of its host
addr() { if [ "$2" = local ]; then echo "127.0.0.1:$((BASEPORT + $1))"; else echo "$(priv "$1"):$((BASEPORT + $1))"; fi; }

# all nodes' ip:port, node 0 first: node.sh joins the first one of these that answers
candidates() { local i out=""; for ((i = 0; i < N; i++)); do out="$out $(addr "$i" "$1")"; done; echo "$out"; }

# ---------- the command each pane runs ----------
# Prints shell function definitions for pane i. They are typed into the pane's own
# shell, so after Ctrl+C you're back at a prompt and can `restart`.
pane_functions() {
  local i=$1 mode=$2 port ip cands
  port=$((BASEPORT + i))
  cands=$(candidates "$mode")
  if [ "$mode" = local ]; then
    ip=127.0.0.1
    echo "start()   { FLAGS='$FLAGS' '$LAB/demo/node.sh' local $ip $port$cands; }"
    echo "info()    { echo 'node $i: $ip:$port   joins the first alive of:$cands'; }"
  else
    ip=$(priv "$i")
    local host; host=$(pub "$i")
    echo "start()   { ssh -t $SSHOPTS -i '$KEY' $SSHUSER@$host \"FLAGS='$FLAGS' ./node.sh docker:$IMAGE $ip $port$cands\"; }"
    echo "info()    { echo 'node $i: $ip:$port on EC2 $host   joins the first alive of:$cands'; }"
  fi
  echo "restart() { start; }"
}

open_session() {
  local mode=$1 i
  need tmux
  tmux kill-session -t $SESSION 2>/dev/null || true
  tmux new-session -d -s $SESSION -x 240 -y 60 -c "$LAB"
  tmux set -t $SESSION mouse on
  tmux set -t $SESSION pane-border-status top
  tmux set -t $SESSION pane-border-format " #{pane_title} "
  for ((i = 1; i < N; i++)); do
    tmux split-window -t $SESSION -c "$LAB"
    tmux select-layout -t $SESSION tiled >/dev/null
  done
  for ((i = 0; i < N; i++)); do
    local pane="$SESSION:0.$i" title
    if [ "$mode" = local ]; then title="node $i  127.0.0.1:$((BASEPORT + i))"
    else title="node $i  $(priv "$i"):$((BASEPORT + i))  (EC2 $(pub "$i"))"; fi
    tmux select-pane -t "$pane" -T "$title"
    while IFS= read -r line; do tmux send-keys -t "$pane" "$line" Enter; done < <(pane_functions "$i" "$mode")
    tmux send-keys -t "$pane" "clear" Enter
    tmux send-keys -t "$pane" "start"                 # typed, not yet run
  done
  if [ $AUTOSTART = 1 ]; then
    for ((i = 0; i < N; i++)); do
      tmux send-keys -t "$SESSION:0.$i" Enter
      sleep 1.5                                        # let each node finish joining before the next
    done
  fi
  tmux select-pane -t "$SESSION:0.0"
  if [ -n "${TMUX:-}" ]; then tmux switch-client -t $SESSION; else tmux attach -t $SESSION; fi
}

each_host() {   # each_host <function>: calls it with "<public IP> <private IP>" for every host
  local fn=$1 h pubip privip failed=""
  for h in "${HOSTS[@]}"; do
    read -r pubip privip <<< "$h"
    "$fn" "$pubip" "$privip" || failed="$failed $pubip"
  done
  if [ -n "$failed" ]; then echo "failed on:$failed"; return 1; fi
}

case "${1:-}" in
  local)
    need go
    echo "building $LAB/kad ..."
    (cd "$LAB" && go build -o kad .)
    [ -f "$LAB/demo.txt" ] || echo hello > "$LAB/demo.txt"   # a file to StoreFile in the demo
    open_session local ;;
  aws)
    load_aws
    open_session aws ;;
  aws-setup)
    load_aws
    setup_one() {
      echo "== $1"
      ssh $SSHOPTS -i "$KEY" "$SSHUSER@$1" \
        "command -v docker >/dev/null || sudo dnf install -y docker; sudo systemctl enable --now docker; sudo usermod -aG docker \$USER; sudo docker pull $IMAGE; mkdir -p ~/files; [ -f ~/files/demo.txt ] || echo hello > ~/files/demo.txt" \
        && ssh $SSHOPTS -i "$KEY" "$SSHUSER@$1" 'cat > node.sh && chmod +x node.sh' < node.sh \
        || { echo "   ^ FAILED on $1"; return 1; }
    }
    each_host setup_one
    echo "done. (the docker group needs a fresh login once; aws-check tells you if it worked)" ;;
  aws-check)
    load_aws
    check_one() {
      printf '%-16s ' "$1"
      local out
      if out=$(ssh $SSHOPTS -i "$KEY" "$SSHUSER@$1" \
          "docker image inspect $IMAGE >/dev/null 2>&1 && echo 'image ok,' || echo 'IMAGE MISSING (run aws-setup),'; ip -4 addr | grep -q ' $2/' && echo 'private ip ok,' || echo 'PRIVATE IP $2 NOT ON THIS HOST,'; [ -x node.sh ] && echo 'node.sh ok,' || echo 'NODE.SH MISSING (run aws-setup),'; [ -f files/demo.txt ] && echo 'files ok' || echo 'FILES MISSING (run aws-setup)'" 2>&1); then
        echo "ssh ok, $(echo "$out" | tr '\n' ' ')"
      else
        echo "SSH FAILED: $(echo "$out" | tail -1)"; return 1
      fi
    }
    each_host check_one ;;
  aws-put)
    load_aws
    f=${2:?usage: ./demo.sh aws-put <file>}
    [ -f "$f" ] || { echo "no such file: $f"; exit 1; }
    put_one() { ssh $SSHOPTS -i "$KEY" "$SSHUSER@$1" "mkdir -p files && cat > 'files/$(basename "$f")'" < "$f" && echo "$1: files/$(basename "$f")"; }
    each_host put_one ;;
  aws-stop)
    load_aws
    stop_one() { ssh $SSHOPTS -i "$KEY" "$SSHUSER@$1" 'ids=$(docker ps -q --filter name=kad-); [ -n "$ids" ] && docker rm -f $ids >/dev/null; echo "stopped $(echo $ids | wc -w) node(s)"' | sed "s/^/$1: /"; }
    each_host stop_one ;;
  stop)
    tmux kill-session -t $SESSION 2>/dev/null && echo "session closed" || echo "no session running" ;;
  *)
    sed -n '2,24p' "$0" | sed 's/^# \{0,1\}//' ; exit 1 ;;
esac
