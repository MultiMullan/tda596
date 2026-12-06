#!/usr/bin/env bash
# demo.sh - one tmux window with 8 Chord nodes, locally or on AWS EC2.
#
#   ./demo.sh local            8 panes, nodes on this machine (127.0.0.1)
#   ./demo.sh aws              8 panes, each node runs in Docker on an EC2 host (over SSH)
#   ./demo.sh aws-check        test SSH + Docker + image on every host in aws.conf
#   ./demo.sh aws-setup        install Docker on every host and pull the image (Amazon Linux 2023)
#   ./demo.sh stop             close the tmux session (local nodes die with it)
#
# Add --start to start all nodes straight away. Without it, every pane just has
# `start` typed in and waiting: click a pane and press Enter to start that node,
# which is how the TAs want to see it ("start the nodes one by one").
#
# Inside every pane:
#   start      start this node (pane 0 creates the ring, the others join pane 0's node)
#   Ctrl+C     kill this node (a crash: no goodbye to anyone)
#   restart    start it again and JOIN the ring (pane 0 joins pane 1; everyone else joins pane 0)
#   info       show this pane's node, host and join target
# tmux: click a pane to select it (mouse is on), Ctrl+b z = zoom pane in/out,
#       Ctrl+b d = detach (nodes keep running), `tmux attach -t chord` = back in.

set -euo pipefail
cd "$(dirname "$0")"                     # demo/ folder
LAB=$(cd .. && pwd)                       # the lab3 folder with the Go code
SESSION=chord
N=${N:-8}                                 # number of nodes / panes
BASEPORT=${BASEPORT:-4170}
FLAGS=${FLAGS:-"--ts 500 --tff 100 --tcp 500 -r 4"}   # fast enough to see changes within a second or two

AUTOSTART=0
for a in "$@"; do [ "$a" = "--start" ] && AUTOSTART=1; done

need() { command -v "$1" >/dev/null || { echo "missing: $1  (install it: sudo apt install $1)"; exit 1; }; }

# ---------- AWS config ----------
load_aws() {
  [ -f aws.conf ] || { echo "no demo/aws.conf - copy aws.conf.example to aws.conf and fill it in"; exit 1; }
  # shellcheck disable=SC1091
  source aws.conf                         # sets KEY, SSHUSER, IMAGE, HOSTS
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

# ---------- the command each pane runs ----------
# Prints shell function definitions for pane i. They are typed into the pane's own
# shell, so after Ctrl+C you're back at a prompt and can `restart`.
pane_functions() {
  local i=$1 mode=$2 port=$((BASEPORT + i)) ip jip jport rip rport
  jport=$BASEPORT                                     # everyone joins node 0 ...
  rport=$BASEPORT; [ "$i" = 0 ] && rport=$((BASEPORT + 1))   # ... node 0 rejoins via node 1
  if [ "$mode" = local ]; then
    ip=127.0.0.1; jip=127.0.0.1; rip=127.0.0.1
    local bin="$LAB/chord"
    if [ "$i" = 0 ]; then
      echo "start()   { \"$bin\" -a $ip -p $port $FLAGS; }"
    else
      echo "start()   { \"$bin\" -a $ip -p $port --ja $jip --jp $jport $FLAGS; }"
    fi
    echo "restart() { \"$bin\" -a $ip -p $port --ja $rip --jp $rport $FLAGS; }"
    echo "info()    { echo 'node $i: $ip:$port   restart joins $rip:$rport'; }"
  else
    ip=$(priv "$i"); jip=$(priv 0); rip=$(priv 0); [ "$i" = 0 ] && rip=$(priv 1)
    local host; host=$(pub "$i")
    # docker rm -f first: if an earlier SSH session dropped, its container may still hold the port.
    # --network host: the node binds the EC2 private IP directly and is reachable on it.
    # --init: Ctrl+C reaches the Go program even though it runs as PID 1 in the container.
    local run="docker rm -f chord-$port >/dev/null 2>&1; docker run --rm -it --init --name chord-$port --network host $IMAGE"
    if [ "$i" = 0 ]; then
      echo "start()   { ssh -t $SSHOPTS -i '$KEY' $SSHUSER@$host \"$run -a $ip -p $port $FLAGS\"; }"
    else
      echo "start()   { ssh -t $SSHOPTS -i '$KEY' $SSHUSER@$host \"$run -a $ip -p $port --ja $jip --jp $jport $FLAGS\"; }"
    fi
    echo "restart() { ssh -t $SSHOPTS -i '$KEY' $SSHUSER@$host \"$run -a $ip -p $port --ja $rip --jp $rport $FLAGS\"; }"
    echo "info()    { echo 'node $i: $ip:$port on EC2 $host   restart joins $rip:$rport'; }"
  fi
}

open_session() {
  local mode=$1 i
  need tmux
  tmux kill-session -t $SESSION 2>/dev/null || true
  tmux new-session -d -s $SESSION -x 240 -y 60
  tmux set -t $SESSION mouse on
  tmux set -t $SESSION pane-border-status top
  tmux set -t $SESSION pane-border-format " #{pane_title} "
  for ((i = 1; i < N; i++)); do
    tmux split-window -t $SESSION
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
      sleep 1                                          # let each node finish joining before the next
    done
  fi
  tmux select-pane -t "$SESSION:0.0"
  if [ -n "${TMUX:-}" ]; then tmux switch-client -t $SESSION; else tmux attach -t $SESSION; fi
}

case "${1:-}" in
  local)
    need go
    echo "building $LAB/chord ..."
    (cd "$LAB" && go build -o chord .)
    open_session local ;;
  aws)
    load_aws
    open_session aws ;;
  aws-check)
    load_aws
    for h in "${HOSTS[@]}"; do
      set -- $h
      printf '%-16s ' "$1"
      if out=$(ssh $SSHOPTS -i "$KEY" "$SSHUSER@$1" \
          "docker image inspect $IMAGE >/dev/null 2>&1 && echo 'ssh ok, image ok' || echo 'ssh ok, IMAGE MISSING (run aws-setup)'; ip -4 addr | grep -q ' $2/' && echo 'private ip ok' || echo 'PRIVATE IP $2 NOT ON THIS HOST'" 2>&1); then
        echo "$out" | tr '\n' ' '; echo
      else
        echo "SSH FAILED: $(echo "$out" | tail -1)"
      fi
    done ;;
  aws-setup)
    load_aws
    for h in "${HOSTS[@]}"; do
      set -- $h
      echo "== $1"
      ssh $SSHOPTS -i "$KEY" "$SSHUSER@$1" \
        "command -v docker >/dev/null || sudo dnf install -y docker; sudo systemctl enable --now docker; sudo usermod -aG docker \$USER; sudo docker pull $IMAGE"
    done
    echo "done. (log out/in is needed once for the docker group; aws-check tells you if it worked)" ;;
  stop)
    tmux kill-session -t $SESSION 2>/dev/null && echo "session closed" || echo "no session running" ;;
  *)
    sed -n '2,22p' "$0" | sed 's/^# \{0,1\}//' ; exit 1 ;;
esac
