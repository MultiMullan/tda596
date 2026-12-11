#!/usr/bin/env bash
# node.sh - start ONE Kademlia node, joining the first node that is alive.
#
#   node.sh local          <ip> <port> <candidate ip:port> ...    runs ../kad on this machine
#   node.sh docker:<image> <ip> <port> <candidate ip:port> ...    runs the image in Docker (on EC2)
#
# It tries the candidates in order and joins the first one that answers on its port.
# If nobody answers, it starts a new network. So the first node you start creates the
# network, every later one joins it, and a restarted node always finds someone alive.
# demo.sh calls this; you can also run it by hand (see DEMO.md).
#
# FLAGS (environment) is added at the end of the command line. Default: the spec's Chord
# flags, which Hadi's Kademlia accepts and ignores.

set -u
mode=$1 ip=$2 port=$3
shift 3
FLAGS=${FLAGS:-"--ts 500 --tff 100 --tcp 500 -r 4"}

join=""
for c in "$@"; do
  [ "$c" = "$ip:$port" ] && continue                     # don't join yourself
  # /dev/tcp/host/port is a bash trick: opening it makes a TCP connection.
  # It works = something is listening there. timeout 1 = give up after 1 second.
  if timeout 1 bash -c "exec 3<>/dev/tcp/${c%:*}/${c#*:}" 2>/dev/null; then
    join=$c
    break
  fi
done

args=(-a "$ip" -p "$port")
if [ -n "$join" ]; then
  args+=(--ja "${join%:*}" --jp "${join#*:}")           # ${c%:*} = part before ':', ${c#*:} = part after
  echo "node $ip:$port joining $join"
else
  echo "node $ip:$port: nobody else is alive, starting a new network"
fi
# shellcheck disable=SC2206
args+=($FLAGS)

case "$mode" in
  local)
    cd "$(dirname "$0")/.." || exit 1                   # the code folder: kad and demo.txt are here
    exec ./kad "${args[@]}" ;;
  docker:*)
    image=${mode#docker:}
    # rm -f first: if an earlier SSH session dropped, its container may still hold the port.
    # --network host: the node binds the EC2 private IP directly and is reachable on it.
    # --init: Ctrl+C reaches the Go program even though it is process 1 in the container.
    # -v ~/files:/files: StoreFile and Benchmark read/write files in ~/files on the EC2 host.
    docker rm -f "kad-$port" >/dev/null 2>&1
    exec docker run --rm -it --init --name "kad-$port" --network host \
      -v "$HOME/files:/files" "$image" "${args[@]}" ;;
  *)
    echo "usage: node.sh local|docker:<image> <ip> <port> <candidate ip:port> ..."; exit 1 ;;
esac
