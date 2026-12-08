#!/bin/bash
# Start node <i> on port 8000+i.
#   ./n.sh 3          joins the first node that is alive (8000, 8001, ...);
#                     if none is alive, starts a new network
#   ./n.sh 3 8005     joins the node on port 8005
# Kill a node: Ctrl-C in its pane. Restart it: Up arrow + Enter.
 
I=${1:?usage: ./n.sh <node number> [join port]}
IP=127.0.0.1
EXTRA="--ts 3000 --tff 1000 --tcp 3000 -r 4"   # required by validate(), unused by Kademlia
PORT=$((8000 + I))
JOIN=$2
 
if [ -z "$JOIN" ]; then
    for p in $(seq 8000 8015); do
        [ "$p" = "$PORT" ] && continue
        if (exec 3<>/dev/tcp/$IP/$p) 2>/dev/null; then JOIN=$p; break; fi
    done
fi
 
if [ -n "$JOIN" ]; then
    echo "node $I on port $PORT, joining $IP:$JOIN"
    exec ./kad -a $IP -p $PORT --ja $IP --jp $JOIN $EXTRA
else
    echo "node $I on port $PORT, starting a new network"
    exec ./kad -a $IP -p $PORT $EXTRA
fi
 