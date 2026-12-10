# Lab 3 – Kademlia

## Setup

```bash
go build -o kad .
echo hello > demo.txt
./start_nodes.sh
tmux set -g mouse on
```

## Start nodes (one per pane)

```bash
./n.sh 0 … ./n.sh 7   # pane 0 … pane 7
```

## Tests

```
PrintState                 # pane 0: buckets 156-159 hold the other nodes
StoreFile demo.txt         # pane 2: store the file
PrintState                 # panes 1, 3, 5, 6: file stored on 8001, 8003, 8005, 8006
Lookup demo.txt            # pane 7: found on 8006

Ctrl-c                     # panes 6 and 1: kill two holders
Lookup demo.txt            # pane 7: found on 8003

Up arrow + Enter           # panes 6 and 1: restart them
PrintState                 # pane 6: buckets rebuilt, no stored file
Lookup demo.txt            # pane 7: found on 8003

Ctrl-c                     # panes 3 and 5: kill the last holders
Lookup demo.txt            # pane 7: error: file not found

Up arrow + Enter           # panes 3 and 5: restart them
StoreFile demo.txt         # pane 2: store again
PrintState                 # panes 1, 3, 5, 6: file stored again
```

## Stop everything

```bash
pgrep -af kad                  # list running nodes
tmux kill-session -t chord     # close the tmux window
pkill -x kad                   # stop all nodes
```