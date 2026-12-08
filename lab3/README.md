# Lab 3 – Chord (basic part)

## Setup

```bash
chmod +x n.sh start_nodes.sh
echo hello > demo.txt
./start_nodes.sh
tmux set -g mouse on
```

## Clean old nodes

```bash
ps aux | grep -v grep | grep -- '-p 80'
pkill -f "kad -a"
```

## Start nodes (one per pane)

```bash
./n.sh 0 … ./n.sh 7   # pane 0 … pane 7
```

## Tests

```
PrintState                 # pane 0: check the ring
StoreFile demo.txt         # pane 2: store the file
PrintState                 # pane 6: file is stored on 8006
Lookup demo.txt            # pane 3: found on 8006

Ctrl-c                     # pane 6: kill the owner
PrintState                 # pane 0: successor is now 8001
Lookup demo.txt            # pane 3: found on 8001

Up arrow + Enter           # pane 6: restart the owner
Lookup demo.txt            # pane 3: found on 8006

Ctrl-c                     # pane 6 and pane 1: kill two nodes
PrintState                 # pane 0: successor is now 8003
Lookup demo.txt            # pane 3: found on 8003
```

## Stop everything

```bash
tmux kill-session -t chord
pkill -f "kad -a"
```