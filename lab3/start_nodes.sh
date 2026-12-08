#!/bin/bash
# 8 empty panes (2 rows x 4) in ~/tda596/lab3. Start nodes yourself, one by
# one, with ./n.sh 0, ./n.sh 1, ... (pane number = node number).
# Pass "auto" to start all 8 automatically: ./start_nodes.sh auto
 
DIR=~/tda596/lab3
SESSION=chord
 
tmux kill-session -t $SESSION 2>/dev/null
(cd $DIR && go build -o kad .) || exit 1
 
tmux new-session -d -s $SESSION -c $DIR -x 240 -y 60
for i in {1..7}; do
    tmux split-window -t $SESSION:0 -c $DIR
    tmux select-layout -t $SESSION:0 tiled
done
 
if [ "$1" = "auto" ]; then
    for i in {0..7}; do
        tmux send-keys -t $SESSION:0.$i "./n.sh $i" Enter
        sleep 0.5
    done
fi
 
tmux attach-session -t $SESSION
 