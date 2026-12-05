# Chord – Demo guide (basic part)

Run 8 nodes side by side by typing one command per terminal pane.
No scripts needed.

---

## 1. Build

```bash
go build -o chord .
ss -ltnp | grep 417      # must print nothing (no old nodes running)
```

---

## 2. Open 8 panes with tmux

```bash
tmux new -s chord
```

Then press these keys to get 8 panes:

| Keys | Effect |
|---|---|
| `Ctrl+b` then `%` | split left / right |
| `Ctrl+b` then `"` | split top / bottom |
| `Ctrl+b` then `Alt+5` | arrange all panes in a grid |
| `Ctrl+b` then arrow | move to another pane |
| `Ctrl+b` then `z` | zoom a pane in / out |

Repeat `Ctrl+b %` / `Ctrl+b "` until you have 8 panes, then `Ctrl+b Alt+5`.

---

## 3. Start the nodes – one command per pane

**Pane 1 – create the ring:**

```bash
./chord -a 127.0.0.1 -p 4170 --ts 1000 --tff 300 --tcp 1000 -r 4
```

**Panes 2–8 – join the ring** (change only the `-p` port):

```bash
./chord -a 127.0.0.1 -p 4171 --ja 127.0.0.1 --jp 4170 --ts 1000 --tff 300 --tcp 1000 -r 4
./chord -a 127.0.0.1 -p 4172 --ja 127.0.0.1 --jp 4170 --ts 1000 --tff 300 --tcp 1000 -r 4
./chord -a 127.0.0.1 -p 4173 --ja 127.0.0.1 --jp 4170 --ts 1000 --tff 300 --tcp 1000 -r 4
./chord -a 127.0.0.1 -p 4174 --ja 127.0.0.1 --jp 4170 --ts 1000 --tff 300 --tcp 1000 -r 4
./chord -a 127.0.0.1 -p 4175 --ja 127.0.0.1 --jp 4170 --ts 1000 --tff 300 --tcp 1000 -r 4
./chord -a 127.0.0.1 -p 4176 --ja 127.0.0.1 --jp 4170 --ts 1000 --tff 300 --tcp 1000 -r 4
./chord -a 127.0.0.1 -p 4177 --ja 127.0.0.1 --jp 4170 --ts 1000 --tff 300 --tcp 1000 -r 4
```

---

## 4. Kill and restart a node

| Action | How |
|---|---|
| Kill | `Ctrl+c` in that pane |
| Restart | `↑` then `Enter` (runs the same command again) |

**Rule for restarting:** `--jp` must point to a node that is **alive**.
If 4170 was killed, change `--jp 4170` to any live port, e.g.:

```bash
./chord -a 127.0.0.1 -p 4173 --ja 127.0.0.1 --jp 4171 --ts 1000 --tff 300 --tcp 1000 -r 4
```

Restarting **4170 itself** also needs `--ja`/`--jp`, otherwise it creates a
new, separate ring:

```bash
./chord -a 127.0.0.1 -p 4170 --ja 127.0.0.1 --jp 4171 --ts 1000 --tff 300 --tcp 1000 -r 4
```

---

## 5. Commands inside a node

| Command | Result |
|---|---|
| `PrintState` | own ID/IP/port, stored files, successors, finger table, predecessor |
| `StoreFile <path>` | uploads the file to the node that owns its key |
| `Lookup <filename>` | prints the owner's ID/IP/port and the file content |

---

## 6. Demo checklist

| # | Do | Expect |
|---|---|---|
| 1 | Start 4170, then the others one by one | each node prints its address and ID |
| 2 | Wait ~5 s, `PrintState` on a few nodes | one ring in ID order |
| 3 | `echo "hello chord" > Hello.txt`, then `StoreFile Hello.txt` | exactly one node lists `Stored file: Hello.txt` |
| 4 | `Lookup Hello.txt` on several nodes | same owner everywhere, prints `hello chord` |
| 5 | Kill 2 nodes, wait a few seconds, `PrintState` | the ring skips the dead nodes |
| 6 | Restart them (to a live `--jp`), wait, `PrintState` | they are back in the ring |

**Timing:** give the ring a few seconds after each change. The full finger
table needs ~48 s (160 × `--tff`).