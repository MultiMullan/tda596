# Kademlia demo kit (Hadi's version)

One tmux window, 8 panes, one Kademlia node per pane. The setup is the same whether the nodes run
on your machine or on EC2. You type into every pane from WSL, so no browser tabs.

**Contents:** 1 Files · 2 Local mode · 3 Commands · 4 Manual start (copy-paste) · 5 Flags ·
6 AWS mode · 7 Rehearsal script · 8 Questions to be ready for · 9 When something goes wrong · 10 Cleanup

---

## 1. Files

Put the kit in the folder with Hadi's Go code (called `<code>` below, e.g. `~/tda596/lab3-kad-hadi`):

```
<code>/
  chord.go main.go rpc.go input.go benchmark.go go.mod
  Dockerfile           <- builds the image for the AWS mode
  .dockerignore        <- keeps the binary, scripts and text files out of the image
  demo/
    demo.sh            <- opens the 8 panes, sets up AWS
    node.sh            <- starts ONE node, joining the first node that's alive
    aws.conf.example   <- copy to aws.conf for the AWS mode
    DEMO.md            <- this file
```

Once:

```bash
sudo apt install tmux            # the terminal splitter
chmod +x demo/demo.sh demo/node.sh   # marks the scripts as runnable
```

`demo.sh` replaces Hadi's `start_nodes.sh` and `n.sh`. Those still work, but they use ports 8000+
and only run locally.

---

## 2. Local mode (rehearse with this)

```bash
./demo/demo.sh local           # builds ./kad, every pane gets `start` typed in: click a pane + Enter
./demo/demo.sh local --start   # or start all 8 right away, one every 1.5 s
```

Node *i* runs on `127.0.0.1:417i` (4170–4177). The script also creates `demo.txt` ("hello") in
`<code>` if it's missing, so `StoreFile demo.txt` works straight away.

Local builds need the Go version in `go.mod` (1.26.8). If yours is older, Go downloads the right one
by itself the first time (needs internet).

### Typed at the shell prompt (node not running)

| You type | What happens |
|---|---|
| `start` + Enter | starts this node. It tries 4170, 4171, … and **joins the first one that answers**. If nobody answers, it starts a new network |
| `restart` + Enter | the same as `start`. Because it joins whoever is alive, a killed pane 0 rejoins too, and there's never a second network |
| `info` | shows this pane's address and the list of nodes it will try to join |
| Ctrl+C | kills the running node (a crash, no goodbye) and brings back the prompt |

tmux keys: **click** a pane to select it (mouse is on) · **Ctrl+b z** zoom a pane in/out (good for
PrintState) · **Ctrl+b d** detach, nodes keep running · `tmux attach -t kad` to get back ·
`./demo/demo.sh stop` closes everything.

---

## 3. Commands inside a running node

They're case-sensitive: capital letters, exactly like this.

| Command | What it does | What you see |
|---|---|---|
| `PrintState` | the node's own ID, IP and port, every non-empty k-bucket with its nodes, and the files it holds | `selfRef ID: …`, `Buckets: 159`, `Stored file: demo.txt` |
| `StoreFile demo.txt` | reads the file from the working folder and stores it on the **K = 4 nodes with the smallest XOR distance** to the file's ID (that can include itself) | `Stored on: 127.0.0.1:4172` × 4 |
| `Lookup demo.txt` | finds the 4 closest nodes, asks them in order for the file, prints the first hit | ID, IP, port, `content of the file: hello`, then `Search time: … \| RPC calls: n` |
| `Benchmark demo.txt 100` | runs Lookup 100 times and writes `kademlia_results.csv` in the working folder | one line per run |

Working folder: `<code>` in local mode, `~/files` on the EC2 host in AWS mode (`demo.sh aws-put` copies files there).

---

## 4. Manual start (copy-paste)

For when a pane is messed up, or you want a node outside the 8 panes. Replace everything in `<…>`.

### Locally

```bash
cd <code>
B="--ts 500 --tff 100 --tcp 500 -r 4"     # all the spec flags in one variable (Kademlia accepts and ignores them)

./kad -a 127.0.0.1 -p 4170 $B                                         # first node: starts a new network
./kad -a 127.0.0.1 -p <PORT> --ja 127.0.0.1 --jp <LIVE PORT> $B        # any other node: join a live one
./kad -a 127.0.0.1 -p <PORT> --ja 127.0.0.1 --jp <LIVE PORT> -i <HEX ID> $B   # same, with a chosen ID
```

The shortcut that picks a live node by itself (what `start` runs):

```bash
./demo/node.sh local 127.0.0.1 <PORT> 127.0.0.1:4170 127.0.0.1:4171 127.0.0.1:4172
```

### On EC2 (from WSL)

```bash
ssh -t -i ~/.ssh/labsuser.pem ec2-user@<PUBLIC IP>       # log in to the instance
B="--ts 500 --tff 100 --tcp 500 -r 4"                     # define B again: it's a new shell on the instance

docker run --rm -it --init --network host -v ~/files:/files <IMAGE> \
  -a <PRIVATE IP> -p <PORT> $B                                       # first node

docker run --rm -it --init --network host -v ~/files:/files <IMAGE> \
  -a <PRIVATE IP> -p <PORT> --ja <PRIVATE IP OF A LIVE NODE> --jp <ITS PORT> $B   # any other node
```

Or the shortcut (aws-setup copied node.sh to every instance):

```bash
./node.sh docker:<IMAGE> <PRIVATE IP> <PORT> <PRIVATE IP>:4170 <PRIVATE IP>:4171 ...
```

Always use **private** IPs (`172.31.x.x`) for `-a` and `--ja`. The public IP isn't on the
instance's network card, so the node can't bind it.

---

## 5. Flags

| Flag | Meaning | Used by Hadi's Kademlia? |
|---|---|---|
| `-a <ip>` | IP to bind to and tell others about | yes, required |
| `-p <port>` | port to listen on | yes, required |
| `--ja <ip>` `--jp <port>` | a live node to join (both or neither) | yes |
| `-i <hex>` | your own ID instead of SHA-1("ip:port") | yes |
| `--ts <ms>` | stabilize interval (Chord) | accepted, ignored |
| `--tff <ms>` | fix-fingers interval (Chord) | accepted, ignored |
| `--tcp <ms>` | check-predecessor interval (Chord) | accepted, ignored |
| `-r <n>` | successor list length (Chord) | accepted, ignored |

Fixed in the code: **K = 4** nodes per bucket and copies per file, **α = 3** FindNode calls at the
same time, **2 s** RPC timeout, **republish every 5 s**.

To pass other flags to every pane: `FLAGS="-i ..." ./demo/demo.sh local` (FLAGS replaces B's default).

---

## 6. AWS mode

### 6.1 SSH from WSL

Almost always one of these four when it fails:

1. **The key lives on the Windows side.** Files under `/mnt/c/...` look like permission 777 to Linux,
   and ssh refuses such keys ("UNPROTECTED PRIVATE KEY FILE"). Copy it into WSL:
   ```bash
   mkdir -p ~/.ssh
   cp /mnt/c/Users/zolo_/Downloads/labsuser.pem ~/.ssh/
   chmod 400 ~/.ssh/labsuser.pem      # 400 = only you can read it
   ```
2. **No SSH rule for your IP.** Security group inbound rule: **SSH, port 22, source "My IP"**.
   Update it if you change networks.
3. **Wrong key pair.** `labsuser.pem` only works for instances launched with key pair **vockey**.
4. **Wrong user.** Amazon Linux = `ec2-user`.

Test by hand: `ssh -i ~/.ssh/labsuser.pem ec2-user@<public IP>`. Hangs → rule 2. "Permission denied
(publickey)" → 1, 3 or 4. Add `-v` to see where it stops.

### 6.2 Security group: let the nodes reach each other

Inbound rule: **Custom TCP, ports 4170-4179, source = the security group itself** (type `sg-` and pick
it). Every instance in the group can then reach the others' node ports on their **private** IPs.
`node.sh` also uses this rule when it checks which nodes are alive.

### 6.3 Build and push the image

```bash
cd <code>
docker build -t <dockerhubname>/chord:kad .
docker push <dockerhubname>/chord:kad
```

`:kad` is a **tag**, a label for this version, so it doesn't overwrite another image in the same repo.
The Dockerfile uses Go 1.26 and downloads 1.26.8 by itself if needed (`GOTOOLCHAIN=auto`). If the
build still complains about the Go version, change `go.mod`'s `go` line to `go 1.22`.

### 6.4 Fill in `demo/aws.conf`

```bash
cp demo/aws.conf.example demo/aws.conf     # then edit: KEY, IMAGE, one line per instance
```

Each instance line is `"<public IP> <private IP>"`. 4 instances × 2 nodes = 8 nodes on 4 machines.
**Public IPs change every time the lab session restarts**: check them before the demo.

### 6.5 Set up, check, run

```bash
./demo/demo.sh aws-setup     # once per instance: Docker, the image, ~/files/demo.txt, node.sh
./demo/demo.sh aws-check     # every host: ssh ok, image ok, private ip ok, node.sh ok, files ok
./demo/demo.sh aws           # the same 8 panes as local, but each `start` runs the node on EC2
```

New image pushed? Run `aws-setup` again so every host pulls it.

| Command | What it does |
|---|---|
| `./demo/demo.sh aws-put notes.txt` | copies a file into `~/files` on every host, so `StoreFile notes.txt` works from any pane |
| `./demo/demo.sh aws-stop` | removes every node container on every host (if panes were closed without Ctrl+C) |

What a pane's `start` does: `ssh` to its instance, check which nodes answer, then
`docker run --rm -it --init --network host -v ~/files:/files <image> -a <private IP> -p <port> --ja … --jp … $B`.

- `--network host`: the node binds the instance's private IP directly, and other nodes reach it there.
- `--init`: Ctrl+C reaches the Go program even though it's process 1 in the container.
- `-v ~/files:/files`: the container's working folder is `~/files` on the instance.
- `docker rm -f` first: if an SSH connection dropped, the old container may still hold the port.

---

## 7. Rehearsal script

The spec says the TAs will ask you to start nodes one by one, kill some, restart them, and show
measurements for the Kademlia part.

| # | Where | Do | Expect |
|---|---|---|---|
| 1 | panes 0→7 | Enter in each, one at a time | pane 0: "starting a new network"; others: "joining 127.0.0.1:4170" |
| 2 | pane 0 | Ctrl+b z, `PrintState`, Ctrl+b z | the other nodes spread over the top buckets (around 156–159) |
| 3 | pane 2 | `StoreFile demo.txt` | 4 × `Stored on: …`, the 4 XOR-closest nodes. **Write them down** |
| 4 | pane 7 | `Lookup demo.txt` | `content of the file: hello` and its RPC count |
| 5 | 2 holder panes | Ctrl+C in both | the nodes die |
| 6 | pane 7 | `Lookup demo.txt` | still found, on one of the other holders |
| 7 | the 2 panes | `restart` | they rejoin; `PrintState` right away shows no file |
| 8 | wait ~5 s | `PrintState` on a restarted holder | `Stored file: demo.txt`: republish put it back |
| 9 | the other 2 holders | Ctrl+C both, then `Lookup` from pane 7 | **still found**: the restarted nodes have it again |
| 10 | any pane | `Benchmark demo.txt 100` | per-run lines + `kademlia_results.csv` |

Freeze test (local mode), if a TA asks about slow nodes: Ctrl+Z in a holder's pane (freezes it without killing it),
`Lookup` elsewhere: it answers after about 2 s (the timeout). Then `fg` + Enter in the frozen pane to
wake it up. (In AWS mode Ctrl+Z would pause the local ssh, not the node, so show this locally.)

---

## 8. Questions to be ready for

- **XOR distance / buckets:** distance = the two IDs XOR'ed, read as a number. Bucket *i* holds up to
  K nodes whose distance has its highest bit at position *i*, so a node knows many nodes near itself
  and a few far away.
- **Full bucket:** ping the oldest entry. Alive → it stays (moved to the end) and the newcomer is
  dropped. Dead → it's replaced. Old nodes that stay up tend to keep staying up (the paper's argument).
- **α = 3:** a lookup asks 3 nodes at once, so one slow node doesn't hold everything up. A round still
  waits for all 3 answers, so a dead node costs the full 2 s timeout once per round.
- **Why files survive:** each file is on the 4 closest nodes, and every holder re-stores it on the
  current 4 closest every 5 s, so new or restarted nodes get copies back.
- **Why no Chord ring?** The spec suggests keeping Chord's ownership and walking from the XOR-closest
  node to the ring owner. We let the XOR-closest nodes own the file instead: no walk, so fewer steps
  you wait for (≈2 rounds instead of ≈2.5–2.9 steps in a hybrid), but no Chord ring and no data for
  Q1 ("how large is the local search?"). Be ready to argue this choice.
- **Measurements:** make sure the CSV comes from the current code (rerun it), and know the average
  rounds, messages and ms for a few network sizes.

---

## 9. When something goes wrong

| Symptom | Likely cause | Fix |
|---|---|---|
| `could not join: …` and the node exits | the node it tried died between the check and the join | `restart` again |
| `could not start listening: … address already in use` | an old node still holds the port | local: `pkill -x kad`; AWS: `./demo/demo.sh aws-stop` |
| `StoreFile` → `no such file or directory` | the file isn't in the working folder | local: put it in `<code>`; AWS: `./demo/demo.sh aws-put <file>` |
| `unknown command: info` | `info` typed into a *running* node | Ctrl+C first, or just read the pane title |
| `unknown command: lookup` | wrong case | `Lookup`, `StoreFile`, `PrintState` |
| aws-check: `IMAGE MISSING` / `NODE.SH MISSING` | setup not run since the last push | `./demo/demo.sh aws-setup` |
| ssh works but nodes can't join each other | security group rule 6.2 missing | add ports 4170-4179 from the group itself |
| everything worked yesterday, nothing today | public IPs changed after the lab restarted | update `HOSTS` in `aws.conf` |

---

## 10. Cleanup

```bash
./demo/demo.sh stop        # close the tmux session (local nodes die with it)
./demo/demo.sh aws-stop    # AWS: remove leftover containers
pkill -x kad               # local: kill any stray node
```

Stop the EC2 instances (or end the Learner Lab session) when you're done, so they don't use up the budget.
