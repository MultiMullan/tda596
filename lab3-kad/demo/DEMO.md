# Chord demo kit

One tmux window, 8 panes, one Chord node per pane: the same setup whether the nodes run
on your machine or on EC2. You type into every pane from WSL, so no browser tabs.

## Files (where they go in `~/tda596/lab3`)

```
lab3/
  *.go, go.mod
  Dockerfile           <- builds the image for the AWS mode
  .dockerignore
  demo/
    demo.sh            <- the script
    aws.conf.example   <- copy to aws.conf for the AWS mode
    DEMO.md            <- this file
```

```bash
sudo apt install tmux      # once
chmod +x demo/demo.sh      # once: marks the script as runnable
```

## Local mode (rehearse with this)

```bash
./demo/demo.sh local           # every pane has `start` typed in; click a pane + Enter to start it
./demo/demo.sh local --start   # or start all 8 right away, one per second
```

In every pane:

| You do | What happens |
|---|---|
| `start` + Enter | starts this node. Pane 0 creates the ring; the others join pane 0's node |
| Ctrl+C | kills the node (a crash, no goodbye) |
| `restart` + Enter | starts it again and **joins** the ring (pane 0 joins pane 1; the others join pane 0) |
| `info` | shows the node's address and who `restart` joins |
| `printstate`, `lookup x`, `storefile f` | typed into a *running* node, as usual |

tmux keys: **click** a pane to select it (mouse is on) · **Ctrl+b z** zoom a pane in/out (good for
showing PrintState) · **Ctrl+b d** detach, nodes keep running · `tmux attach -t chord` to get back ·
`./demo/demo.sh stop` closes everything.

> **Why `restart` and not ↑ for pane 0:** pane 0's `start` *creates* a ring. If you kill pane 0 and
> press ↑ + Enter, it creates a **second, separate ring**. `restart` makes it join instead.
> Killed both pane 0 and pane 1? Edit the `--jp` by hand: ↑, change the port, Enter.

## AWS mode

### 1. Get SSH from WSL working (the part that failed last time)

Almost always one of these four:

1. **The key lives on the Windows side.** Files under `/mnt/c/...` always look like permission 777
   to Linux, and ssh refuses such keys ("UNPROTECTED PRIVATE KEY FILE"). Copy it into WSL:
   ```bash
   mkdir -p ~/.ssh
   cp /mnt/c/Users/zolo_/Downloads/labsuser.pem ~/.ssh/
   chmod 400 ~/.ssh/labsuser.pem      # 400 = only you can read it
   ```
2. **No SSH rule for your own IP.** Last lab the security group only allowed the
   `ec2-instance-connect` prefix list (that's the browser's way in). Add an inbound rule:
   **SSH, port 22, source "My IP"**. If your IP changes (another network), update it.
3. **Wrong key pair.** `labsuser.pem` only works for instances launched with key pair **vockey**.
4. **Wrong user.** Amazon Linux = `ec2-user`.

Test it by hand first: `ssh -i ~/.ssh/labsuser.pem ec2-user@<public IP>`. If it hangs, it's rule 2.
If it says "Permission denied (publickey)", it's 1, 3 or 4. Add `-v` to see where it stops.

### 2. Security group: let the nodes reach each other

Add an inbound rule: **Custom TCP, ports 4170-4179, source = the security group itself**
(type `sg-` and pick it). Then every instance in that group can reach the others' Chord ports
on their **private** IPs, and nobody else can.

### 3. Image on Docker Hub (same as Lab 1)

`go.mod`'s `go` line must be ≤ 1.24 for the `golang:1.24` build image (e.g. `go 1.22`).

```bash
docker build -t <dockerhubname>/chord:latest .
docker push <dockerhubname>/chord:latest
```

### 4. Fill in `demo/aws.conf`

```bash
cp demo/aws.conf.example demo/aws.conf     # then edit: KEY, IMAGE, one line per instance
```

Each instance line is `"<public IP> <private IP>"`. 4 instances × 2 nodes each = 8 nodes on
4 machines. **Public IPs change every time the lab session restarts**, so check them before the demo.

### 5. Prepare + check, then run

```bash
./demo/demo.sh aws-setup     # installs Docker and pulls the image on every host (once per instance)
./demo/demo.sh aws-check     # every host should say: ssh ok, image ok, private ip ok
./demo/demo.sh aws           # same 8 panes as local, but each `start` runs the node on EC2
```

What a pane's `start` does: `ssh` to the instance, then
`docker run --rm -it --init --network host <image> -a <private IP> -p <port> ...`.

- `--network host`: the node binds the instance's **private IP** directly, and other nodes reach it there.
  (The *public* IP is not on the instance's network card, so binding it would fail.)
- `--init`: Ctrl+C reaches the Go program even though it is process 1 in the container.
- `docker rm -f` first: if an SSH connection dropped, the old container may still hold the port.

## Rehearsal (what the TAs asked for in the spec)

1. Start nodes **one by one** (Enter in pane 0, wait, pane 1, ...). Zoom pane 0 → `printstate`.
2. `storefile` a file in one pane, `lookup` it from another.
3. Kill 2–3 nodes (Ctrl+C), wait a few seconds, `printstate` on a neighbour: the ring has healed.
4. `restart` them: they're back in the ring.
5. Know your answers: why stabilize swaps the whole successor list, why files travel in the Notify
   reply, why the old owner keeps a copy for 5 s, what happens to a file when its owner dies.
