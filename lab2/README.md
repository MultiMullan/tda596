# Lab 2: MapReduce

Distributed MapReduce in Go: one coordinator and several workers, talking over RPC.

| Branch | Contents | Tests |
|---|---|---|
| `pontus-lab2` | **Basic part**: shared folder, unix socket, the original lab design | original `test-mr.sh` |
| `pontus-lab2-bonus` | **Advanced parts**: 2.1 distribution + worker failures, 2.2 coordinator restart, 2.3 straggler mitigation (TCP, worker file servers, heartbeats, saved state, speculation) | `test-mr-tcp.sh` (see section 2) |

All code is in `src/mr/coordinator.go`, `src/mr/worker.go` and `src/mr/rpc.go`. A full walkthrough with line numbers is in `Lab2_MapReduce_walkthrough.pdf`.

**Every command below is run from `src/main`.** In every new terminal, first run:

```bash
cd ~/tda596/lab2/6.5840/src/main
```

---

## 1. Basic part: the official tests

```bash
git switch pontus-lab2
```

```bash
bash test-mr.sh
```

Expected: `wc`, `indexer`, `map parallelism`, `reduce parallelism`, `job count`, `early exit` and `crash` all PASS, then `*** PASSED ALL TESTS`.

Many runs in a row (this is how the lab grades; 10 runs take about 15–20 minutes):

```bash
bash test-mr-many.sh 10
```

---

## 2. Advanced part: the automated tests

```bash
git switch pontus-lab2-bonus
```

```bash
bash test-mr-tcp.sh
```

```bash
bash test-mr-many-tcp.sh 3
```

**Why a separate script?** The official crash test restarts crashed workers only while the coordinator's **unix socket file** `/var/tmp/5840-mr-<uid>` exists. The advanced version uses **TCP**, so that file never exists. The loop then stops at once, and the crash test fails with `rm: cannot remove '/var/tmp/5840-mr-1000'` / `cannot read: 'mr-out*'`. `test-mr-tcp.sh` is a copy of `test-mr.sh` where that loop waits for `mr-done` instead. Nothing else differs:

```bash
diff test-mr.sh test-mr-tcp.sh
```

If the two scripts are missing, recreate them:

```bash
sed -e 's/while \[ -e \$SOCKNAME -a ! -f mr-done \]/while [ ! -f mr-done ]/' \
    -e 's/^rm \$SOCKNAME/rm -f $SOCKNAME/' test-mr.sh > test-mr-tcp.sh
sed 's/test-mr\.sh/test-mr-tcp.sh/g' test-mr-many.sh > test-mr-many-tcp.sh
```

In the test output, the advanced features show up in the logs: `presumed dead`, `lost output of map X`, `back to map phase` (crash test), and `Speculative backup` (early exit and crash tests, whose apps really are slow).

---

## 3. Manual demos: preparation (advanced branch)

Build everything once (again after every code change or branch switch):

```bash
go build -race -buildmode=plugin ../mrapps/wc.go
go build -race mrcoordinator.go
go build -race mrworker.go
go build -race mrsequential.go
```

Make the correct answer to compare against (the sequential version):

```bash
mkdir -p ref && (cd ref && ../mrsequential ../wc.so ../pg-*.txt && sort mr-out-0 > ../ref.txt) && wc -l ref.txt
```

Make a demo folder. **All demo terminals work in it:**

```bash
mkdir -p demo && cd demo
```

**Clean up before every demo run** (removes outputs, the saved coordinator state and the worker folders):

```bash
rm -rf mr-* tmp-* w1 w2 w3
```

**Check the result after every demo run:**

```bash
ls mr-out-* | wc -l && sort mr-out-* | grep . | cmp - ../ref.txt && echo "OUTPUT CORRECT"
```

Expected: `10` and `OUTPUT CORRECT`.

Terminal layout: **T1** coordinator, **T2–T4** workers, **T5** for us (cleanup, checks). All in `src/main/demo`.

---

## 4. Demo A: a normal run with isolated workers

Each worker gets its own folder (`MR_WORKDIR`), so a worker **cannot** read another worker's files. Intermediate files only travel over the network.

T1:
```bash
../mrcoordinator ../pg-*.txt
```
T2:
```bash
MR_WORKDIR=w1 ../mrworker ../wc.so
```
T3:
```bash
MR_WORKDIR=w2 ../mrworker ../wc.so
```
T4:
```bash
MR_WORKDIR=w3 ../mrworker ../wc.so
```

What to point at in T1: `map X -> worker`, `map X done, output stored at <worker address>`, `all map tasks done: starting reduce phase`, `reduce Y -> worker`, `reduce Y done`, `all reduce tasks done: JOB FINISHED`. The workers exit by themselves ("job finished, exiting").

T5, to show that the intermediate files stayed with the worker that made them, and that the final outputs went to the coordinator:

```bash
ls w1 w2 w3
ls mr-out-*
```

Then the result check from section 3.

---

## 5. Demo B (2.1): a worker dies after its map tasks

The `MR_SLOW=100ms` setting slows every worker down equally, so the job takes about 40 s and there's time to react. Since everyone is equally slow, **no backups** are made (the "no unnecessary work" rule).

T5: `rm -rf mr-* tmp-* w1 w2 w3`

T1:
```bash
../mrcoordinator ../pg-*.txt
```
T2:
```bash
MR_SLOW=100ms MR_WORKDIR=w1 ../mrworker ../wc.so
```
T3:
```bash
MR_SLOW=100ms MR_WORKDIR=w2 ../mrworker ../wc.so
```
T4:
```bash
MR_SLOW=100ms MR_WORKDIR=w3 ../mrworker ../wc.so
```

**Wait until T1 prints `all map tasks done: starting reduce phase`, then press Ctrl+C in T2.**

What to point at:
- A worker log (T3/T4): `reduce Y aborted: map X's output is lost, telling the coordinator`. A reducer couldn't fetch from the dead worker.
- T1: `lost output of map X (worker ... unreachable), will re-run it` for **every** map that worker held, then `back to map phase`.
- T1, a few seconds later: `Worker ... silent for ..., presumed dead` (the heartbeat check).
- The maps are re-run on the remaining workers, the reduce phase starts again, and the job finishes.
- T5: `ls w1` shows the dead worker's files are still on its disk, but nobody can reach them any more. That's why they had to be re-run.

Then the result check from section 3.

---

## 6. Demo C (2.2): the coordinator crashes and restarts

T5: `rm -rf mr-* tmp-* w1 w2 w3`

T1:
```bash
../mrcoordinator ../pg-*.txt
```
T2:
```bash
MR_SLOW=100ms MR_WORKDIR=w1 ../mrworker ../wc.so
```
T3:
```bash
MR_SLOW=100ms MR_WORKDIR=w2 ../mrworker ../wc.so
```

**After a few `map X done` lines, press Ctrl+C in T1.**

- T2/T3: `Coordinator.GetTask: coordinator unreachable (...), retrying: in 1 s` (or the same for `Heartbeat`). The workers keep waiting (up to 2 minutes) and keep their files.
- T5: the saved state is still there:
  ```bash
  ls -l mr-coordinator-state.json
  ```

Restart the coordinator in T1 with **the same command**:
```bash
../mrcoordinator ../pg-*.txt
```

- T1: `Restored coordinator state from mr-coordinator-state.json, phase N`. It continues where it stopped, and the finished maps are **not** redone.
- The workers reconnect by themselves, and the job finishes.
- T5: `ls mr-coordinator-state.json` now says "No such file". A finished job deletes its state, so the next job can't pick it up by mistake.

Then the result check from section 3.

**Variant (restore check, needs the 29 Nov addition in `restore()`):** do the same, but press Ctrl+C in T1 **after** `starting reduce phase` and a few `reduce Y done` lines. Before restarting, delete one finished output in T5:

```bash
ls mr-out-*
rm mr-out-0
```

After the restart, T1 prints `reduce 0 was saved as done, but mr-out-0 is missing: will re-run it`, and the result check still says `OUTPUT CORRECT`.

---

## 7. Demo D (2.3): a slow worker and speculation

**With speculation** (the default). Start the slow worker **first**, so it gets tasks.

T5: `rm -rf mr-* tmp-* w1 w2 w3`

T1:
```bash
time ../mrcoordinator ../pg-*.txt
```
T2 (slow):
```bash
MR_SLOW=500ms MR_WORKDIR=w1 ../mrworker ../wc.so
```
T3:
```bash
MR_WORKDIR=w2 ../mrworker ../wc.so
```
T4:
```bash
MR_WORKDIR=w3 ../mrworker ../wc.so
```

T1 prints, for example:
`Speculative backup: task 3 of type 0 on worker ... (progress 0.62 after 3.1s, est. 1.9s left, typical 800ms)`
(type 0 = map, type 1 = reduce). Whichever copy finishes first wins, and the other's report is ignored.

**Without speculation**, for comparison: the same, but start T1 with

```bash
time MR_SPECULATE=0 ../mrcoordinator ../pg-*.txt
```

Compare the `real` time of the two runs. (`time` also counts about 4 s at the end: the coordinator waits 3 s so every worker hears the job is done, and then `mrcoordinator` sleeps 1 s.)

Our measurements (word count, one worker with `MR_SLOW=500ms`, two normal ones):

| | Job time |
|---|---|
| no slow worker | ~4–8 s |
| slow worker, `MR_SPECULATE=0` | 14–27 s |
| slow worker, speculation on | 5–9 s |

How the decision works: the progress is reported in the heartbeat, rate = progress / time running, estimated time left = (1 − progress) / rate (the LATE paper's formula). A backup is only made when an idle worker asks, the task has run at least as long as a typical finished task, its estimated time left is more than 1.5× typical and at least 1 s more, it has no backup yet, and (with the 29 Nov addition) fewer than 2 backups are running in total. Maps still inside `mapf` (progress below 0.5) are left to the 10 s rule, because progress can't be measured inside it.

---

## 8. Optional: several machines (AWS EC2)

The code is ready for this; only addresses change. Example with 3 instances in the **same VPC and security group**.

**Security group:** inbound **All TCP** with the security group itself as the source (workers pick random ports for their file servers), plus SSH.

On **every** instance (Amazon Linux 2023):
```bash
sudo dnf install -y golang gcc git
git clone <our repo URL> && cd tda596/lab2/6.5840/src/main && git switch pontus-lab2-bonus
go build -buildmode=plugin ../mrapps/wc.go && go build mrcoordinator.go && go build mrworker.go
```
(Build without `-race` here, but the same way on every machine, so the plugin matches the worker.)

Each instance's **private** IP:
```bash
hostname -I
```

**Coordinator** instance (only this one needs the input files):
```bash
./mrcoordinator pg-*.txt
```

**Each worker** instance (replace the IPs):
```bash
MR_COORDINATOR=<coordinator private IP>:1234 MR_WORKER_HOST=<this instance's private IP> ./mrworker wc.so
```

Demo B (kill a worker) and Demo C (kill the coordinator) work the same way here, now across real machines.

---

## 9. Settings

| Variable | Used by | Meaning |
|---|---|---|
| `MR_COORDINATOR` | workers | where the coordinator is, default `127.0.0.1:1234` |
| `MR_WORKER_HOST` | workers | this worker's address as other machines see it, default `127.0.0.1` |
| `MR_WORKDIR` | workers | the worker's own folder (proves there is no shared disk). Unset = current folder, which `test-mr.sh`'s helper apps need |
| `MR_SLOW` | workers | slow this worker down on purpose, e.g. `100ms`, `500ms` |
| `MR_SPECULATE` | coordinator | `0` turns speculation off |

---

## 10. If something goes wrong

| Symptom | Fix |
|---|---|
| `listen error: ... address already in use` | an old coordinator is still running: `pkill -f mrcoordinator` |
| `cannot load plugin wc.so` | `wc.so` is older than the code: rebuild it (section 3) |
| A new job "finishes" instantly or behaves oddly | leftover files from an earlier run: `rm -rf mr-* tmp-* w1 w2 w3` |
| Workers keep printing `retrying` and nothing happens | the coordinator isn't running (start T1), or it finished and exited |
| `OUTPUT CORRECT` doesn't appear | check `ls mr-out-*` (should be 10 files), and that `../ref.txt` exists (section 3) |
