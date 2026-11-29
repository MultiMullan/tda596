# MapReduce Lab 2: Advanced Part

How to build and run.

All commands are run from `src/main`.

## Build

```bash
go build -buildmode=plugin ../mrapps/wc.go
go build -o mrcoordinator mrcoordinator.go
go build -o mrworker mrworker.go
```

## Run a job

Terminal 1 (coordinator):

```bash
./mrcoordinator pg-*.txt
```

Terminals 2, 3, ... (workers, start as many as you like):

```bash
./mrworker wc.so
```

## Check the output

Make the correct answer first (it writes `mr-out-0`), save it, then clean up:

```bash
go run mrsequential.go wc.so pg-*.txt
sort mr-out-0 > mr-correct-wc.txt
rm -f mr-out-*
```

Run the job as above, then compare:

```bash
cat mr-out-* | sort | diff - mr-correct-wc.txt && echo OK
```

## Clean up between runs

Do this before every new job and after pressing Ctrl-C:

```bash
pkill -f mrworker; pkill -f mrcoordinator
rm -f mr-out-* mr-[0-9]* .tmp-mr-* mr-coordinator-state.json /var/tmp/5840-mr-*
```

(`mr-correct-wc.txt` is kept.)

## Run the tests

```bash
bash test-mr.sh
```

## Coordinator restart test

1. Start the coordinator and one worker as above.
2. Press Ctrl-C on the coordinator while the job is running.
3. Start the coordinator again within 20 s. Do not delete `mr-coordinator-state.json`:

```bash
./mrcoordinator pg-*.txt
```