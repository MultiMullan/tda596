package mr

import "fmt"
import "log"
import "net/rpc"
import "hash/fnv"
import "os"
import "io/ioutil"
import "sort"
import "encoding/json"
import "time"
import "io"
import "bytes"
import "net"
import "strconv"
import "sync"



// Map functions return a slice of KeyValue.
type KeyValue struct {
	Key   string
	Value string
}

// WorkerServer serves this worker's intermediate files to other processes.
type WorkerServer struct {
	ID int
}

// progressTracker holds the current progress of a task. The heartbeat
// goroutine reads it while the task code updates it, so it needs a lock.
type progressTracker struct {
	mu sync.Mutex
	p  float64
}

func (t *progressTracker) set(p float64) {
	t.mu.Lock(); t.p = p; t.mu.Unlock() 
}
func (t *progressTracker) get() float64  {
	t.mu.Lock(); defer t.mu.Unlock(); return t.p 
}

// use ihash(key) % NReduce to choose the reduce
// task number for each KeyValue emitted by Map.
func ihash(key string) int {
	h := fnv.New32a()
	h.Write([]byte(key))
	return int(h.Sum32() & 0x7fffffff)
}

// startHeartbeat reports progress every 500ms until the returned stop
// function is called.
func startHeartbeat(worker int, tt TaskType, taskID, attemptID int, pt *progressTracker) (stop func()) {
	quit := make(chan struct{})
	finished := make(chan struct{})
	go func() {
		defer close(finished)
		ticker := time.NewTicker(500 * time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case <-quit:
				return
			case <-ticker.C:
				args := ProgressArgs{WorkerID: worker, TaskType: tt, TaskID: taskID,
					Attempt: attemptID, Progress: pt.get()}
				call("Coordinator.ReportProgress", &args, &ProgressReply{})
			}
		}
	}()
	return func() { close(quit); <-finished }
}

var coordSockName = coordinatorSock()

// the worker ID keeps workers' files apart.
func interName(worker, m, r int) string {
	return fmt.Sprintf("mr-%d-%d-%d", worker, m, r)
}

// How long a worker keeps retrying an unreachable coordinator before giving up.
const coordGiveUp = 20 * time.Second

// main/mrworker.go calls this function.
func Worker(mapf func(string, string) []KeyValue,
	reducef func(string, []string) string) {

	// Unique ID of this worker process (unique per machine).
	id := os.Getpid()

	// Address where other workers can reach this worker.
	addr := fmt.Sprintf("/var/tmp/5840-mr-worker-%d-%d", os.Getuid(), id)
	ws := &WorkerServer{ID: id}
	if err := ws.start(addr); err != nil {
		log.Fatalf("cannot start worker server: %v", err)
	}
	defer os.Remove(addr) // clean up the socket file on a normal exit

	done := TaskDone{WorkerID: id, WorkerAddr: addr}
	// Test knob: MR_SLOW_MS=300 makes this worker a straggler.
	slowMs, _ := strconv.Atoi(os.Getenv("MR_SLOW_MS"))
	slow := func() {
		if slowMs > 0 {
			time.Sleep(time.Duration(slowMs) * time.Millisecond)
		}
	}
	var failSince time.Time // when the coordinator first became unreachable

	// Keep requesting tasks until the coordinator tells the worker to exit.
	for {
		args := TaskRequest{WorkerID: id}
		reply := TaskResponse{}

		// Ask the coordinator for a Map or Reduce task.
		ok := call("Coordinator.RequestTask", &args, &reply)

		if !ok {
			// Coordinator unreachable. This does NOT mean the job is done:
			// only an EXIT reply means that. Retry for a while.
			if failSince.IsZero() {
				failSince = time.Now()
				log.Printf("worker %d: coordinator unreachable, retrying", id)
			}
			if time.Since(failSince) > coordGiveUp {
				log.Printf("worker %d: coordinator unreachable for %v, giving up", id, coordGiveUp)
				return
			}
			time.Sleep(500 * time.Millisecond)
			continue
		}
		failSince = time.Time{} // reachable again: reset the timer

		// Execute the task based on the type returned by the coordinator.
		switch reply.TaskType{

		case MAP:
			pt := &progressTracker{}
			stop := startHeartbeat(id, MAP, reply.TaskID, reply.Attempt, pt)
			var intermediate []KeyValue
			
			// Open the input file assigned to this Map task.
			file, err := os.Open(reply.FileName)
			if err != nil {
				log.Fatalf("cannot open %v", reply.FileName)
			}
			// Read the entire input file.
			content, err := ioutil.ReadAll(file)
			if err != nil {
				log.Fatalf("cannot read %v", reply.FileName)
			}
			file.Close()
			pt.set(0.1)   //input read
			slow()

			// Run the Map function to generate key-value pairs
			kva := mapf(reply.FileName, string(content))
			pt.set(0.5)   // mapf finished
			slow()
			intermediate = append(intermediate, kva...)

			// Create one partition for each Reduce task.
			partitions := make([][]KeyValue, reply.NReduce)

			// Distribute key-value pairs based on their hashed keys.
			// All pairs with the same key go to the same Reduce task.
			for _, kv := range intermediate {
				partition := ihash(kv.Key) % reply.NReduce
				partitions[partition] = append(partitions[partition], kv)
			}

			// Write each partition to its own intermediate file.
			for r, partition := range partitions {

				oname := interName(id, reply.TaskID, r)

				// Build the file content in memory first.
				var buf bytes.Buffer
				enc := json.NewEncoder(&buf)
				for _, kv := range partition {
					if err := enc.Encode(&kv); err != nil {
						log.Fatalf("Encoding failed %v", err)
					}
				}
				// Write it to disk atomically.
				if err := writeFileAtomic(oname, buf.Bytes()); err != nil {
					log.Fatalf("could not write %s: %v", oname, err)
				}
				pt.set(0.5 + 0.5*float64(r+1)/float64(reply.NReduce)) 
				slow()
			}

			// Tell the coordinator that this Map task has finished.
			done.TaskType = MAP
			done.TaskID = reply.TaskID
			done.Attempt = reply.Attempt
			done.Output = nil
			stop()
			reportDone(&done)


		case REDUCE:
			pt := &progressTracker{}
			stop := startHeartbeat(id, REDUCE, reply.TaskID, reply.Attempt, pt)
			var out bytes.Buffer // collect output in memory, write it at the end

			var kva []KeyValue

			// Read intermediate files produced by all Map tasks.
			// Each file contains the partition assigned to this Reduce task.
			failed := false // set if some map output cannot be fetched
			for m := 0; m < reply.NMap; m++ {
				loc := reply.MapLocations[m] // which worker holds map m's output

				// Try the worker's RPC server first, then its file on local disk.
				data, ok := fetchPartition(loc, m, reply.TaskID)
				if !ok {
					log.Printf("cannot fetch map %d output from worker %d", m, loc.WorkerID)
				    lost := MapLostArgs{MapID: m, WorkerID: loc.WorkerID, ReduceID: reply.TaskID, Attempt: reply.Attempt}
					call("Coordinator.ReportMapLost", &lost, &MapLostReply{})
					failed = true
					break
				}

				dec := json.NewDecoder(bytes.NewReader(data))
				for {
					var kv KeyValue
					err := dec.Decode(&kv)

					// EOF means there are no more key-value pairs in this file.
					if err == io.EOF {
						break
					}
					if err != nil {
						log.Fatalf("Could not decode intermediate file: %v", err)
					}

					kva = append(kva, kv)
				}
				pt.set(0.5 * float64(m+1) / float64(reply.NMap))
				slow()
			}
			if failed {
				stop()
				continue // abandon this attempt;
			}
			
			// Sort all key-value pairs by key.
			// This makes it possible to group pairs with the same key.
			sort.Slice(kva, func(i, j int) bool {
				return kva[i].Key < kva[j].Key
			})

			// Group values with the same key and apply reducef.
			i := 0
			groups := 0       
			for i < len(kva) {
				j := i+1

				// Find the end of the group containing the same key.
				for j < len(kva) && kva[j].Key == kva[i].Key {
					j++
				}

				// Collect all values belonging to this key.
				values := []string{}
				for k := i; k < j; k++ {
					values = append(values, kva[k].Value)
				}
				// Run the Reduce function on the key and its values.
				output := reducef(kva[i].Key, values)
				fmt.Fprintf(&out, "%v %v\n", kva[i].Key, output)
				// Continue with the next group of keys.
				i = j
				groups++
				if groups%100 == 0 {
					pt.set(0.5 + 0.5*float64(i)/float64(len(kva)))
					slow()
				}
			}

			// Tell the coordinator that this Reduce task has finished.
			done.TaskType = REDUCE
			done.TaskID = reply.TaskID
			done.Attempt = reply.Attempt
			done.Output = out.Bytes() // the coordinator writes mr-out-X
			stop()
			reportDone(&done)


		case WAIT:

			time.Sleep(1 * time.Second)

		case EXIT:
			return
		}
	}

	// uncomment to send the Example RPC to the coordinator.
	// CallExample()

}

// example function to show how to make an RPC call to the coordinator.
//
// the RPC argument and reply types are defined in rpc.go.
func CallExample() {

	// declare an argument structure.
	args := ExampleArgs{}

	// fill in the argument(s).
	args.X = 99

	// declare a reply structure.
	reply := ExampleReply{}

	// send the RPC request, wait for the reply.
	// the "Coordinator.Example" tells the
	// receiving server that we'd like to call
	// the Example() method of struct Coordinator.
	ok := call("Coordinator.Example", &args, &reply)
	if ok {
		// reply.Y should be 100.
		fmt.Printf("reply.Y %v\n", reply.Y)
	} else {
		fmt.Printf("call failed!\n")
	}
}

// send an RPC request to the coordinator, wait for the response.
// usually returns true.
// returns false if something goes wrong.
func call(rpcname string, args interface{}, reply interface{}) bool {
	// c, err := rpc.DialHTTP(, "127.0.0.1"+":1234")
	c, err := rpc.DialHTTP("unix", coordSockName)
	if err != nil {
		// Could not connect (socket missing, or nobody listening).
		// Do NOT kill the process; tell the caller instead.
		return false
	}
	defer c.Close()

	if err := c.Call(rpcname, args, reply); err == nil {
		return true
	}
	log.Printf("%d: call failed err %v", os.Getpid(), err)
	return false
}

// writeFileAtomic writes data to a temp file in the same directory,
// then renames it to path. Readers never see a half-written file.
func writeFileAtomic(path string, data []byte) error {

	// Temp file in "." so the rename stays on the same filesystem.
	tmp, err := os.CreateTemp(".", ".tmp-mr-")
	if err != nil {
		return err
	}
	name := tmp.Name()

	if _, err := tmp.Write(data); err != nil {
		tmp.Close()
		os.Remove(name)
		return err
	}

	// Close so everything is written before we publish the file.
	if err := tmp.Close(); err != nil {
		os.Remove(name)
		return err
	}

	// Publish the finished file under its real name in one step.
	if err := os.Rename(name, path); err != nil {
		os.Remove(name)
		return err
	}
	return nil
}

// Fetch returns the content of one intermediate file (called over RPC).
func (w *WorkerServer) Fetch(args *FetchArgs, reply *FetchReply) error {

	name := interName(w.ID, args.MapID, args.ReduceID)
	data, err := os.ReadFile(name)
	if err != nil {
		return err // the caller sees this as a failed RPC
	}
	reply.Data = data
	return nil
}

// start listens on a unix socket and serves RPCs in the background.
func (w *WorkerServer) start(addr string) error {

	os.Remove(addr) // remove a stale socket file from an earlier run
	l, err := net.Listen("unix", addr)
	if err != nil {
		return err
	}
	srv := rpc.NewServer() // own server object, separate from the coordinator's
	if err := srv.RegisterName("Worker", w); err != nil {
		return err
	}
	go func () {
		for {
			conn, err := l.Accept()
			if err != nil {
				return
			}
			go srv.ServeConn(conn) // handle each connection concurrently
		}
	}()
	return nil

}

// callAddr sends an RPC to another worker. Returns false on any failure or timeout.
// timeout time.Duration
// callAddr sends an RPC to another worker, and returns false on failure or timeout.
func callAddr(addr, rpcname string, args, reply interface{}, timeout time.Duration) bool {

	conn, err := net.DialTimeout("unix", addr, timeout)
	if err != nil {
		return false // worker not reachable (probably dead)
	}
	c := rpc.NewClient(conn)
	defer c.Close()

	select {
 	// Wait for the RPC call to finish and receive its result.
    // Return true if the RPC completed without an error.
	case res := <-c.Go(rpcname, args, reply, make(chan *rpc.Call, 1)).Done:
		return res.Error == nil

	// If the RPC takes longer than the specified timeout,
    // stop waiting and return false.
	case <-time.After(timeout): // worker hangs: give up after the timeout
		return false

	}

}

// fetchPartition gets one intermediate file.
// 1. Ask the worker that holds it (normal path).
// 2. If that process is dead but the file is still readable from here
//    (single machine / shared disk), read it directly: the data is not lost.
// Set MR_NO_LOCAL_FALLBACK=1 to simulate a real machine loss (skip step 2).
func fetchPartition(loc MapLocation, m, reduce int) ([]byte, bool) {
	var fr FetchReply
	fa := FetchArgs{MapID: m, ReduceID: reduce}
	if callAddr(loc.Addr, "Worker.Fetch", &fa, &fr, 5*time.Second) {
		return fr.Data, true
	}
	if os.Getenv("MR_NO_LOCAL_FALLBACK") == "" {
		if data, err := os.ReadFile(interName(loc.WorkerID, m, reduce)); err == nil {
			return data, true
		}
	}
	return nil, false
}

// reportDone sends a completion report and retries while the coordinator is
// unreachable, so a result is not lost if the coordinator is restarting.
func reportDone(done *TaskDone) {
	start := time.Now()
	for {
		var rep TaskDoneReply
		if call("Coordinator.ReportTaskCompletion", done, &rep) {
			return // delivered (accepted or not: a duplicate is simply ignored)
		}
		if time.Since(start) > coordGiveUp {
			log.Printf("could not report task %d: coordinator unreachable", done.TaskID)
			return
		}
		time.Sleep(500 * time.Millisecond)
	}
}