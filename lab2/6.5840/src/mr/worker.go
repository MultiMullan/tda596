package mr

import (
	"bytes"
	"encoding/json"
	"fmt"
	"hash/fnv"
	"io"
	"log"
	"net"
	"net/http"
	"net/rpc"
	"os"
	"sort"
	"sync"
	"time"
)

// Map functions return a slice of KeyValue.
type KeyValue struct {
	Key   string
	Value string
}

// progress is what the worker is doing right now and how far it's gotten
var progress struct {
	mu       sync.Mutex // Protects access to the progress struct
	taskType TaskType
	taskNum  int
	value    float64 // 0.0 to 1.0
}

func setProgress(t TaskType, n int, v float64) {
	progress.mu.Lock()
	progress.taskType, progress.taskNum, progress.value = t, n, v
	progress.mu.Unlock()
}

// use ihash(key) % NReduce to choose the reduce
// task number for each KeyValue emitted by Map.
func ihash(key string) int {
	h := fnv.New32a()
	h.Write([]byte(key))
	return int(h.Sum32() & 0x7fffffff)
}

// slowDelay makes this worker slow on purpose, for the 2.3 experiment.
// Set with e.g. MR_SLOW=50ms. Zero means normal speed.
var slowDelay time.Duration

// main/mrworker.go calls this function.
func Worker(mapf func(string, string) []KeyValue,
	reducef func(string, []string) string) {

	// Your worker implementation here.
	dir := enterWorkDir()
	myAddr := startFileServer()
	log.SetPrefix("[worker " + myAddr + "] ")
	log.SetFlags(log.Ltime)
	startHeartbeat(myAddr)
	slowDelay, _ = time.ParseDuration(os.Getenv("MR_SLOW")) // Parsing fails automatically if its not set, will be 0
	if slowDelay > 0 {
		log.Printf("running deliberately SLOW: %v pause per chunk of work", slowDelay)
	}
	log.Printf("Worker started in directory %s, serving files at %s", dir, myAddr)

	for {
		reply := GetTaskReply{}
		ok := call("Coordinator.GetTask", &GetTaskArgs{Addr: myAddr}, &reply)
		if !ok {
			log.Println("Failed to get task from coordinator")
			return
		}

		switch reply.Type {
		case MapTask:
			setProgress(MapTask, reply.TaskNum, 0)
			log.Printf("map %d started (%s)", reply.TaskNum, reply.FileName)
			doMap(mapf, &reply)
			reportDone(ReportDoneArgs{Type: MapTask, TaskNum: reply.TaskNum, Addr: myAddr})
			log.Printf("map %d done", reply.TaskNum)
			setProgress(WaitTask, -1, 0)

		case ReduceTask:
			setProgress(ReduceTask, reply.TaskNum, 0)
			log.Printf("reduce %d started", reply.TaskNum)
			output, failedMap := doReduce(reducef, &reply)
			if failedMap != -1 {
				log.Printf("reduce %d aborted: map %d's output is lost, telling the coordinator", reply.TaskNum, failedMap)
				call("Coordinator.ReportFailure", &ReportFailureArgs{ReduceTask: reply.TaskNum, MapTask: failedMap, Addr: reply.MapAddrs[failedMap]}, &ReportFailureReply{})
				continue // This worker is fine, it just couldn't finish the task, ask for new work.
			}
			reportDone(ReportDoneArgs{Type: ReduceTask, TaskNum: reply.TaskNum, Output: output})
			log.Printf("reduce %d done", reply.TaskNum)
			setProgress(WaitTask, -1, 0)

		case WaitTask:
			// Sleep for a while before requesting a new task
			setProgress(WaitTask, -1, 0)
			time.Sleep(time.Second)

		case FinishedTask:
			log.Println("job finished, exiting")
			return
		}
	}
}

func doMap(mapf func(string, string) []KeyValue, reply *GetTaskReply) {
	// Read the input file
	content, err := fetch(coordinatorAddr(), fmt.Sprintf("input/%d", reply.TaskNum))
	setProgress(MapTask, reply.TaskNum, 0.1)
	if err != nil {
		log.Fatalf("cannot read %v: %v", reply.FileName, err)
	}

	// Call the map function
	kva := mapf(reply.FileName, string(content))
	setProgress(MapTask, reply.TaskNum, 0.5)

	// Create temporary files for each reduce task and write the intermediate key/value pairs
	files := make([]*os.File, reply.NReduce)
	encs := make([]*json.Encoder, reply.NReduce)

	for y := 0; y < reply.NReduce; y++ {
		f, err := os.CreateTemp(".", "tmp-map-*")
		if err != nil {
			log.Fatalf("cannot create temp file: %v", err)
		}
		files[y] = f
		encs[y] = json.NewEncoder(f)
	}

	// Partition the key/value pairs into the appropriate reduce task files
	for k, kv := range kva {
		// Update progress every 1000 key/value pairs
		if k%1000 == 0 {
			setProgress(MapTask, reply.TaskNum, 0.5+0.5*float64(k)/float64(len(kva)))
			if slowDelay > 0 {
				time.Sleep(slowDelay)
			}
		}
		reduceTaskNum := ihash(kv.Key) % reply.NReduce
		err := encs[reduceTaskNum].Encode(&kv)
		if err != nil {
			log.Fatalf("cannot encode kv: %v", err)
		}
	}

	for y, f := range files {
		closeErr := f.Close()
		if closeErr != nil {
			log.Fatalf("cannot close temp file: %v", closeErr)
		}
		renameErr := os.Rename(f.Name(), fmt.Sprintf("mr-%d-%d", reply.TaskNum, y))
		if renameErr != nil {
			log.Fatalf("cannot rename temp file: %v", renameErr)
		}
	}
}

func doReduce(reducef func(string, []string) string, reply *GetTaskReply) ([]byte, int) {
	var kva []KeyValue
	for x := 0; x < reply.NMap; x++ {
		name := fmt.Sprintf("mr-%d-%d", x, reply.TaskNum)
		data, err := fetch(reply.MapAddrs[x], name)
		if err != nil {
			log.Printf("cannot fetch %v from %v: %v", name, reply.MapAddrs[x], err)
			return nil, x
		}

		dec := json.NewDecoder(bytes.NewReader(data))
		for {
			var kv KeyValue
			if err := dec.Decode(&kv); err != nil {
				break
			}
			kva = append(kva, kv)
		}
		// Progress, first third (0 -> 1/3): how many of the NMap files we have fetched.
		setProgress(ReduceTask, reply.TaskNum, float64(x+1)/float64(reply.NMap)/3)
		if slowDelay > 0 {
			time.Sleep(slowDelay)
		}

	}

	// We need to sort the intermediate key/value pairs by key before calling the reduce function.
	sort.Slice(kva, func(i, j int) bool { return kva[i].Key < kva[j].Key })
	setProgress(ReduceTask, reply.TaskNum, 2.0/3) // fetching + sorting done = two thirds

	var out bytes.Buffer
	// Call the reduce function for each key and write the output to the buffer
	i := 0
	keys := 0
	for i < len(kva) {
		j := i + 1
		for j < len(kva) && kva[j].Key == kva[i].Key {
			j++
		}
		values := []string{}
		for k := i; k < j; k++ {
			values = append(values, kva[k].Value)
		}
		output := reducef(kva[i].Key, values)

		// this is the correct format for each line of Reduce output.
		fmt.Fprintf(&out, "%v %v\n", kva[i].Key, output)

		i = j
		// Progress, last third (2/3 -> 1): how far i has got through kva. Updated every 100 keys.
		keys++
		if keys%100 == 0 {
			setProgress(ReduceTask, reply.TaskNum, 2.0/3+float64(i)/float64(len(kva))/3)
			if slowDelay > 0 {
				time.Sleep(slowDelay)
			}
		}
	}

	return out.Bytes(), -1
}

func reportDone(args ReportDoneArgs) {
	reply := ReportDoneReply{}
	call("Coordinator.ReportDone", &args, &reply)

}

const coordinatorPatience = 2 * time.Minute

// call sends an RPC to the coordinator. If the coordinator is unreachable, or the connection
// drop mid-call, it retries (the coordinator may be restarting) for up to coordinatorPatience.
// Returns false only if the coordinator's handler returned an error.
func call(rpcname string, args interface{}, reply interface{}) bool {
	deadline := time.Now().Add(coordinatorPatience)
	for {
		c, err := rpc.DialHTTP("tcp", coordinatorAddr())
		if err == nil {
			err = c.Call(rpcname, args, reply)
			c.Close()

			if err == nil {
				return true
			}
			if _, isServerErr := err.(rpc.ServerError); isServerErr {
				log.Printf("%s: coordinator returned error: %v", rpcname, err)
				return false // the coordinator answered "no" - retrying won't help
			}
			// Otherwise the connection broke mid-call -> fall through and retry
		}

		if time.Now().After(deadline) {
			log.Fatalf("coordinator unreachable for %v, giving up: %v", coordinatorPatience, err)
		}
		log.Printf("%s: coordinator unreachable (%v), retrying: in 1 s", rpcname, err)
		time.Sleep(time.Second)
	}
}

// enterWorkDir moves this worker into its own folder, so it can't accidentally read another worker's files.
func enterWorkDir() string {

	dir := os.Getenv("MR_WORKDIR")
	if dir == "" {
		return "."
	}
	mkErr := os.MkdirAll(dir, 0755)
	if mkErr != nil {
		log.Fatalf("cannot create work dir: %v", mkErr)
	}

	err := os.Chdir(dir)
	if err != nil {
		log.Fatalf("cannot change to work dir: %v", err)
	}
	return dir
}

// startFileServer serves this worker's folder over HTTP on a free port
// and returns the address other machines should use, e.g. "127.0.0.1:41234".
func startFileServer() string {
	l, err := net.Listen("tcp", ":0") // port 0 means OS chooses a free port
	if err != nil {
		log.Fatalf("cannot start file server: %v", err)
	}

	port := l.Addr().(*net.TCPAddr).Port             // type assertion. "this is a TCP address, treat it as such"
	go http.Serve(l, http.FileServer(http.Dir("."))) // serves in a background goroutine

	host := os.Getenv("MR_WORKER_HOST")
	if host == "" {
		host = "127.0.0.1"
	}
	return fmt.Sprintf("%s:%d", host, port)
}

// fetch downloads http://addr/path and returns the content.
func fetch(addr, path string) ([]byte, error) {
	resp, err := http.Get("http://" + addr + "/" + path)
	if err != nil {
		return nil, err
	}

	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("fetch failed: %d", resp.StatusCode)
	}

	// read the whole response body into a []byte and return it
	return io.ReadAll(resp.Body)
}

// startHeartbeat tells the coordinator "I'm alive" twice a second, in the background
func startHeartbeat(myAddr string) {
	go func() {
		for {
			progress.mu.Lock()
			args := HeartbeatArgs{Addr: myAddr, TaskType: progress.taskType, TaskNum: progress.taskNum, Progress: progress.value}
			progress.mu.Unlock()
			reply := HeartbeatReply{}
			call("Coordinator.Heartbeat", &args, &reply)
			if reply.JobDone {
				log.Println("coordinator says the job is finished, exiting")
				os.Exit(0)
			}
			time.Sleep(500 * time.Millisecond)
		}
	}()
}
