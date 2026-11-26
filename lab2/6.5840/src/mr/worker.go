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
	"time"
)

// Map functions return a slice of KeyValue.
type KeyValue struct {
	Key   string
	Value string
}

// use ihash(key) % NReduce to choose the reduce
// task number for each KeyValue emitted by Map.
func ihash(key string) int {
	h := fnv.New32a()
	h.Write([]byte(key))
	return int(h.Sum32() & 0x7fffffff)
}

// main/mrworker.go calls this function.
func Worker(mapf func(string, string) []KeyValue,
	reducef func(string, []string) string) {

	// Your worker implementation here.
	dir := enterWorkDir()
	myAddr := startFileServer()
	startHeartbeat(myAddr)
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
			doMap(mapf, &reply)
			reportDone(ReportDoneArgs{Type: MapTask, TaskNum: reply.TaskNum, Addr: myAddr})

		case ReduceTask:
			output, failedMap := doReduce(reducef, &reply)
			if failedMap != -1 {
				log.Printf("Failed to fetch intermediate file from map task %d for reduce task %d", failedMap, reply.TaskNum)
				call("Coordinator.ReportFailure", &ReportFailureArgs{ReduceTask: reply.TaskNum, MapTask: failedMap, Addr: reply.MapAddrs[failedMap]}, &ReportFailureReply{})
				continue // This worker is fine, it just couldn't finish the task, ask for new work.
			}
			reportDone(ReportDoneArgs{Type: ReduceTask, TaskNum: reply.TaskNum, Output: output})

		case WaitTask:
			// Sleep for a while before requesting a new task
			time.Sleep(time.Second)

		case FinishedTask:
			log.Println("All tasks completed. Exiting worker.")
			return
		}
	}
}

func doMap(mapf func(string, string) []KeyValue, reply *GetTaskReply) {
	// Read the input file
	content, err := fetch(coordinatorAddr(), fmt.Sprintf("input/%d", reply.TaskNum))
	if err != nil {
		log.Fatalf("cannot read %v: %v", reply.FileName, err)
	}

	// Call the map function
	kva := mapf(reply.FileName, string(content))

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
	for _, kv := range kva {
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

	}

	// We need to sort the intermediate key/value pairs by key before calling the reduce function.
	sort.Slice(kva, func(i, j int) bool { return kva[i].Key < kva[j].Key })

	var out bytes.Buffer
	// Call the reduce function for each key and write the output to the buffer
	i := 0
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
	}

	return out.Bytes(), -1
}

func reportDone(args ReportDoneArgs) {
	reply := ReportDoneReply{}
	call("Coordinator.ReportDone", &args, &reply)

}

// send an RPC request to the coordinator, wait for the response.
// usually returns true.
// returns false if something goes wrong.
func call(rpcname string, args interface{}, reply interface{}) bool {
	c, err := rpc.DialHTTP("tcp", coordinatorAddr())
	if err != nil {
		log.Fatal("dialing:", err)
	}
	defer c.Close()

	err = c.Call(rpcname, args, reply)
	if err == nil {
		return true
	}

	fmt.Println(err)
	return false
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
			args := HeartbeatArgs{Addr: myAddr}
			call("Coordinator.Heartbeat", &args, &HeartbeatReply{})
			time.Sleep(500 * time.Millisecond)
		}
	}()
}
