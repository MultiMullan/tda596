package mr

import (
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
	log.Printf("Worker started in directory %s, serving files at %s", dir, myAddr)

	for {
		reply := GetTaskReply{}
		ok := call("Coordinator.GetTask", &GetTaskArgs{}, &reply)
		if !ok {
			log.Println("Failed to get task from coordinator")
			return
		}

		switch reply.Type {
		case MapTask:
			doMap(mapf, &reply)
			reportDone(MapTask, reply.TaskNum, myAddr)

		case ReduceTask:
			doReduce(reducef, &reply)
			reportDone(ReduceTask, reply.TaskNum, myAddr)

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

func doReduce(reducef func(string, []string) string, reply *GetTaskReply) {
	log.Printf("reduce %d: map outputs at %v", reply.TaskNum, reply.MapAddrs) // TEMP
	var kva []KeyValue
	for x := 0; x < reply.NMap; x++ {
		name := fmt.Sprintf("mr-%d-%d", x, reply.TaskNum)
		f, err := os.Open(name)
		if err != nil {
			log.Fatalf("cannot open %v: %v", name, err)
		}

		dec := json.NewDecoder(f)
		for {
			var kv KeyValue
			if err := dec.Decode(&kv); err != nil {
				break
			}
			kva = append(kva, kv)
		}
		f.Close()
	}

	// We need to sort the intermediate key/value pairs by key before calling the reduce function.
	sort.Slice(kva, func(i, j int) bool { return kva[i].Key < kva[j].Key })

	// Create a temporary file to write the output
	out, err := os.CreateTemp(".", "tmp-reduce-*")
	if err != nil {
		log.Fatalf("cannot create temp file: %v", err)
	}

	// Call the reduce function for each key and write the output to the temporary file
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
		fmt.Fprintf(out, "%v %v\n", kva[i].Key, output)

		i = j
	}

	closeErr := out.Close()
	if closeErr != nil {
		log.Fatalf("cannot close temp file: %v", closeErr)
	}
	renameErr := os.Rename(out.Name(), fmt.Sprintf("mr-out-%d", reply.TaskNum))
	if renameErr != nil {
		log.Fatalf("cannot rename temp file: %v", renameErr)
	}
}

func reportDone(t TaskType, n int, myAddr string) {
	args := ReportDoneArgs{Type: t, TaskNum: n, Addr: myAddr}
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
		d, err := os.MkdirTemp(".", "worker-*")
		if err != nil {
			log.Fatalf("cannot create temp dir: %v", err)
		}
		dir = d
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
