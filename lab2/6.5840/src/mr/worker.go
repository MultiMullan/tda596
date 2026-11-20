package mr

import (
	"encoding/json"
	"fmt"
	"hash/fnv"
	"log"
	"net/rpc"
	"os"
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

		case ReduceTask:
			//TODO: Implement reduce task handling

		case WaitTask:
			// Sleep for a while before requesting a new task
			time.Sleep(time.Second)

		case ExitTask:
			log.Println("All tasks completed. Exiting worker.")
			return
		}
	}
}

func doMap(mapf func(string, string) []KeyValue, reply *GetTaskReply) {
	// Read the input file
	content, err := os.ReadFile(reply.FileName)
	if err != nil {
		log.Fatalf("cannot read %v", reply.FileName)
	}

	// Call the map function
	kva := mapf(reply.FileName, string(content))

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

	for _, kv := range kva {
		reduceTaskNum := ihash(kv.Key) % reply.NReduce
		err := encs[reduceTaskNum].Encode(&kv)
		if err != nil {
			log.Fatalf("cannot encode kv: %v", err)
		}
	}

	for _, f := range files {
		f.Close()
		os.Rename(f.Name(), fmt.Sprintf("mr-%d-%d", reply.TaskNum, f.Name()[len("tmp-map-"):]))
	}
}

// send an RPC request to the coordinator, wait for the response.
// usually returns true.
// returns false if something goes wrong.
func call(rpcname string, args interface{}, reply interface{}) bool {
	// c, err := rpc.DialHTTP("tcp", "127.0.0.1"+":1234")
	sockname := coordinatorSock()
	c, err := rpc.DialHTTP("unix", sockname)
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
