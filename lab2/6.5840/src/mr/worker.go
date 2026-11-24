package mr

import (
	"encoding/json"
	"fmt"
	"hash/fnv"
	"log"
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
			reportDone(MapTask, reply.TaskNum)

		case ReduceTask:
			doReduce(reducef, &reply)
			reportDone(ReduceTask, reply.TaskNum)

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
	content, err := os.ReadFile(reply.FileName)
	if err != nil {
		log.Fatalf("cannot read %v: %v", reply.FileName, err)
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

func reportDone(t TaskType, n int) {
	args := ReportDoneArgs{Type: t, TaskNum: n}
	reply := ReportDoneReply{}
	call("Coordinator.ReportDone", &args, &reply)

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
