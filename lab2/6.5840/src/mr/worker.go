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

var coordSockName string // socket for coordinator


// main/mrworker.go calls this function.
func Worker(sockname string, mapf func(string, string) []KeyValue,
	reducef func(string, []string) string) {

	coordSockName = sockname
	done := TaskDone{}
	doneReply := TaskDoneReply{}

	// Your worker implementation here.

	//Create an RPC request using TaskRequest.

	// Keep requesting tasks until the coordinator tells the worker to exit.
	for {
		args := TaskRequest{}
		reply := TaskResponse{}

		// Ask the coordinator for a Map or Reduce task.
		ok := call("Coordinator.RequestTask", &args, &reply)

		if ok {
			fmt.Printf("reply.TaskType %v\n", reply.TaskType)
		} else {
			fmt.Printf("call failed!\n")
			break
		}

		// Execute the task based on the type returned by the coordinator.
		switch reply.TaskType{

		case MAP:
			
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

			// Run the Map function to generate key-value pairs
			kva := mapf(reply.FileName, string(content))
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

				// File naming convention: mr-MapTaskID-ReduceTaskID.
				oname := fmt.Sprintf("mr-%d-%d", reply.TaskID, r)
				ofile, err := os.Create(oname)
				if err != nil {
					log.Fatalf("could not create file: %v", err)
				}
				
				// Encode each key-value pair as JSON.
				// This allows the Reduce worker to read the data later.
				enc := json.NewEncoder(ofile)
				for _, kv := range partition {
					err := enc.Encode(&kv)
					if err != nil {
						log.Fatalf("Encoding faild %v", err)
					}
				}
				err = ofile.Close()
				if err != nil {
					log.Fatalf("Could not close file: %v", err)
				}

			}

			// Tell the coordinator that this Map task has finished.
			done.TaskType = MAP
			done.TaskID = reply.TaskID
			ok := call("Coordinator.ReportTaskCompletion", &done, &doneReply)
			if !ok {
				log.Printf("Could not report task completion")
			}


		case REDUCE:
			// Create the output file for this Reduce task.
    		oname := fmt.Sprintf("mr-out-%d", reply.TaskID)
			ofile, err := os.Create(oname)

			if err != nil {
				log.Fatalf("could not create file: %v", err)
			}

			var kva []KeyValue

			// Read intermediate files produced by all Map tasks.
			// Each file contains the partition assigned to this Reduce task.
			for m := 0; m < reply.NMap; m++ {
				filename := fmt.Sprintf("mr-%d-%d", m, reply.TaskID)
				file, err := os.Open(filename)
				if err != nil {
					log.Fatalf("Cannot open file %s: %v", filename, err)
				}
				dec := json.NewDecoder(file)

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
				file.Close()
			}
			
			// Sort all key-value pairs by key.
			// This makes it possible to group pairs with the same key.
			sort.Slice(kva, func(i, j int) bool {
				return kva[i].Key < kva[j].Key
			})

			// Group values with the same key and apply reducef.
			i := 0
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
				fmt.Fprintf(ofile, "%v %v\n", kva[i].Key, output)

				// Continue with the next group of keys.
				i = j
			}
			err = ofile.Close()
			if err != nil {
				log.Fatalf("Could not close output file: %v", err)
			}

			// Tell the coordinator that this Reduce task has finished.
			done.TaskType = REDUCE
			done.TaskID = reply.TaskID
			ok := call("Coordinator.ReportTaskCompletion", &done, &doneReply)
			if !ok {
				log.Printf("Could not report task completion")
			}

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
		log.Fatal("dialing:", err)
	}
	defer c.Close()

	if err := c.Call(rpcname, args, reply); err == nil {
		return true
	}
	log.Printf("%d: call failed err %v", os.Getpid(), err)
	return false
}
