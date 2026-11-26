package mr

//
// RPC definitions.
//
// remember to capitalize all names.
//

import (
	"os"
)

//
// example to show how to declare the arguments
// and reply for an RPC.
//

type ExampleArgs struct {
	X int
}

type ExampleReply struct {
	Y int
}

// Add your RPC definitions here.

type TaskType int

const (
	MapTask TaskType = iota // iota assigns successive integer values starting from 0
	ReduceTask
	WaitTask
	FinishedTask
)

type GetTaskArgs struct{}

type GetTaskReply struct {
	Type     TaskType
	TaskNum  int      // X for MapTask, Y for ReduceTask
	FileName string   // For MapTask, this is the input file name
	NReduce  int      // Number of reduce tasks.
	NMap     int      // Number of map tasks, needed for ReduceTask to know how many intermediate files to read.
	MapAddrs []string // reduce tasks: MappAddrs[x] = address to fetch mr-x-Y from, where Y is the reduce task number.
}

type ReportDoneArgs struct {
	Type    TaskType
	TaskNum int
	Addr    string // map tasks: where this worker serves its mr-X-Y files
}

type ReportDoneReply struct{}

// coordinatorAddr is where workers find the coordinator.
// Override with the environment variable MR_COORDINATOR=host:port.
func coordinatorAddr() string {
	if a := os.Getenv("MR_COORDINATOR"); a != "" {
		return a
	}
	return "127.0.0.1:1234"
}
