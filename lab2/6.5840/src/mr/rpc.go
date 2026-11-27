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

type GetTaskArgs struct {
	Addr string // who is asking (the worker's file-server address doubles as its ID)
}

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
	Output  []byte // reduce tasks: the contents of mr-out-Y. Important that its reported when Done, so that the coordinator can know that the reduce task is complete and can be marked as Done.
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

type ReportFailureArgs struct {
	ReduceTask int    // the reduce task that couldn't finish
	MapTask    int    // whose output couldn't be fetched
	Addr       string // the address that failed
}

type ReportFailureReply struct{}

type HeartbeatArgs struct {
	Addr     string   // the address of the worker sending the heartbeat
	TaskType TaskType // what it's working on right now (WaitTask if nothing)
	TaskNum  int
	Progress float64 // 0.0 to 1.0 - the progress of the task the worker is currently working on
}

type HeartbeatReply struct {
	JobDone bool // true if the coordinator has finished all tasks and the worker should exit
}
