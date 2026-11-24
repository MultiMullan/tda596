package mr

//
// RPC definitions.
//
// remember to capitalize all names.
//

import (
	"os"
	"strconv"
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
	TaskNum  int    // X for MapTask, Y for ReduceTask
	FileName string // For MapTask, this is the input file name
	NReduce  int    // Number of reduce tasks.
	NMap     int    // Number of map tasks, needed for ReduceTask to know how many intermediate files to read.
}

type ReportDoneArgs struct {
	Type    TaskType
	TaskNum int
}

type ReportDoneReply struct{}

// Cook up a unique-ish UNIX-domain socket name
// in /var/tmp, for the coordinator.
// Can't use the current directory since
// Athena AFS doesn't support UNIX-domain sockets.
func coordinatorSock() string {
	s := "/var/tmp/5840-mr-"
	s += strconv.Itoa(os.Getuid())
	return s
}
