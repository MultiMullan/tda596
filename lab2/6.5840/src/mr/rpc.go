package mr

import (
	"strconv"
	"os"
)

//
// RPC definitions.
type TaskType int

// iota generate a sequence of incrementing integer constants.
const (
	MAP TaskType = iota
	REDUCE 
	WAIT
	EXIT
)
//
// remember to capitalize all names.
//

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

// struct do the request the task 

// Worker requests a task from the Coordinator.
type TaskRequest struct {
	WorkerID  int

} 

// Coordinator sends task information to the Worker.
type TaskResponse struct {
	TaskType  TaskType
	TaskID    int
	FileName  string
	NReduce   int
	NMap      int

}

// Worker reports that a task has finished.
type TaskDone struct {
	TaskType TaskType
	TaskID   int

}

// Coordinator responds to the completion report.
type TaskDoneReply struct {
	Accepted bool
}

func coordinatorSock() string {
	s := "/var/tmp/5840-mr-"
	s += strconv.Itoa(os.Getuid())
	return s
}

// progress := TaskProgress{
//     TaskType: MAP,
//     TaskID:   2,
//     Progress: 0.5,
// }

// reply := TaskProgressReply{}
// call("Coordinator.ReportProgress", &progress, &reply)