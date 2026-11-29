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
	MapLocations []MapLocation // REDUCE only: where each map's output is
    Attempt int // unique ID of this execution attempt
}

// Worker reports that a task has finished.
type TaskDone struct {
	TaskType TaskType
	TaskID   int
	WorkerID int // which worker finished it
	WorkerAddr string // MAP: where the intermediate files are
	Output     []byte // REDUCE only: content of mr-out-X
	Attempt    int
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

// A reducer asks a worker for one of its intermediate files.
type FetchArgs struct {
    MapID    int
    ReduceID int
}

type FetchReply struct {
    Data []byte // the file content
}

// Where the output of one Map task is stored.
type MapLocation struct {
    WorkerID int
    Addr     string // socket address of that worker
}

// Reducer tells the coordinator that a map output could not be fetched.
type MapLostArgs struct {
    MapID    int
    WorkerID int // the worker that was supposed to hold the output
    ReduceID int // the reduce task that failed
	Attempt int // the reduce attempt that failed
}

type MapLostReply struct{}

// Worker tells the coordinator how far the current task has come.
type ProgressArgs struct {
    WorkerID int
    TaskType TaskType
    TaskID   int
    Progress float64 // 0.0 to 1.0
	Attempt int
}

type ProgressReply struct{}

