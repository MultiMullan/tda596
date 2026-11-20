package mr

import (
	"log"
	"net"
	"net/http"
	"net/rpc"
	"os"
	"sync"
	"time"
)

type TaskState int

const (
	Idle TaskState = iota
	InProgress
	Done
)

type Task struct {
	State     TaskState
	FileName  string    // For MapTask, this is the input file name.
	StartTime time.Time // The time when the task was assigned to a worker.
}

type Coordinator struct {
	// Your definitions here.
	mu          sync.Mutex
	mapTasks    []Task
	reduceTasks []Task
	nReduce     int
	phase       TaskType // Current phase of the job: MapTask or ReduceTask
}

// Your code here -- RPC handlers for the worker to call.

func (c *Coordinator) GetTask(args *GetTaskArgs, reply *GetTaskReply) error {
	c.mu.Lock()
	defer c.mu.Unlock()

	switch c.phase {
	case MapTask:
		for i, task := range c.mapTasks { // range hands over a copy of the slice element which we only read
			if task.State == Idle {
				c.mapTasks[i].State = InProgress // actually writing on the slice element, not the copy
				c.mapTasks[i].StartTime = time.Now()
				reply.Type = MapTask
				reply.TaskNum = i
				reply.FileName = task.FileName
				reply.NReduce = c.nReduce
				return nil
			}
		}
		reply.Type = WaitTask

	case ReduceTask:
		for i, task := range c.reduceTasks {
			if task.State == Idle {
				c.reduceTasks[i].State = InProgress
				c.reduceTasks[i].StartTime = time.Now()
				reply.Type = ReduceTask
				reply.TaskNum = i
				reply.NMap = len(c.mapTasks)
				return nil
			}
		}
		reply.Type = WaitTask

	default:
		reply.Type = ExitTask
	}

	return nil
}

// an example RPC handler.
//
// the RPC argument and reply types are defined in rpc.go.
func (c *Coordinator) Example(args *ExampleArgs, reply *ExampleReply) error {
	reply.Y = args.X + 1
	return nil
}

// start a thread that listens for RPCs from worker.go
func (c *Coordinator) server() {
	rpc.Register(c)
	rpc.HandleHTTP()
	//l, e := net.Listen("tcp", ":1234")
	sockname := coordinatorSock()
	os.Remove(sockname)
	l, e := net.Listen("unix", sockname)
	if e != nil {
		log.Fatal("listen error:", e)
	}
	go http.Serve(l, nil)
}

// main/mrcoordinator.go calls Done() periodically to find out
// if the entire job has finished.
func (c *Coordinator) Done() bool {
	ret := false

	// Your code here.

	return ret
}

// create a Coordinator.
// main/mrcoordinator.go calls this function.
// nReduce is the number of reduce tasks to use.
func MakeCoordinator(files []string, nReduce int) *Coordinator {
	c := Coordinator{}

	// Your code here.
	c.nReduce = nReduce
	for _, file := range files {
		c.mapTasks = append(c.mapTasks, Task{State: Idle, FileName: file})
	}
	c.reduceTasks = make([]Task, nReduce)
	c.phase = MapTask

	c.server()
	return &c
}
