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
	phase       TaskType // Current phase of the job: MapTask, ReduceTask, or FinishedTask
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
			} else if task.State == InProgress && time.Since(task.StartTime) > 10*time.Second {
				c.mapTasks[i].StartTime = time.Now() // Reset the start time to avoid immediate reassignment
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
			} else if task.State == InProgress && time.Since(task.StartTime) > 10*time.Second {
				c.reduceTasks[i].StartTime = time.Now() // Reset the start time to avoid immediate reassignment
				reply.Type = ReduceTask
				reply.TaskNum = i
				reply.NMap = len(c.mapTasks)
				return nil
			}
		}
		reply.Type = WaitTask

	default:
		reply.Type = FinishedTask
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
	c.mu.Lock()
	defer c.mu.Unlock()

	if c.phase == FinishedTask {
		ret = true
	}

	return ret
}

func (c *Coordinator) ReportDone(args *ReportDoneArgs, reply *ReportDoneReply) error {
	c.mu.Lock()
	defer c.mu.Unlock()

	switch args.Type {
	case MapTask:

		if args.TaskNum < 0 || args.TaskNum >= len(c.mapTasks) {
			return nil // Invalid task number, ignore
		}

		if c.mapTasks[args.TaskNum].State == Done {
			return nil // Task already reported as done, ignore duplicate report
		}

		c.mapTasks[args.TaskNum].State = Done

		if allDone(c.mapTasks) {
			c.phase = ReduceTask
		}

	case ReduceTask:
		if args.TaskNum >= 0 && args.TaskNum < len(c.reduceTasks) {
			c.reduceTasks[args.TaskNum].State = Done
			if allDone(c.reduceTasks) {
				c.phase = FinishedTask
			}
		}
	}

	return nil
}

// Small helper function to check if all tasks are done
func allDone(tasks []Task) bool {
	for _, task := range tasks {
		if task.State != Done {
			return false
		}
	}
	return true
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
