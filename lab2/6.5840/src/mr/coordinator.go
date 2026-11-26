package mr

import (
	"log"
	"net"
	"net/http"
	"net/rpc"
	"strconv"
	"strings"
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
	Addr      string    // map tasks: which worker holds the output (sen when Done)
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
		i := pickTask(c.mapTasks)
		if i != -1 {
			reply.Type = MapTask
			reply.TaskNum = i
			reply.FileName = c.mapTasks[i].FileName
			reply.NReduce = c.nReduce
			return nil
		} else {
			reply.Type = WaitTask
		}

	case ReduceTask:
		i := pickTask(c.reduceTasks)
		if i != -1 {
			reply.Type = ReduceTask
			reply.TaskNum = i
			reply.NMap = len(c.mapTasks)
			reply.MapAddrs = make([]string, len(c.mapTasks))
			for x := 0; x < len(c.mapTasks); x++ {
				reply.MapAddrs[x] = c.mapTasks[x].Addr
			}
			return nil
		} else {
			reply.Type = WaitTask
		}

	default:
		reply.Type = FinishedTask
	}
	return nil
}

// pickTask finds a task that can be handed out (idle, or in progress for > 10 s),
// marks it InProgress with a fresh StartTime, and returns its index.
// Returns -1 if there is nothing to hand out right now.
// The caller must hold c.mu.
func pickTask(tasks []Task) int {
	for i := range tasks {
		if tasks[i].State == Idle {
			tasks[i].State = InProgress
			tasks[i].StartTime = time.Now()
			return i
		} else if tasks[i].State == InProgress && time.Since(tasks[i].StartTime) > 10*time.Second {
			tasks[i].StartTime = time.Now() // Reset the start time to avoid immediate reassignment
			return i
		}
	}
	return -1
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
	http.HandleFunc("/input/", c.serveInput)
	l, e := net.Listen("tcp", ":1234")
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
		c.mapTasks[args.TaskNum].Addr = args.Addr // Store the address of the worker that completed the map task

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

// serveInput answers GET /input/X with the input file of map task X
func (c *Coordinator) serveInput(w http.ResponseWriter, r *http.Request) {
	x, err := strconv.Atoi(strings.TrimPrefix(r.URL.Path, "/input/"))
	if err != nil || x < 0 || x >= len(c.mapTasks) {
		http.Error(w, "Invalid task number", http.StatusBadRequest)
		return
	}

	c.mu.Lock()
	name := c.mapTasks[x].FileName
	c.mu.Unlock()

	http.ServeFile(w, r, name)
}
