package mr

import (
	"fmt"
	"log"
	"net"
	"net/http"
	"net/rpc"
	"os"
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
	Runner    string    // the worker currently running it (only meaningful while InProgress)
}

type Coordinator struct {
	// Your definitions here.
	mu          sync.Mutex
	mapTasks    []Task
	reduceTasks []Task
	nReduce     int
	phase       TaskType             // Current phase of the job: MapTask, ReduceTask, or FinishedTask
	lastSeen    map[string]time.Time // Workers address -> last time we heard from it
}

// Your code here -- RPC handlers for the worker to call.

func (c *Coordinator) GetTask(args *GetTaskArgs, reply *GetTaskReply) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.lastSeen[args.Addr] = time.Now() // Update the last seen time for this worker
	c.checkDead()                      // Check for dead workers and reassign their tasks if necessary

	switch c.phase {
	case MapTask:
		i := pickTask(c.mapTasks, args.Addr)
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
		i := pickTask(c.reduceTasks, args.Addr)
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
func pickTask(tasks []Task, runner string) int {
	for i := range tasks {
		if tasks[i].State == Idle {
			tasks[i].State = InProgress
			tasks[i].StartTime = time.Now()
			tasks[i].Runner = runner
			return i
		} else if tasks[i].State == InProgress && time.Since(tasks[i].StartTime) > 10*time.Second {
			tasks[i].StartTime = time.Now() // Reset the start time to avoid immediate reassignment
			tasks[i].Runner = runner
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

			if c.reduceTasks[args.TaskNum].State == Done {
				return nil // Task already reported as done, ignore duplicate report
			}

			// Write the output to a file named "mr-out-X" where X is the reduce task number
			outputFileName := fmt.Sprintf("mr-out-%d", args.TaskNum)
			err := writeFileAtomic(outputFileName, args.Output)
			if err != nil {
				log.Printf("Error writing output file %s: %v", outputFileName, err)
				return err
			}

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

// writeFileAtomic writes data to name via a temp file + rename,
// so nobody ever sees a half-written file.
func writeFileAtomic(name string, data []byte) error {
	f, err := os.CreateTemp(".", "tmp-out-*")

	if err != nil {
		return err
	}

	_, err = f.Write(data)
	if err != nil {
		f.Close()
		return err
	}

	if err := f.Close(); err != nil {
		return err
	}

	return os.Rename(f.Name(), name)
}

func (c *Coordinator) ReportFailure(args *ReportFailureArgs, reply *ReportFailureReply) error {
	c.mu.Lock()
	defer c.mu.Unlock()

	if c.phase == FinishedTask {
		return nil // Job is already finished, ignore failure reports
	}

	if args.ReduceTask < 0 || args.ReduceTask >= len(c.reduceTasks) {
		return nil // Invalid reduce task number, ignore
	}

	if args.MapTask < 0 || args.MapTask >= len(c.mapTasks) {
		return nil // Invalid map task number, ignore
	}

	// Mark the reduce task as idle so it can be reassigned
	if c.reduceTasks[args.ReduceTask].State != Done {
		c.reduceTasks[args.ReduceTask].State = Idle
	}

	// Check for stale report, perhaps this was re-run on another worker.
	if c.mapTasks[args.MapTask].Addr != args.Addr {
		return nil // The reported address doesn't match the recorded address, ignore
	}

	// Worker at args.Addr presumed dead, mark EVERY map task that was assigned to it as idle, so they can be reassigned.
	for i := range c.mapTasks {
		if c.mapTasks[i].Addr == args.Addr {
			c.mapTasks[i].State = Idle
			c.mapTasks[i].Addr = ""
		}
	}

	// Set the coordinator phase back to MapTask if it was in ReduceTask, since we need to re-run the map tasks.
	c.phase = MapTask

	return nil
}

const deadAfter = 3 * time.Second

// Heartbeat: a worker saying "I'm alive"
func (c *Coordinator) Heartbeat(args *HeartbeatArgs, reply *HeartbeatReply) error {
	c.mu.Lock()
	defer c.mu.Unlock()

	// Update the last seen time for this worker
	c.lastSeen[args.Addr] = time.Now()
	return nil
}

// checkDead treats workers that have been silent too long as dead. the called must hold c.mu
func (c *Coordinator) checkDead() {
	for addr, seen := range c.lastSeen {
		if time.Since(seen) <= deadAfter {
			continue
		}

		log.Printf("Worker %s silent for %v, presumed dead", addr, time.Since(seen))
		delete(c.lastSeen, addr)

		// Unless the phase is FinishedTask: every map task that is Done with Addr == addr -> Idle, Addr = "".
		// If at least one was reset -> c.phase = MapTask, because we need to re-run the map tasks.
		if c.phase != FinishedTask {
			for i := range c.mapTasks {
				if c.mapTasks[i].State == Done && c.mapTasks[i].Addr == addr {
					c.mapTasks[i].State = Idle
					c.mapTasks[i].Addr = ""
					c.phase = MapTask
				}
			}
		}

		// Every InProgress task (map AND reduce) with Runner == addr is marked Idle, so it can be reassigned.
		for i := range c.mapTasks {
			if c.mapTasks[i].State == InProgress && c.mapTasks[i].Runner == addr {
				c.mapTasks[i].State = Idle
				c.mapTasks[i].Runner = ""
			}
		}
		for i := range c.reduceTasks {
			if c.reduceTasks[i].State == InProgress && c.reduceTasks[i].Runner == addr {
				c.reduceTasks[i].State = Idle
				c.reduceTasks[i].Runner = ""
			}
		}
	}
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
	c.lastSeen = make(map[string]time.Time)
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
