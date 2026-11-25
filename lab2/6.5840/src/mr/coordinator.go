package mr

import "log"
import "net"
import "os"
import "net/rpc"
import "net/http"
import "slices"
import "sync"
import "time"


// TaskStutus represents the current state of a Map or Reduce task.
type TaskStatus int

const (
    WAITING TaskStatus = iota   // Task is available for assignment.
    RUNNING                     // Task is currently assigned to a worker.
    COMPLETED                   // Task has finished successfully.
)

type Coordinator struct {

	// Your definitions here.
	files []string     // Input files; each file corresponds for one map task
	NReduce int        // Total number of reduce task
	MapTask []TaskStatus   // status for each map task
	MapReduce []TaskStatus  //status for each reduce task
	MapStartTime []time.Time  // Start time of each Map task, used for timeout detection.
	ReduceStartTime []time.Time
	mu sync.Mutex

}

// Your code here -- RPC handlers for the worker to call.

// an example RPC handler.
//
// the RPC argument and reply types are defined in rpc.go.
func (c *Coordinator) Example(args *ExampleArgs, reply *ExampleReply) error {
	reply.Y = args.X + 1
	return nil
}


// start a thread that listens for RPCs from worker.go
func (c *Coordinator) server(sockname string) {
	rpc.Register(c)
	rpc.HandleHTTP()
	os.Remove(sockname)
	l, e := net.Listen("unix", sockname)
	if e != nil {
		log.Fatalf("listen error %s: %v", sockname, e)
	}
	go http.Serve(l, nil)
}

// main/mrcoordinator.go calls Done() periodically to find out
// if the entire job has finished.
func (c *Coordinator) Done() bool {
	//ret := false

	// Your code here.
	c.mu.Lock()
	defer c.mu.Unlock()

	// The job cannot finish while any Map task is incomplete.
	for _, status := range c.MapTask {
		if status != COMPLETED {
			return false
		}
	}

	// The job cannot finish while any Reduce task is incomplete.
	for _, status := range c.MapReduce {
		if status != COMPLETED {
			return false 
		}
	}
	

	return true 
}

// create a Coordinator.
// main/mrcoordinator.go calls this function.
// nReduce is the number of reduce tasks to use.
func MakeCoordinator(sockname string, files []string, nReduce int) *Coordinator {
	c := Coordinator{}

	// Your code here.

	c.files = slices.Clone(files)
	c.NReduce = nReduce

	// All tasks start with the default status WAITING.
	c.MapTask = make([]TaskStatus, len(files))
	c.MapReduce = make([]TaskStatus, nReduce)

	// Store task start times for detecting workers that exceed the timeout.
	c.MapStartTime = make([]time.Time, len(files))
	c.ReduceStartTime = make([]time.Time, nReduce)

	c.server(sockname)
	return &c
}

func (c *Coordinator) RequestTask(args *TaskRequest,reply *TaskResponse,) error {

	// check if the any 
	c.mu.Lock()
	defer c.mu.Unlock()
	
	// Reassign Map tasks that have exceeded the 10-second timeout.
	for i, status := range c.MapTask {
    	if status == RUNNING && time.Since(c.MapStartTime[i]) > 10*time.Second {
        	c.MapTask[i] = WAITING
    		}
	}

	// Assign a waiting Map task if one is available.
	for i, status := range c.MapTask {
		if status == WAITING {

			// assign to a worker 
			reply.TaskType = MAP
			reply.TaskID = i 
			reply.FileName = c.files[i]
			reply.NReduce = c.NReduce
			reply.NMap = len(c.files)

			// Record when the task starts and mark it as running.
			c.MapStartTime[i] = time.Now()
			c.MapTask[i] = RUNNING
			return nil
			
		}
	}
	 
	// Check whether every Map task has completed before starting Reduce tasks.
	allMapsCompleted := true

	for _, status := range c.MapTask {

		if status != COMPLETED {
			allMapsCompleted = false
			break
		}

	}
	if allMapsCompleted {

		// Reassign Reduce tasks that have exceeded the 10-second timeout.
		for i, status := range c.MapReduce {
			if status == RUNNING && time.Since(c.ReduceStartTime[i]) > 10*time.Second {
				c.MapReduce[i] = WAITING
			}
		}

		// Assign a waiting Reduce task if one is available.
		for i, status := range c.MapReduce{
			if status == WAITING {
				reply.TaskType = REDUCE
				reply.TaskID = i 
				reply.NReduce = c.NReduce
				reply.NMap = len(c.files)
				
				c.ReduceStartTime[i] = time.Now()
				c.MapReduce[i] = RUNNING
				return nil
			}

		}
		// Check whether all Reduce tasks have completed.
		allReduceCompleted := true 

		for _, status := range c.MapReduce {
			if status != COMPLETED {
				allReduceCompleted = false
				break
			}
		}
		// Tell workers to exit if the entire job is finished.
		if allReduceCompleted {
			reply.TaskType = EXIT

		}else {
			reply.TaskType = WAIT
		}

	}else{
		reply.TaskType = WAIT
	}
	return nil

}

func (c *Coordinator) ReportTaskCompletion(args *TaskDone,reply *TaskDoneReply) error {

	c.mu.Lock()
	defer c.mu.Unlock()

	reply.Accepted = false
	switch args.TaskType{

	case MAP:
		// Check that the Map task ID is valid and the task is currently running.
		if args.TaskID >= 0 && args.TaskID < len(c.MapTask) {
			if c.MapTask[args.TaskID] == RUNNING{
				c.MapTask[args.TaskID] = COMPLETED
				reply.Accepted = true 
			}

		}

	case REDUCE:
		// Check that the Reduce task ID is valid and the task is currently running.
		if args.TaskID >= 0 && args.TaskID < len(c.MapReduce) {
			if c.MapReduce[args.TaskID] == RUNNING{
				c.MapReduce[args.TaskID] = COMPLETED
				reply.Accepted = true 
			}

		}
	default:
		reply.Accepted = false
		
	}

	return nil
}