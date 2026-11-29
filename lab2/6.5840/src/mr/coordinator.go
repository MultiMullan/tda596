package mr

import "log"
import "net"
import "os"
import "net/rpc"
import "net/http"
import "slices"
import "sync"
import "time"
import "fmt"
import "encoding/json"
import "sort"


// TaskStutus represents the current state of a Map or Reduce task.
type TaskStatus int

const (
    WAITING TaskStatus = iota   // Task is available for assignment.
    RUNNING                     // Task is currently assigned to a worker.
    COMPLETED                   // Task has finished successfully.
)

// Name of the file where the coordinator saves its state.
const stateFile = "mr-coordinator-state.json"

// How long an attempt may stay silent before it is considered dead.
const heartbeatTimeout = 10 * time.Second

// Speculative execution (backup tasks).
const (
	specMinAge     = 2 * time.Second // never back up a task younger than this
	specSlowFactor = 2.0             // slow if it runs > factor * median duration
	specPeerFactor = 0.5             // fallback: slow if rate < factor * median peer rate
	specMaxBackups = 2               // max tasks with a backup at the same time
)

// persistedState is what survives a coordinator restart.
type persistedState struct {
	Files     []string      // identifies the job
	NReduce   int           // identifies the job
	MapTask   []TaskStatus  // which maps are done
	MapReduce []TaskStatus  // which reduces are done
	MapLoc    []MapLocation // where each finished map's output lives
}

type Coordinator struct {

	// Your definitions here.
	files []string     // Input files; each file corresponds for one map task
	NReduce int        // Total number of reduce task
	MapTask []TaskStatus   // status for each map task
	MapReduce []TaskStatus  //status for each reduce task
	MapLoc []MapLocation // which worker holds each map's output

	MapAtt    [][]*attempt // live attempts of each map task
	RedAtt    [][]*attempt // live attempts of each reduce task
	nextAttempt int

	mapDur []float64 // durations (seconds) of finished map tasks
	redDur []float64 // same for reduce tasks
	mu sync.Mutex

}

// One execution attempt of a task (not saved to disk).
type attempt struct {
	id       int
	worker   int
	start    time.Time
	lastBeat time.Time
	progress float64
}

// Your code here -- RPC handlers for the worker to call.

// an example RPC handler.
//
// the RPC argument and reply types are defined in rpc.go.
func (c *Coordinator) Example(args *ExampleArgs, reply *ExampleReply) error {
	reply.Y = args.X + 1
	return nil
}

// persist saves the state to disk. The caller must hold c.mu.
func (c *Coordinator) persist() {
	p := persistedState{
		Files:     c.files,
		NReduce:   c.NReduce,
		MapTask:   c.MapTask,
		MapReduce: c.MapReduce,
		MapLoc:    c.MapLoc,
	}
	data, err := json.Marshal(p)
	if err != nil {
		log.Printf("coordinator: cannot encode state: %v", err)
		return
	}
	// Atomic write: a crash during the save must never leave a broken file.
	if err := writeFileAtomic(stateFile, data); err != nil {
		log.Printf("coordinator: cannot save state: %v", err)
	}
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

// load restores the saved state, if there is one for THIS job.
// It runs in MakeCoordinator before the server starts, so no lock is needed.
func (c *Coordinator) load() {
	data, err := os.ReadFile(stateFile)
	if err != nil {
		return // no saved state: this is a fresh start
	}

	var p persistedState
	if err := json.Unmarshal(data, &p); err != nil {
		log.Printf("coordinator: ignoring unreadable state file: %v", err)
		return
	}

	// The file must belong to this job (same inputs, same NReduce).
	// Otherwise an old file from a previous job would corrupt this one.
	if p.NReduce != c.NReduce || !slices.Equal(p.Files, c.files) ||
		len(p.MapTask) != len(c.MapTask) ||
		len(p.MapReduce) != len(c.MapReduce) ||
		len(p.MapLoc) != len(c.MapLoc) {
		log.Printf("coordinator: ignoring state file of a different job")
		return
	}

	maps, reduces := 0, 0

	// Completed maps: keep their status and where their output lives.
	for i, s := range p.MapTask {
		if s == COMPLETED {
			c.MapTask[i] = COMPLETED
			c.MapLoc[i] = p.MapLoc[i]
			maps++
		}
	}

	// Completed reduces: only if the output file really exists.
	for i, s := range p.MapReduce {
		if s == COMPLETED {
			if _, err := os.Stat(fmt.Sprintf("mr-out-%d", i)); err == nil {
				c.MapReduce[i] = COMPLETED
				reduces++
			}
		}
	}

	log.Printf("coordinator: restored state: %d maps and %d reduces already done", maps, reduces)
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
func MakeCoordinator(files []string, nReduce int) *Coordinator {
	c := Coordinator{}

	// Your code here.

	c.files = slices.Clone(files)
	c.NReduce = nReduce

	// All tasks start with the default status WAITING.
	c.MapTask = make([]TaskStatus, len(files))
	c.MapReduce = make([]TaskStatus, nReduce)

	c.MapLoc = make([]MapLocation, len(files))
	c.MapAtt = make([][]*attempt, len(files))
	c.RedAtt = make([][]*attempt, nReduce)
	c.nextAttempt = int(time.Now().UnixMilli()) // unique even across coordinator restarts

	c.load() // continue from the saved state, if there is one

	c.server(coordinatorSock())
	return &c
}

// newAttempt creates an attempt with a fresh ID. The caller holds c.mu.
func (c *Coordinator) newAttempt(worker int, now time.Time) *attempt {
	c.nextAttempt++
	return &attempt{id: c.nextAttempt, worker: worker, start: now, lastBeat: now}
}

// expire removes attempts that stopped sending heartbeats. A task with no live
// attempt left goes back to WAITING. The caller holds c.mu.
func (c *Coordinator) expire(now time.Time) {
	expireTasks := func(att [][]*attempt, status []TaskStatus) {
		for i := range att {
			if status[i] == COMPLETED {
				att[i] = nil // finished: nobody needs to be tracked any more
				continue
			}
			kept := att[i][:0]
			for _, a := range att[i] {
				if now.Sub(a.lastBeat) <= heartbeatTimeout {
					kept = append(kept, a)
				} else {
					log.Printf("attempt %d of worker %d timed out (no heartbeat)", a.id, a.worker)
				}
			}
			att[i] = kept
			if len(kept) == 0 && status[i] == RUNNING {
				status[i] = WAITING
			}
		}
	}
	expireTasks(c.MapAtt, c.MapTask)
	expireTasks(c.RedAtt, c.MapReduce)
}


func (c *Coordinator) RequestTask(args *TaskRequest,reply *TaskResponse,) error {

	c.mu.Lock()
	defer c.mu.Unlock()
	
	now := time.Now()
	c.expire(now)
	// Assign a waiting Map task if one is available.
	for i, status := range c.MapTask {
		if status == WAITING {

			// assign to a worker 
			a := c.newAttempt(args.WorkerID, now)
			c.MapAtt[i] = append(c.MapAtt[i], a)
			c.MapTask[i] = RUNNING

			reply.TaskType = MAP
			reply.TaskID = i 
			reply.Attempt = a.id  
			reply.FileName = c.files[i]
			reply.NReduce = c.NReduce
			reply.NMap = len(c.files)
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
		// Assign a waiting Reduce task if one is available.
		for i, status := range c.MapReduce{
			if status == WAITING {

				a := c.newAttempt(args.WorkerID, now)
				c.RedAtt[i] = append(c.RedAtt[i], a)
				c.MapReduce[i] = RUNNING

				reply.TaskType = REDUCE
				reply.TaskID = i 
				reply.Attempt = a.id  
				reply.NReduce = c.NReduce
				reply.NMap = len(c.files)
				reply.MapLocations = slices.Clone(c.MapLoc) // copy, so the reply does not share our slice
				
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
			if i := c.pickStraggler(c.RedAtt, c.MapReduce, c.redDur, args.WorkerID, now); i >= 0 {
				a := c.newAttempt(args.WorkerID, now)
				c.RedAtt[i] = append(c.RedAtt[i], a)
				log.Printf("speculative backup of reduce %d on worker %d", i, args.WorkerID)

				reply.TaskType = REDUCE
				reply.TaskID = i
				reply.Attempt = a.id
				reply.NReduce = c.NReduce
				reply.NMap = len(c.files)
				reply.MapLocations = slices.Clone(c.MapLoc)
				return nil
			}
			reply.TaskType = WAIT
		}

	}else{
		// No map is waiting, but some are still running: maybe back one up.
		if i := c.pickStraggler(c.MapAtt, c.MapTask, c.mapDur, args.WorkerID, now); i >= 0 {
			a := c.newAttempt(args.WorkerID, now)
			c.MapAtt[i] = append(c.MapAtt[i], a)   // the task stays RUNNING
			log.Printf("speculative backup of map %d on worker %d", i, args.WorkerID)
			reply.TaskType = MAP
			reply.TaskID = i
			reply.Attempt = a.id
			reply.FileName = c.files[i]
			reply.NReduce = c.NReduce
			reply.NMap = len(c.files)
			return nil
		}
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
			if c.MapTask[args.TaskID] != COMPLETED{
				// Remember where this map's output is stored.
				c.MapLoc[args.TaskID] = MapLocation{WorkerID: args.WorkerID, Addr: args.WorkerAddr}

				for _, a := range c.MapAtt[args.TaskID] {
					if a.id == args.Attempt {
						c.mapDur = append(c.mapDur, time.Since(a.start).Seconds())
					}
				}
				c.MapTask[args.TaskID] = COMPLETED
				c.MapAtt[args.TaskID] = nil
				reply.Accepted = true 
			}

		}

	case REDUCE:
		// Check that the Reduce task ID is valid and the task is currently running.
		if args.TaskID >= 0 && args.TaskID < len(c.MapReduce) {
			if c.MapReduce[args.TaskID] != COMPLETED {
				// Write the final output FIRST, atomically. Only then mark the task
				// completed, so "completed" always means "the output file exists".
				oname := fmt.Sprintf("mr-out-%d", args.TaskID)
				if err := writeFileAtomic(oname, args.Output); err != nil {
					log.Printf("could not write %s: %v", oname, err)
					return nil // not accepted; the task will be reassigned
				}
				for _, a := range c.RedAtt[args.TaskID] {
					if a.id == args.Attempt {
						c.redDur = append(c.redDur, time.Since(a.start).Seconds())
					}
				}
				c.MapReduce[args.TaskID] = COMPLETED
				c.RedAtt[args.TaskID] = nil
				reply.Accepted = true
			}

		}
	default:
		
	}
	// A task just completed: save the new state.
	if reply.Accepted{
		c.persist()
	}

	return nil
}

// ReportMapLost: a reducer could not fetch a map output, so that output is lost.
func (c *Coordinator) ReportMapLost(args *MapLostArgs, reply *MapLostReply) error {
	c.mu.Lock()
	defer c.mu.Unlock()

	m := args.MapID

	// Reset the map only if it is still COMPLETED and the lost output is the
	// one we have on record. Several reducers report the same loss, and the
	// map may already have been re-executed on another worker.
	if m >= 0 && m < len(c.MapTask) &&
		c.MapTask[m] == COMPLETED && c.MapLoc[m].WorkerID == args.WorkerID {
		log.Printf("output of map %d lost at worker %d, re-executing", m, args.WorkerID)
		c.MapTask[m] = WAITING
		c.persist() // the map is no longer completed: save that too
	}

	// The reduce task that failed goes back to WAITING at once, instead of
	// sitting idle until the 10s timeout.
	if r := args.ReduceID; r >= 0 && r < len(c.MapReduce) && c.MapReduce[r] == RUNNING {
		c.RedAtt[r] = slices.DeleteFunc(c.RedAtt[r], func(a *attempt) bool { 
			return a.id == args.Attempt 
		})
		if len(c.RedAtt[r]) == 0 {
			c.MapReduce[r] = WAITING
		}
	}
	return nil
}

// ReportProgress records how far a running task has come.
func (c *Coordinator) ReportProgress(args *ProgressArgs, reply *ProgressReply) error {
	c.mu.Lock()
	defer c.mu.Unlock()

	var att [][]*attempt
	var status []TaskStatus
	switch args.TaskType {

	case MAP:
		att, status = c.MapAtt, c.MapTask

	case REDUCE:
		att, status = c.RedAtt, c.MapReduce

	default:
		return nil
	}
	id := args.TaskID
	
	if id < 0 || id >= len(status) || status[id] == COMPLETED {
		return nil
	}
	for _, a := range att[id] {
		if a.id == args.Attempt {
			a.lastBeat = time.Now()
			a.progress = args.Progress
			return nil
		}
	}
	return nil

}

func median(xs []float64) (float64, bool) {
	if len(xs) == 0 {
		return 0, false
	}
	s := slices.Clone(xs)
	sort.Float64s(s)
	return s[len(s)/2], true
}

// pickStraggler returns the task that should get a backup, or -1 for none.
// The caller holds c.mu.
func (c *Coordinator) pickStraggler(att [][]*attempt, status []TaskStatus, durs []float64,
	worker int, now time.Time) int {

	// Count tasks that already have a backup, and collect progress rates of
	// everything that is running (used when no task has finished yet).
	backups := 0
	var rates []float64
	for i := range att {
		if status[i] != RUNNING {
			continue
		}
		if len(att[i]) > 1 {
			backups++
		}
		for _, a := range att[i] {
			if e := now.Sub(a.start).Seconds(); e > 0 {
				rates = append(rates, a.progress/e)
			}
		}
	}
	if backups >= specMaxBackups {
		return -1
	}
	if os.Getenv("MR_NO_SPEC") != "" {
		return -1 // experiment: backups disabled
	}

	medDur, hasDur := median(durs)

	best, bestLeft := -1, 0.0
	for i := range att {
		if status[i] != RUNNING || len(att[i]) != 1 {
			continue // not running, or it already has a backup
		}
		a := att[i][0]
		if a.worker == worker {
			continue // a backup on the same worker would not help
		}
		elapsed := now.Sub(a.start)
		if elapsed < specMinAge {
			continue
		}
		rate := a.progress / elapsed.Seconds()

		slow := false
		if hasDur {
			slow = elapsed.Seconds() > specSlowFactor*medDur
		} else if len(rates) > 1 {
			m, _ := median(rates)
			slow = rate < specPeerFactor*m
		}
		if !slow {
			continue
		}

		left := (1 - a.progress) / max(rate, 1e-6) // estimated time left (LATE)
		if best < 0 || left > bestLeft {
			best, bestLeft = i, left
		}
	}
	return best
}
