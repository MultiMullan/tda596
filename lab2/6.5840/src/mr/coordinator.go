package mr

import (
	"encoding/json"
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
	Addr      string    // map tasks: which worker holds the output (sent when Done)
	Runner    string    // the worker currently running it (only meaningful while InProgress)
	Progress  float64   // Progress of the task (0.0 to 1.0)
	Backup    string    // Address of the speculative copy's worker, "" if none
}

type Coordinator struct {
	// Your definitions here.
	mu          sync.Mutex
	mapTasks    []Task
	reduceTasks []Task
	nReduce     int
	phase       TaskType             // Current phase of the job: MapTask, ReduceTask, or FinishedTask
	lastSeen    map[string]time.Time // Workers address -> last time we heard from it
	files       []string
	finishedAt  time.Time        // The time when the job was marked as FinishedTask
	doneCount   [2]int           // per type (index MapTask=0, ReduceTask=1): how many tasks finished
	doneTotal   [2]time.Duration // per type: their total running time
	speculate   bool             // off with MR_SPECULATE=0, for the experiment
}

const minRunBeforeBackup = 1 * time.Second

const maxBackups = 2 // at most this many speculative copies running at the same time (LATE's cap)

const stateFile = "mr-coordinator-state.json"

// savedState is everything the coordinator writes to disk, so that it can be restarted and pick up where it left off.
type savedState struct {
	Files       []string // The job's input files - to check the file belongs to THIS job.
	NReduce     int
	Phase       TaskType
	MapTasks    []Task
	ReduceTasks []Task
}

// Your code here -- RPC handlers for the worker to call.

func (c *Coordinator) GetTask(args *GetTaskArgs, reply *GetTaskReply) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	defer c.save() // Save the state to disk after handling the request

	c.lastSeen[args.Addr] = time.Now() // Update the last seen time for this worker
	c.checkDead()                      // Check for dead workers and reassign their tasks if necessary

	switch c.phase {
	case MapTask:
		i := pickTask(c.mapTasks, args.Addr)
		if i == -1 {
			i = c.pickBackup(c.mapTasks, MapTask, args.Addr)
		}
		if i != -1 {
			reply.Type = MapTask
			reply.TaskNum = i
			reply.FileName = c.mapTasks[i].FileName
			reply.NReduce = c.nReduce
			log.Printf("map %d -> %s", i, args.Addr)
			return nil
		} else {
			reply.Type = WaitTask
		}

	case ReduceTask:
		i := pickTask(c.reduceTasks, args.Addr)
		if i == -1 {
			i = c.pickBackup(c.reduceTasks, ReduceTask, args.Addr)
		}
		if i != -1 {
			reply.Type = ReduceTask
			reply.TaskNum = i
			reply.NMap = len(c.mapTasks)
			reply.MapAddrs = make([]string, len(c.mapTasks))
			for x := 0; x < len(c.mapTasks); x++ {
				reply.MapAddrs[x] = c.mapTasks[x].Addr
			}
			log.Printf("reduce %d -> %s", i, args.Addr)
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
			tasks[i].Progress = 0.0
			tasks[i].Backup = "" // Reset backup when assigning a new task
			return i
		} else if tasks[i].State == InProgress && time.Since(tasks[i].StartTime) > 10*time.Second {
			tasks[i].StartTime = time.Now() // Reset the start time to avoid immediate reassignment
			tasks[i].Runner = runner
			tasks[i].Progress = 0.0
			tasks[i].Backup = ""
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

	// Allow workers that are in the middle of a task (say, a slow duplicate thats already finished)
	// to see that the job is done. Heartbeat arrive every 0.5 seconds so the 3 second grace period should be plenty.
	if c.phase == FinishedTask && time.Since(c.finishedAt) > 3*time.Second {
		ret = true
	}

	return ret
}

func (c *Coordinator) ReportDone(args *ReportDoneArgs, reply *ReportDoneReply) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	defer c.save() // Save the state to disk after handling the report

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
		c.doneTotal[args.Type] += time.Since(c.mapTasks[args.TaskNum].StartTime)
		c.doneCount[args.Type]++
		log.Printf("map %d done, output stored at %s", args.TaskNum, args.Addr)

		if allDone(c.mapTasks) {
			c.phase = ReduceTask
			log.Printf("all map tasks done: starting reduce phase")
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
			c.doneTotal[args.Type] += time.Since(c.reduceTasks[args.TaskNum].StartTime)
			c.doneCount[args.Type]++
			log.Printf("reduce %d done", args.TaskNum)

			if allDone(c.reduceTasks) {
				c.phase = FinishedTask
				c.finishedAt = time.Now() // Record the time when the job was marked as FinishedTask
				log.Printf("all reduce tasks done: JOB FINISHED")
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
	defer c.save() // Save the state to disk after handling the failure report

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
			log.Printf("lost output of map %d (worker %s unreachable), will re-run it", i, args.Addr)
		}
	}

	// Set the coordinator phase back to MapTask if it was in ReduceTask, since we need to re-run the map tasks.
	c.phase = MapTask
	log.Printf("back to map phase")

	return nil
}

const deadAfter = 3 * time.Second

// Heartbeat: a worker saying "I'm alive"
func (c *Coordinator) Heartbeat(args *HeartbeatArgs, reply *HeartbeatReply) error {
	c.mu.Lock()
	defer c.mu.Unlock()

	// Update the last seen time for this worker
	c.lastSeen[args.Addr] = time.Now()
	reply.JobDone = (c.phase == FinishedTask) // Inform the worker if the job is done

	if args.TaskType == MapTask && args.TaskNum >= 0 && args.TaskNum < len(c.mapTasks) {
		if c.mapTasks[args.TaskNum].State == InProgress && c.mapTasks[args.TaskNum].Runner == args.Addr {
			c.mapTasks[args.TaskNum].Progress = args.Progress
		}
	} else if args.TaskType == ReduceTask && args.TaskNum >= 0 && args.TaskNum < len(c.reduceTasks) {
		if c.reduceTasks[args.TaskNum].State == InProgress && c.reduceTasks[args.TaskNum].Runner == args.Addr {
			c.reduceTasks[args.TaskNum].Progress = args.Progress
		}
	}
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
					log.Printf("lost output of map %d (its worker %s is dead), will re-run it", i, addr)
					c.phase = MapTask
				}
			}
		}

		// Tasks the dead worker was running, as Runner or as Backup.
		handleDeadRunner(c.mapTasks, addr)
		handleDeadRunner(c.reduceTasks, addr)
	}
}

// create a Coordinator.
// main/mrcoordinator.go calls this function.
// nReduce is the number of reduce tasks to use.
func MakeCoordinator(files []string, nReduce int) *Coordinator {
	c := Coordinator{}
	log.SetPrefix("[coordinator] ")
	log.SetFlags(log.Ltime)

	// Your code here.
	c.nReduce = nReduce
	c.files = files
	c.lastSeen = make(map[string]time.Time)
	c.speculate = os.Getenv("MR_SPECULATE") != "0" // default is true, off with MR_SPECULATE=0

	if c.restore(files, nReduce) {
		log.Printf("Restored coordinator state from %s, phase %d", stateFile, c.phase)
	} else { // fresh start
		for _, file := range files {
			c.mapTasks = append(c.mapTasks, Task{State: Idle, FileName: file})
		}
		c.reduceTasks = make([]Task, nReduce)
		c.phase = MapTask
	}

	c.save()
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

// save writes the state to disk. The called must hold c.mu
func (c *Coordinator) save() {
	if c.phase == FinishedTask {
		os.Remove(stateFile) // A finished job leaves nothing behind
		return
	}

	st := savedState{
		Files:       c.files,
		NReduce:     c.nReduce,
		Phase:       c.phase,
		MapTasks:    c.mapTasks,
		ReduceTasks: c.reduceTasks,
	}

	data, err := json.Marshal(st)
	if err != nil {
		log.Printf("Failed to marshal state: %v", err) // a failed save shouldn't crash the coordinator
		return
	}

	writeErr := writeFileAtomic(stateFile, data)
	if writeErr != nil {
		log.Printf("Failed to write state to disk: %v", writeErr) // a failed save shouldn't crash the coordinator
	}
}

// restore loads saved state if it belongs to this job. Returns true if it did
func (c *Coordinator) restore(files []string, nReduce int) bool {
	data, err := os.ReadFile(stateFile)
	if err != nil {
		return false // No file, fresh start
	}

	var st savedState
	if err := json.Unmarshal(data, &st); err != nil {
		log.Printf("Ignoring unreadable %s: %v", stateFile, err)
		return false
	}

	if st.NReduce != nReduce || !equalStringSlices(st.Files, files) {
		log.Printf("Ignoring %s: doesn't match current job", stateFile)
		return false
	}

	c.files = st.Files
	c.nReduce = st.NReduce
	c.phase = st.Phase
	c.mapTasks = st.MapTasks
	c.reduceTasks = st.ReduceTasks

	// A reduce only counts as Done if its output file really exists
	// (protects against a state file and an output folder that don't match).
	for i := range c.reduceTasks {
		if c.reduceTasks[i].State == Done {
			if _, err := os.Stat(fmt.Sprintf("mr-out-%d", i)); err != nil {
				log.Printf("reduce %d was saved as done, but mr-out-%d is missing: will re-run it", i, i)
				c.reduceTasks[i].State = Idle
			}
		}
	}

	// Every InProgress task (map and reduce) needs new start time. (keep Runner)
	for i := range c.mapTasks {
		if c.mapTasks[i].State == InProgress {
			c.mapTasks[i].StartTime = time.Now()
			c.mapTasks[i].Progress = 0.0 // Reset progress for in-progress tasks
			c.mapTasks[i].Backup = ""    // Reset backup for in-progress tasks
		}
	}
	for i := range c.reduceTasks {
		if c.reduceTasks[i].State == InProgress {
			c.reduceTasks[i].StartTime = time.Now()
			c.reduceTasks[i].Progress = 0.0
			c.reduceTasks[i].Backup = ""
		}
	}

	// Seed c.lastSeen with time.Now() for every Done map task's Addr and every InProgress task's runner (skip empty strings)
	for _, task := range c.mapTasks {
		if task.State == Done && task.Addr != "" {
			c.lastSeen[task.Addr] = time.Now()
		}
		if task.State == InProgress && task.Runner != "" {
			c.lastSeen[task.Runner] = time.Now()
		}
	}
	for _, task := range c.reduceTasks {
		if task.State == InProgress && task.Runner != "" {
			c.lastSeen[task.Runner] = time.Now()
		}
	}

	return true
}

// equalStringSlices checks if two slices of strings are equal (same length, same elements in the same order)
func equalStringSlices(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

// pickBackup returns a running task worth backing up on the idle worker addr, or -1
// if there is no such task. The caller must hold c.mu.
func (c *Coordinator) pickBackup(tasks []Task, t TaskType, addr string) int {

	if !c.speculate || c.doneCount[t] == 0 {
		return -1
	}

	// Global cap (LATE): never more than maxBackups speculative copies at the same time.
	running := 0
	for i := range tasks {
		if tasks[i].State == InProgress && tasks[i].Backup != "" {
			running++
		}
	}
	if running >= maxBackups {
		return -1
	}

	typical := c.doneTotal[t] / time.Duration(c.doneCount[t])
	best, bestLeft := -1, time.Duration(0) // bestLeft is the longest time left of any task we've seen so far

	for i := range tasks {

		task := &tasks[i]
		if task.State != InProgress || task.Backup != "" || task.Runner == addr {
			continue // not running, already has a backup, or it's this worker's own task
		}

		elapsed := time.Since(task.StartTime)
		if elapsed < minRunBeforeBackup || elapsed < typical {
			continue // too early to judge: it hasn't even taken as long as a typical task yet
		}

		if t == MapTask && task.Progress < 0.5 {
			continue // still inside mapf (a black box): progress can't be measured there -> leave it to the 10 s rule
		}

		if task.Progress <= 0 {
			continue // nothing measured yet
		}

		// speed = Progress / elapsed, so time left = (1 - Progress) / speed
		left := time.Duration(float64(elapsed) * (1 - task.Progress) / task.Progress)
		// Only worth it if a fresh copy (about `typical` long) would clearly finish first:
		// at least 1.5x faster AND at least 1 s sooner (ignore tiny differences between normal tasks).
		if left > typical*3/2 && left-typical > time.Second && left > bestLeft {
			best, bestLeft = i, left
		}
	}

	if best != -1 {
		tasks[best].Backup = addr
		log.Printf("Speculative backup: task %d of type %d on worker %s (progress %.2f after %v, est. %v left, typical %v)",
			best, t, addr, tasks[best].Progress, time.Since(tasks[best].StartTime).Round(time.Millisecond),
			bestLeft.Round(time.Millisecond), typical.Round(time.Millisecond))
	}

	return best
}

// handleDeadRunner fixes up the running tasks of a dead worker addr.
// The caller must hold c.mu.
func handleDeadRunner(tasks []Task, addr string) {
	for i := range tasks {
		task := &tasks[i]
		if task.State != InProgress {
			continue
		}
		if task.Backup == addr {
			task.Backup = "" // the backup died, the original keeps going
		}
		if task.Runner == addr {
			if task.Backup != "" {
				// the original died but the backup is alive: the backup takes over
				task.Runner, task.Backup = task.Backup, ""
				task.Progress = 0           // that progress came from the dead runner
				task.StartTime = time.Now() // restart the 10 s clock for the new runner
			} else {
				task.State = Idle
				task.Runner = ""
			}
		}
	}
}
