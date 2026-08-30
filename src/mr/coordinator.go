package mr

import "log"
import "net"
import "os"
import "net/rpc"
import "net/http"
import "sync"
import "time"

//
// If a worker hasn't completed its task within this duration, the
// coordinator assumes the worker has died and hands the task to a
// different worker. (Required by the lab: ten seconds.)
//
const taskTimeout = 10 * time.Second

//
// Lifecycle state of a single task.
//
type taskStatus int

const (
	idle       taskStatus = iota // not yet handed to any worker
	inProgress                   // handed to a worker, not yet completed
	completed                    // finished by some worker
)

//
// The coordinator hands out Map tasks first; only when every Map task
// has completed does it hand out Reduce tasks. It never runs two kinds
// of tasks at the same time, which greatly simplifies correctness:
// a Reduce task can safely assume that all intermediate files mr-X-Y
// exist and are complete by the time it starts.
//
type Coordinator struct {
	mu sync.Mutex

	files   []string // input files; files[i] is the input of map task i
	nReduce int

	mapStatus    []taskStatus
	mapStart     []time.Time // when each map task was last handed out
	mapRemaining int         // number of map tasks not yet completed

	reduceStatus    []taskStatus
	reduceStart     []time.Time
	reduceRemaining int
}

//
// Return the index of some idle task, or -1 if there is none.
//
func findIdle(st []taskStatus) int {
	for i, s := range st {
		if s == idle {
			return i
		}
	}
	return -1
}

//
// Reset in-progress tasks that have exceeded taskTimeout back to idle,
// so that they will be handed to a different worker. The worker may
// in fact still be alive (just slow); duplicate execution is harmless
// because workers write output files atomically (temp file + rename)
// and both executions produce identical content.
//
// Caller must hold c.mu.
//
func (c *Coordinator) reapTimedOut() {
	now := time.Now()
	for i, s := range c.mapStatus {
		if s == inProgress && now.Sub(c.mapStart[i]) > taskTimeout {
			log.Printf("map task %v timed out; will re-assign it", i)
			c.mapStatus[i] = idle
		}
	}
	for i, s := range c.reduceStatus {
		if s == inProgress && now.Sub(c.reduceStart[i]) > taskTimeout {
			log.Printf("reduce task %v timed out; will re-assign it", i)
			c.reduceStatus[i] = idle
		}
	}
}

//
// RPC handler: a worker asks for its next task.
//
// The reply carries either a real task, TaskTypeWait (the worker should
// sleep briefly and ask again — e.g. while the last map tasks are still
// running), or TaskTypeExit (the whole job is done).
//
func (c *Coordinator) RequestTask(args *RequestTaskArgs, reply *RequestTaskReply) error {
	c.mu.Lock()
	defer c.mu.Unlock()

	// give timed-out tasks a chance to be re-assigned
	c.reapTimedOut()

	reply.NMap = len(c.files)
	reply.NReduce = c.nReduce

	switch {
	case c.mapRemaining > 0:
		// map phase: hand out map tasks one file at a time
		i := findIdle(c.mapStatus)
		if i < 0 {
			// all map tasks are in progress; ask the worker to wait
			reply.TaskType = TaskTypeWait
			return nil
		}
		c.mapStatus[i] = inProgress
		c.mapStart[i] = time.Now()
		reply.TaskType = TaskTypeMap
		reply.TaskId = i
		reply.InputFile = c.files[i]

	case c.reduceRemaining > 0:
		// reduce phase: every map task has completed, so all
		// intermediate files mr-X-Y are guaranteed to exist.
		i := findIdle(c.reduceStatus)
		if i < 0 {
			reply.TaskType = TaskTypeWait
			return nil
		}
		c.reduceStatus[i] = inProgress
		c.reduceStart[i] = time.Now()
		reply.TaskType = TaskTypeReduce
		reply.TaskId = i

	default:
		// everything has completed
		reply.TaskType = TaskTypeExit
	}
	return nil
}

//
// RPC handler: a worker reports that it finished a task.
//
// A task may be reported complete more than once (a re-assigned task
// whose original worker was merely slow); the first report wins and
// later ones are ignored. Note that the worker calls TaskDone only
// AFTER it has atomically renamed its output files, so "completed"
// implies the outputs are durably visible.
//
func (c *Coordinator) TaskDone(args *TaskDoneArgs, reply *TaskDoneReply) error {
	c.mu.Lock()
	defer c.mu.Unlock()

	switch args.TaskType {
	case TaskTypeMap:
		if args.TaskId >= 0 && args.TaskId < len(c.mapStatus) &&
			c.mapStatus[args.TaskId] != completed {
			c.mapStatus[args.TaskId] = completed
			c.mapRemaining--
		}
	case TaskTypeReduce:
		if args.TaskId >= 0 && args.TaskId < len(c.reduceStatus) &&
			c.reduceStatus[args.TaskId] != completed {
			c.reduceStatus[args.TaskId] = completed
			c.reduceRemaining--
		}
	}
	return nil
}

//
// an example RPC handler.
//
// the RPC argument and reply types are defined in rpc.go.
//
func (c *Coordinator) Example(args *ExampleArgs, reply *ExampleReply) error {
	reply.Y = args.X + 1
	return nil
}


//
// start a thread that listens for RPCs from worker.go
//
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

//
// main/mrcoordinator.go calls Done() periodically to find out
// if the entire job has finished.
//
func (c *Coordinator) Done() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.mapRemaining == 0 && c.reduceRemaining == 0
}

//
// create a Coordinator.
// main/mrcoordinator.go calls this function.
// nReduce is the number of reduce tasks to use.
//
func MakeCoordinator(files []string, nReduce int) *Coordinator {
	c := Coordinator{
		files:           files,
		nReduce:         nReduce,
		mapStatus:       make([]taskStatus, len(files)),
		mapStart:        make([]time.Time, len(files)),
		mapRemaining:    len(files),
		reduceStatus:    make([]taskStatus, nReduce),
		reduceStart:     make([]time.Time, nReduce),
		reduceRemaining: nReduce,
	}

	c.server()
	return &c
}
