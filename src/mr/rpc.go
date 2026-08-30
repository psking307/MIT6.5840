package mr

//
// RPC definitions.
//
// remember to capitalize all names.
//

import "os"
import "strconv"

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

//
// Task types handed out by the coordinator.
//
const (
	TaskTypeMap    = 0 // a real Map task
	TaskTypeReduce = 1 // a real Reduce task
	TaskTypeWait   = 2 // nothing to do right now; worker should sleep and retry
	TaskTypeExit   = 3 // whole job finished; worker should exit
)

//
// RequestTask RPC: a worker asks the coordinator for a task.
//
type RequestTaskArgs struct {
	WorkerPid int // for debugging
}

type RequestTaskReply struct {
	TaskType  int    // one of TaskTypeMap / TaskTypeReduce / TaskTypeWait / TaskTypeExit
	TaskId    int    // map task number X, or reduce task number Y
	InputFile string // input file of the map task ("" for other task types)
	NMap      int    // total number of map tasks
	NReduce   int    // total number of reduce tasks
}

//
// TaskDone RPC: a worker reports that it has finished a task.
//
type TaskDoneArgs struct {
	TaskType int // TaskTypeMap or TaskTypeReduce
	TaskId   int
}

type TaskDoneReply struct {
	// empty
}

// Cook up a unique-ish UNIX-domain socket name
// in /var/tmp, for the coordinator.
// Can't use the current directory since
// Athena AFS doesn't support UNIX-domain sockets.
func coordinatorSock() string {
	s := "/var/tmp/5840-mr-"
	s += strconv.Itoa(os.Getuid())
	return s
}
