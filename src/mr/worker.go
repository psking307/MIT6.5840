package mr

import "fmt"
import "log"
import "net/rpc"
import "hash/fnv"
import "encoding/json"
import "os"
import "sort"
import "time"


//
// Map functions return a slice of KeyValue.
//
type KeyValue struct {
	Key   string
	Value string
}

//
// use ihash(key) % NReduce to choose the reduce
// task number for each KeyValue emitted by Map.
//
func ihash(key string) int {
	h := fnv.New32a()
	h.Write([]byte(key))
	return int(h.Sum32() & 0x7fffffff)
}

// for sorting by key.
type byKey []KeyValue

func (a byKey) Len() int           { return len(a) }
func (a byKey) Swap(i, j int)      { a[i], a[j] = a[j], a[i] }
func (a byKey) Less(i, j int) bool { return a[i].Key < a[j].Key }

//
// main/mrworker.go calls this function.
//
// The worker loops: ask the coordinator for a task, execute it, report
// completion, and repeat. It exits when the coordinator tells it to
// (TaskTypeExit), or when it can no longer reach the coordinator — which
// means the coordinator has exited because the job is completely done.
//
func Worker(mapf func(string, string) []KeyValue,
	reducef func(string, []string) string) {

	for {
		args := RequestTaskArgs{WorkerPid: os.Getpid()}
		reply := RequestTaskReply{}
		if !call("Coordinator.RequestTask", &args, &reply) {
			// coordinator is gone => the job is finished; exit.
			return
		}

		switch reply.TaskType {
		case TaskTypeMap:
			doMapTask(reply.TaskId, reply.InputFile, reply.NReduce, mapf)
		case TaskTypeReduce:
			doReduceTask(reply.TaskId, reply.NMap, reducef)
		case TaskTypeWait:
			// nothing available right now (e.g. waiting for the last
			// map tasks); sleep briefly and ask again.
			time.Sleep(500 * time.Millisecond)
		case TaskTypeExit:
			return
		default:
			log.Fatalf("worker: unexpected task type %v", reply.TaskType)
		}
	}
}

//
// Execute one Map task: read the input file, apply the application's
// Map function, partition the emitted key/value pairs into nReduce
// buckets with ihash(key) % nReduce, and write bucket y to the
// intermediate file mr-<taskId>-<y>.
//
// Every output file is written to a temp file first and then atomically
// renamed. This guarantees that no other process ever observes a
// partially-written file, which matters when a task is re-executed
// (e.g. after its original worker crashed or was assumed dead).
//
func doMapTask(taskId int, inputFile string, nReduce int,
	mapf func(string, string) []KeyValue) {

	content, err := os.ReadFile(inputFile)
	if err != nil {
		// do not report completion; the coordinator will time this
		// task out and re-assign it.
		log.Printf("map task %v: cannot read %v (%v)", taskId, inputFile, err)
		return
	}

	kva := mapf(inputFile, string(content))

	// partition the intermediate key/value pairs by reduce task number
	buckets := make([][]KeyValue, nReduce)
	for _, kv := range kva {
		r := ihash(kv.Key) % nReduce
		buckets[r] = append(buckets[r], kv)
	}

	for r := 0; r < nReduce; r++ {
		oname := fmt.Sprintf("mr-%d-%d", taskId, r)
		tmp, err := os.CreateTemp(".", "mr-tmp-")
		if err != nil {
			log.Printf("map task %v: cannot create temp file (%v)", taskId, err)
			return
		}

		enc := json.NewEncoder(tmp)
		for _, kv := range buckets[r] {
			if err := enc.Encode(&kv); err != nil {
				log.Printf("map task %v: encode error (%v)", taskId, err)
				tmp.Close()
				os.Remove(tmp.Name())
				return
			}
		}
		if err := tmp.Close(); err != nil {
			log.Printf("map task %v: close error (%v)", taskId, err)
			os.Remove(tmp.Name())
			return
		}
		if err := os.Rename(tmp.Name(), oname); err != nil {
			log.Printf("map task %v: rename error (%v)", taskId, err)
			os.Remove(tmp.Name())
			return
		}
	}

	// tell the coordinator the task is done — only after all output
	// files have been atomically renamed into place.
	call("Coordinator.TaskDone",
		&TaskDoneArgs{TaskType: TaskTypeMap, TaskId: taskId},
		&TaskDoneReply{})
}

//
// Execute one Reduce task: read the intermediate files mr-<m>-<taskId>
// for every map task m, group the values by key, apply the application's
// Reduce function to each key, and write the result to mr-out-<taskId>,
// one "%v %v" line per Reduce invocation.
//
// Reduce tasks only start after every Map task has completed, so all
// intermediate files are guaranteed to exist. As with Map, the output
// is written to a temp file and atomically renamed, so a concurrently
// re-executed task can never leave a partial mr-out-X behind.
//
func doReduceTask(taskId int, nMap int,
	reducef func(string, []string) string) {

	// read this reduce task's slice of all map outputs
	intermediate := []KeyValue{}
	for m := 0; m < nMap; m++ {
		iname := fmt.Sprintf("mr-%d-%d", m, taskId)
		file, err := os.Open(iname)
		if err != nil {
			// should not happen (map phase is complete), but treat it
			// as a failed execution: the coordinator will re-assign.
			log.Printf("reduce task %v: cannot open %v (%v)", taskId, iname, err)
			return
		}
		dec := json.NewDecoder(file)
		for {
			var kv KeyValue
			if err := dec.Decode(&kv); err != nil {
				break
			}
			intermediate = append(intermediate, kv)
		}
		file.Close()
	}

	// sort by key so that all pairs with the same key are adjacent
	sort.Sort(byKey(intermediate))

	tmp, err := os.CreateTemp(".", "mr-tmp-")
	if err != nil {
		log.Printf("reduce task %v: cannot create temp file (%v)", taskId, err)
		return
	}

	// call Reduce once for each distinct key
	i := 0
	for i < len(intermediate) {
		j := i + 1
		for j < len(intermediate) && intermediate[j].Key == intermediate[i].Key {
			j++
		}
		values := []string{}
		for k := i; k < j; k++ {
			values = append(values, intermediate[k].Value)
		}
		output := reducef(intermediate[i].Key, values)

		// this is the correct format for each line of Reduce output.
		fmt.Fprintf(tmp, "%v %v\n", intermediate[i].Key, output)

		i = j
	}

	if err := tmp.Close(); err != nil {
		log.Printf("reduce task %v: close error (%v)", taskId, err)
		os.Remove(tmp.Name())
		return
	}
	oname := fmt.Sprintf("mr-out-%d", taskId)
	if err := os.Rename(tmp.Name(), oname); err != nil {
		log.Printf("reduce task %v: rename error (%v)", taskId, err)
		os.Remove(tmp.Name())
		return
	}

	call("Coordinator.TaskDone",
		&TaskDoneArgs{TaskType: TaskTypeReduce, TaskId: taskId},
		&TaskDoneReply{})
}

//
// send an RPC request to the coordinator, wait for the response.
// usually returns true.
// returns false if something goes wrong.
//
func call(rpcname string, args interface{}, reply interface{}) bool {
	// c, err := rpc.DialHTTP("tcp", "127.0.0.1"+":1234")
	sockname := coordinatorSock()
	c, err := rpc.DialHTTP("unix", sockname)
	if err != nil {
		// the coordinator is not accepting connections any more,
		// i.e. it has exited because the job is done.
		return false
	}
	defer c.Close()

	err = c.Call(rpcname, args, reply)
	if err == nil {
		return true
	}

	fmt.Println(err)
	return false
}
