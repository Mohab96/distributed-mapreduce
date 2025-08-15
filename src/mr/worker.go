package mr

import (
	"encoding/json"
	"fmt"
	"hash/fnv"
	"io/ioutil"
	"log"
	"net/rpc"
	"os"
	"sort"
	"strconv"
	"time"
)

type KeyValue struct {
	Key   string
	Value string
}

type ByKey []KeyValue

func (a ByKey) Len() int           { return len(a) }
func (a ByKey) Swap(i, j int)      { a[i], a[j] = a[j], a[i] }
func (a ByKey) Less(i, j int) bool { return a[i].Key < a[j].Key }

// use ihash(key) % NReduce to choose the reduce
// task number for each KeyValue emitted by Map.
func ihash(key string) int {
	h := fnv.New32a()
	h.Write([]byte(key))
	return int(h.Sum32() & 0x7fffffff)
}

func Worker(mapf func(string, string) []KeyValue, reducef func(string, []string) string) {
	workerId := os.Getpid() // Use process ID as worker ID

	for {
		// Request a task from coordinator
		taskReq := TaskRequest{WorkerId: workerId}
		taskReply := TaskResponse{}

		ok := call("Coordinator.RequestTask", &taskReq, &taskReply)
		if !ok {
			// If we can't contact coordinator, assume it's done and exit
			break
		}

		switch taskReply.TaskType {
		case MapTask:
			doMapTask(&taskReply, mapf)
		case ReduceTask:
			doReduceTask(&taskReply, reducef)
		case WaitTask:
			time.Sleep(time.Second)
			continue
		case ExitTask:
			return
		}

		// Report task completion
		completeReq := TaskCompleteRequest{
			TaskType: taskReply.TaskType,
			TaskId:   taskReply.TaskId,
			WorkerId: workerId,
		}
		completeReply := TaskCompleteResponse{}
		call("Coordinator.CompleteTask", &completeReq, &completeReply)
	}
}

func doMapTask(task *TaskResponse, mapf func(string, string) []KeyValue) {
	filename := task.MapFile
	file, err := os.Open(filename)
	if err != nil {
		log.Fatalf("cannot open %v", filename)
	}

	content, err := ioutil.ReadAll(file)
	if err != nil {
		log.Fatalf("cannot read %v", filename)
	}

	file.Close()

	kva := mapf(filename, string(content))

	intermediates := make([][]KeyValue, task.NReduce)
	for _, kv := range kva {
		r := ihash(kv.Key) % task.NReduce
		intermediates[r] = append(intermediates[r], kv)
	}

	for r := 0; r < task.NReduce; r++ {
		oname := intermediateFilename(task.TaskId, r)
		ofile, err := ioutil.TempFile("", "mr-tmp-*")
		if err != nil {
			log.Fatalf("cannot create temp file")
		}

		enc := json.NewEncoder(ofile)
		for _, kv := range intermediates[r] {
			err := enc.Encode(&kv)
			if err != nil {
				log.Fatalf("cannot encode json")
			}
		}
		ofile.Close()

		err = os.Rename(ofile.Name(), oname)
		if err != nil {
			log.Fatalf("cannot rename temp file")
		}
	}
}

func doReduceTask(task *TaskResponse, reducef func(string, []string) string) {
	var kva []KeyValue
	for m := 0; m < task.NMap; m++ {
		iname := intermediateFilename(m, task.ReduceTaskId)
		file, err := os.Open(iname)
		if err != nil {
			continue // File might not exist if map task produced no output for this reduce partition
		}
		dec := json.NewDecoder(file)
		for {
			var kv KeyValue
			if err := dec.Decode(&kv); err != nil {
				break
			}
			kva = append(kva, kv)
		}
		file.Close()
	}

	sort.Sort(ByKey(kva))

	oname := "mr-out-" + strconv.Itoa(task.ReduceTaskId)
	ofile, err := ioutil.TempFile("", "mr-out-tmp-*")
	if err != nil {
		log.Fatalf("cannot create temp file")
	}

	i := 0
	for i < len(kva) {
		j := i + 1
		for j < len(kva) && kva[j].Key == kva[i].Key {
			j++
		}
		values := []string{}
		for k := i; k < j; k++ {
			values = append(values, kva[k].Value)
		}
		output := reducef(kva[i].Key, values)

		fmt.Fprintf(ofile, "%v %v\n", kva[i].Key, output)

		i = j
	}

	ofile.Close()
	err = os.Rename(ofile.Name(), oname)
	if err != nil {
		log.Fatalf("cannot rename temp file")
	}
}

func intermediateFilename(mapTask, reduceTask int) string {
	return fmt.Sprintf("mr-%d-%d", mapTask, reduceTask)
}

// send an RPC request to the coordinator, wait for the response.
// usually returns true.
// returns false if something goes wrong.
func call(rpcname string, args interface{}, reply interface{}) bool {
	// c, err := rpc.DialHTTP("tcp", "127.0.0.1"+":1234")
	sockname := coordinatorSock()
	c, err := rpc.DialHTTP("unix", sockname)
	if err != nil {
		log.Fatal("dialing:", err)
	}
	defer c.Close()

	err = c.Call(rpcname, args, reply)
	if err == nil {
		return true
	}

	fmt.Println(err)
	return false
}
