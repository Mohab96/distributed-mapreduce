package mr

import (
	"os"
	"strconv"
)

// Task types
const (
	MapTask    = 1
	ReduceTask = 2
	WaitTask   = 3
	ExitTask   = 4
)

// Task request from worker to coordinator
type TaskRequest struct {
	WorkerId int
}

// Task response from coordinator to worker
type TaskResponse struct {
	TaskType     int
	TaskId       int
	MapFile      string
	NReduce      int
	NMap         int
	ReduceTaskId int
}

// Task completion notification from worker to coordinator
type TaskCompleteRequest struct {
	TaskType int
	TaskId   int
	WorkerId int
}

type TaskCompleteResponse struct {
	// Empty for now
}

func coordinatorSock() string {
	s := "/var/tmp/5840-mr-"
	s += strconv.Itoa(os.Getuid())
	return s
}
