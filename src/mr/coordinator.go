package mr

import (
	"log"
	"net"
	"net/http"
	"net/rpc"
	"os"
	"sync"
	"time"
)

const (
	TaskIdle       = 0
	TaskInProgress = 1
	TaskCompleted  = 2
)

const TaskTimeout = 10 * time.Second

type Task struct {
	TaskType  int
	TaskId    int
	Status    int
	WorkerId  int
	StartTime time.Time
	InputFile string // For map tasks
}

type Coordinator struct {
	mu          sync.Mutex
	mapTasks    []Task
	reduceTasks []Task
	nReduce     int
	nMap        int
	mapDone     bool
	reduceDone  bool
	allDone     bool
}

func (c *Coordinator) RequestTask(args *TaskRequest, reply *TaskResponse) error {
	c.mu.Lock()
	defer c.mu.Unlock()

	c.checkTimeouts()

	if c.allDone {
		reply.TaskType = ExitTask
		return nil
	}

	if !c.mapDone {
		for i := 0; i < c.nMap; i++ {
			if c.mapTasks[i].Status == TaskIdle {
				c.mapTasks[i].Status = TaskInProgress
				c.mapTasks[i].WorkerId = args.WorkerId
				c.mapTasks[i].StartTime = time.Now()

				reply.TaskType = MapTask
				reply.TaskId = i
				reply.MapFile = c.mapTasks[i].InputFile
				reply.NReduce = c.nReduce
				reply.NMap = c.nMap
				return nil
			}
		}

		reply.TaskType = WaitTask
		return nil
	}

	if c.mapDone && !c.reduceDone {
		for i := 0; i < c.nReduce; i++ {
			if c.reduceTasks[i].Status == TaskIdle {
				c.reduceTasks[i].Status = TaskInProgress
				c.reduceTasks[i].WorkerId = args.WorkerId
				c.reduceTasks[i].StartTime = time.Now()

				reply.TaskType = ReduceTask
				reply.TaskId = i
				reply.ReduceTaskId = i
				reply.NReduce = c.nReduce
				reply.NMap = c.nMap
				return nil
			}
		}

		reply.TaskType = WaitTask
		return nil
	}

	reply.TaskType = ExitTask
	return nil
}

func (c *Coordinator) CompleteTask(args *TaskCompleteRequest, reply *TaskCompleteResponse) error {
	c.mu.Lock()
	defer c.mu.Unlock()

	taskId := args.TaskId

	if args.TaskType == MapTask {
		if taskId >= 0 && taskId < c.nMap && c.mapTasks[taskId].Status == TaskInProgress {
			c.mapTasks[taskId].Status = TaskCompleted
			c.checkMapDone()
		}
	} else if args.TaskType == ReduceTask {
		if taskId >= 0 && taskId < c.nReduce && c.reduceTasks[taskId].Status == TaskInProgress {
			c.reduceTasks[taskId].Status = TaskCompleted
			c.checkReduceDone()
		}
	}

	return nil
}

func (c *Coordinator) checkMapDone() {
	for i := 0; i < c.nMap; i++ {
		if c.mapTasks[i].Status != TaskCompleted {
			return
		}
	}
	c.mapDone = true
}

func (c *Coordinator) checkReduceDone() {
	for i := 0; i < c.nReduce; i++ {
		if c.reduceTasks[i].Status != TaskCompleted {
			return
		}
	}
	c.reduceDone = true
	c.allDone = true
}

func (c *Coordinator) checkTimeouts() {
	now := time.Now()

	if !c.mapDone {
		for i := 0; i < c.nMap; i++ {
			if c.mapTasks[i].Status == TaskInProgress &&
				now.Sub(c.mapTasks[i].StartTime) > TaskTimeout {
				c.mapTasks[i].Status = TaskIdle
				c.mapTasks[i].WorkerId = -1
			}
		}
	}

	if c.mapDone && !c.reduceDone {
		for i := 0; i < c.nReduce; i++ {
			if c.reduceTasks[i].Status == TaskInProgress &&
				now.Sub(c.reduceTasks[i].StartTime) > TaskTimeout {
				c.reduceTasks[i].Status = TaskIdle
				c.reduceTasks[i].WorkerId = -1
			}
		}
	}
}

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

func (c *Coordinator) Done() bool {
	c.mu.Lock()
	defer c.mu.Unlock()

	return c.allDone
}

func MakeCoordinator(files []string, nReduce int) *Coordinator {
	c := Coordinator{
		nReduce:    nReduce,
		nMap:       len(files),
		mapDone:    false,
		reduceDone: false,
		allDone:    false,
	}

	c.mapTasks = make([]Task, len(files))
	for i, file := range files {
		c.mapTasks[i] = Task{
			TaskType:  MapTask,
			TaskId:    i,
			Status:    TaskIdle,
			WorkerId:  -1,
			InputFile: file,
		}
	}

	c.reduceTasks = make([]Task, nReduce)
	for i := 0; i < nReduce; i++ {
		c.reduceTasks[i] = Task{
			TaskType: ReduceTask,
			TaskId:   i,
			Status:   TaskIdle,
			WorkerId: -1,
		}
	}

	c.server()
	return &c
}
