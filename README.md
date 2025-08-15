# MIT 6.5840 MapReduce Lab

A distributed MapReduce implementation in Go, inspired by the original [MapReduce paper](https://pdos.csail.mit.edu/6.824/papers/mapreduce.pdf) by Google. This project implements a fault-tolerant distributed system for processing large datasets across multiple worker processes.

This lab is part of the [MIT 6.5840 Distributed Systems course](https://pdos.csail.mit.edu/6.824/general.html).

## Overview

This MapReduce system consists of:

- **Coordinator**: Distributes tasks and manages worker coordination
- **Workers**: Execute map and reduce tasks in parallel
- **Applications**: Pluggable map/reduce functions (word count, text indexer, etc.)

The system handles worker failures gracefully and ensures all tasks complete successfully through automatic task reassignment.

## Architecture

```
┌─────────────────┐    RPC    ┌─────────────────┐
│   Coordinator   │◄─────────►│     Worker 1    │
│                 │           │                 │
│ - Task Queue    │           │ - Map Tasks     │
│ - Worker Track  │    RPC    │ - Reduce Tasks  │
│ - Fault Detect  │◄─────────►│ - File I/O      │
└─────────────────┘           └─────────────────┘
         │                             │
         │ RPC                         │
         ▼                             │
┌─────────────────┐                    │
│     Worker 2    │                    │
│                 │                    │
│ - Map Tasks     │◄───────────────────┘
│ - Reduce Tasks  │     Shared Files
│ - File I/O      │   (mr-X-Y, mr-out-*)
└─────────────────┘
```

## Features

- **Fault Tolerance**: Automatically detects and reassigns failed tasks
- **Parallelism**: Concurrent execution of map and reduce tasks
- **Scalability**: Support for multiple worker processes
- **Pluggable Applications**: Easy to add new MapReduce applications
- **Atomic Operations**: Crash-safe file operations using temporary files
- **Task Coordination**: Ensures map phase completes before reduce phase

## Prerequisites

- Go 1.17 or later
- Unix-like environment (Linux, macOS)
- Git (for cloning the repository)

## Setup

1. **Clone the repository:**

   ```bash
   git clone https://github.com/Mohab96/distributed-mapreduce.git
   cd distributed-mapreduce
   ```

2. **Initialize Go module:**

   ```bash
   go mod init distributed-mapreduce
   ```

3. **Navigate to the source directory:**

   ```bash
   cd src/main
   ```

4. **Build the required plugins:**
   ```bash
   go build -buildmode=plugin ../mrapps/wc.go
   go build -buildmode=plugin ../mrapps/indexer.go
   go build -buildmode=plugin ../mrapps/crash.go
   ```

## Usage

### Basic Word Count Example

1. **Start the coordinator:**

   ```bash
   rm mr-out*
   go run mrcoordinator.go pg-*.txt
   ```

2. **Start workers** (in separate terminals):

   ```bash
   go run mrworker.go wc.so
   go run mrworker.go wc.so  # Add more workers for parallelism
   ```

3. **View results:**
   ```bash
   cat mr-out-* | sort | more
   ```

### Sequential Version (for comparison)

```bash
go run mrsequential.go wc.so pg*.txt
more mr-out-0
```

### Available Applications

- **Word Count** (`wc.so`): Counts word occurrences in text files
- **Text Indexer** (`indexer.so`): Creates an inverted index of words to documents
- **Crash Test** (`crash.so`): Randomly crashes to test fault tolerance

## Testing

### Run All Tests

```bash
bash test-mr.sh
```

Expected output:

```
*** Starting wc test.
--- wc test: PASS
*** Starting indexer test.
--- indexer test: PASS
*** Starting map parallelism test.
--- map parallelism test: PASS
*** Starting reduce parallelism test.
--- reduce parallelism test: PASS
*** Starting job count test.
--- job count test: PASS
*** Starting early exit test.
--- early exit test: PASS
*** Starting crash test.
--- crash test: PASS
*** PASSED ALL TESTS
```

### Test with Race Detection

```bash
go run -race mrcoordinator.go pg-*.txt &
go run -race mrworker.go wc.so
```

### Stress Testing

```bash
bash test-mr-many.sh 10  # Run tests 10 times
```

### Individual Test Components

| Test                      | Description                          |
| ------------------------- | ------------------------------------ |
| `wc test`                 | Basic word count functionality       |
| `indexer test`            | Text indexing application            |
| `map parallelism test`    | Verifies concurrent map execution    |
| `reduce parallelism test` | Verifies concurrent reduce execution |
| `job count test`          | Validates correct number of jobs     |
| `early exit test`         | Tests coordinator shutdown           |
| `crash test`              | Tests worker failure recovery        |

## Implementation Details

### Task Distribution Strategy

1. All map tasks must complete before reduce tasks begin
2. Reduce tasks can run in parallel after map phase
3. First-available scheduling with timeout recovery
4. 10-second timeout for task reassignment

### File Management

- **Intermediate Files**: `mr-X-Y` format (X=map task, Y=reduce task)
- **Output Files**: `mr-out-X` format (X=reduce task number)
- **Atomic Operations**: Use temporary files + rename for crash safety

### RPC Interface

```go
// Worker requests task from coordinator
type TaskRequest struct {
    WorkerId int
}

type TaskResponse struct {
    TaskType     int    // MapTask, ReduceTask, WaitTask, ExitTask
    TaskId       int
    MapFile      string // Input file for map tasks
    NReduce      int    // Number of reduce tasks
    NMap         int    // Number of map tasks
    ReduceTaskId int    // Which reduce task to execute
}
```

### State Management

```go
const (
    TaskIdle       = 0  // Task available for assignment
    TaskInProgress = 1  // Task currently being executed
    TaskCompleted  = 2  // Task finished successfully
)
```
