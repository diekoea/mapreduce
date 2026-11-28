package mapreduce

import (
	"fmt"
	"mapreduce/common/rpc"
)

type Worker struct {
	Id string
}

// for a map task
// - read input file content from ... (rpc)
// - write result to temp file on disk
// - return intermediate file name to coordinator

// for a reduce task
// - read from worker disk (rpc)
// - write to temp file on disk
// - return state to coordinator
// - rename temp file atomically to final output file name

// rpc handler for reading file content from a worker
func (worker *Worker) ReadFile(args *rpc.FileIORequestArgs, reply *rpc.FileIOResponse) error {

	return fmt.Errorf("Failed")
}

func (w *Worker) StartTaskHandler() {
	for { // may be kill with a flag
		// request job w retry
		// process job
		// read file rpc call (map -> coordinator, reduce -> worker)
		// do stuff

		// report to coordinator
	}
}


func (w *Worker) ServeRpc() {
	// init sock with derivable port
}

func (w *Worker) ShutDown() {
}

func InitWorker() *Worker {
	worker := &Worker{}

	// request job
	// process task
	// ...
	go worker.StartTaskHandler()
	return worker
}

// To-do
// [] implement worker rpc server
// [] implement worker task handler
// [] impl send rpc request helper
// [] im