package mapreduce

import (
	"fmt"
	"mapreduce/common/constants"
	"mapreduce/common/models"
	"mapreduce/common/rpc"
	"mapreduce/utils"
	"net"
	"net/http"
	netrpc "net/rpc"
	"os"
	"strings"
	"time"
)

type Worker struct {
	ServerAddress string
	mapf          func(string, string) []models.KeyValue
	reducef       func(string, []string) string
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

func (worker *Worker) ServeRpc() error {
	netrpc.Register(worker)
	netrpc.HandleHTTP()
	socketName := fmt.Sprintf("%d.sock", utils.ToHash(worker.ServerAddress))
	os.Remove(socketName)
	listener, err := net.Listen("unix", socketName)
	if err != nil {
		fmt.Printf("Error starting listener: %v\n", err)
		return err
	}

	go http.Serve(listener, nil)
	return nil
}

func (worker *Worker) RequestTask() error {
	for {
		task, jobStatus, err := worker.doRequestTask()
		if err != nil {
			fmt.Printf("Error requesting task: %v\n", err)
			time.Sleep(constants.TaskRequestInterval)
			continue
		}

		// stop requesting if coordinatr has all work done
		if jobStatus == models.Completed {
			break
		}

		if task == nil {
			fmt.Printf("Did not receive task. Requesting again, Job Status: %s", jobStatus.ToString())
			time.Sleep(constants.TaskRequestInterval)
			continue
		}

		fmt.Printf("Received task: %s", task.ToString())
		worker.doHandleTask(task)
		time.Sleep(constants.TaskRequestInterval)
	}

	return nil
}

// RPC method to handle file read requests
func (worker *Worker) ReadFile(args *rpc.FileIORequestArgs, reply *rpc.FileIOResponse) error {
	if !strings.EqualFold(args.ServerAddress, worker.ServerAddress) {
		return fmt.Errorf("Invalid address %s in file IO request", args.ServerAddress)
	}

	content, err := utils.ReadFiles(&args.FileIOParams)
	if err != nil {
		return fmt.Errorf("Error reading file %s: %v", args.FileIOParams, err)
	}

	if len(content) == 0 {
		return fmt.Errorf("No files matched %s", args.FileIOParams.ToString())
	}

	reply.ServerAddress = worker.ServerAddress
	reply.ClientAddress = args.ClientAddress
	reply.Content = content
	reply.RespondedAtUtc = time.Now().UTC()
	return nil
}

// RPC method to respond to heartbeat pings from the coordinator
func (worker *Worker) HeartBeat(args *rpc.HeartBeatRequestArgs, reply *rpc.HeartBeatResponse) error {
	if !strings.EqualFold(args.ServerAddress, worker.ServerAddress) {
		return fmt.Errorf("Invalid address %s in heartbeat request", args.ServerAddress)
	}

	reply.ServerAddress = worker.ServerAddress
	reply.ClientAddress = args.ClientAddress
	reply.RespondedAtUtc = time.Now().UTC()
	return nil
}

func Start(id int,
	mapf func(string, string) []models.KeyValue,
	reducef func(string, []string) string) <-chan error {
	worker := Worker{
		ServerAddress: fmt.Sprintf("%s-%d", constants.WorkerAddressPrefix, id),
		mapf:          mapf,
		reducef:       reducef,
	}

	// channel to pipe errs
	done := make(chan error, 1)
	err := worker.ServeRpc()
	if err != nil {
		done <- fmt.Errorf("%s: Failed to start RPC listener: %v", worker.ServerAddress, err)
		return done
	}

	go func() {
		// request task until completion
		done <- worker.RequestTask()
	}()

	return done
}

func (worker *Worker) doRequestTask() (task *models.MapReduceTask, jobStatus models.State, err error) {
	socketName := fmt.Sprintf("%d.sock", utils.ToHash(constants.CoordinatorAddress))
	client, err := netrpc.DialHTTP("unix", socketName)
	if err != nil {
		return nil, models.InProgress, fmt.Errorf("Failed to connect to coordinator at %s: %v", worker.ServerAddress, err)
	}

	args := rpc.TaskRequestArgs{
		ClientAddress:  worker.ServerAddress,
		ServerAddress:  constants.CoordinatorAddress, // request from coordinator
		RequestedAtUtc: time.Now().UTC(),
	}

	reply := rpc.TaskRequestResponse{
		ClientAddress: worker.ServerAddress,
	}

	call := client.Go("Coordinator.DispatchTask", &args, &reply, nil)
	defer client.Close()

	select {
	case <-call.Done:
		if call.Error != nil {
			return nil, models.InProgress, fmt.Errorf("Failed to receive task from coordinator: %v", call.Error)
		}

		status := reply.JobStatus

		if !strings.EqualFold(reply.ServerAddress, constants.CoordinatorAddress) {
			return nil, models.InProgress, fmt.Errorf("Response from invalid server: %s", reply.ServerAddress)
		}

		if reply.MapReduceTask == nil {
			fmt.Printf("Coordinator returned no task")
			return nil, status, nil
		}

		if !strings.EqualFold(reply.MapReduceTask.WorkerAddress, worker.ServerAddress) {
			return nil, status, fmt.Errorf("Invalid address for task.: %s", reply.MapReduceTask.ToString())
		}

		return reply.MapReduceTask, status, nil
	case <-time.After(constants.TaskRequestTimeout):
		return nil, models.InProgress, fmt.Errorf("Timed out while waiting for task from coordinator")
	}
}

func (worker *Worker) doHandleTask(task *models.MapReduceTask) error {
	switch task.Type {
	case models.Map:
		// stub for map tasks
		return nil
	case models.Reduce:
		// stub for reduce tasks
		return nil
	default:
		return fmt.Errorf("%s: Invalid task type %s", worker.ServerAddress, task.Type.ToString())
	}
}

func (worker *Worker) doRemoteFileRead(ioParam *models.FileIOParams) (map[string]string, error) {
	socketName := fmt.Sprintf("%d.sock", utils.ToHash(ioParam.ServerAddress))
	client, err := netrpc.DialHTTP("unix", socketName)

	if err != nil {
		return nil, fmt.Errorf("Failed to dial remote server %s: %v", socketName, err)
	}

	args := rpc.FileIORequestArgs{
		ClientAddress: worker.ServerAddress,
		ServerAddress: ioParam.ServerAddress,
		FileIOParams:  *ioParam,
	}

	reply := rpc.FileIOResponse{
		ClientAddress: constants.CoordinatorAddress,
	}

	methodPrefix := "Coordinator"
	if strings.HasPrefix(ioParam.ServerAddress, constants.WorkerAddressPrefix) {
		methodPrefix = "Worker"
	}
	call := client.Go(fmt.Sprintf("%s.ReadFile", methodPrefix), &args, &reply, nil)
	defer client.Close()

	select {
	case <-call.Done:
		// RPC call completed successfully
		if call.Error != nil {
			return nil, fmt.Errorf("Failed to read remote file(s) %s: %v", ioParam.ToString(), call.Error)
		}

		if !strings.EqualFold(reply.ServerAddress, ioParam.ServerAddress) {
			return nil, fmt.Errorf("Response from invalid server: %s", reply.ServerAddress)
		}

		return reply.Content, nil
	case <-time.After(constants.FileIOTimeout):
		// Timeout occurred
		return nil, fmt.Errorf("Timeout waiting for file read response from worker %s", ioParam.ServerAddress)
	}
}

func (worker *Worker) doCompleteTask(task *models.MapReduceTask, status models.State, ioParams []models.FileIOParams) error {
	socketName := fmt.Sprintf("%d.sock", utils.ToHash(constants.CoordinatorAddress))
	client, err := netrpc.DialHTTP("unix", socketName)

	if err != nil {
		return fmt.Errorf("Failed to dial remote server %s: %v", socketName, err)
	}

	args := rpc.TaskCompletionRequestArgs{
		ClientAddress:         worker.ServerAddress,
		ServerAddress:         constants.CoordinatorAddress,
		TaskId:                task.Id,
		Type:                  task.Type,
		Status:                status,
		OutFilesRequestParams: ioParams,
		RequestedAtUtc:        time.Now().UTC(),
	}

	reply := rpc.TaskCompletionResponse{
		ClientAddress: worker.ServerAddress,
	}

	call := client.Go("Coordinator.CompleteTask", &args, &reply, nil)
	defer client.Close()

	select {
	case <-call.Done:
		if call.Error != nil {
			return fmt.Errorf("Failed to complete task %s: %v", task.ToString(), call.Error)
		}

		if !strings.EqualFold(reply.ServerAddress, constants.CoordinatorAddress) {
			return fmt.Errorf("Response from invalid server: %s", reply.ServerAddress)
		}

		if !strings.EqualFold(reply.TaskId, task.Id) {
			return fmt.Errorf("Received response for invalid task: %s", reply.TaskId)
		}

		return nil
	case <-time.After(constants.CompleteTaskTimeout):
		return fmt.Errorf("Timed out waiting for coordinator to complete task %s", task.ToString())
	}
}

// To-do
// [] implement worker rpc server
// [] implement worker task handler
// [] impl send rpc request helper
// [] im
