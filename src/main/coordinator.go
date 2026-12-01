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
	"strconv"
	"strings"
	"sync"
	"time"
)

type Coordinator struct {
	mutex         sync.Mutex
	ServerAddress string
	mTasks        []*models.MapReduceTask
	rTasks        []*models.MapReduceTask
}

func (coordinator *Coordinator) Done() bool {
	coordinator.mutex.Lock()
	defer coordinator.mutex.Unlock()

	return coordinator.done()
}

func (coordinator *Coordinator) ServeRpc() error {
	netrpc.Register(coordinator)
	netrpc.HandleHTTP()
	socketName := fmt.Sprintf("%d.sock", utils.ToHash(coordinator.ServerAddress))
	os.Remove(socketName)
	listener, err := net.Listen("unix", socketName)
	if err != nil {
		fmt.Printf("Error starting listener: %v\n", err)
		return err
	}

	go http.Serve(listener, nil)
	return nil
}

func (coordinator *Coordinator) FaultCheck() error {
	for {
		coordinator.mutex.Lock()

		// break if all tasks are completed
		if coordinator.done() {
			coordinator.mutex.Unlock()
			break
		}

		// track unique workers
		workerAddresses := make(map[string]struct{})

		for _, task := range coordinator.mTasks {
			workerAddresses[task.WorkerAddress] = struct{}{}
		}

		for _, task := range coordinator.rTasks {
			workerAddresses[task.WorkerAddress] = struct{}{}
		}

		for workerAddress := range workerAddresses {
			if len(workerAddress) == 0 {
				continue
			}

			err := coordinator.doFaultCheck(workerAddress)
			if err != nil {
				fmt.Printf("Worker %s is unhealthy: %v\n", workerAddress, err)
				// mark map tasks assigned to that worker as idle
				for _, task := range coordinator.mTasks {
					if strings.EqualFold(task.WorkerAddress, workerAddress) {
						task.State = models.Idle
						task.WorkerAddress = ""
					}
				}

				// 1) retry only pending reduce tasks
				// 2) cleanup file input params for pending reduce tasks that
				//  depend on results from the failed worker
				for _, task := range coordinator.rTasks {
					if task.State.IsPending() {
						for key, fileIOParams := range task.FileInputParams {
							if strings.EqualFold(fileIOParams.ServerAddress, workerAddress) {
								delete(task.FileInputParams, key)
							}
						}

						if strings.EqualFold(task.WorkerAddress, workerAddress) {
							task.State = models.Idle
							task.WorkerAddress = ""
						}
					}
				}
			} else {
				fmt.Printf("Worker %s is healthy\n", workerAddress)
			}
		}

		coordinator.mutex.Unlock()
		time.Sleep(constants.FaultCheckInterval)
	}

	return nil
}

// RPC method to handle file read requests from workers
func (coordinator *Coordinator) ReadFile(args *rpc.FileIORequestArgs, reply *rpc.FileIOResponse) error {
	if !strings.EqualFold(args.ServerAddress, coordinator.ServerAddress) {
		return fmt.Errorf("Invalid address %s in file IO request", args.ServerAddress)
	}

	content, err := utils.ReadFiles(&args.FileIOParams)
	if err != nil {
		return fmt.Errorf("Error reading file %s: %v", args.FileIOParams, err)
	}

	if len(content) == 0 {
		return fmt.Errorf("No files matched %s", args.FileIOParams.ToString())
	}

	reply.ServerAddress = coordinator.ServerAddress
	reply.ClientAddress = args.ClientAddress
	reply.Content = content
	reply.RespondedAtUtc = time.Now().UTC()
	return nil
}

// RPC method to dispatch tasks to workers
func (coordinator *Coordinator) DispatchTask(args *rpc.TaskRequestArgs, reply *rpc.TaskRequestResponse) error {
	if !strings.EqualFold(args.ServerAddress, coordinator.ServerAddress) {
		return fmt.Errorf("Invalid address %s in task request", args.ServerAddress)
	}

	var utcNow = time.Now().UTC()
	var dispatchedTask *models.MapReduceTask = nil

	coordinator.mutex.Lock()
	defer coordinator.mutex.Unlock()

	if coordinator.done() {
		reply.JobStatus = models.Completed
	} else {
		reply.JobStatus = models.InProgress
		task, err := coordinator.doDispatchTask(args.ClientAddress, utcNow)
		if err != nil {
			return fmt.Errorf("Error dispatching task: %v", err)
		}

		dispatchedTask = task
	}

	reply.ServerAddress = coordinator.ServerAddress
	reply.ClientAddress = args.ClientAddress
	reply.RespondedAtUtc = time.Now().UTC()
	// null if no tasks available for dispatch
	reply.MapReduceTask = dispatchedTask
	return nil
}

// RPC handler for task completion from workers
func (coordinator *Coordinator) CompleteTask(args *rpc.TaskCompletionRequestArgs, reply *rpc.TaskCompletionResponse) error {
	if !strings.EqualFold(args.ServerAddress, coordinator.ServerAddress) {
		return fmt.Errorf("Invalid address %s in complete task", args.ServerAddress)
	}

	coordinator.mutex.Lock()
	defer coordinator.mutex.Unlock()

	if len(args.OutFilesRequestParams) == 0 {
		return fmt.Errorf("No output files provided for task %s", args.TaskId)
	}

	completedTask, err := coordinator.doCompleteTask(
		args.ClientAddress,
		args.TaskId,
		args.Type,
		args.Status,
		args.OutFilesRequestParams)
	if err != nil {
		return fmt.Errorf("Error completing task: %v", err)
	}

	if coordinator.done() {
		reply.JobStatus = models.Completed
	} else {
		reply.JobStatus = models.InProgress
	}

	reply.ServerAddress = coordinator.ServerAddress
	reply.ClientAddress = args.ClientAddress
	reply.TaskId = completedTask.Id
	reply.RespondedAtUtc = time.Now().UTC()
	return nil
}

func InitCoordinator(mrSpec *models.MapReduceSpec) (*Coordinator, error) {
	coordinator := Coordinator{
		ServerAddress: constants.CoordinatorAddress,
	}

	if !mrSpec.IsValid() {
		return nil, fmt.Errorf("Invalid spec :(")
	}

	err := coordinator.doLoadInput(mrSpec.Input, mrSpec.NMachines)
	if err != nil {
		return nil, fmt.Errorf("Failed to load input: %v", err)
	}

	// init map tasks
	for i := 0; i < mrSpec.NMachines; i++ {
		mapIOParam := models.FileIOParams{
			ServerAddress: coordinator.ServerAddress,
			FileBaseDir:   constants.CoordinatorInDir,
			FilePattern:   fmt.Sprintf("%s-%d", constants.MapTaskInFileNamePrefix, i),
			FileFormat:    constants.TextFileExtension,
		}

		task := models.MapReduceTask{
			Id:    fmt.Sprintf("%s-%d", constants.MapTaskIdPrefix, i),
			Type:  models.Map,
			State: models.Idle,
			FileInputParams: map[int]models.FileIOParams{
				0: mapIOParam,
			},
			NPartitions:  mrSpec.Output.NTasks,
			CreatedAtUtc: time.Now().UTC(),
		}
		coordinator.mTasks = append(coordinator.mTasks, &task)
	}

	// init reduce tasks
	for i := 0; i < mrSpec.Output.NTasks; i++ {
		task := models.MapReduceTask{
			Id:              fmt.Sprintf("%s-%d", constants.ReduceTaskIdPrefix, i),
			Type:            models.Reduce,
			State:           models.Idle,
			FileInputParams: make(map[int]models.FileIOParams),
			CreatedAtUtc:    time.Now().UTC(),
		}
		coordinator.rTasks = append(coordinator.rTasks, &task)
	}

	// start rpc server
	err = coordinator.ServeRpc()
	if err != nil {
		return nil, fmt.Errorf("%s: Failed to start RPC listener: %v", coordinator.ServerAddress, err)
	}

	// fault check  and dispatch tasks if any worker is unhealthy
	go coordinator.FaultCheck()

	return &coordinator, nil
}

func (coordinator *Coordinator) done() bool {
	// return early if any map task is pending
	for _, task := range coordinator.mTasks {
		if task.State.IsPending() {
			return false
		}
	}

	for _, task := range coordinator.rTasks {
		if task.State.IsPending() {
			return false
		}
	}

	return true
}

func (coordinator *Coordinator) doLoadInput(mrInput *models.MapReduceInput, nMachines int) error {
	ioParam := models.FileIOParams{
		FileBaseDir: mrInput.FileBaseDir,
		FilePattern: mrInput.FilePattern,
		FileFormat:  mrInput.FileFormat,
	}

	content, err := utils.ReadFiles(&ioParam)
	if err != nil {
		return fmt.Errorf("Failed to read input files: %v", err)
	}

	if len(content) == 0 {
		return fmt.Errorf("No input files found for pattern %s in base dir %s", ioParam.FilePattern, ioParam.FileBaseDir)
	}

	//split into n partitions
	partitionedContent := utils.PartitionContent(content, nMachines)
	ioParam = models.FileIOParams{
		FileBaseDir: constants.CoordinatorInDir,
	}

	_, err = utils.WriteFiles(&ioParam, partitionedContent)
	if err != nil {
		return fmt.Errorf("Failed to write partitioned input files: %v", err)
	}

	return nil
}

func (coordinator *Coordinator) doDispatchTask(clientAddress string, utcNow time.Time) (*models.MapReduceTask, error) {
	mapTasksCompleted := true
	for _, task := range coordinator.mTasks {
		if task.TryDispatch(clientAddress, utcNow) {
			return task.Clone(), nil
		} else {
			mapTasksCompleted = mapTasksCompleted && task.State == models.Completed
		}
	}

	// dispatch reduce tasks only if all map tasks are completed
	if mapTasksCompleted {
		for _, task := range coordinator.rTasks {
			if task.TryDispatch(clientAddress, utcNow) {
				return task.Clone(), nil
			}
		}
	}

	return nil, nil
}

func (coordinator *Coordinator) doCompleteTask(
	workerAddress string,
	taskId string,
	_type models.Type,
	status models.State,
	outFilesRequestParams []models.FileIOParams) (*models.MapReduceTask, error) {
	var completedTask *models.MapReduceTask = nil
	switch _type {
	case models.Map:
		for _, task := range coordinator.mTasks {
			if strings.EqualFold(task.Id, taskId) {
				if !strings.EqualFold(task.WorkerAddress, workerAddress) {
					return nil, fmt.Errorf("Worker %s is not assigned to task %s", workerAddress, taskId)
				}

				completedTask = task
				break
			}
		}

		if completedTask == nil {
			return nil, fmt.Errorf("Task with id %s not found", taskId)
		}

		if status == models.Completed {
			mapTaskIdx, err := strconv.Atoi(strings.TrimPrefix(taskId, constants.MapTaskIdPrefix+constants.HyphenSeparator))

			if err != nil {
				return nil, fmt.Errorf("Failed to parse map task id %s: %v", taskId, err)
			}

			for _, fileIOParams := range outFilesRequestParams {
				fileIOParams.ServerAddress = workerAddress
				partitionId, err := utils.GetPartition(fileIOParams.FilePattern)
				if err != nil {
					return nil, fmt.Errorf("Failed to resolve partition key for out file params %s \n Task %s \n %v", fileIOParams.ToString(), taskId, err)
				}
				reduceTaskIdx := partitionId % len(coordinator.rTasks)
				coordinator.rTasks[reduceTaskIdx].FileInputParams[mapTaskIdx] = fileIOParams
			}

			completedTask.State = models.Completed
		} else {
			completedTask.State = models.Idle
			completedTask.WorkerAddress = ""
		}

		return completedTask, nil
	case models.Reduce:
		for _, task := range coordinator.rTasks {
			if strings.EqualFold(task.Id, taskId) {
				if !strings.EqualFold(task.WorkerAddress, workerAddress) {
					return nil, fmt.Errorf("Worker %s is not assigned to task %s", workerAddress, taskId)
				}

				completedTask = task
				break
			}
		}

		if completedTask == nil {
			return nil, fmt.Errorf("Task with id %s not found", taskId)
		}

		if status == models.Completed {
			content, err := coordinator.doRemoteFileRead(&outFilesRequestParams[0])
			if err != nil {
				return nil, fmt.Errorf("Failed to read output file for task %s: %v", taskId, err)
			}

			ioParam := models.FileIOParams{
				ServerAddress: constants.CoordinatorAddress,
				FileBaseDir:   constants.CoordinatorOutDir,
			}

			// rename files to final output file names and write to disk
			renamedContent := make(map[string]string)
			for fName, fContent := range content {
				renamedfName := strings.ReplaceAll(fName, constants.ReduceTaskOutputFileNamePrefix, constants.MapReduceOutFileNamePrefix)
				renamedContent[renamedfName] = fContent
			}
			content = nil

			_, err = utils.WriteFiles(&ioParam, renamedContent)

			if err != nil {
				return nil, fmt.Errorf("Failed to write output file for task %s: %v", taskId, err)
			}

			completedTask.State = models.Completed
		} else {
			completedTask.State = models.Idle
			completedTask.WorkerAddress = ""
		}

		return completedTask, nil
	default:
		return nil, fmt.Errorf("Invalid task type %s", _type.ToString())
	}
}

func (coordinator *Coordinator) doRemoteFileRead(ioParam *models.FileIOParams) (map[string]string, error) {
	socketName := fmt.Sprintf("%d.sock", utils.ToHash(ioParam.ServerAddress))
	client, err := netrpc.DialHTTP("unix", socketName)

	if err != nil {
		return nil, fmt.Errorf("Failed to dial remote server %s: %v", socketName, err)
	}

	args := rpc.FileIORequestArgs{
		ClientAddress: coordinator.ServerAddress,
		ServerAddress: ioParam.ServerAddress,
		FileIOParams:  *ioParam,
	}

	reply := rpc.FileIOResponse{
		ClientAddress: coordinator.ServerAddress,
	}

	call := client.Go("Worker.ReadFile", &args, &reply, nil)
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

func (coordinator *Coordinator) doFaultCheck(serverAddress string) error {
	socketName := fmt.Sprintf("%d.sock", utils.ToHash(serverAddress))
	client, err := netrpc.DialHTTP("unix", socketName)

	if err != nil {
		return fmt.Errorf("Failed to dial remote server %s: %v", socketName, err)
	}

	args := rpc.HeartBeatRequestArgs{
		ClientAddress:  coordinator.ServerAddress,
		ServerAddress:  serverAddress,
		RequestedAtUtc: time.Now().UTC(),
	}

	reply := rpc.HeartBeatResponse{
		ClientAddress: coordinator.ServerAddress,
	}

	call := client.Go("Worker.HeartBeat", &args, &reply, nil)
	defer client.Close()

	select {
	case <-call.Done:
		// RPC call completed successfully
		if call.Error != nil {
			return fmt.Errorf("Failed to get heartbeat %s: %v", serverAddress, call.Error)
		}

		if !strings.EqualFold(reply.ServerAddress, serverAddress) {
			return fmt.Errorf("Response from invalid server: %s", reply.ServerAddress)
		}
		return nil
	case <-time.After(constants.HeartBeatTimeout):
		// Timeout occurred
		return fmt.Errorf("Timeout waiting for heartbeat response from worker %s", serverAddress)
	}
}
