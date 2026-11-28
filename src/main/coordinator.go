package mapreduce

import (
	"fmt"
	"io"
	"mapreduce/common/constants"
	"mapreduce/common/models"
	"mapreduce/common/rpc"
	"mapreduce/utils"
	"net"
	"net/http"
	netrpc "net/rpc"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"
)

type Coordinator struct {
	mutex         sync.Mutex
	ServerAddress string
	splits        []string
	mTasks        []*models.MapReduceTask
	rTasks        []*models.MapReduceTask
}

func (coordinator *Coordinator) Done() bool {
	coordinator.mutex.Lock()
	defer coordinator.mutex.Unlock()

	return coordinator.done()
}

func (coordinator *Coordinator) ServeRpc() {
	netrpc.Register(coordinator)
	socketName := fmt.Sprintf("%s.sock", utils.ToHash(coordinator.ServerAddress))
	os.Remove(socketName)
	listener, err := net.Listen("unix", socketName)
	if err != nil {
		fmt.Printf("Error starting listener: %v\n", err)
		return
	}

	// start rpc server to listen for worker requests
	// init sock with derivable port
	go http.Serve(listener, nil)
}

func (coordinator *Coordinator) InitChunks(mrSpec *models.MapReduceSpec) {
	sep := byte('\n')
	baseDir := "tmp/coordinator/splits"
	var content []byte

	files, _ := filepath.Glob(
		filepath.Join(
			mrSpec.Input.FileBaseDir,
			mrSpec.Input.FilePattern,
		),
	)

	for _, file := range files {
		f, err := os.Open(file)

		if err != nil {
			fmt.Printf("Error opening file %s: %v\n", file, err)
		}

		f_content, err := io.ReadAll(f)
		if err != nil {
			fmt.Printf("Error reading file %s: %v\n", file, err)
			continue
		}
		f.Close()
		content = append(content, f_content...)
	}

	chunkSize := len(content) / mrSpec.NMachines
	start, end := 0, chunkSize-1

	for chunkIdx := 0; chunkIdx < mrSpec.NMachines; chunkIdx++ {

		if chunkIdx == mrSpec.NMachines-1 {
			end = len(content) - 1
		}

		for content[end] != sep && end < len(content)-1 {
			end++
		}

		chunk := content[start : end+1]
		chunk_fName := filepath.Join(baseDir, fmt.Sprintf("split-%d", chunkIdx+1))
		fmt.Printf("Creating split file %s\n with size %d", chunk_fName, len(chunk))
		file, err := os.Create(chunk_fName)

		if err != nil {
			fmt.Printf("Error creating split file %s: %v\n", chunk_fName, err)
		}
		file.Write(chunk)
		file.Close()
		coordinator.splits = append(coordinator.splits, chunk_fName)

		start = end + 1
		end = start + chunkSize - 1
	}
}

// RPC method to handle file read requests from workers
func (coordinator *Coordinator) ReadFile(args *rpc.FileIORequestArgs, reply *rpc.FileIOResponse) error {
	if !strings.EqualFold(args.ServerAddress, coordinator.ServerAddress) {
		return fmt.Errorf("Invalid address %s in file IO request", args.ServerAddress)
	}

	content, err := utils.ReadFile(args.FilePath)
	if err != nil {
		return fmt.Errorf("Error reading file %s: %v", args.FilePath, err)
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

	completedTask, err := coordinator.doCompleteTask(args.TaskId, args.Type, args.Status, args.OutputFilePath)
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

func InitCoordinator(mrSpec *models.MapReduceSpec) *Coordinator {
	coordinator := Coordinator{
		ServerAddress: constants.CoordinatorAddress,
	}

	// read files and split into chunks for map tasks
	coordinator.InitChunks(mrSpec)

	// init map tasks
	for i := 0; i < mrSpec.NMachines; i++ {
		task := models.MapReduceTask{
			Id:           fmt.Sprintf("%s-%d", constants.MapTaskIdPrefix, i),
			Type:         models.Map,
			State:        models.Idle,
			CreatedAtUtc: time.Now().UTC(),
		}
		coordinator.mTasks = append(coordinator.mTasks, &task)
	}

	// init reduce tasks
	for i := 0; i < mrSpec.NMachines; i++ {
		task := models.MapReduceTask{
			Id:           fmt.Sprintf("%s-%d", constants.ReduceTaskIdPrefix, i),
			Type:         models.Reduce,
			State:        models.Idle,
			CreatedAtUtc: time.Now().UTC(),
		}
		coordinator.rTasks = append(coordinator.rTasks, &task)
	}

	// start rpc server
	go coordinator.ServeRpc()

	// start a goroutine to check for task timeouts and reassign tasks

	// check health of workers and mark them as unhealthy if they fail too many tasks

	return &coordinator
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

func (coordinator *Coordinator) doDispatchTask(clientAddress string, utcNow time.Time) (*models.MapReduceTask, error) {
	for _, task := range coordinator.mTasks {
		if task.TryDispatch(clientAddress, utcNow) {
			return task, nil
		}
	}

	// dispatch reduce tasks only if all map tasks are completed
	for _, task := range coordinator.rTasks {
		if task.TryDispatch(clientAddress, utcNow) {
			return task, nil
		}
	}

	return nil, nil
}

func (coordinator *Coordinator) doCompleteTask(
	taskId string,
	_type models.Type,
	status models.State,
	outputFilesRequestParams []models.FileIOParams) (*models.MapReduceTask, error) {
	var completedTask *models.MapReduceTask = nil
	switch _type {
	case models.Map:
		for _, task := range coordinator.mTasks {
			if strings.EqualFold(task.Id, taskId) {
				task.State = status
				completedTask = task
				break
			}
		}

		if completedTask == nil {
			return nil, fmt.Errorf("Task with id %s not found", taskId)
		}

		if completedTask.State == models.Completed {
			// distrbute each output file to a reduce task based on the partition key
			for _, fileIOParams := range outputFilesRequestParams {
				partitionKey, err := utils.GetPartitionKey(fileIOParams.FileBaseDir)
				if err != nil {
					return nil, fmt.Errorf("Failed to resolve partition key for out file params %s \n Task %s \n %v", fileIOParams.ToString(), taskId, err)
				}
				reduceTaskIdx := partitionKey % len(coordinator.rTasks)
				// need to replace param for partition if it exists
				coordinator.rTasks[reduceTaskIdx].FileInputParams = append(coordinator.rTasks[reduceTaskIdx].FileInputParams, fileIOParams)
			}
		}

		return completedTask, nil
	case models.Reduce:
		for _, task := range coordinator.rTasks {
			if strings.EqualFold(task.Id, taskId) {
				task.State = status
				completedTask = task
				break
			}
		}

		if completedTask == nil {
			return nil, fmt.Errorf("Task with id %s not found", taskId)
		}

		// read and write to coordinator out path for task

		return completedTask, nil
	default:
		return nil, fmt.Errorf("Invalid task type %s", _type.ToString())
	}
}

// holds info on the tasks and what phase of execution
// holds info on task status, when dispatched
// holds info on worker state..
// should track if a worker in unhealthy and not dispatch to it

// To-do
// fix issue with read files (one failure crashes the entire read)
// prevent duplication of partiton file params in each reduce task
// update try dispath (reduce should only dispatch if there are n paritions file input) (safe guard)
// add write file util
