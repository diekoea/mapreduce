package models

import (
	"mapreduce/common/constants"
	"strconv"
	"time"
)

type MapReduceTask struct {
	Id              string
	Type            Type
	State           State
	FileInputParams map[int]FileIOParams
	NPartitions     int
	WorkerAddress   string
	CreatedAtUtc    time.Time
	DispatchedAtUtc time.Time
}

func (t *MapReduceTask) TryDispatch(workerAddress string, utcNow time.Time) bool {

	var canDispatch = t.State == Idle ||
		(t.State == InProgress && utcNow.Sub(t.DispatchedAtUtc) > constants.TaskCompletionTimeout)

	if canDispatch {
		t.State = InProgress
		t.WorkerAddress = workerAddress
		t.DispatchedAtUtc = utcNow
	}

	return canDispatch
}

func (c *MapReduceTask) Clone() *MapReduceTask {
	ioParamsClone := make(map[int]FileIOParams, len(c.FileInputParams))
	for k, v := range c.FileInputParams {
		ioParamsClone[k] = v
	}

	return &MapReduceTask{
		Id:              c.Id,
		Type:            c.Type,
		State:           c.State,
		FileInputParams: ioParamsClone,
		NPartitions:     c.NPartitions,
		WorkerAddress:   c.WorkerAddress,
		CreatedAtUtc:    c.CreatedAtUtc,
		DispatchedAtUtc: c.DispatchedAtUtc,
	}
}

func (t *MapReduceTask) ToString() string {
	var str string

	switch t.Type {
	case Map:
		str += "Map Task\n"
		str += "=====================\n"
		str += "=====================\n"
	case Reduce:
		str += "Reduce Task\n"
		str += "=====================\n"
		str += "=====================\n"
	}

	str += "Task ID: " + t.Id + "\n"
	str += "Type: " + t.Type.ToString() + "\n"
	str += "State: " + t.State.ToString() + "\n"
	str += "FileInputParams: \n"
	for _, params := range t.FileInputParams {
		str += params.ToString() + "\n"
	}
	str += "NPartitions: " + strconv.Itoa(t.NPartitions) + "\n"
	str += "CreatedAtUtc: " + t.CreatedAtUtc.String() + "\n"
	str += "DispatchedAtUtc: " + t.DispatchedAtUtc.String() + "\n"
	return str
}
