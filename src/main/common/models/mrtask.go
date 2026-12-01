package models

import (
	"mapreduce/common/constants"
	"strconv"
	"strings"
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

func (t *MapReduceTask) Clone() *MapReduceTask {
	ioParamsClone := make(map[int]FileIOParams, len(t.FileInputParams))
	for k, v := range t.FileInputParams {
		ioParamsClone[k] = v
	}

	return &MapReduceTask{
		Id:              t.Id,
		Type:            t.Type,
		State:           t.State,
		FileInputParams: ioParamsClone,
		NPartitions:     t.NPartitions,
		WorkerAddress:   t.WorkerAddress,
		CreatedAtUtc:    t.CreatedAtUtc,
		DispatchedAtUtc: t.DispatchedAtUtc,
	}
}

func (t *MapReduceTask) Idx() int {
	var idxStr string
	var idx int

	switch t.Type {
	case Map:
		idxStr = strings.TrimPrefix(t.Id, constants.MapTaskIdPrefix+constants.HyphenSeparator)
	case Reduce:
		idxStr = strings.TrimPrefix(t.Id, constants.ReduceTaskIdPrefix+constants.HyphenSeparator)
	}

	idx, _ = strconv.Atoi(idxStr)
	return idx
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
