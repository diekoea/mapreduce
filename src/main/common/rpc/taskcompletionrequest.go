package rpc

import (
	"mapreduce/common/models"
	"time"
)

type TaskCompletionRequestArgs struct {
	ClientAddress         string
	ServerAddress         string
	TaskId                string
	Type                  models.Type
	Status                models.State
	OutFilesRequestParams []models.FileIOParams
	RequestedAtUtc        time.Time
}
