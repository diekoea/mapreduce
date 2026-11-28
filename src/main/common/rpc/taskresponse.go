package rpc

import (
	"mapreduce/common/models"
	"time"
)

type TaskRequestResponse struct {
	ServerAddress  string
	ClientAddress  string
	MapReduceTask  *models.MapReduceTask
	JobStatus      models.State
	RespondedAtUtc time.Time
}
