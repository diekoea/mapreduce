package rpc

import (
	"mapreduce/common/models"
	"time"
)

type TaskCompletionResponse struct {
	ServerAddress  string
	ClientAddress  string
	TaskId         string
	JobStatus      models.State
	RespondedAtUtc time.Time
}
