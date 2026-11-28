package rpc

import (
	"mapreduce/common/models"
	"time"
)

type FileIORequestArgs struct {
	ClientAddress  string
	ServerAddress  string
	FileIOParams   models.FileIOParams
	RequestedAtUtc time.Time
}
