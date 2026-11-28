package rpc

import "time"

type TaskRequestArgs struct {
	ServerAddress  string
	ClientAddress  string
	RequestedAtUtc time.Time
}
