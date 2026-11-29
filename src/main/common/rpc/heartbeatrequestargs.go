package rpc

import "time"

type HeartBeatRequestArgs struct {
	ClientAddress  string
	ServerAddress  string
	RequestedAtUtc time.Time
}
