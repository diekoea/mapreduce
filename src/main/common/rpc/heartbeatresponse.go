package rpc

import "time"

type HeartBeatResponse struct {
	ClientAddress  string
	ServerAddress  string
	RespondedAtUtc time.Time
}
