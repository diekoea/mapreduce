package rpc

import "time"

type FileIOResponse struct {
	ClientAddress  string
	ServerAddress  string
	Content        map[string]string
	RespondedAtUtc time.Time
}
