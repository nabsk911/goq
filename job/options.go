package job

import "time"

type SubmitOptions struct {
	MaxRetries int
	Timeout    time.Duration
	Metadata   map[string]string
}
