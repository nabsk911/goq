package job

import (
	"context"
	"encoding/json"
	"errors"
	"sync"
	"time"
)

type Job interface {
	Execute(ctx context.Context) error
	TypeName() string
	Serialize() (json.RawMessage, error)
}

type JobStatus string

const (
	StatusPending JobStatus = "PENDING"
	StatusRunning JobStatus = "RUNNING"
	StatusFailed  JobStatus = "FAILED"
	StatusSuccess JobStatus = "SUCCESS"
	StatusDead    JobStatus = "DEAD"
)

type JobMetadata struct {
	JobID      string
	Status     JobStatus
	RetryCount int
	LastError  error
	CreatedAt  time.Time
	UpdatedAt  time.Time
}

type JobTracker interface {
	Register(jobID string)
	Update(jobID string, status JobStatus, retry int, err error)
	PrintAll()
}

type JobPersister interface {
	SaveJob(job *TrackedJob) error
	UpdateStatus(jobID string, status JobStatus, retry int, err error) error
	LoadPendingJobs() ([]*TrackedJob, error)
}

type TrackedJob struct {
	JobID      string            `json:"job_id"`
	JobType    string            `json:"job_type"`
	JobData    json.RawMessage   `json:"job_data"`
	Job        Job               `json:"-"`
	RetryCount int               `json:"retry_count"`
	MaxRetries int               `json:"max_retries"`
	Status     JobStatus         `json:"status"`
	Metadata   map[string]string `json:"metadata"`
	LastError  error             `json:"last_error"`
	Tracker    JobTracker        `json:"-"`
	Backoff    BackoffStrategy   `json:"-"`
	Timeout    time.Duration
	mu         sync.Mutex `json:"-"`

	OnStatusUpdate func(jobID string, status JobStatus, retry int, err error) `json:"-"`
}

func (t *TrackedJob) StatusString() string {
	t.mu.Lock()
	defer t.mu.Unlock()
	return string(t.Status)
}

func (t *TrackedJob) UpdateStatus(status JobStatus, attempt int, err error) {
	t.mu.Lock()
	t.Status = status
	t.RetryCount = attempt
	t.LastError = err
	t.mu.Unlock()

	if t.OnStatusUpdate != nil {
		t.OnStatusUpdate(t.JobID, status, attempt, err)
	}
}

type jsonTrackedJob struct {
	JobID      string            `json:"job_id"`
	JobType    string            `json:"job_type"`
	JobData    json.RawMessage   `json:"job_data"`
	RetryCount int               `json:"retry_count"`
	MaxRetries int               `json:"max_retries"`
	Status     JobStatus         `json:"status"`
	Metadata   map[string]string `json:"metadata"`
	LastError  *string           `json:"last_error"`
	Timeout    time.Duration     `json:"Timeout"`
}

func (t *TrackedJob) MarshalJSON() ([]byte, error) {
	t.mu.Lock()
	defer t.mu.Unlock()

	var errStr *string
	if t.LastError != nil {
		s := t.LastError.Error()
		errStr = &s
	}

	return json.Marshal(jsonTrackedJob{
		JobID:      t.JobID,
		JobType:    t.JobType,
		JobData:    t.JobData,
		RetryCount: t.RetryCount,
		MaxRetries: t.MaxRetries,
		Status:     t.Status,
		Metadata:   t.Metadata,
		LastError:  errStr,
		Timeout:    t.Timeout,
	})
}

func (t *TrackedJob) UnmarshalJSON(data []byte) error {
	var aux jsonTrackedJob
	if err := json.Unmarshal(data, &aux); err != nil {
		return err
	}

	t.JobID = aux.JobID
	t.JobType = aux.JobType
	t.JobData = aux.JobData
	t.RetryCount = aux.RetryCount
	t.MaxRetries = aux.MaxRetries
	t.Status = aux.Status
	t.Metadata = aux.Metadata
	t.Timeout = aux.Timeout

	if aux.LastError != nil {
		t.LastError = errors.New(*aux.LastError)
	}

	return nil
}

func (t *TrackedJob) ExecuteWithRetry(ctx context.Context) {
	t.UpdateStatus(StatusRunning, 0, nil)

	for attempt := 1; attempt <= 1+t.MaxRetries; attempt++ {
		attemptTimeout := t.Timeout
		if attemptTimeout == 0 {
			attemptTimeout = 5 * time.Second
		}
		attemptCtx, cancel := context.WithTimeout(ctx, attemptTimeout)
		err := t.Job.Execute(attemptCtx)
		cancel()

		if err == nil {
			t.UpdateStatus(StatusSuccess, attempt, nil)
			return
		}

		// Queue is shutting down: leave it FAILED so it's retried next startup
		if ctx.Err() != nil {
			t.UpdateStatus(StatusFailed, attempt, err)
			return
		}

		if attempt > t.MaxRetries {
			t.UpdateStatus(StatusDead, attempt, err)
			return
		}

		t.UpdateStatus(StatusFailed, attempt, err)

		select {
		case <-time.After(t.Backoff.NextDelay(attempt)):
		case <-ctx.Done():
			return
		}
	}
}
