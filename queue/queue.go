package queue

import (
	"context"
	"fmt"
	"log"
	"sync"
	"time"

	"github.com/nabsk911/goq/job"
	"github.com/nabsk911/goq/tracker"
)

type JobQueue struct {
	jobs      chan *job.TrackedJob
	workers   int
	wg        sync.WaitGroup
	Tracker   job.JobTracker
	persister job.JobPersister
}

func NewJobQueue(ctx context.Context, buffer int, workers int, persister job.JobPersister) *JobQueue {
	q := &JobQueue{
		jobs:      make(chan *job.TrackedJob, buffer),
		workers:   workers,
		Tracker:   tracker.NewJobTracker(),
		persister: persister,
	}

	// We spawn a goroutine for each worker
	for i := 0; i < q.workers; i++ {
		go func(workerID int) {
			// This loop runs until the context is done or the job channel is closed
			for {
				select {
				// Queue is shutting down
				case <-ctx.Done():
					fmt.Printf("Worker %d shutting down: %v\n", workerID, ctx.Err())

					for {
						select {
						case <-q.jobs:
							q.wg.Done()
						default:
							return
						}
					}

				case tJob, ok := <-q.jobs:
					if !ok {
						fmt.Printf("Job channel closed. Worker %d exiting\n", workerID)
						return
					}

					if ctx.Err() != nil {
						q.wg.Done()
						continue
					}

					fmt.Printf("Worker %d picked a job\n", workerID)
					tJob.ExecuteWithRetry(ctx)
					q.wg.Done()
				}
			}
		}(i + 1)
	}
	return q
}

func (q *JobQueue) Submit(j job.Job, opts job.SubmitOptions) {
	q.wg.Add(1)

	jobID := job.GenerateJobID()
	jobData, err := j.Serialize()
	if err != nil {
		log.Printf("Failed to serialize job %s: %v", jobID, err)
		q.wg.Done()
		return
	}

	tracked := &job.TrackedJob{
		JobID:      jobID,
		JobType:    j.TypeName(),
		JobData:    jobData,
		Job:        j,
		MaxRetries: opts.MaxRetries,
		Status:     job.StatusPending,
		Tracker:    q.Tracker,
		Timeout:    opts.Timeout,
		Metadata:   opts.Metadata,
		Backoff: job.ExponentialBackoff{
			BaseDelay: 500 * time.Millisecond,
			MaxDelay:  5 * time.Second,
			Jitter:    true,
		},
		OnStatusUpdate: q.HandleStatusUpdate,
	}

	if q.persister != nil {
		if err := q.persister.SaveJob(tracked); err != nil {
			log.Printf("Failed to persist the job %s: %v", jobID, err)
		}
	}

	q.Tracker.Register(jobID)
	q.jobs <- tracked
}
func (q *JobQueue) HandleStatusUpdate(jobID string, status job.JobStatus, retry int, err error) {
	if q.Tracker != nil {
		q.Tracker.Update(jobID, status, retry, err)
	}

	if q.persister != nil {
		saveErr := q.persister.UpdateStatus(jobID, status, retry, err)
		if saveErr != nil {
			log.Printf("Persistence update failed for job %s: %v", jobID, saveErr)
		}
	}
}

func (q *JobQueue) LoadPersistedJobs(factory *job.JobFactory) {
	if q.persister == nil {
		return
	}
	jobs, err := q.persister.LoadPendingJobs()
	if err != nil {
		log.Printf("Failed to load persisted jobs: %v", err)
		return
	}
	for _, j := range jobs {
		rehydratedJob, err := factory.Create(j.JobType, j.JobData)
		if err != nil {
			log.Printf("Failed to rehydrate job %s of type %s: %v", j.JobID, j.JobType, err)
			continue
		}
		//Putting in the behavior
		j.Job = rehydratedJob
		j.OnStatusUpdate = q.HandleStatusUpdate
		j.Tracker = q.Tracker
		j.Backoff = job.ExponentialBackoff{
			BaseDelay: 500 * time.Millisecond,
			MaxDelay:  5 * time.Second,
			Jitter:    true,
		}

		log.Printf("Re-queuing persisted jobs: %s", j.JobID)
		q.Tracker.Register(j.JobID)
		q.wg.Add(1)
		q.jobs <- j
	}
}

func (q *JobQueue) Wait() {
	q.wg.Wait()
}

func (q *JobQueue) Shutdown() {
	close(q.jobs)
}

func (q *JobQueue) StoreStatus() {
	q.Tracker.PrintAll()
}
