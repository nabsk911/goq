package main

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/nabsk911/goq/job"
	"github.com/nabsk911/goq/persister"
	"github.com/nabsk911/goq/queue"
)

func main() {
	start := time.Now()

	buffer, workers := 10, 3

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	persister := persister.NewJSONPersister("saved_jobs")
	q := queue.NewJobQueue(ctx, buffer, workers, persister)

	factory := job.NewJobFactory()
	factory.Register("SleepyJob", func(config json.RawMessage) (job.Job, error) {
		var sj job.SleepyJob
		if err := json.Unmarshal(config, &sj); err != nil {
			return nil, err
		}
		return &sj, nil
	})

	q.LoadPersistedJobs(factory)

	q.Submit(&job.SleepyJob{Duration: 1 * time.Second}, job.SubmitOptions{
		MaxRetries: 2,
		Timeout:    4 * time.Second,
	})
	q.Submit(&job.SleepyJob{Duration: 6 * time.Second}, job.SubmitOptions{
		MaxRetries: 0,
	})

	q.Wait()
	q.StoreStatus()
	q.Shutdown()

	fmt.Printf("Total execution time: %.2fs\n", time.Since(start).Seconds())
}
