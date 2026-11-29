# goq

goq is a tiny job queue built in Go to learn how these things actually work under the hood. You throw jobs at it, a pool of workers chews through them in the background, and if something blows up it retries with a bit of backoff. It also saves every job to disk, so if you kill the process mid-run, anything still pending (or that failed) gets picked back up next time you start.

## The gist

```go
persister := persister.NewJSONPersister("saved_jobs")
q := queue.NewJobQueue(ctx, 10, 3, persister) // buffer, workers, persister

q.Submit(&job.SleepyJob{Duration: 1 * time.Second}, job.SubmitOptions{
    MaxRetries: 2,
    Timeout:    4 * time.Second,
})

q.Wait()
q.Shutdown()
```

`Submit` drops a job on a buffered channel. A bunch of worker goroutines read from that channel and run each job. `Wait()` blocks until all of them are done.

## What's in the box

- **Worker pool** — spawn N workers, each pulling from a shared channel. Shuts down cleanly when the context is cancelled.
- **Retries + timeouts** — give a job a max retry count and a per-attempt timeout.
- **Exponential backoff** — failed attempts wait a bit longer each time (base delay doubling up to a cap), with optional jitter so everything doesn't retry in lockstep.
- **Persistence** — every job gets written to a JSON file as it moves between states. On startup, `LoadPersistedJobs` reads them back and re-queues the ones that never finished.
- **Job factory** — since a job on disk is just a type name + JSON blob, you register a constructor per job type so it can be rehydrated into real code.
- **Tracker** — an in-memory view of what every job's current status is (pending/running/failed/success, retry count, last error).

## Packages

| Package       | What it does                                                                                           |
| ------------- | ------------------------------------------------------------------------------------------------------ |
| `queue`       | The actual queue + workers. Submit jobs here, it coordinates everything else.                          |
| `job`         | The `Job` interface, `TrackedJob` wrapper (status, retries, backoff), factory, and a demo `SleepyJob`. |
| `tracker`     | Keeps the status of each job in memory.                                                                |
| `persister`   | Writes/reads jobs as JSON files.                                                                       |
| `saved_jobs/` | Where those JSON files land.                                                                           |

## Writing your own job

A job is just three methods:

```go
type MyJob struct{ Payload string }

func (j *MyJob) Execute(ctx context.Context) error { /* do the thing */ }
func (j *MyJob) TypeName() string                  { return "MyJob" }
func (j *MyJob) Serialize() (json.RawMessage, error) { return json.Marshal(j) }
```

Then register it so persisted jobs can be rebuilt:

```go
factory := job.NewJobFactory()
factory.Register("MyJob", func(cfg json.RawMessage) (job.Job, error) {
    var m MyJob
    err := json.Unmarshal(cfg, &m)
    return &m, err
})
```

## Running the demo

```sh
go run .
```

`main.go` submits a couple of sleeping jobs (one that finishes, one that intentionally times out), then prints a status table and total runtime.
