# workerpool-example

A standalone Go reference implementation of a bounded worker pool. It shows the
parts that a bare `go func()` skips:

- a fixed number of worker goroutines;
- a bounded queue with blocking backpressure;
- context cancellation for waiting producers and running jobs;
- graceful shutdown that drains accepted work and waits for workers;
- leaked-goroutine checks with `goleak` and a `pprof` goroutine profile test.

The library uses only the Go standard library. `go.uber.org/goleak` is a test
dependency.

## Quick start

```go
package main

import (
	"context"
	"fmt"
	"log"
	"sync/atomic"

	workerpool "github.com/M1chlCZ/workerpool-example"
)

func main() {
	pool, err := workerpool.New(workerpool.Options{Workers: 4, Queue: 16})
	if err != nil {
		log.Fatal(err)
	}

	var completed atomic.Int64
	for i := 0; i < 100; i++ {
		err := pool.Submit(context.Background(), func(context.Context) {
			completed.Add(1)
		})
		if err != nil {
			log.Fatal(err)
		}
	}

	if err := pool.Close(); err != nil {
		log.Fatal(err)
	}
	fmt.Println("completed:", completed.Load())
}
```

`Queue: 0` is valid and gives an unbuffered queue, so `Submit` waits for a free
worker. `Workers` must be positive.

## Demo

```sh
go run ./cmd/workerpool-demo
```

The demo submits 40 jobs of 75 ms each to 4 workers with a queue of 2. Because
the producers are faster than the workers, `Submit` spends time blocked and the
demo reports the longest wait.

```text
workers=4 queue=2 jobs=40 work=75ms
submitted=10 completed=4 queued=2
submitted=20 completed=14 queued=2
submitted=30 completed=24 queued=2
submitted=40 completed=34 queued=2
shutting down...
workers stopped in 76ms
total: submitted=40 completed=40 queued=0
max Submit wait: 76ms (total runtime 758ms)
```

Useful flags:

| Flag | Default | Meaning |
| --- | --- | --- |
| `-workers` | `4` | Worker goroutines |
| `-queue` | `2` | Pending-job queue capacity |
| `-jobs` | `40` | Jobs to submit |
| `-work` | `75ms` | Simulated duration of each job |
| `-shutdown` | `5s` | Deadline for graceful shutdown |
| `-hold` | `0` | Wait before shutdown, for pprof inspection |
| `-pprof` | (off) | pprof listen address, for example `127.0.0.1:6060` |

Press Ctrl-C to interrupt submission. Accepted jobs are still drained.

## Backpressure

The queue is a channel with a fixed capacity. When it is full, `Submit` blocks
instead of starting another goroutine or dropping work. Three events can release
a blocked producer:

- a worker takes a job, freeing a queue slot;
- the caller's context ends, and `Submit` returns `ctx.Err()`;
- the pool shuts down, and `Submit` returns `ErrClosed`.

```go
ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
defer cancel()

if err := pool.Submit(ctx, job); errors.Is(err, context.DeadlineExceeded) {
	// The queue stayed full for the whole deadline.
}
```

A `Submit` call that races with `Shutdown` can still be accepted. Every accepted
job is drained.

## Shutdown

`Shutdown(ctx)` runs in two phases:

1. It stops intake, waits for in-flight `Submit` calls, and closes the queue.
   Workers drain every accepted job.
2. It waits for all workers to exit. If `ctx` ends first, it cancels the pool
   context so jobs can stop early and returns `ctx.Err()`.

The queue is still drained after cancellation: queued jobs run with a canceled
context. Jobs should check `ctx` and return quickly.

`Close()` is `Shutdown` with a context that never expires. `Done()` closes when
every worker has exited, which is useful after a timed-out `Shutdown`:

```go
ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
defer cancel()

if err := pool.Shutdown(ctx); err != nil {
	log.Printf("graceful shutdown ended at the deadline: %v", err)
}
<-pool.Done()
```

`Shutdown` and `Close` are idempotent. Do not call them from a job, because they
wait for that job to finish.

## Zero leaks

Run the full suite with the race detector:

```sh
go test -race ./...
```

`TestMain` runs `goleak` after the suite, so a worker that survives a test fails
the run and prints the goroutine stacks. The tests cover normal drain, deadline
cancellation, a blocked `Submit`, concurrent submit and shutdown, and repeated
`Shutdown` calls.

`TestGoroutineProfileAfterShutdown` also reads the runtime's `goroutine` profile
directly: it waits until exactly three worker goroutines are visible, closes the
pool, and asserts that no worker frames remain.

For manual pprof inspection, run the demo with a hold window:

```sh
go run ./cmd/workerpool-demo \
  -jobs 200 -workers 4 -queue 2 -hold 30s -pprof 127.0.0.1:6060
```

In another terminal:

```sh
curl -s 'http://127.0.0.1:6060/debug/pprof/goroutine?debug=1' | grep workerpool
```

While the pool is running, the profile shows four goroutines parked in
`workerpool.(*Pool).worker`. After shutdown the demo exits, and the process
profile disappears with it.

Run the concurrency tests repeatedly to stress the send/close coordination:

```sh
go test -race -run 'TestConcurrentSubmitAndShutdown|TestShutdownReleasesBlockedSubmit' -count=50
```

## How it works

- `jobs` is a buffered channel and doubles as the bounded queue.
- Exactly `Workers` goroutines read that channel. No goroutine is started per
  job.
- `Submit` registers with a producer `WaitGroup` under a mutex before sending.
  `Shutdown` flips the closed flag under the same mutex, waits for producers,
  and only then closes the channel. That removes the send-on-closed-channel
  race.
- A separate `closing` channel wakes producers that are blocked on a full queue.
- The last worker to exit cancels the pool context and closes `done`. There is
  no additional watcher goroutine.
- The pool context is passed to every job. It is canceled when a shutdown
  deadline expires, or after the last worker exits during a normal shutdown.

`Stats` is a snapshot, not a transactional view. `Queued` can change while you
read the other counters.

## API

| Item | Purpose |
| --- | --- |
| `New(Options)` | Start the workers and queue |
| `Submit(ctx, Job)` | Enqueue work, blocking while the queue is full |
| `Shutdown(ctx)` | Stop intake, drain, wait, and cancel at the deadline |
| `Close()` | Shut down and wait without a deadline |
| `Done()` | Closed when every worker has exited |
| `Stats()` | Worker, queue, submitted and completed counters |
| `ErrClosed` | The pool is shutting down |
| `ErrNilJob` | `Submit` received a nil job |

## Layout

```text
pool.go                         library
pool_test.go                    tests, goleak, pprof profile check, benchmark
cmd/workerpool-demo/main.go     runnable demo and pprof server
```

## License

MIT
