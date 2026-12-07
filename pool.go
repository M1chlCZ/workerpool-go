// Package workerpool provides a bounded worker pool with blocking
// backpressure and context-aware graceful shutdown.
//
// A Pool runs a fixed number of worker goroutines. Jobs enter a bounded queue;
// Submit blocks while that queue is full instead of creating unbounded
// goroutines. Shutdown stops intake, drains accepted jobs, and waits for every
// worker.
package workerpool

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
)

var (
	// ErrClosed is returned by Submit after shutdown has started.
	ErrClosed = errors.New("workerpool: pool is closed")

	// ErrNilJob is returned by Submit when job is nil.
	ErrNilJob = errors.New("workerpool: job is nil")
)

// Job is a unit of work executed by a pool worker.
//
// The context is the pool context. It is canceled when Shutdown reaches its
// deadline, so long-running jobs should return when ctx is done.
type Job func(ctx context.Context)

// Options configures a Pool.
type Options struct {
	// Workers is the number of worker goroutines. It must be positive.
	Workers int

	// Queue is the capacity of the pending-job queue. A zero value means an
	// unbuffered queue, so Submit waits for a free worker. It must not be
	// negative.
	Queue int
}

// Stats is a point-in-time snapshot of a Pool.
type Stats struct {
	// Workers is the fixed number of worker goroutines.
	Workers int

	// QueueCapacity is the configured capacity of the pending-job queue.
	QueueCapacity int

	// Queued is the number of jobs currently waiting in the queue.
	Queued int

	// Submitted is the number of jobs accepted since the pool was created.
	Submitted int64

	// Completed is the number of accepted jobs that have returned.
	Completed int64
}

// Pool is a bounded worker pool.
//
// Create a pool with New and release it with Shutdown or Close. A Pool must
// not be copied after creation.
type Pool struct {
	jobs    chan Job
	closing chan struct{}
	done    chan struct{}

	ctx    context.Context
	cancel context.CancelFunc

	mu        sync.Mutex
	closed    bool
	producers sync.WaitGroup
	stopOnce  sync.Once

	workerN   int
	running   atomic.Int64
	submitted atomic.Int64
	completed atomic.Int64
}

// New starts a pool with a fixed number of workers and a bounded queue.
func New(opts Options) (*Pool, error) {
	if opts.Workers <= 0 {
		return nil, fmt.Errorf("workerpool: workers must be positive, got %d", opts.Workers)
	}
	if opts.Queue < 0 {
		return nil, fmt.Errorf("workerpool: queue must not be negative, got %d", opts.Queue)
	}

	ctx, cancel := context.WithCancel(context.Background())
	p := &Pool{
		jobs:    make(chan Job, opts.Queue),
		closing: make(chan struct{}),
		done:    make(chan struct{}),
		ctx:     ctx,
		cancel:  cancel,
		workerN: opts.Workers,
	}
	p.running.Store(int64(opts.Workers))
	for i := 0; i < opts.Workers; i++ {
		go p.worker()
	}
	return p, nil
}

// Submit adds job to the queue.
//
// Submit blocks while the queue is full. It returns the context error if ctx
// ends first, or ErrClosed if the pool closes first. A Submit call that races
// with Shutdown may still be accepted; every accepted job is drained.
func (p *Pool) Submit(ctx context.Context, job Job) error {
	if job == nil {
		return ErrNilJob
	}
	if err := ctx.Err(); err != nil {
		return err
	}

	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		return ErrClosed
	}
	p.producers.Add(1)
	p.mu.Unlock()
	defer p.producers.Done()

	select {
	case p.jobs <- job:
		p.submitted.Add(1)
		return nil
	case <-p.closing:
		return ErrClosed
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Shutdown stops the pool gracefully.
//
// It stops accepting new jobs, closes the queue, and waits for workers to
// finish accepted jobs. If ctx ends first, Shutdown cancels the pool context so
// jobs can stop early and returns ctx.Err. Use Done to wait for the workers to
// exit after a deadline.
//
// Shutdown must not be called from a job because it waits for that job to
// finish.
func (p *Pool) Shutdown(ctx context.Context) error {
	p.stopOnce.Do(func() {
		p.mu.Lock()
		p.closed = true
		close(p.closing)
		p.mu.Unlock()

		p.producers.Wait()
		close(p.jobs)
	})

	select {
	case <-p.done:
		return nil
	case <-ctx.Done():
		p.cancel()
		select {
		case <-p.done:
			return nil
		default:
			return ctx.Err()
		}
	}
}

// Close stops the pool and waits for all accepted jobs and workers to finish.
// It is shorthand for Shutdown with a context that never expires.
func (p *Pool) Close() error {
	return p.Shutdown(context.Background())
}

// Done returns a channel that is closed when every worker has exited.
func (p *Pool) Done() <-chan struct{} {
	return p.done
}

// Stats returns a snapshot of the pool counters.
func (p *Pool) Stats() Stats {
	return Stats{
		Workers:       p.workerN,
		QueueCapacity: cap(p.jobs),
		Queued:        len(p.jobs),
		Submitted:     p.submitted.Load(),
		Completed:     p.completed.Load(),
	}
}

func (p *Pool) worker() {
	defer func() {
		if p.running.Add(-1) == 0 {
			p.cancel()
			close(p.done)
		}
	}()

	for job := range p.jobs {
		job(p.ctx)
		p.completed.Add(1)
	}
}
