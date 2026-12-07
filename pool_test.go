package workerpool_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log"
	"runtime"
	"runtime/pprof"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	workerpool "github.com/M1chlCZ/workerpool-example"
	"go.uber.org/goleak"
)

var _ io.Closer = (*workerpool.Pool)(nil)

func TestMain(m *testing.M) {
	goleak.VerifyTestMain(m)
}

func newPool(t *testing.T, opts workerpool.Options) *workerpool.Pool {
	t.Helper()
	pool, err := workerpool.New(opts)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	t.Cleanup(func() {
		if err := pool.Close(); err != nil {
			t.Errorf("Close: %v", err)
		}
	})
	return pool
}

func TestNewRejectsInvalidOptions(t *testing.T) {
	tests := []struct {
		name string
		opts workerpool.Options
	}{
		{name: "zero workers", opts: workerpool.Options{Workers: 0}},
		{name: "negative workers", opts: workerpool.Options{Workers: -1}},
		{name: "negative queue", opts: workerpool.Options{Workers: 1, Queue: -1}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			pool, err := workerpool.New(tt.opts)
			if err == nil {
				_ = pool.Close()
				t.Fatalf("New(%+v) returned no error", tt.opts)
			}
			if pool != nil {
				t.Fatalf("New(%+v) returned a pool with the error", tt.opts)
			}
		})
	}
}

func TestRunsEveryAcceptedJob(t *testing.T) {
	pool := newPool(t, workerpool.Options{Workers: 4, Queue: 8})
	const jobs = 500

	var completed atomic.Int64
	for i := 0; i < jobs; i++ {
		err := pool.Submit(context.Background(), func(context.Context) {
			completed.Add(1)
		})
		if err != nil {
			t.Fatalf("Submit %d: %v", i, err)
		}
	}

	if err := pool.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if got := completed.Load(); got != jobs {
		t.Fatalf("completed jobs = %d, want %d", got, jobs)
	}

	stats := pool.Stats()
	if stats.Submitted != jobs || stats.Completed != jobs {
		t.Fatalf("stats = %+v, want submitted and completed %d", stats, jobs)
	}
	if stats.Queued != 0 {
		t.Fatalf("queued = %d, want 0", stats.Queued)
	}
}

func TestUnbufferedQueue(t *testing.T) {
	pool := newPool(t, workerpool.Options{Workers: 2, Queue: 0})
	const jobs = 20

	var completed atomic.Int64
	for i := 0; i < jobs; i++ {
		err := pool.Submit(context.Background(), func(context.Context) {
			completed.Add(1)
		})
		if err != nil {
			t.Fatalf("Submit %d: %v", i, err)
		}
	}

	if err := pool.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if got := completed.Load(); got != jobs {
		t.Fatalf("completed jobs = %d, want %d", got, jobs)
	}
	if stats := pool.Stats(); stats.QueueCapacity != 0 {
		t.Fatalf("queue capacity = %d, want 0", stats.QueueCapacity)
	}
}

func TestConcurrencyIsBounded(t *testing.T) {
	const (
		workers = 3
		jobs    = 60
	)
	pool := newPool(t, workerpool.Options{Workers: workers, Queue: 4})

	var current, peak atomic.Int64
	for i := 0; i < jobs; i++ {
		err := pool.Submit(context.Background(), func(context.Context) {
			n := current.Add(1)
			updateMax(&peak, n)
			time.Sleep(time.Millisecond)
			current.Add(-1)
		})
		if err != nil {
			t.Fatalf("Submit %d: %v", i, err)
		}
	}

	if err := pool.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if got := peak.Load(); got > workers {
		t.Fatalf("peak concurrency = %d, want <= %d", got, workers)
	}
	if got := current.Load(); got != 0 {
		t.Fatalf("running jobs = %d, want 0", got)
	}
}

func TestSubmitBlocksWhenQueueIsFull(t *testing.T) {
	pool := newPool(t, workerpool.Options{Workers: 1, Queue: 1})

	started := make(chan struct{})
	release := make(chan struct{})
	defer close(release)

	err := pool.Submit(context.Background(), func(context.Context) {
		close(started)
		<-release
	})
	if err != nil {
		t.Fatalf("Submit blocking job: %v", err)
	}
	<-started

	if err := pool.Submit(context.Background(), func(context.Context) {}); err != nil {
		t.Fatalf("Submit queued job: %v", err)
	}
	if stats := pool.Stats(); stats.Queued != 1 {
		t.Fatalf("queued = %d, want 1", stats.Queued)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 25*time.Millisecond)
	defer cancel()
	err = pool.Submit(ctx, func(context.Context) {})
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Submit error = %v, want context.DeadlineExceeded", err)
	}
}

func TestSubmitHonorsCancelledContext(t *testing.T) {
	pool := newPool(t, workerpool.Options{Workers: 1, Queue: 1})

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	err := pool.Submit(ctx, func(context.Context) {})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("Submit error = %v, want context.Canceled", err)
	}
	if stats := pool.Stats(); stats.Submitted != 0 {
		t.Fatalf("submitted = %d, want 0", stats.Submitted)
	}
}

func TestSubmitRejectsNilJob(t *testing.T) {
	pool := newPool(t, workerpool.Options{Workers: 1})

	err := pool.Submit(context.Background(), nil)
	if !errors.Is(err, workerpool.ErrNilJob) {
		t.Fatalf("Submit error = %v, want ErrNilJob", err)
	}
}

func TestSubmitAfterShutdown(t *testing.T) {
	pool := newPool(t, workerpool.Options{Workers: 1, Queue: 1})
	if err := pool.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	err := pool.Submit(context.Background(), func(context.Context) {})
	if !errors.Is(err, workerpool.ErrClosed) {
		t.Fatalf("Submit error = %v, want ErrClosed", err)
	}
}

func TestShutdownDrainsQueuedJobs(t *testing.T) {
	pool := newPool(t, workerpool.Options{Workers: 2, Queue: 8})
	const jobs = 20

	var completed atomic.Int64
	var sawCancelled atomic.Bool
	for i := 0; i < jobs; i++ {
		err := pool.Submit(context.Background(), func(ctx context.Context) {
			if ctx.Err() != nil {
				sawCancelled.Store(true)
			}
			time.Sleep(time.Millisecond)
			completed.Add(1)
		})
		if err != nil {
			t.Fatalf("Submit %d: %v", i, err)
		}
	}

	if err := pool.Shutdown(context.Background()); err != nil {
		t.Fatalf("Shutdown: %v", err)
	}
	if got := completed.Load(); got != jobs {
		t.Fatalf("completed jobs = %d, want %d", got, jobs)
	}
	if sawCancelled.Load() {
		t.Fatal("graceful shutdown canceled a job")
	}

	select {
	case <-pool.Done():
	default:
		t.Fatal("Done is not closed after Shutdown")
	}
}

func TestShutdownCancelsJobsAtDeadline(t *testing.T) {
	pool := newPool(t, workerpool.Options{Workers: 2, Queue: 4})
	const jobs = 6

	release := make(chan struct{})
	defer close(release)

	var cancelled atomic.Int64
	job := func(ctx context.Context) {
		select {
		case <-ctx.Done():
			cancelled.Add(1)
		case <-release:
		}
	}
	for i := 0; i < jobs; i++ {
		if err := pool.Submit(context.Background(), job); err != nil {
			t.Fatalf("Submit %d: %v", i, err)
		}
	}

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	err := pool.Shutdown(ctx)
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Shutdown error = %v, want context.DeadlineExceeded", err)
	}

	select {
	case <-pool.Done():
	case <-time.After(time.Second):
		t.Fatal("workers did not exit after the pool context was canceled")
	}
	if got := cancelled.Load(); got != jobs {
		t.Fatalf("canceled jobs = %d, want %d", got, jobs)
	}
	if stats := pool.Stats(); stats.Completed != jobs {
		t.Fatalf("completed = %d, want %d", stats.Completed, jobs)
	}
}

func TestShutdownReleasesBlockedSubmit(t *testing.T) {
	pool := newPool(t, workerpool.Options{Workers: 1, Queue: 1})

	started := make(chan struct{})
	release := make(chan struct{})
	var releaseOnce sync.Once
	releaseJobs := func() {
		releaseOnce.Do(func() { close(release) })
	}
	defer releaseJobs()

	err := pool.Submit(context.Background(), func(context.Context) {
		close(started)
		<-release
	})
	if err != nil {
		t.Fatalf("Submit blocking job: %v", err)
	}
	<-started
	if err := pool.Submit(context.Background(), func(context.Context) {}); err != nil {
		t.Fatalf("Submit queued job: %v", err)
	}

	submitErr := make(chan error, 1)
	go func() {
		submitErr <- pool.Submit(context.Background(), func(context.Context) {})
	}()

	shutdownErr := make(chan error, 1)
	go func() {
		shutdownErr <- pool.Shutdown(context.Background())
	}()

	select {
	case err := <-submitErr:
		if !errors.Is(err, workerpool.ErrClosed) {
			t.Fatalf("Submit error = %v, want ErrClosed", err)
		}
	case <-time.After(time.Second):
		t.Fatal("blocked Submit did not return after Shutdown started")
	}

	releaseJobs()

	select {
	case err := <-shutdownErr:
		if err != nil {
			t.Fatalf("Shutdown: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("Shutdown did not finish after the job was released")
	}
}

func TestConcurrentSubmitAndShutdown(t *testing.T) {
	pool := newPool(t, workerpool.Options{Workers: 4, Queue: 4})
	const (
		producers   = 8
		perProducer = 100
	)

	var (
		accepted atomic.Int64
		rejected atomic.Int64
		first    sync.Once
	)
	firstAccepted := make(chan struct{})
	job := func(context.Context) {
		time.Sleep(time.Millisecond)
	}

	var wg sync.WaitGroup
	wg.Add(producers)
	for i := 0; i < producers; i++ {
		go func() {
			defer wg.Done()
			for j := 0; j < perProducer; j++ {
				err := pool.Submit(context.Background(), job)
				switch {
				case err == nil:
					accepted.Add(1)
					first.Do(func() { close(firstAccepted) })
				case errors.Is(err, workerpool.ErrClosed):
					rejected.Add(1)
				default:
					t.Errorf("Submit: %v", err)
				}
			}
		}()
	}

	select {
	case <-firstAccepted:
	case <-time.After(5 * time.Second):
		_ = pool.Close()
		wg.Wait()
		t.Fatal("no job was accepted before shutdown")
	}

	if err := pool.Shutdown(context.Background()); err != nil {
		t.Fatalf("Shutdown: %v", err)
	}
	wg.Wait()

	if got := accepted.Load() + rejected.Load(); got != producers*perProducer {
		t.Fatalf("processed submissions = %d, want %d", got, producers*perProducer)
	}
	stats := pool.Stats()
	if stats.Submitted != accepted.Load() {
		t.Fatalf("submitted = %d, want %d", stats.Submitted, accepted.Load())
	}
	if stats.Completed != accepted.Load() {
		t.Fatalf("completed = %d, want %d", stats.Completed, accepted.Load())
	}
}

func TestShutdownIsIdempotent(t *testing.T) {
	pool := newPool(t, workerpool.Options{Workers: 2, Queue: 4})
	const jobs = 16

	var completed atomic.Int64
	for i := 0; i < jobs; i++ {
		err := pool.Submit(context.Background(), func(context.Context) {
			completed.Add(1)
		})
		if err != nil {
			t.Fatalf("Submit %d: %v", i, err)
		}
	}

	const callers = 8
	errs := make(chan error, callers)
	var wg sync.WaitGroup
	wg.Add(callers)
	for i := 0; i < callers; i++ {
		go func() {
			defer wg.Done()
			errs <- pool.Shutdown(context.Background())
		}()
	}
	wg.Wait()
	close(errs)

	for err := range errs {
		if err != nil {
			t.Fatalf("Shutdown: %v", err)
		}
	}
	if got := completed.Load(); got != jobs {
		t.Fatalf("completed jobs = %d, want %d", got, jobs)
	}
}

func TestStats(t *testing.T) {
	pool := newPool(t, workerpool.Options{Workers: 3, Queue: 5})
	if stats := pool.Stats(); stats.Workers != 3 || stats.QueueCapacity != 5 || stats.Queued != 0 || stats.Submitted != 0 || stats.Completed != 0 {
		t.Fatalf("initial stats = %+v", stats)
	}
}

func TestDone(t *testing.T) {
	pool := newPool(t, workerpool.Options{Workers: 1})
	select {
	case <-pool.Done():
		t.Fatal("Done closed before shutdown")
	default:
	}

	if err := pool.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	select {
	case <-pool.Done():
	default:
		t.Fatal("Done is not closed after Close")
	}

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := pool.Shutdown(ctx); err != nil {
		t.Fatalf("Shutdown after Close: %v", err)
	}
}

func TestGoroutineProfileAfterShutdown(t *testing.T) {
	const workers = 3
	pool := newPool(t, workerpool.Options{Workers: workers, Queue: 1})

	waitForWorkers(t, workers)

	if err := pool.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	var buf bytes.Buffer
	if err := pprof.Lookup("goroutine").WriteTo(&buf, 2); err != nil {
		t.Fatalf("write goroutine profile: %v", err)
	}
	if got := strings.Count(buf.String(), ".(*Pool).worker"); got != 0 {
		t.Fatalf("worker goroutines after Close = %d, want 0\n%s", got, buf.String())
	}
}

func waitForWorkers(t *testing.T, want int) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for {
		var buf bytes.Buffer
		if err := pprof.Lookup("goroutine").WriteTo(&buf, 2); err != nil {
			t.Fatalf("write goroutine profile: %v", err)
		}
		got := strings.Count(buf.String(), ".(*Pool).worker")
		switch {
		case got == want:
			return
		case got > want:
			t.Fatalf("worker goroutines = %d, want %d\n%s", got, want, buf.String())
		case time.Now().After(deadline):
			t.Fatalf("worker goroutines = %d, want %d\n%s", got, want, buf.String())
		}
		time.Sleep(time.Millisecond)
	}
}

func updateMax(max *atomic.Int64, value int64) {
	for {
		current := max.Load()
		if value <= current || max.CompareAndSwap(current, value) {
			return
		}
	}
}

func Example() {
	pool, err := workerpool.New(workerpool.Options{Workers: 2, Queue: 4})
	if err != nil {
		log.Fatal(err)
	}

	var completed atomic.Int64
	for i := 0; i < 10; i++ {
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
	// Output: completed: 10
}

func BenchmarkSubmit(b *testing.B) {
	pool, err := workerpool.New(workerpool.Options{
		Workers: runtime.GOMAXPROCS(0),
		Queue:   256,
	})
	if err != nil {
		b.Fatal(err)
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		err := pool.Submit(context.Background(), func(context.Context) {})
		if err != nil {
			b.Fatal(err)
		}
	}
	b.StopTimer()

	if err := pool.Close(); err != nil {
		b.Fatal(err)
	}
}
