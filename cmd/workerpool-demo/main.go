// Command workerpool-demo runs a bounded worker pool under synthetic load.
//
// The demo reports how long Submit blocks, which makes backpressure visible,
// and exposes pprof when -pprof is set. Press Ctrl-C for a graceful shutdown.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log"
	"net/http"
	_ "net/http/pprof"
	"os"
	"os/signal"
	"syscall"
	"time"

	workerpool "github.com/M1chlCZ/workerpool-example"
)

func main() {
	var (
		workers   = flag.Int("workers", 4, "number of worker goroutines")
		queue     = flag.Int("queue", 2, "capacity of the pending-job queue")
		jobs      = flag.Int("jobs", 40, "number of jobs to submit")
		work      = flag.Duration("work", 75*time.Millisecond, "simulated work per job")
		hold      = flag.Duration("hold", 0, "wait before shutdown, for pprof inspection")
		pprofAddr = flag.String("pprof", "", "pprof listen address, for example 127.0.0.1:6060")
		shutdown  = flag.Duration("shutdown", 5*time.Second, "graceful shutdown deadline")
	)
	flag.Parse()

	if *workers <= 0 || *queue < 0 || *jobs < 0 || *work < 0 || *hold < 0 || *shutdown <= 0 {
		log.Fatal("workers and shutdown must be positive; queue, jobs, work and hold must not be negative")
	}

	pool, err := workerpool.New(workerpool.Options{Workers: *workers, Queue: *queue})
	if err != nil {
		log.Fatal(err)
	}

	if *pprofAddr != "" {
		go func() {
			log.Printf("pprof: http://%s/debug/pprof/", *pprofAddr)
			if err := http.ListenAndServe(*pprofAddr, nil); err != nil && !errors.Is(err, http.ErrServerClosed) {
				log.Printf("pprof server: %v", err)
			}
		}()
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	fmt.Printf("workers=%d queue=%d jobs=%d work=%s\n", *workers, *queue, *jobs, *work)

	start := time.Now()
	submitted := 0
	maxSubmitWait := time.Duration(0)
	jobDuration := *work

	for submitted < *jobs {
		if ctx.Err() != nil {
			break
		}

		submitStart := time.Now()
		err := pool.Submit(ctx, func(jobCtx context.Context) {
			workFor(jobCtx, jobDuration)
		})
		if wait := time.Since(submitStart); wait > maxSubmitWait {
			maxSubmitWait = wait
		}
		if err != nil {
			if !errors.Is(err, context.Canceled) {
				fmt.Printf("submit failed: %v\n", err)
			}
			break
		}

		submitted++
		if submitted%10 == 0 || submitted == *jobs {
			stats := pool.Stats()
			fmt.Printf("submitted=%d completed=%d queued=%d\n", stats.Submitted, stats.Completed, stats.Queued)
		}
	}

	if ctx.Err() != nil {
		fmt.Println("interrupted; draining accepted jobs")
	}

	if *hold > 0 && ctx.Err() == nil {
		fmt.Printf("holding for %s; inspect the pprof endpoint\n", *hold)
		timer := time.NewTimer(*hold)
		select {
		case <-timer.C:
		case <-ctx.Done():
			timer.Stop()
		}
	}

	fmt.Println("shutting down...")
	shutdownCtx, cancel := context.WithTimeout(context.Background(), *shutdown)
	defer cancel()

	shutdownStart := time.Now()
	shutdownErr := pool.Shutdown(shutdownCtx)
	<-pool.Done()

	stats := pool.Stats()
	fmt.Printf("workers stopped in %s\n", time.Since(shutdownStart).Round(time.Millisecond))
	fmt.Printf("total: submitted=%d completed=%d queued=%d\n", stats.Submitted, stats.Completed, stats.Queued)
	fmt.Printf("max Submit wait: %s (total runtime %s)\n", maxSubmitWait.Round(time.Millisecond), time.Since(start).Round(time.Millisecond))

	if shutdownErr != nil {
		fmt.Printf("shutdown deadline: %v\n", shutdownErr)
		os.Exit(1)
	}
}

func workFor(ctx context.Context, duration time.Duration) {
	timer := time.NewTimer(duration)
	defer timer.Stop()

	select {
	case <-timer.C:
	case <-ctx.Done():
	}
}
