package main

import (
	"context"
	"fmt"
	"log"
	"os"
	"os/signal"
	"time"

	"golang.org/x/sys/unix"
)

func main() {
	if err := mainErr(); err != nil {
		fmt.Fprintln(os.Stderr, "error:", err)
		os.Exit(1)
	}
}

func mainErr() error {
	ctx, stop := signal.NotifyContext(context.Background(), unix.SIGTERM, os.Interrupt)
	defer stop()

	os := OrderedWorkers{
		Workers: []Worker{
			&delayedWorker{
				name:  "1",
				delay: time.Second * 5,
			},
			&delayedWorker{
				name:  "2",
				delay: time.Second * 5,
			},
			&delayedWorker{
				name:  "3",
				delay: time.Second * 5,
			},
		},
	}

	return os.Start(ctx)
}

type delayedWorker struct {
	name    string
	delay   time.Duration
	readyer readyer
}

// IsInited implements Init.
func (w *delayedWorker) IsInited() <-chan struct{} {
	return w.readyer.getInitedChan()
}

func (w *delayedWorker) Start(ctx context.Context) error {
	log.Printf("[%s] starting worker ...", w.name)
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-time.After(w.delay):
	}

	log.Printf("[%s] started", w.name)
	w.readyer.setIsReady()

	<-ctx.Done()
	log.Printf("[%s] shutting down ...", w.name)
	<-time.After(w.delay)
	log.Printf("[%s] done", w.name)

	return nil
}
