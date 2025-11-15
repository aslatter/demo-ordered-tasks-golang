package main

import (
	"context"
	"errors"
	"slices"
	"sync"
)

type Worker interface {
	Start(ctx context.Context) error
}

type Init interface {
	IsInited() <-chan struct{}
}

type readyer struct {
	initedOnce sync.Once
	inited     chan struct{}
}

func (r *readyer) setIsReady() {
	close(r.getInitedChan())
}

func (r *readyer) getInitedChan() chan struct{} {
	r.initedOnce.Do(func() {
		ch := make(chan struct{})
		r.inited = ch
	})
	return r.inited
}

type Workers struct {
	Workers map[string]Worker
	r       readyer
}

func (w *Workers) Start(ctx context.Context) error {
	errsSink := make(chan error, len(w.Workers))
	var wg sync.WaitGroup

	for _, elem := range w.Workers {
		wg.Go(func() {
			err := elem.Start(ctx)
			if err != nil {
				errsSink <- err
			}
		})
	}

	// while we're here, check for readiness
	// (I'm not 100% sure this should be a part
	// of the wait-group?)
	wg.Go(func() {
		for _, worker := range w.Workers {
			if i, ok := worker.(Init); ok {
				select {
				case <-ctx.Done():
					return
				case <-i.IsInited():
					// continue
				}
			}
		}
		w.r.setIsReady()
	})

	wg.Wait()
	close(errsSink)

	var errs []error
	for err := range errsSink {
		errs = append(errs, err)
	}

	return errors.Join(errs...)
}

func (w *Workers) Inited() <-chan struct{} {
	return w.r.getInitedChan()
}

type OrderedWorkers struct {
	Workers []Worker
	readyer readyer
}

func (w *OrderedWorkers) Start(ctx context.Context) error {
	type workerRecord struct {
		close func(error)
		ctx   context.Context
		done  <-chan struct{}
	}

	// even thought we don't propagate this context's cancelation
	// into the child-jobs, we keep this 'close' function around
	// so that we can start the shutdown ourselves as soon as the
	// first sub-worker stops for any reason.
	ctx, selfClose := context.WithCancel(ctx)
	defer selfClose()

	var wg sync.WaitGroup
	midContext := context.WithoutCancel(ctx)
	var rs []workerRecord

workerStart:
	for _, w := range w.Workers {
		subContext, subClose := context.WithCancelCause(midContext)
		doneCh := make(chan struct{})
		wg.Go(func() {
			// once any child worker exits, start the overall shutdown
			defer selfClose()
			// signal that this worker specifically is done
			defer close(doneCh)
			// not sure this is needed, but it's here
			defer subClose(nil)
			err := w.Start(subContext)
			subClose(err)
		})
		rs = append(rs, workerRecord{
			ctx:   subContext,
			close: subClose,
			done:  doneCh,
		})
		if i, ok := w.(Init); ok {
			select {
			case <-i.IsInited():
				//
			case <-ctx.Done():
				// stop starting new things
				break workerStart
			}
		}
		select {
		case <-ctx.Done():
			// stop starting new things
			break workerStart
		default:
			// continue
		}
	}

	// if we got this far we're probably ready
	select {
	case <-ctx.Done():
		//
	default:
		w.readyer.setIsReady()
	}

	slices.Reverse(rs)

	wg.Go(func() {
		// this context is done when either:
		// - the parent context is done
		// - any sub-worker completes
		<-ctx.Done()
		// shut things down, back-to-front
		for i := range rs {
			r := &rs[i]
			r.close(nil)
			// TODO - this needs a timeout, probably?
			<-r.done
		}
	})

	wg.Wait()

	var errs []error
	for i := range rs {
		r := &rs[i]
		err := context.Cause(r.ctx)
		if err != nil && err != r.ctx.Err() {
			errs = append(errs, err)
		}
	}

	return errors.Join(errs...)
}
