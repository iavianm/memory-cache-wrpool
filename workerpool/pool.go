package workerpool

import (
	"context"
	"errors"
	"fmt"
	"sync"
)

var ErrPoolClosed = errors.New("pool closed")

type Task[T any] func(ctx context.Context) (T, error)

type Result[T any] struct {
	Value T
	Err   error
}

type Future[T any] struct {
	ch chan Result[T]
}

func (f *Future[T]) Wait(ctx context.Context) (T, error) {
	var zero T

	select {
	case <-ctx.Done():
		return zero, ctx.Err()
	case r := <-f.ch:
		return r.Value, r.Err
	}
}

type job[T any] struct {
	task   Task[T]
	future *Future[T]
}

type Pool[T any] struct {
	tasks    chan job[T]
	wg       sync.WaitGroup
	ctx      context.Context
	cancel   context.CancelFunc
	mu       sync.RWMutex
	closed   bool
	stopOnce sync.Once
}

func New[T any](workers, queueSize int) *Pool[T] {
	if workers <= 0 {
		workers = 1
	}
	if queueSize <= 0 {
		queueSize = 1
	}

	ctx, cancel := context.WithCancel(context.Background())

	p := &Pool[T]{
		tasks:  make(chan job[T], queueSize),
		ctx:    ctx,
		cancel: cancel,
	}

	for range workers {
		p.wg.Add(1)
		go p.worker()
	}

	return p
}

func (p *Pool[T]) worker() {
	defer p.wg.Done()

	for {
		select {
		case <-p.ctx.Done():
			return
		default:
		}

		select {
		case j, ok := <-p.tasks:
			if !ok {
				return
			}
			p.runTask(j)
		case <-p.ctx.Done():
			return
		}
	}
}

func (p *Pool[T]) Submit(task Task[T]) (*Future[T], error) {
	f := &Future[T]{ch: make(chan Result[T], 1)}
	p.mu.RLock()
	defer p.mu.RUnlock()
	if p.closed {
		return nil, ErrPoolClosed
	}

	p.tasks <- job[T]{task: task, future: f}
	return f, nil
}

func (p *Pool[T]) runTask(j job[T]) {
	var res Result[T]
	func() {
		defer func() {
			if r := recover(); r != nil {
				res.Err = fmt.Errorf("panic: %v", r)
			}
		}()

		res.Value, res.Err = j.task(p.ctx)
	}()

	j.future.ch <- res
}

func (p *Pool[T]) Stop() {
	p.stopOnce.Do(func() {
		p.mu.Lock()
		p.closed = true
		close(p.tasks)
		p.mu.Unlock()
	})
	p.wg.Wait()
	p.cancel()
}

func (p *Pool[T]) StopNow() {
	p.stopOnce.Do(func() {
		p.mu.Lock()
		p.closed = true
		close(p.tasks)
		p.mu.Unlock()

		p.cancel()
	})
	p.wg.Wait()

	for j := range p.tasks {
		j.future.ch <- Result[T]{Err: context.Canceled}
	}
}
