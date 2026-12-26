package wrpool

import (
	"context"
	"sync"

	"github.com/iavianm/memory-cache-wrpool/cache"
	"github.com/iavianm/memory-cache-wrpool/workerpool"
)

type call[T any] struct {
	done chan struct{}
	val  T
	err  error
}

type Executor[T any] struct {
	cache    *cache.Cache[T]
	pool     *workerpool.Pool[T]
	mu       sync.Mutex
	inflight map[string]*call[T]
}

func New[T any](c *cache.Cache[T], p *workerpool.Pool[T]) *Executor[T] {
	return &Executor[T]{
		cache:    c,
		pool:     p,
		inflight: make(map[string]*call[T]),
	}
}

func (e *Executor[T]) Do(ctx context.Context, key string, loader workerpool.Task[T]) (T, error) {
	var zero T

	if v, err := e.cache.Get(key); err == nil {
		return v, nil
	}

	e.mu.Lock()

	if v, err := e.cache.Get(key); err == nil {
		e.mu.Unlock()
		return v, nil
	}

	c, ok := e.inflight[key]
	if !ok {
		c = &call[T]{done: make(chan struct{})}
		e.inflight[key] = c
		e.mu.Unlock()
		go e.load(key, c, loader)
	} else {
		e.mu.Unlock()
	}

	select {
	case <-c.done:
		return c.val, c.err
	case <-ctx.Done():
		return zero, ctx.Err()
	}
}

func (e *Executor[T]) load(key string, c *call[T], loader workerpool.Task[T]) {
	defer func() {
		e.mu.Lock()
		delete(e.inflight, key)
		e.mu.Unlock()
		close(c.done)
	}()

	f, err := e.pool.Submit(loader)
	if err != nil {
		c.err = err
		return
	}

	v, err := f.Wait(context.Background())
	c.val, c.err = v, err
	if err == nil {
		e.cache.Set(key, v)
	}
}
