package cache

import (
	"errors"
	"sync"
	"time"
)

var (
	ErrKeyNotFound = errors.New("key not found")
	ErrKeyExpired  = errors.New("key expired")
)

type entry[T any] struct {
	value     T
	expiresAt time.Time
}

func (e *entry[T]) isExpired(t time.Time) bool {
	if e.expiresAt.IsZero() {
		return false
	}
	return e.expiresAt.Before(t)
}

type Cache[T any] struct {
	cache      map[string]entry[T]
	defaultTTL time.Duration
	mu         sync.RWMutex
	stopCh     chan struct{}
	closeOnce  sync.Once
}

func New[T any](defaultTTL, cleanupInterval time.Duration) *Cache[T] {
	c := &Cache[T]{
		cache:      make(map[string]entry[T]),
		defaultTTL: defaultTTL,
		stopCh:     make(chan struct{}),
	}

	if cleanupInterval > 0 {
		go c.startJanitor(cleanupInterval)
	}

	return c
}

func (c *Cache[T]) SetWithTTL(key string, value T, ttl time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()

	var expiresAt time.Time
	if ttl > 0 {
		expiresAt = time.Now().Add(ttl)
	}

	c.cache[key] = entry[T]{
		value:     value,
		expiresAt: expiresAt,
	}
}

func (c *Cache[T]) Set(key string, value T) {
	c.SetWithTTL(key, value, c.defaultTTL)
}

func (c *Cache[T]) Get(key string) (T, error) {
	c.mu.RLock()
	defer c.mu.RUnlock()

	var zero T
	e, ok := c.cache[key]
	if !ok {
		return zero, ErrKeyNotFound
	}
	if e.isExpired(time.Now()) {
		return zero, ErrKeyExpired
	}
	return e.value, nil
}

func (c *Cache[T]) Delete(key string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	delete(c.cache, key)
}

func (c *Cache[T]) Len() int {
	c.mu.RLock()
	defer c.mu.RUnlock()

	return len(c.cache)
}

func (c *Cache[T]) Close() {
	c.closeOnce.Do(func() {
		close(c.stopCh)
	})
}

func (c *Cache[T]) startJanitor(cleanupInterval time.Duration) {
	ticker := time.NewTicker(cleanupInterval)
	defer ticker.Stop()

	for {
		select {
		case <-c.stopCh:
			return
		case <-ticker.C:
			c.deleteExpired()
		}
	}
}

func (c *Cache[T]) deleteExpired() {
	c.mu.Lock()
	defer c.mu.Unlock()
	for key, entry := range c.cache {
		if entry.isExpired(time.Now()) {
			delete(c.cache, key)
		}
	}
}
