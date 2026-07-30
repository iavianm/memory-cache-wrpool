package cache

import (
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"
)

func TestCache_SetGet(t *testing.T) {
	c := New[string](time.Minute, 0)
	defer c.Close()

	c.Set("user", "Alice")

	got, err := c.Get("user")
	if err != nil {
		t.Fatalf("Get returned error: %v", err)
	}
	if got != "Alice" {
		t.Errorf("Get = %q, want %q", got, "Alice")
	}
}

func TestCache_GetNotFound(t *testing.T) {
	c := New[string](time.Minute, 0)
	defer c.Close()

	got, err := c.Get("nope")
	if !errors.Is(err, ErrKeyNotFound) {
		t.Fatalf("Get(missing) error = %v, want ErrKeyNotFound", err)
	}
	if got != "" {
		t.Errorf("Get(missing) = %q, want empty string", got)
	}
}

func TestCache_TTL(t *testing.T) {
	tests := []struct {
		name    string
		ttl     time.Duration
		wait    time.Duration
		wantErr error
	}{
		{
			name:    "alive, ttl not expired",
			ttl:     time.Minute,
			wait:    1 * time.Millisecond,
			wantErr: nil,
		},
		{
			name:    "expired, ttl elapsed",
			ttl:     time.Millisecond,
			wait:    5 * time.Millisecond,
			wantErr: ErrKeyExpired,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := New[string](time.Minute, 0)
			defer c.Close()
			c.SetWithTTL("user", "Alice", tt.ttl)
			time.Sleep(tt.wait)
			got, err := c.Get("user")
			if !errors.Is(err, tt.wantErr) {
				t.Fatalf("ttl=%v, slept %v: Get error = %v, want %v", tt.ttl, tt.wait, err, tt.wantErr)
			}
			if tt.wantErr == nil && got != "Alice" {
				t.Errorf("Get = %q, want %q", got, "Alice")
			}
		})
	}
}

func TestCache_Set(t *testing.T) {
	c := New[string](50*time.Millisecond, 0)
	defer c.Close()

	c.Set("user", "Alice")
	time.Sleep(100 * time.Millisecond)
	_, err := c.Get("user")
	if !errors.Is(err, ErrKeyExpired) {
		t.Fatalf("Get error = %v, want ErrKeyExpired", err)
	}
}

func TestCache_Delete(t *testing.T) {
	c := New[string](time.Minute, 0)
	defer c.Close()
	c.Set("user", "Alice")
	c.Delete("user")
	got, err := c.Get("user")
	if !errors.Is(err, ErrKeyNotFound) {
		t.Fatalf("Get(deleted) error = %v, want ErrKeyNotFound", err)
	}
	if got != "" {
		t.Errorf("Get(deleted) = %q, want empty string", got)
	}
}

func TestCache_JanitorOff(t *testing.T) {
	c := New[string](time.Minute, 0)
	defer c.Close()
	c.SetWithTTL("user", "Alice", 10*time.Millisecond)
	time.Sleep(100 * time.Millisecond)
	_, err := c.Get("user")

	if c.Len() != 1 {
		t.Errorf("Len() = %d, want 1", c.Len())
	}

	if !errors.Is(err, ErrKeyExpired) {
		t.Fatalf("Get(expired) error = %v, want ErrKeyExpired", err)
	}
}

func TestCache_JanitorOn(t *testing.T) {
	c := New[string](time.Minute, 5*time.Millisecond)
	defer c.Close()
	c.SetWithTTL("user", "Alice", 10*time.Millisecond)
	time.Sleep(100 * time.Millisecond)
	_, err := c.Get("user")

	if c.Len() != 0 {
		t.Errorf("Len() = %d, want 0", c.Len())
	}

	if !errors.Is(err, ErrKeyNotFound) {
		t.Fatalf("Get(removed) error = %v, want ErrKeyNotFound", err)
	}
}

func TestCache_Close(t *testing.T) {
	c := New[string](time.Minute, 10*time.Millisecond)
	defer c.Close()

	c.Close()

	var wg sync.WaitGroup
	for range 10 {
		wg.Go(func() {
			c.Close()
		})
	}
	wg.Wait()

	c.Set("user", "Alice")
	got, err := c.Get("user")
	if err != nil {
		t.Fatalf("Get after Close error = %v, want nil", err)
	}
	if got != "Alice" {
		t.Errorf("Get after Close = %q, want %q", got, "Alice")
	}

	c.SetWithTTL("token", "abc", 10*time.Millisecond)
	time.Sleep(100 * time.Millisecond)
	if c.Len() != 2 {
		t.Errorf("Len() after Close = %d, want 2 (janitor must be stopped)", c.Len())
	}
}

func TestCache_Concurrent(t *testing.T) {
	c := New[int](time.Minute, 10*time.Millisecond)
	defer c.Close()

	var wg sync.WaitGroup
	for i := range 50 {
		wg.Go(func() {
			key := fmt.Sprintf("key%d", i)
			c.Set(key, i)
			c.Get(key)
			c.Delete(key)
		})
		wg.Wait()
	}
}

func TestCache_EntryIsExpired(t *testing.T) {
	now := time.Now()

	tests := []struct {
		name      string
		expiresAt time.Time
		want      bool
	}{
		{name: "expiresAt in the past", expiresAt: now.Add(-time.Minute), want: true},
		{name: "expiresAt equals now", expiresAt: now, want: false},
		{name: "expiresAt in the future", expiresAt: now.Add(time.Minute), want: false},
		{name: "zero expiresAt never expires", expiresAt: time.Time{}, want: false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			e := entry[string]{expiresAt: tt.expiresAt}
			if got := e.isExpired(now); got != tt.want {
				t.Errorf("isExpired() = %v, want %v", got, tt.want)
			}
		})
	}
}
