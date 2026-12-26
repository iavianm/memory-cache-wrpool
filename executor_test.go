package wrpool

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/iavianm/memory-cache-wrpool/cache"
	"github.com/iavianm/memory-cache-wrpool/workerpool"
)

func newExecutor[T any](t *testing.T, ttl time.Duration, workers int) *Executor[T] {
	t.Helper()

	c := cache.New[T](ttl, 0)
	p := workerpool.New[T](workers, 100)

	t.Cleanup(func() {
		p.Stop()
		c.Close()
	})

	return New(c, p)
}

func TestExecutor_CachesResult(t *testing.T) {
	var calls atomic.Int64

	e := newExecutor[string](t, time.Minute, 4)
	loader := func(ctx context.Context) (string, error) {
		calls.Add(1)
		return "Alice", nil
	}

	for i := range 5 {
		got, err := e.Do(context.Background(), "user", loader)
		if err != nil {
			t.Fatalf("call %d: Do error = %v, want nil", i, err)
		}
		if got != "Alice" {
			t.Errorf("call %d: Do = %q, want %q", i, got, "Alice")
		}
	}

	if got := calls.Load(); got != 1 {
		t.Errorf("loader calls = %d, want 1", got)
	}
}

func TestExecutor_SingleFlight(t *testing.T) {
	const n = 100

	var calls atomic.Int64

	e := newExecutor[string](t, time.Minute, 8)
	loader := func(ctx context.Context) (string, error) {
		calls.Add(1)
		time.Sleep(50 * time.Millisecond)
		return "Alice", nil
	}

	start := make(chan struct{})

	var wg sync.WaitGroup
	for i := range n {
		wg.Go(func() {
			<-start
			got, err := e.Do(context.Background(), "user", loader)
			if err != nil {
				t.Errorf("goroutine %d: Do error = %v, want nil", i, err)
				return
			}
			if got != "Alice" {
				t.Errorf("goroutine %d: Do = %q, want %q", i, got, "Alice")
			}
		})
	}

	close(start)
	wg.Wait()

	if got := calls.Load(); got != 1 {
		t.Errorf("loader calls = %d, want 1", got)
	}
}

func TestExecutor_DifferentKeysRunSeparately(t *testing.T) {
	const (
		goroutines = 100
		keys       = 5
	)

	var calls atomic.Int64

	e := newExecutor[int](t, time.Minute, 8)
	loader := func(ctx context.Context) (int, error) {
		calls.Add(1)
		time.Sleep(20 * time.Millisecond)
		return 1, nil
	}

	start := make(chan struct{})

	var wg sync.WaitGroup
	for i := range goroutines {
		wg.Go(func() {
			<-start
			key := fmt.Sprintf("key%d", i%keys)
			if _, err := e.Do(context.Background(), key, loader); err != nil {
				t.Errorf("goroutine %d: Do error = %v, want nil", i, err)
			}
		})
	}

	close(start)
	wg.Wait()

	if got := calls.Load(); got != keys {
		t.Errorf("loader calls = %d, want %d", got, keys)
	}
}

func TestExecutor_ErrorIsNotCached(t *testing.T) {
	var calls atomic.Int64
	wantErr := errors.New("backend is down")

	e := newExecutor[string](t, time.Minute, 4)
	loader := func(ctx context.Context) (string, error) {
		calls.Add(1)
		return "", wantErr
	}

	for i := range 3 {
		_, err := e.Do(context.Background(), "user", loader)
		if !errors.Is(err, wantErr) {
			t.Fatalf("call %d: Do error = %v, want %v", i, err, wantErr)
		}
	}

	if got := calls.Load(); got != 3 {
		t.Errorf("loader calls = %d, want 3 (errors must not be cached)", got)
	}
}

func TestExecutor_ErrorReachesAllWaiters(t *testing.T) {
	const n = 10

	wantErr := errors.New("backend is down")

	e := newExecutor[string](t, time.Minute, 4)
	loader := func(ctx context.Context) (string, error) {
		time.Sleep(50 * time.Millisecond)
		return "", wantErr
	}

	start := make(chan struct{})

	var wg sync.WaitGroup
	for i := range n {
		wg.Go(func() {
			<-start
			if _, err := e.Do(context.Background(), "user", loader); !errors.Is(err, wantErr) {
				t.Errorf("goroutine %d: Do error = %v, want %v", i, err, wantErr)
			}
		})
	}

	close(start)
	wg.Wait()
}

func TestExecutor_ContextCancellation(t *testing.T) {
	e := newExecutor[string](t, time.Minute, 4)

	release := make(chan struct{})
	loader := func(ctx context.Context) (string, error) {
		<-release
		return "Alice", nil
	}

	impatient, cancel := context.WithCancel(context.Background())

	var (
		wg           sync.WaitGroup
		patientValue string
		patientErr   error
	)

	wg.Go(func() {
		patientValue, patientErr = e.Do(context.Background(), "user", loader)
	})

	cancelled := make(chan error, 1)
	wg.Go(func() {
		_, err := e.Do(impatient, "user", loader)
		cancelled <- err
	})

	time.Sleep(50 * time.Millisecond)
	cancel()

	if err := <-cancelled; !errors.Is(err, context.Canceled) {
		t.Errorf("cancelled caller: err = %v, want context.Canceled", err)
	}

	close(release)
	wg.Wait()

	if patientErr != nil {
		t.Errorf("patient caller: err = %v, want nil", patientErr)
	}
	if patientValue != "Alice" {
		t.Errorf("patient caller: got %q, want %q", patientValue, "Alice")
	}
}

func TestExecutor_ReloadsAfterTTL(t *testing.T) {
	var calls atomic.Int64

	e := newExecutor[string](t, 50*time.Millisecond, 4)
	loader := func(ctx context.Context) (string, error) {
		calls.Add(1)
		return "Alice", nil
	}

	if _, err := e.Do(context.Background(), "user", loader); err != nil {
		t.Fatalf("first Do error = %v, want nil", err)
	}

	time.Sleep(100 * time.Millisecond)

	if _, err := e.Do(context.Background(), "user", loader); err != nil {
		t.Fatalf("second Do error = %v, want nil", err)
	}

	if got := calls.Load(); got != 2 {
		t.Errorf("loader calls = %d, want 2", got)
	}
}

func TestExecutor_LoaderPanic(t *testing.T) {
	const n = 10

	e := newExecutor[string](t, time.Minute, 4)
	loader := func(ctx context.Context) (string, error) {
		time.Sleep(20 * time.Millisecond)
		panic("boom")
	}

	start := make(chan struct{})

	var wg sync.WaitGroup
	for i := range n {
		wg.Go(func() {
			<-start
			if _, err := e.Do(context.Background(), "user", loader); err == nil {
				t.Errorf("goroutine %d: Do error = nil, want panic error", i)
			}
		})
	}

	close(start)
	wg.Wait()

	got, err := e.Do(context.Background(), "other", func(ctx context.Context) (string, error) {
		return "ok", nil
	})
	if err != nil || got != "ok" {
		t.Fatalf("executor is broken after panic: got %q, %v", got, err)
	}
}

func TestExecutor_InflightIsCleanedUp(t *testing.T) {
	e := newExecutor[int](t, time.Minute, 4)

	var wg sync.WaitGroup
	for i := range 20 {
		wg.Go(func() {
			key := fmt.Sprintf("key%d", i)
			if _, err := e.Do(context.Background(), key, func(ctx context.Context) (int, error) {
				return i, nil
			}); err != nil {
				t.Errorf("Do error = %v, want nil", err)
			}
		})
	}
	wg.Wait()

	e.mu.Lock()
	defer e.mu.Unlock()

	if len(e.inflight) != 0 {
		t.Errorf("inflight size = %d, want 0", len(e.inflight))
	}
}

func TestExecutor_PoolClosed(t *testing.T) {
	c := cache.New[string](time.Minute, 0)
	defer c.Close()

	p := workerpool.New[string](2, 10)
	p.Stop()

	e := New(c, p)

	_, err := e.Do(context.Background(), "user", func(ctx context.Context) (string, error) {
		return "Alice", nil
	})
	if !errors.Is(err, workerpool.ErrPoolClosed) {
		t.Errorf("Do with closed pool: err = %v, want ErrPoolClosed", err)
	}
}
