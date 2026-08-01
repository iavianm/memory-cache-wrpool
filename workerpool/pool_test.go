package workerpool

import (
	"context"
	"errors"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestPool_AllTasksRunOnce(t *testing.T) {
	const n = 100

	var calls atomic.Int64
	p := New[int](4, n)
	defer p.Stop()

	futures := make([]*Future[int], 0, n)
	for range n {
		f, err := p.Submit(func(ctx context.Context) (int, error) {
			calls.Add(1)
			return 0, nil
		})
		if err != nil {
			t.Fatalf("Submit error = %v, want nil", err)
		}
		futures = append(futures, f)
	}

	for _, f := range futures {
		if _, err := f.Wait(context.Background()); err != nil {
			t.Fatalf("Wait error = %v, want nil", err)
		}
	}

	if got := calls.Load(); got != n {
		t.Errorf("tasks executed = %d, want %d", got, n)
	}
}

func TestPool_ResultsMatchTasks(t *testing.T) {
	const n = 50

	p := New[int](4, n)
	defer p.Stop()

	futures := make([]*Future[int], 0, n)
	for i := range n {
		f, err := p.Submit(func(ctx context.Context) (int, error) {
			return i * i, nil
		})
		if err != nil {
			t.Fatalf("Submit error = %v, want nil", err)
		}
		futures = append(futures, f)
	}

	for i, f := range futures {
		got, err := f.Wait(context.Background())
		if err != nil {
			t.Fatalf("task %d: Wait error = %v, want nil", i, err)
		}
		if got != i*i {
			t.Errorf("task %d: got %d, want %d", i, got, i*i)
		}
	}
}

func TestPool_PanicDoesNotKillWorker(t *testing.T) {
	p := New[int](2, 10)
	defer p.Stop()

	bad, err := p.Submit(func(ctx context.Context) (int, error) {
		panic("boom")
	})
	if err != nil {
		t.Fatalf("Submit error = %v, want nil", err)
	}

	got, err := bad.Wait(context.Background())
	if err == nil {
		t.Fatal("panicking task: err = nil, want non-nil")
	}
	if got != 0 {
		t.Errorf("panicking task: got %d, want zero value", got)
	}

	for i := range 10 {
		f, err := p.Submit(func(ctx context.Context) (int, error) {
			return i, nil
		})
		if err != nil {
			t.Fatalf("Submit after panic error = %v, want nil", err)
		}
		v, err := f.Wait(context.Background())
		if err != nil || v != i {
			t.Fatalf("task after panic: got %d, %v; want %d, nil", v, err, i)
		}
	}
}

func TestPool_SubmitAfterStop(t *testing.T) {
	p := New[int](2, 10)
	p.Stop()

	f, err := p.Submit(func(ctx context.Context) (int, error) {
		return 1, nil
	})
	if !errors.Is(err, ErrPoolClosed) {
		t.Fatalf("Submit after Stop: err = %v, want ErrPoolClosed", err)
	}
	if f != nil {
		t.Errorf("Submit after Stop: future = %v, want nil", f)
	}
}

func TestPool_StopDrainsQueue(t *testing.T) {
	const n = 50

	var done atomic.Int64
	p := New[int](2, n)

	for range n {
		if _, err := p.Submit(func(ctx context.Context) (int, error) {
			done.Add(1)
			return 0, nil
		}); err != nil {
			t.Fatalf("Submit error = %v, want nil", err)
		}
	}

	p.Stop()

	if got := done.Load(); got != n {
		t.Errorf("tasks executed before Stop returned = %d, want %d", got, n)
	}
}

func TestPool_StopIsIdempotent(t *testing.T) {
	p := New[int](4, 10)

	p.Stop()
	p.Stop()

	var wg sync.WaitGroup
	for range 10 {
		wg.Go(func() {
			p.Stop()
		})
	}
	wg.Wait()
}

func TestPool_StopNowCancelsPendingTasks(t *testing.T) {
	const n = 20

	p := New[int](1, n+1)

	blocked, err := p.Submit(func(ctx context.Context) (int, error) {
		<-ctx.Done()
		return 0, ctx.Err()
	})
	if err != nil {
		t.Fatalf("Submit error = %v, want nil", err)
	}

	futures := make([]*Future[int], 0, n)
	for range n {
		f, err := p.Submit(func(ctx context.Context) (int, error) {
			return 1, nil
		})
		if err != nil {
			t.Fatalf("Submit error = %v, want nil", err)
		}
		futures = append(futures, f)
	}

	p.StopNow()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	if _, err := blocked.Wait(ctx); err == nil {
		t.Error("blocked task: err = nil, want non-nil")
	}
	for i, f := range futures {
		if _, err := f.Wait(ctx); err == nil {
			t.Errorf("pending task %d: err = nil, want cancellation error", i)
		}
	}
}

func TestPool_ConcurrencyIsLimited(t *testing.T) {
	const workers = 4

	var running, maxRunning atomic.Int64
	p := New[int](workers, 100)
	defer p.Stop()

	futures := make([]*Future[int], 0, 40)
	for range 40 {
		f, err := p.Submit(func(ctx context.Context) (int, error) {
			cur := running.Add(1)
			for {
				old := maxRunning.Load()
				if cur <= old || maxRunning.CompareAndSwap(old, cur) {
					break
				}
			}
			time.Sleep(5 * time.Millisecond)
			running.Add(-1)
			return 0, nil
		})
		if err != nil {
			t.Fatalf("Submit error = %v, want nil", err)
		}
		futures = append(futures, f)
	}

	for _, f := range futures {
		if _, err := f.Wait(context.Background()); err != nil {
			t.Fatalf("Wait error = %v, want nil", err)
		}
	}

	got := maxRunning.Load()
	if got > workers {
		t.Errorf("max concurrent tasks = %d, want <= %d", got, workers)
	}
	if got < 2 {
		t.Errorf("max concurrent tasks = %d, want > 1 (no parallelism at all)", got)
	}
}

func TestPool_NoGoroutineLeak(t *testing.T) {
	before := runtime.NumGoroutine()

	p := New[int](8, 10)
	for range 20 {
		f, err := p.Submit(func(ctx context.Context) (int, error) {
			return 1, nil
		})
		if err != nil {
			t.Fatalf("Submit error = %v, want nil", err)
		}
		if _, err := f.Wait(context.Background()); err != nil {
			t.Fatalf("Wait error = %v, want nil", err)
		}
	}
	p.Stop()

	var after int
	for range 100 {
		after = runtime.NumGoroutine()
		if after <= before {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}

	t.Errorf("goroutines before = %d, after = %d (leak)", before, after)
}
