package wrpool_test

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	wrpool "github.com/iavianm/memory_cache_wrpool"
	"github.com/iavianm/memory_cache_wrpool/cache"
	"github.com/iavianm/memory_cache_wrpool/workerpool"
)

func Example() {
	c := cache.New[string](5*time.Minute, time.Minute)
	defer c.Close()

	p := workerpool.New[string](4, 100)
	defer p.Stop()

	exec := wrpool.New(c, p)

	var calls atomic.Int64
	loader := func(ctx context.Context) (string, error) {
		calls.Add(1)
		time.Sleep(50 * time.Millisecond)
		return "Alice", nil
	}

	var wg sync.WaitGroup
	for range 10 {
		wg.Go(func() {
			if _, err := exec.Do(context.Background(), "user:42", loader); err != nil {
				fmt.Println("error:", err)
			}
		})
	}
	wg.Wait()

	value, err := exec.Do(context.Background(), "user:42", loader)
	if err != nil {
		fmt.Println("error:", err)
		return
	}

	fmt.Println("value:", value)
	fmt.Println("loader calls:", calls.Load())

	// Output:
	// value: Alice
	// loader calls: 1
}

func ExampleExecutor_Do() {
	c := cache.New[int](time.Minute, 0)
	defer c.Close()

	p := workerpool.New[int](2, 10)
	defer p.Stop()

	exec := wrpool.New(c, p)

	loader := func(ctx context.Context) (int, error) {
		return 42, nil
	}

	value, err := exec.Do(context.Background(), "answer", loader)
	if err != nil {
		fmt.Println("error:", err)
		return
	}

	fmt.Println(value)

	// Output:
	// 42
}
