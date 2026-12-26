# memory_cache_wrpool

[![CI](https://github.com/iavianm/memory_cache_wrpool/actions/workflows/ci.yml/badge.svg?branch=master)](https://github.com/iavianm/memory_cache_wrpool/actions/workflows/ci.yml) [![License: MIT](https://img.shields.io/badge/license-MIT-blue.svg)](LICENSE)

[English](#english) | [Русский](#русский)

---

## English

A caching executor for Go: an in-memory TTL cache, a bounded worker pool, and
single-flight deduplication combined into one call.

```go
user, err := exec.Do(ctx, "user:42", func(ctx context.Context) (User, error) {
    return db.LoadUser(ctx, 42)
})
```

What this one call gives you:

- **cache** — the same key is not fetched twice while its TTL lasts;
- **bounded concurrency** — no matter how many callers arrive, at most N loaders
  run at the same time, the rest wait in a queue;
- **single-flight** — a hundred concurrent callers asking for the same missing
  key trigger exactly one load, not a hundred (*cache stampede* protection).

The three layers are independent packages:

| Package | Responsibility | Depends on |
| --- | --- | --- |
| `cache` | generic TTL cache with background cleanup | nothing |
| `workerpool` | goroutine pool: context, graceful shutdown, panic recovery | nothing |
| root (`wrpool`) | cache-aside + single-flight on top of the two | both |

`cache` and `workerpool` know nothing about each other and can be imported on
their own.

### Installation

```bash
go get github.com/iavianm/memory_cache_wrpool
```

### Usage

```go
package main

import (
	"context"
	"fmt"
	"time"

	wrpool "github.com/iavianm/memory_cache_wrpool"
	"github.com/iavianm/memory_cache_wrpool/cache"
	"github.com/iavianm/memory_cache_wrpool/workerpool"
)

func main() {
	c := cache.New[string](5*time.Minute, time.Minute)
	defer c.Close()

	p := workerpool.New[string](4, 100)
	defer p.Stop()

	exec := wrpool.New(c, p)

	value, err := exec.Do(context.Background(), "user:42",
		func(ctx context.Context) (string, error) {
			return "Alice", nil
		})
	if err != nil {
		fmt.Println("error:", err)
		return
	}

	fmt.Println(value)
}
```

### API: package `cache`

| Method | Description |
| --- | --- |
| `New[T](defaultTTL, cleanupInterval time.Duration) *Cache[T]` | Creates a cache. `defaultTTL` is used by `Set`; `0` means entries never expire. `cleanupInterval` is the janitor period; `0` disables background cleanup. |
| `Set(key string, value T)` | Stores a value with `defaultTTL`. |
| `SetWithTTL(key string, value T, ttl time.Duration)` | Stores a value with an explicit TTL; `0` means it never expires. |
| `Get(key string) (T, error)` | Returns the value, or the zero value of `T` plus an error. |
| `Delete(key string)` | Removes the key. |
| `Len() int` | Number of entries currently stored, including expired ones that the janitor has not removed yet. |
| `Close()` | Stops the background janitor. Idempotent and safe from multiple goroutines. |

Errors returned by `Get` (compare with `errors.Is`):

| Error | Meaning |
| --- | --- |
| `ErrKeyNotFound` | The key is not in the cache. |
| `ErrKeyExpired` | The key exists but its TTL has passed. |

### API: package `workerpool`

| Type | Description |
| --- | --- |
| `Task[T]` | `func(ctx context.Context) (T, error)` — the unit of work. |
| `Result[T]` | `Value T` + `Err error` — how a task ended. |
| `Future[T]` | The receipt returned by `Submit`. |
| `Pool[T]` | The pool itself. |

| Method | Description |
| --- | --- |
| `New[T](workers, queueSize int) *Pool[T]` | Creates a pool and starts `workers` goroutines. Non-positive arguments are normalised to `1`. |
| `Submit(task Task[T]) (*Future[T], error)` | Enqueues a task and returns immediately. Returns `ErrPoolClosed` after the pool has been stopped. |
| `Future.Wait(ctx context.Context) (T, error)` | Blocks until the task finishes or `ctx` is done. |
| `Stop()` | Graceful shutdown: stops accepting tasks, drains the queue, waits for workers. Blocking and idempotent. |
| `StopNow()` | Hard shutdown: cancels the pool context, abandons the queue, waits for workers. Abandoned tasks receive `context.Canceled` through their `Future`. |

### API: package `wrpool` (root)

| Method | Description |
| --- | --- |
| `New[T](c *cache.Cache[T], p *workerpool.Pool[T]) *Executor[T]` | Combines a cache and a pool. Takes no ownership of either. |
| `Do(ctx context.Context, key string, loader workerpool.Task[T]) (T, error)` | Returns the value for `key`: from the cache, or by running `loader` through the pool. |

`Do` in order:

1. Look up the cache. A hit returns immediately.
2. On a miss, check whether the same key is already being loaded. If it is,
   wait for that load instead of starting a second one.
3. Otherwise submit `loader` to the pool.
4. Store a successful result in the cache and return it to every waiter.

### Notes

- **Ownership.** `wrpool.New` accepts an existing cache and pool and never
  closes them. Call `c.Close()` and `p.Stop()` yourself — otherwise the janitor
  goroutine and the worker goroutines are never released.
- **`Close` does not clear the cache.** It stops the janitor only; `Set`, `Get`
  and `Delete` keep working, but expired entries are no longer collected.
- **Expired is not the same as deleted.** `Get` refuses to return an expired
  entry, but the entry stays in memory (and in `Len()`) until the janitor
  removes it or it is overwritten.
- **Errors are not cached.** A failing `loader` is retried on the next `Do`, so
  a transient outage does not stick for the whole TTL. The trade-off is that a
  permanently broken backend keeps receiving requests.
- **A panicking task does not kill a worker.** It is recovered and delivered to
  the caller as an ordinary `error` prefixed with `panic:`.
- **Cancellation is per caller.** `loader` runs on the pool's own context, so a
  caller that gives up on its `ctx` stops waiting without aborting the load for
  everybody else. The result still lands in the cache.
- **Task results must be collected.** Every `Future` holds a buffer of one, so a
  worker never blocks on delivery even if nobody calls `Wait`.
- The cache has no size limit and no eviction policy.

### Tests

```bash
go test -race -cover ./...
```

### Requirements

Go 1.26.4 or newer.

---

## Русский

Кеширующий исполнитель для Go: in-memory кеш с TTL, воркер-пул с ограничением
параллелизма и дедупликация одновременных запросов — в одном вызове.

```go
user, err := exec.Do(ctx, "user:42", func(ctx context.Context) (User, error) {
    return db.LoadUser(ctx, 42)
})
```

Что даёт этот вызов:

- **кеш** — один и тот же ключ не запрашивается дважды, пока жив его TTL;
- **ограничение параллелизма** — сколько бы ни пришло вызывающих, одновременно
  работает не больше N загрузок, остальные ждут в очереди;
- **single-flight** — сто одновременных запросов одного отсутствующего ключа
  вызывают одну загрузку, а не сто (защита от *cache stampede*).

Три слоя — независимые пакеты:

| Пакет | За что отвечает | От кого зависит |
| --- | --- | --- |
| `cache` | обобщённый кеш с TTL и фоновой очисткой | ни от кого |
| `workerpool` | пул горутин: контекст, мягкая остановка, защита от паник | ни от кого |
| корень (`wrpool`) | cache-aside + single-flight поверх первых двух | от обоих |

`cache` и `workerpool` не знают друг о друге и могут использоваться по
отдельности.

### Установка

```bash
go get github.com/iavianm/memory_cache_wrpool
```

### Пример использования

```go
package main

import (
	"context"
	"fmt"
	"time"

	wrpool "github.com/iavianm/memory_cache_wrpool"
	"github.com/iavianm/memory_cache_wrpool/cache"
	"github.com/iavianm/memory_cache_wrpool/workerpool"
)

func main() {
	c := cache.New[string](5*time.Minute, time.Minute)
	defer c.Close()

	p := workerpool.New[string](4, 100)
	defer p.Stop()

	exec := wrpool.New(c, p)

	value, err := exec.Do(context.Background(), "user:42",
		func(ctx context.Context) (string, error) {
			return "Alice", nil
		})
	if err != nil {
		fmt.Println("ошибка:", err)
		return
	}

	fmt.Println(value)
}
```

### API: пакет `cache`

| Метод | Описание |
| --- | --- |
| `New[T](defaultTTL, cleanupInterval time.Duration) *Cache[T]` | Создаёт кеш. `defaultTTL` использует `Set`; `0` — записи не истекают. `cleanupInterval` — период фоновой очистки; `0` отключает её. |
| `Set(key string, value T)` | Сохраняет значение с `defaultTTL`. |
| `SetWithTTL(key string, value T, ttl time.Duration)` | Сохраняет значение с явным TTL; `0` — вечно. |
| `Get(key string) (T, error)` | Возвращает значение либо нулевое значение `T` и ошибку. |
| `Delete(key string)` | Удаляет ключ. |
| `Len() int` | Количество записей в кеше, включая протухшие, которые ещё не убрал janitor. |
| `Close()` | Останавливает фоновую очистку. Идемпотентен, безопасен из нескольких горутин. |

Ошибки `Get` (сравнивать через `errors.Is`):

| Ошибка | Значение |
| --- | --- |
| `ErrKeyNotFound` | Ключа нет в кеше. |
| `ErrKeyExpired` | Ключ есть, но его TTL истёк. |

### API: пакет `workerpool`

| Тип | Описание |
| --- | --- |
| `Task[T]` | `func(ctx context.Context) (T, error)` — единица работы. |
| `Result[T]` | `Value T` + `Err error` — чем закончилась задача. |
| `Future[T]` | «Расписка», которую возвращает `Submit`. |
| `Pool[T]` | Сам пул. |

| Метод | Описание |
| --- | --- |
| `New[T](workers, queueSize int) *Pool[T]` | Создаёт пул и запускает `workers` горутин. Неположительные аргументы приводятся к `1`. |
| `Submit(task Task[T]) (*Future[T], error)` | Ставит задачу в очередь и возвращается сразу. После остановки пула возвращает `ErrPoolClosed`. |
| `Future.Wait(ctx context.Context) (T, error)` | Блокируется до завершения задачи или до отмены `ctx`. |
| `Stop()` | Мягкая остановка: перестать принимать задачи, доделать очередь, дождаться воркеров. Блокирующий и идемпотентный. |
| `StopNow()` | Жёсткая остановка: отменить контекст пула, бросить очередь, дождаться воркеров. Брошенные задачи получают `context.Canceled` через свой `Future`. |

### API: пакет `wrpool` (корень)

| Метод | Описание |
| --- | --- |
| `New[T](c *cache.Cache[T], p *workerpool.Pool[T]) *Executor[T]` | Связывает кеш и пул. Владельцем ни того, ни другого не становится. |
| `Do(ctx context.Context, key string, loader workerpool.Task[T]) (T, error)` | Возвращает значение по ключу: из кеша либо загрузив его через пул. |

Порядок работы `Do`:

1. Заглянуть в кеш. Попадание — сразу вернуть.
2. При промахе проверить, не грузит ли кто-то уже этот ключ. Если грузит —
   дождаться его результата, а не запускать вторую загрузку.
3. Иначе отдать `loader` в пул.
4. Успешный результат положить в кеш и отдать всем ожидающим.

### Примечания

- **Владение ресурсами.** `wrpool.New` принимает готовые кеш и пул и никогда их
  не закрывает. Вызывайте `c.Close()` и `p.Stop()` сами — иначе горутина
  janitor'а и горутины воркеров не освободятся.
- **`Close` не очищает кеш.** Он останавливает только janitor; `Set`, `Get` и
  `Delete` продолжают работать, но протухшие записи больше никто не убирает.
- **Протухло не значит удалено.** `Get` не отдаёт протухшую запись, но сама
  запись остаётся в памяти (и в `Len()`), пока её не уберёт janitor или не
  перезапишут.
- **Ошибки не кешируются.** Упавший `loader` будет вызван снова при следующем
  `Do`, поэтому разовый сбой не залипает на весь TTL. Обратная сторона:
  полностью сломанный бэкенд продолжает получать запросы.
- **Паника в задаче не убивает воркера.** Она перехватывается и приезжает
  вызывающему обычной ошибкой с префиксом `panic:`.
- **Отмена индивидуальна.** `loader` выполняется на собственном контексте пула,
  поэтому вызывающий, отменивший свой `ctx`, просто перестаёт ждать и не
  прерывает загрузку для остальных. Результат всё равно попадёт в кеш.
- **Результат задачи всегда есть кому принять.** У каждого `Future` буфер на
  одно значение, поэтому воркер не блокируется на отправке, даже если `Wait`
  никто не вызвал.
- У кеша нет ограничения по размеру и политики вытеснения.

### Тесты

```bash
go test -race -cover ./...
```

### Требования

Go 1.26.4 или новее.
