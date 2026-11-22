# SIS-1-GOLANG: Book Manager (Checkpoint 2 - Concurrent Processing)

## What the project does

A small in-memory Go application. A **task** is a **book**:

- input: `ID`, `Title`, `Pages`
- processing: calculates the reading time and the category of the book
  - `ReadingMinutes = Pages * 2`
  - `Category`: `SHORT` (< 100 pages), `MEDIUM` (< 500 pages), `LONG` (500+ pages)
  - a book with more than 5000 pages can't be processed -> the task becomes `FAILED`
- result: `BookResult{ReadingMinutes, Category}` stored inside the book

Checkpoint 1 is still here: `Add`, `Get`, `Process` (synchronous), input validation,
unique IDs and the old tests. Checkpoint 2 adds a worker pool on top of it.

## Files

| File | What is inside |
|------|----------------|
| `book.go` | `Book`, `BookManager`, statuses, errors, `Add`, `Get`, `List`, `Process`, `analyzeBook` |
| `pool.go` | worker pool: `Start`, `Submit`, `AddAndSubmit`, `Shutdown`, `worker`, `runTask` |
| `main.go` | small demo |
| `book_test.go` | tests from Checkpoint 1 (+ a few new) |
| `pool_test.go` | concurrency tests |

## How tasks are created and submitted

```go
m := NewBookManager()
m.Start(3, 4)                  // 3 workers, queue capacity 4

m.Add("1", "Go in Action", 300) // creates a book, status PENDING
m.Submit("1")                   // puts it in the queue and returns immediately
m.AddAndSubmit("2", "Clean Code", 464) // both in one call

m.Shutdown()                    // stop + wait for workers
book, _ := m.Get("1")           // book.Status, book.Result
```

`Submit` does **not** wait for the processing. It only puts the book ID into the queue.

## Worker pool

```
 Submit(id) ---> [ queue: chan string, capacity N ] ---> Worker 1 --\
                                                    ---> Worker 2 ---+--> books map (protected by mu)
                                                    ---> Worker 3 --/
```

- **Workers:** fixed number, given in `Start(workers, queueSize)`. At least 2 are required
  (the demo in `main.go` uses 3).
- **Queue:** a buffered channel of book IDs, capacity = `queueSize` (the demo uses 4).
- Each worker is a goroutine with `for id := range queue`, so it stays alive and takes
  the next book after finishing the previous one. No goroutine is created per task.
- The order in which books finish is **not** guaranteed and nothing depends on it.

## What happens when the queue is full

`Submit` does **not block**. It returns `ErrQueueFull` and the book stays `PENDING`
(it is not marked as queued or processing), so the caller can try again later.
This is done with `select { case queue <- id: ... default: return ErrQueueFull }`.

## Task lifecycle

```
PENDING --Submit--> QUEUED --worker takes it--> PROCESSING --> COMPLETED
                                                           \-> FAILED
```

| From | To | When |
|------|----|------|
| `PENDING` | `QUEUED` | `Submit` accepted the book |
| `QUEUED` | `PROCESSING` | a worker took the book from the queue |
| `PROCESSING` | `COMPLETED` | processing succeeded, result is saved |
| `PROCESSING` | `FAILED` | processing returned an error, `Error` field is filled |
| `PENDING` | `PROCESSING` -> `COMPLETED/FAILED` | synchronous `Process` from Checkpoint 1 |

Not allowed (returns `ErrInvalidState`): submitting a book that is `QUEUED`,
`PROCESSING`, `COMPLETED` or `FAILED`. There are no retries.

A worker starts a book only if its status is `QUEUED` and changes it to `PROCESSING`
inside the same locked section, so two workers can never process the same book.

## How shared data is synchronized

- All books are stored in `map[string]*Book` inside `BookManager`.
- One `sync.RWMutex` (`mu`) protects the **map and all fields of every book** (`Status`, `Result`, `Error`)
  and also the pool state (`state`, `queue`).
  - `Add`, `Submit`, `Shutdown`, status changes in workers -> `Lock`
  - `Get`, `List` -> `RLock`
- `Get` and `List` return **copies** of books, so a caller can't read a book while a worker changes it.
- The lock is **not held** while a book is being processed. A worker locks, switches the status to
  `PROCESSING`, copies the book, unlocks, runs `processFn` on the copy, and locks again only to save the result.
  Because of this, workers really run in parallel and readers are not blocked by long tasks.
- Only one mutex is used and it is never taken twice in the same goroutine, so there is no lock-ordering deadlock.

## How workers are stopped

`Shutdown()`:

1. takes the lock, sets state to `stopped` and closes the queue channel (only `Shutdown` closes it);
2. releases the lock;
3. calls `wg.Wait()` until all workers exit.

Why it is safe:

- `Submit` checks the state and sends to the channel under the **same lock** as `Shutdown` closes it,
  so `Submit` can never send to a closed channel (no panic).
- After the channel is closed workers still read all books that are already in the buffer
  (`range` ends only when the channel is closed **and** empty), so accepted books are not lost.
- After `Shutdown`, `Submit` returns `ErrStopped`.
- Calling `Shutdown` twice returns `ErrAlreadyStopped` (no panic).
- `wg.Add(workers)` is called before the goroutines are started.

## How to run

```bash
go run .             # demo
go test ./...        # tests
go test -race ./...  # tests with race detector
go vet ./...
gofmt -l .           # must print nothing
```
