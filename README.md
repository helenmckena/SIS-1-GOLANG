# SIS-1-GOLANG: Book Manager (Checkpoint 3 - HTTP API, Context, Graceful Shutdown)

## What the project does

An in-memory Go application. A **task** is a **book** (`id`, `title`, `pages`).
Processing a book calculates:

- `reading_minutes = pages * 2`
- `category`: `SHORT` (< 100 pages), `MEDIUM` (< 500 pages), `LONG` (500+ pages)
- a book with more than 5000 pages cannot be processed, the task becomes `failed`

Checkpoint 1 (validation, storage, synchronous `Process`) and Checkpoint 2 (worker pool, bounded queue,
mutex synchronization) are still here. Checkpoint 3 adds an HTTP API, contexts with timeouts and
cancellation, and graceful shutdown.

## Files

| File | What is inside |
|------|----------------|
| `book.go` | `Book`, `BookManager`, statuses, errors, `Add`, `Get`, `List`, `Process`, `Cancel`, `analyzeBook`, `finish` |
| `pool.go` | worker pool: `Start`, `Submit`, `AddAndSubmit`, `Shutdown`, `ShutdownContext`, `worker`, `runTask` |
| `server.go` | HTTP handlers (`net/http`): create, get and cancel a task |
| `app.go` | `runServer`: starts the HTTP server and performs graceful shutdown |
| `main.go` | flags, signal handling, wiring everything together |
| `book_test.go`, `pool_test.go` | tests from Checkpoints 1 and 2 |
| `server_test.go`, `context_test.go`, `app_test.go` | tests for Checkpoint 3 |

## Build and run

```bash
go build -o bookmanager .
./bookmanager
```

or simply `go run .`. Flags (all optional):

| Flag | Default | Meaning |
|------|---------|---------|
| `-addr` | `:8080` | HTTP listen address |
| `-workers` | `3` | number of workers (at least 2) |
| `-queue` | `10` | queue capacity (at least 1) |
| `-task-timeout` | `5s` | time limit for processing one task |
| `-shutdown-timeout` | `10s` | time allowed for graceful shutdown |

Stop the application with `Ctrl+C` (SIGINT) or SIGTERM.

## HTTP API

| Method and path | Description | Success |
|-----------------|-------------|---------|
| `POST /tasks` | create a task and put it into the worker pool | `202 Accepted` |
| `GET /tasks/{id}` | task state and result | `200 OK` |
| `DELETE /tasks/{id}` | cancel a queued or processing task | `202 Accepted` |

Task statuses in JSON: `queued`, `processing`, `completed`, `failed`, `canceled`.

### Create a task

```bash
curl -i -X POST localhost:8080/tasks -d '{"title":"Go in Action","pages":300}'
```

```
HTTP/1.1 202 Accepted
Content-Type: application/json
Location: /tasks/book-1

{"id":"book-1","status":"queued"}
```

### Get a task

```bash
curl localhost:8080/tasks/book-1
```

```json
{"id":"book-1","title":"Go in Action","pages":300,"status":"completed","result":{"reading_minutes":600,"category":"MEDIUM"}}
```

A book with too many pages ends as `failed`:

```json
{"id":"book-2","title":"Huge","pages":9000,"status":"failed","error":"book book-2 has 9000 pages, max is 5000"}
```

### Cancel a task

```bash
curl -X DELETE localhost:8080/tasks/book-1
```

### Errors

All errors are JSON: `{"error": "message"}`.

| Situation | Status |
|-----------|--------|
| malformed JSON, unknown field, data after the JSON object, empty `title`, `pages <= 0` | `400 Bad Request` |
| body larger than 1 MB | `413 Request Entity Too Large` |
| task does not exist | `404 Not Found` |
| wrong method for a path | `405 Method Not Allowed` |
| cancel a task that is already finished (or not started) | `409 Conflict` |
| queue is full (`Retry-After: 1` header) | `503 Service Unavailable` |
| server is shutting down | `503 Service Unavailable` |

## How the HTTP API works with the worker pool

`POST /tasks` never processes a book itself. The handler validates the JSON, creates the task with a new
unique id (`book-N`) and calls `Submit`, which puts the id into the bounded queue (a buffered channel) and
returns immediately. The handler answers `202` with status `queued`. A worker takes the id from the
queue and processes the book in the background. `GET /tasks/{id}` only reads a copy of the task under the
mutex, so clients poll it until the status becomes `completed`, `failed` or `canceled`.

If the queue is full, `Submit` returns `ErrQueueFull` without blocking. The handler removes the task it
just created (it was never queued) and returns `503`, so rejected tasks do not stay in memory.

Handlers are safe for concurrent requests: all shared data (the map and every task) is protected by one
`sync.RWMutex` in `BookManager`, and `Get` and `List` return copies.

## Context cancellation and timeouts

- The manager has its own base context (`baseCtx`). It is **not** derived from any HTTP request, so a
  client that disconnects or a finished request can never cancel a task that was already accepted.
- Every task gets its own context: `context.WithTimeout(baseCtx, taskTimeout)` (5 s by default). The
  context is passed to the processing function, which stops as soon as `ctx.Done()` fires.
- **Timeout:** if the task takes longer than the timeout, it ends as `failed` with the error
  `task timed out`. It is never marked `completed` and has no result.
- **Cancellation of a task:** `DELETE /tasks/{id}` calls `Cancel`. A `queued` task becomes `canceled`
  immediately (the worker skips it when it takes the id from the queue). A `processing` task has its
  context canceled, the processing function returns `context.Canceled`, and the task ends as `canceled`.
- Cancel functions are stored per task in a map under the mutex and always removed in `finish`, and every
  context has `defer cancel()`, so there are no leaked timers or goroutines.
- `ShutdownContext(ctx)` uses a context deadline for shutdown (see below).
- The HTTP server also has read, write and idle timeouts.

## Graceful shutdown

On SIGINT or SIGTERM `runServer` does the following with one shared deadline (`-shutdown-timeout`):

1. `http.Server.Shutdown`: the server stops accepting new connections and waits for running requests.
   From this moment no new tasks can arrive over HTTP.
2. `BookManager.ShutdownContext`: under the mutex it sets the state to stopped (so `Submit` returns
   `ErrStopped`) and closes the queue channel. Workers finish everything that is already accepted
   (running tasks and the tasks in the queue) and exit. The method waits for all workers with a
   `WaitGroup`.
3. If everything finishes before the deadline, the application exits cleanly.
4. If the deadline expires, the base context is canceled. Running and queued tasks are interrupted and
   marked `canceled` (never `completed`), workers exit quickly, the HTTP server is closed, and the
   application reports `shutdown timed out` and exits with code 1. Completion of all accepted tasks is
   not guaranteed in this case.

Closing the channel and `Submit` use the same mutex, so there is no send on a closed channel, no data
race and no deadlock.

## Tests

```bash
gofmt -l .          # must print nothing
go vet ./...
go test ./...
go test -race ./...
```

On Windows `go test -race` needs a recent gcc (for example WinLibs); otherwise run it in WSL or in a
GitHub Codespace.
