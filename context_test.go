package main

import (
	"context"
	"errors"
	"net/http"
	"testing"
	"time"
)

func ctxBlockingManager() (m *BookManager, started chan string, release chan struct{}) {
	m = NewBookManager()
	started = make(chan string, 100)
	release = make(chan struct{})

	m.processFn = func(ctx context.Context, b Book) (BookResult, error) {
		started <- b.ID
		select {
		case <-release:
			return analyzeBook(b)
		case <-ctx.Done():
			return BookResult{}, ctx.Err()
		}
	}
	return m, started, release
}

func TestTaskTimeout(t *testing.T) {
	m := NewBookManager()
	m.taskTimeout = 20 * time.Millisecond
	m.processFn = func(ctx context.Context, b Book) (BookResult, error) {
		<-ctx.Done()
		return BookResult{}, ctx.Err()
	}
	mustAdd(t, m, "1", 100)
	m.Start(2, 5)
	m.Submit("1")

	waitFor(t, "Shutdown", func() { m.Shutdown() })

	book, _ := m.Get("1")
	if book.Status != StatusFailed {
		t.Fatalf("expected FAILED after timeout, got %s", book.Status)
	}
	if book.Error != ErrTaskTimeout.Error() {
		t.Errorf("expected error %q, got %q", ErrTaskTimeout, book.Error)
	}
	if book.Result != (BookResult{}) {
		t.Errorf("timed out task must have no result, got %+v", book.Result)
	}
}

func TestTimeoutDoesNotAffectOtherTasks(t *testing.T) {
	m := NewBookManager()
	m.taskTimeout = 20 * time.Millisecond
	m.processFn = func(ctx context.Context, b Book) (BookResult, error) {
		if b.ID == "slow" {
			<-ctx.Done()
			return BookResult{}, ctx.Err()
		}
		return analyzeBook(b)
	}
	mustAdd(t, m, "slow", 100)
	mustAdd(t, m, "fast", 100)
	m.Start(2, 5)
	m.Submit("slow")
	m.Submit("fast")

	waitFor(t, "Shutdown", func() { m.Shutdown() })

	slow, _ := m.Get("slow")
	fast, _ := m.Get("fast")
	if slow.Status != StatusFailed {
		t.Errorf("slow: expected FAILED, got %s", slow.Status)
	}
	if fast.Status != StatusCompleted {
		t.Errorf("fast: expected COMPLETED, got %s", fast.Status)
	}
}

func TestProcessRespectsContext(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	if _, err := analyzeBookCtx(ctx, Book{ID: "1", Pages: 100}); !errors.Is(err, context.Canceled) {
		t.Errorf("expected context.Canceled, got %v", err)
	}

	res, err := analyzeBookCtx(context.Background(), Book{ID: "1", Pages: 100})
	if err != nil || res.ReadingMinutes != 200 {
		t.Errorf("unexpected result %+v, %v", res, err)
	}
}

func TestCancelProcessingTask(t *testing.T) {
	m, started, _ := ctxBlockingManager()
	mustAdd(t, m, "1", 100)
	m.Start(2, 5)
	m.Submit("1")
	waitStarted(t, started, 1)

	if err := m.Cancel("1"); err != nil {
		t.Fatalf("cancel: %v", err)
	}
	waitFor(t, "Shutdown", func() { m.Shutdown() })

	book, _ := m.Get("1")
	if book.Status != StatusCanceled {
		t.Fatalf("expected CANCELED, got %s", book.Status)
	}
	if book.Error != ErrCanceled.Error() {
		t.Errorf("expected error %q, got %q", ErrCanceled, book.Error)
	}
	if book.Result != (BookResult{}) {
		t.Errorf("canceled task must have no result, got %+v", book.Result)
	}
}

func TestCancelDoesNotAffectOtherTasks(t *testing.T) {
	m, started, release := ctxBlockingManager()
	mustAdd(t, m, "a", 100)
	mustAdd(t, m, "b", 100)
	m.Start(2, 5)
	m.Submit("a")
	m.Submit("b")
	waitStarted(t, started, 2)

	m.Cancel("a")
	close(release)
	waitFor(t, "Shutdown", func() { m.Shutdown() })

	a, _ := m.Get("a")
	b, _ := m.Get("b")
	if b.Status != StatusCompleted {
		t.Errorf("b: expected COMPLETED, got %s", b.Status)
	}
	if a.Status == StatusCompleted {
		t.Errorf("a: canceled task must not be COMPLETED")
	}
}

func TestCancelQueuedTask(t *testing.T) {
	m, started, release := blockingManager()
	for _, id := range []string{"a", "b", "c"} {
		mustAdd(t, m, id, 100)
	}
	m.Start(2, 5)
	for _, id := range []string{"a", "b", "c"} {
		m.Submit(id)
	}
	waitStarted(t, started, 2)

	if err := m.Cancel("c"); err != nil {
		t.Fatalf("cancel: %v", err)
	}
	c, _ := m.Get("c")
	if c.Status != StatusCanceled {
		t.Fatalf("expected CANCELED right away, got %s", c.Status)
	}

	close(release)
	waitFor(t, "Shutdown", func() { m.Shutdown() })

	for _, id := range []string{"a", "b"} {
		book, _ := m.Get(id)
		if book.Status != StatusCompleted {
			t.Errorf("%s: expected COMPLETED, got %s", id, book.Status)
		}
	}
	c, _ = m.Get("c")
	if c.Status != StatusCanceled {
		t.Errorf("c: status changed to %s", c.Status)
	}
	select {
	case id := <-started:
		t.Errorf("canceled task %s was processed", id)
	default:
	}
}

func TestCancelErrors(t *testing.T) {
	m := NewBookManager()
	mustAdd(t, m, "pending", 100)
	mustAdd(t, m, "done", 100)
	m.Process("done")

	if err := m.Cancel("nope"); !errors.Is(err, ErrNotFound) {
		t.Errorf("unknown id: expected ErrNotFound, got %v", err)
	}
	if err := m.Cancel("pending"); !errors.Is(err, ErrInvalidState) {
		t.Errorf("pending: expected ErrInvalidState, got %v", err)
	}
	if err := m.Cancel("done"); !errors.Is(err, ErrInvalidState) {
		t.Errorf("completed: expected ErrInvalidState, got %v", err)
	}
}

func TestCancelHTTP(t *testing.T) {
	m, started, _ := ctxBlockingManager()
	m.Start(2, 5)
	h := NewHandler(m)

	created := decodeTask(t, doRequest(t, h, http.MethodPost, "/tasks", `{"title":"Go","pages":100}`))
	waitStarted(t, started, 1)

	rec := doRequest(t, h, http.MethodDelete, "/tasks/"+created.ID, "")
	if rec.Code != http.StatusAccepted {
		t.Fatalf("expected 202, got %d (%s)", rec.Code, rec.Body.String())
	}

	waitFor(t, "Shutdown", func() { m.Shutdown() })

	resp := decodeTask(t, doRequest(t, h, http.MethodGet, "/tasks/"+created.ID, ""))
	if resp.Status != "canceled" || resp.Result != nil {
		t.Errorf("expected canceled task without result, got %+v", resp)
	}

	if rec := doRequest(t, h, http.MethodDelete, "/tasks/"+created.ID, ""); rec.Code != http.StatusConflict {
		t.Errorf("canceling a finished task: expected 409, got %d", rec.Code)
	}
	if rec := doRequest(t, h, http.MethodDelete, "/tasks/nope", ""); rec.Code != http.StatusNotFound {
		t.Errorf("unknown task: expected 404, got %d", rec.Code)
	}
}

func TestShutdownContextWaitsForAcceptedTasks(t *testing.T) {
	m, started, release := ctxBlockingManager()
	m.Start(2, 5)
	for _, id := range []string{"a", "b", "c", "d"} {
		mustAdd(t, m, id, 100)
		m.Submit(id)
	}
	waitStarted(t, started, 2)

	ctx, cancel := context.WithTimeout(context.Background(), testTimeout)
	defer cancel()

	result := make(chan error, 1)
	go func() { result <- m.ShutdownContext(ctx) }()

	close(release)

	select {
	case err := <-result:
		if err != nil {
			t.Fatalf("expected nil, got %v", err)
		}
	case <-time.After(testTimeout):
		t.Fatal("ShutdownContext never returned")
	}

	for _, id := range []string{"a", "b", "c", "d"} {
		book, _ := m.Get(id)
		if book.Status != StatusCompleted {
			t.Errorf("%s: expected COMPLETED, got %s", id, book.Status)
		}
	}
}

func TestShutdownTimeout(t *testing.T) {
	m, started, _ := ctxBlockingManager()
	m.Start(2, 5)
	for _, id := range []string{"a", "b", "c", "d"} {
		mustAdd(t, m, id, 100)
		m.Submit(id)
	}
	waitStarted(t, started, 2)

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
	defer cancel()

	var err error
	waitFor(t, "ShutdownContext", func() { err = m.ShutdownContext(ctx) })

	if !errors.Is(err, ErrShutdownTimeout) {
		t.Fatalf("expected ErrShutdownTimeout, got %v", err)
	}
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("expected the deadline error to be wrapped, got %v", err)
	}

	waitFor(t, "workers to terminate", func() { m.wg.Wait() })

	for _, id := range []string{"a", "b", "c", "d"} {
		book, _ := m.Get(id)
		if book.Status != StatusCanceled {
			t.Errorf("%s: expected CANCELED after forced stop, got %s", id, book.Status)
		}
	}
	if err := m.Submit("a"); !errors.Is(err, ErrStopped) {
		t.Errorf("submit after shutdown: expected ErrStopped, got %v", err)
	}
	if err := m.ShutdownContext(context.Background()); !errors.Is(err, ErrAlreadyStopped) {
		t.Errorf("second shutdown: expected ErrAlreadyStopped, got %v", err)
	}
}

func TestWorkersTerminateAfterShutdown(t *testing.T) {
	m := NewBookManager()
	m.Start(4, 5)

	waitFor(t, "Shutdown", func() { m.Shutdown() })
	waitFor(t, "workers", func() { m.wg.Wait() })
}
