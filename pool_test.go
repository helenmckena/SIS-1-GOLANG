package main

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"
)

const testTimeout = 3 * time.Second

func blockingManager() (m *BookManager, started chan string, release chan struct{}) {
	m = NewBookManager()
	started = make(chan string, 100)
	release = make(chan struct{})

	m.processFn = func(_ context.Context, b Book) (BookResult, error) {
		started <- b.ID
		<-release
		return analyzeBook(b)
	}
	return m, started, release
}

func waitStarted(t *testing.T, started chan string, n int) {
	t.Helper()
	for i := 0; i < n; i++ {
		select {
		case <-started:
		case <-time.After(testTimeout):
			t.Fatalf("only %d of %d tasks started processing (no concurrency?)", i, n)
		}
	}
}

func mustAdd(t *testing.T, m *BookManager, id string, pages int) {
	t.Helper()
	if err := m.Add(id, "Book "+id, pages); err != nil {
		t.Fatalf("add %s: %v", id, err)
	}
}

func TestStart(t *testing.T) {
	m := NewBookManager()

	if err := m.Start(1, 5); !errors.Is(err, ErrBadConfig) {
		t.Errorf("1 worker: expected ErrBadConfig, got %v", err)
	}
	if err := m.Start(2, 0); !errors.Is(err, ErrBadConfig) {
		t.Errorf("queue 0: expected ErrBadConfig, got %v", err)
	}

	if err := m.Start(3, 5); err != nil {
		t.Fatalf("start: %v", err)
	}
	if err := m.Start(3, 5); !errors.Is(err, ErrAlreadyStarted) {
		t.Errorf("second start: expected ErrAlreadyStarted, got %v", err)
	}
	if err := m.Shutdown(); err != nil {
		t.Errorf("shutdown: %v", err)
	}
}

func TestSubmitBeforeStart(t *testing.T) {
	m := NewBookManager()
	mustAdd(t, m, "1", 100)

	if err := m.Submit("1"); !errors.Is(err, ErrNotStarted) {
		t.Errorf("expected ErrNotStarted, got %v", err)
	}
}

func TestSubmitAndProcess(t *testing.T) {
	m := NewBookManager()
	mustAdd(t, m, "1", 300)
	m.Start(2, 5)

	if err := m.Submit("1"); err != nil {
		t.Fatalf("submit: %v", err)
	}
	m.Shutdown()

	book, _ := m.Get("1")
	if book.Status != StatusCompleted {
		t.Fatalf("expected COMPLETED, got %s", book.Status)
	}
	if book.Result.ReadingMinutes != 600 || book.Result.Category != "MEDIUM" {
		t.Errorf("wrong result: %+v", book.Result)
	}
}

func TestSubmitDoesNotWaitForProcessing(t *testing.T) {
	m, started, release := blockingManager()
	mustAdd(t, m, "1", 100)
	m.Start(2, 5)

	done := make(chan error)
	go func() { done <- m.Submit("1") }()

	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("submit: %v", err)
		}
	case <-time.After(testTimeout):
		t.Fatal("Submit blocked until the task finished")
	}

	waitStarted(t, started, 1)
	book, _ := m.Get("1")
	if book.Status != StatusProcessing {
		t.Errorf("expected PROCESSING, got %s", book.Status)
	}

	close(release)
	m.Shutdown()
}

func TestProcessMultipleBooks(t *testing.T) {
	m := NewBookManager()
	const n = 50
	m.Start(4, n)

	for i := 0; i < n; i++ {
		id := fmt.Sprint(i)
		mustAdd(t, m, id, 10+i*20)
		if err := m.Submit(id); err != nil {
			t.Fatalf("submit %s: %v", id, err)
		}
	}
	m.Shutdown()

	for i := 0; i < n; i++ {
		id := fmt.Sprint(i)
		book, _ := m.Get(id)
		pages := 10 + i*20
		want, _ := analyzeBook(Book{ID: id, Pages: pages})

		if book.Status != StatusCompleted {
			t.Errorf("book %s: expected COMPLETED, got %s", id, book.Status)
		}
		if book.Result != want {
			t.Errorf("book %s: expected %+v, got %+v", id, want, book.Result)
		}
	}
}

func TestFailedProcessingInWorker(t *testing.T) {
	m := NewBookManager()
	mustAdd(t, m, "ok", 100)
	mustAdd(t, m, "huge", maxPages+1)
	m.Start(2, 5)
	m.Submit("ok")
	m.Submit("huge")
	m.Shutdown()

	ok, _ := m.Get("ok")
	huge, _ := m.Get("huge")
	if ok.Status != StatusCompleted {
		t.Errorf("ok: expected COMPLETED, got %s", ok.Status)
	}
	if huge.Status != StatusFailed || huge.Error == "" {
		t.Errorf("huge: expected FAILED with error, got %+v", huge)
	}
}

func TestTwoTasksRunConcurrently(t *testing.T) {
	m, started, release := blockingManager()
	mustAdd(t, m, "1", 100)
	mustAdd(t, m, "2", 200)
	m.Start(2, 5)
	m.Submit("1")
	m.Submit("2")

	waitStarted(t, started, 2)

	for _, id := range []string{"1", "2"} {
		book, _ := m.Get(id)
		if book.Status != StatusProcessing {
			t.Errorf("book %s: expected PROCESSING, got %s", id, book.Status)
		}
	}

	close(release)
	m.Shutdown()
}

func TestWorkerLimit(t *testing.T) {
	m, started, release := blockingManager()
	m.Start(2, 10)
	for i := 0; i < 6; i++ {
		id := fmt.Sprint(i)
		mustAdd(t, m, id, 100)
		m.Submit(id)
	}

	waitStarted(t, started, 2)

	select {
	case id := <-started:
		t.Fatalf("task %s started, but only 2 workers should be running", id)
	default:
	}

	queued, processing := 0, 0
	for _, b := range m.List() {
		switch b.Status {
		case StatusQueued:
			queued++
		case StatusProcessing:
			processing++
		}
	}
	if processing != 2 || queued != 4 {
		t.Errorf("expected 2 processing and 4 queued, got %d and %d", processing, queued)
	}

	close(release)
	m.Shutdown()
}

func TestSubmitErrors(t *testing.T) {
	m, started, release := blockingManager()
	mustAdd(t, m, "1", 100)
	mustAdd(t, m, "sync", 100)
	m.Start(2, 5)

	if err := m.Submit("nope"); !errors.Is(err, ErrNotFound) {
		t.Errorf("unknown id: expected ErrNotFound, got %v", err)
	}

	m.Submit("1")
	waitStarted(t, started, 1)

	if err := m.Submit("1"); !errors.Is(err, ErrInvalidState) {
		t.Errorf("processing book: expected ErrInvalidState, got %v", err)
	}

	close(release)

	if err := m.Process("sync"); err != nil {
		t.Fatalf("process: %v", err)
	}
	if err := m.Submit("sync"); !errors.Is(err, ErrInvalidState) {
		t.Errorf("completed book: expected ErrInvalidState, got %v", err)
	}

	m.Shutdown()
	if err := m.Submit("1"); !errors.Is(err, ErrStopped) {
		t.Errorf("after shutdown: expected ErrStopped, got %v", err)
	}
}

func TestQueueQueuedBookCannotBeSubmittedTwice(t *testing.T) {
	m, started, release := blockingManager()
	m.Start(2, 5)
	for _, id := range []string{"a", "b", "c"} {
		mustAdd(t, m, id, 100)
		m.Submit(id)
	}
	waitStarted(t, started, 2)

	if err := m.Submit("c"); !errors.Is(err, ErrInvalidState) {
		t.Errorf("queued book: expected ErrInvalidState, got %v", err)
	}

	close(release)
	m.Shutdown()
}

func TestQueueFull(t *testing.T) {
	m, started, release := blockingManager()
	m.Start(2, 2)

	for _, id := range []string{"w1", "w2"} {
		mustAdd(t, m, id, 100)
		m.Submit(id)
	}
	waitStarted(t, started, 2)

	for _, id := range []string{"q1", "q2"} {
		mustAdd(t, m, id, 100)
		if err := m.Submit(id); err != nil {
			t.Fatalf("submit %s: %v", id, err)
		}
	}

	mustAdd(t, m, "extra", 100)
	if err := m.Submit("extra"); !errors.Is(err, ErrQueueFull) {
		t.Fatalf("expected ErrQueueFull, got %v", err)
	}
	extra, _ := m.Get("extra")
	if extra.Status != StatusPending {
		t.Errorf("rejected book must stay PENDING, got %s", extra.Status)
	}

	close(release)
	m.Shutdown()

	for _, id := range []string{"w1", "w2", "q1", "q2"} {
		book, _ := m.Get(id)
		if book.Status != StatusCompleted {
			t.Errorf("book %s: expected COMPLETED, got %s", id, book.Status)
		}
	}
	extra, _ = m.Get("extra")
	if extra.Status != StatusPending {
		t.Errorf("extra book changed state to %s", extra.Status)
	}
}

func TestQueueFreesSpace(t *testing.T) {
	m, started, release := blockingManager()
	m.Start(2, 1)

	for _, id := range []string{"w1", "w2"} {
		mustAdd(t, m, id, 100)
		if err := m.Submit(id); err != nil {
			t.Fatalf("submit %s: %v", id, err)
		}
		waitStarted(t, started, 1)
	}

	mustAdd(t, m, "q1", 100)
	if err := m.Submit("q1"); err != nil {
		t.Fatalf("submit q1: %v", err)
	}

	mustAdd(t, m, "late", 100)
	if err := m.Submit("late"); !errors.Is(err, ErrQueueFull) {
		t.Fatalf("expected ErrQueueFull, got %v", err)
	}

	close(release)

	deadline := time.After(testTimeout)
	for {
		err := m.Submit("late")
		if err == nil {
			break
		}
		if !errors.Is(err, ErrQueueFull) {
			t.Fatalf("unexpected error: %v", err)
		}
		select {
		case <-deadline:
			t.Fatal("queue never got free space")
		default:
		}
	}

	m.Shutdown()
	late, _ := m.Get("late")
	if late.Status != StatusCompleted {
		t.Errorf("late: expected COMPLETED, got %s", late.Status)
	}
}

func TestConcurrentAccess(t *testing.T) {
	m := NewBookManager()
	const n = 100
	m.Start(4, n)

	var wg sync.WaitGroup

	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			id := fmt.Sprint(i)
			if err := m.AddAndSubmit(id, "Book "+id, 50+i); err != nil {
				t.Errorf("book %s: %v", id, err)
			}
		}(i)
	}

	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 200; j++ {
				m.Get(fmt.Sprint(j % n))
				m.List()
			}
		}()
	}

	wg.Wait()
	m.Shutdown()

	list := m.List()
	if len(list) != n {
		t.Fatalf("expected %d books, got %d", n, len(list))
	}
	for _, b := range list {
		if b.Status != StatusCompleted {
			t.Errorf("book %s: expected COMPLETED, got %s", b.ID, b.Status)
		}
	}
}

func TestShutdownWaitsForWorkers(t *testing.T) {
	m, started, release := blockingManager()
	m.Start(3, 10)
	for i := 0; i < 5; i++ {
		id := fmt.Sprint(i)
		mustAdd(t, m, id, 100)
		m.Submit(id)
	}
	waitStarted(t, started, 3)

	done := make(chan struct{})
	go func() {
		m.Shutdown()
		close(done)
	}()

	select {
	case <-done:
		t.Fatal("Shutdown returned while workers were still processing")
	default:
	}

	close(release)

	select {
	case <-done:
	case <-time.After(testTimeout):
		t.Fatal("Shutdown never returned (workers did not terminate)")
	}

	for i := 0; i < 5; i++ {
		book, _ := m.Get(fmt.Sprint(i))
		if book.Status != StatusCompleted {
			t.Errorf("book %d: expected COMPLETED, got %s", i, book.Status)
		}
	}
}

func TestShutdownTwice(t *testing.T) {
	m := NewBookManager()
	m.Start(2, 2)

	if err := m.Shutdown(); err != nil {
		t.Fatalf("first shutdown: %v", err)
	}
	if err := m.Shutdown(); !errors.Is(err, ErrAlreadyStopped) {
		t.Errorf("second shutdown: expected ErrAlreadyStopped, got %v", err)
	}
}

func TestShutdownWithoutStart(t *testing.T) {
	m := NewBookManager()
	if err := m.Shutdown(); err != nil {
		t.Fatalf("shutdown: %v", err)
	}
	if err := m.Start(2, 2); !errors.Is(err, ErrStopped) {
		t.Errorf("start after shutdown: expected ErrStopped, got %v", err)
	}
}

func TestSubmitDuringShutdown(t *testing.T) {
	m := NewBookManager()
	const n = 200
	m.Start(3, 10)

	for i := 0; i < n; i++ {
		mustAdd(t, m, fmt.Sprint(i), 100)
	}

	var wg sync.WaitGroup
	var mu sync.Mutex
	accepted := []string{}

	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(id string) {
			defer wg.Done()
			err := m.Submit(id)
			switch {
			case err == nil:
				mu.Lock()
				accepted = append(accepted, id)
				mu.Unlock()
			case errors.Is(err, ErrQueueFull), errors.Is(err, ErrStopped):

			default:
				t.Errorf("book %s: unexpected error %v", id, err)
			}
		}(fmt.Sprint(i))
	}

	wg.Add(1)
	go func() {
		defer wg.Done()
		m.Shutdown()
	}()

	wg.Wait()

	for _, id := range accepted {
		book, _ := m.Get(id)
		if book.Status != StatusCompleted {
			t.Errorf("accepted book %s was lost: status %s", id, book.Status)
		}
	}
}
