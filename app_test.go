package main

import (
	"context"
	"errors"
	"net"
	"net/http"
	"strings"
	"testing"
	"time"
)

func newTestClient() *http.Client {
	return &http.Client{
		Timeout:   testTimeout,
		Transport: &http.Transport{DisableKeepAlives: true},
	}
}

func startTestServer(t *testing.T, m *BookManager, shutdownTimeout time.Duration) (baseURL string, stop context.CancelFunc, result chan error) {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	ctx, stop := context.WithCancel(context.Background())
	result = make(chan error, 1)
	go func() { result <- runServer(ctx, ln, m, shutdownTimeout) }()
	return "http://" + ln.Addr().String(), stop, result
}

func TestRunServerGracefulShutdown(t *testing.T) {
	m := NewBookManager()
	m.Start(2, 20)
	baseURL, stop, result := startTestServer(t, m, testTimeout)
	client := newTestClient()

	const n = 8
	ids := make([]string, 0, n)
	for i := 0; i < n; i++ {
		resp, err := client.Post(baseURL+"/tasks", "application/json", strings.NewReader(`{"title":"Go","pages":300}`))
		if err != nil {
			t.Fatalf("post: %v", err)
		}
		rec := responseToRecorder(resp)
		if rec.Code != http.StatusAccepted {
			t.Fatalf("expected 202, got %d", rec.Code)
		}
		ids = append(ids, decodeTask(t, rec).ID)
	}

	stop()

	select {
	case err := <-result:
		if err != nil {
			t.Fatalf("expected clean shutdown, got %v", err)
		}
	case <-time.After(testTimeout * 2):
		t.Fatal("runServer did not return after shutdown")
	}

	for _, id := range ids {
		book, _ := m.Get(id)
		if book.Status != StatusCompleted {
			t.Errorf("accepted task %s was lost: status %s", id, book.Status)
		}
	}
	waitFor(t, "workers", func() { m.wg.Wait() })

	if resp, err := client.Post(baseURL+"/tasks", "application/json", strings.NewReader(`{"title":"Go","pages":300}`)); err == nil {
		resp.Body.Close()
		t.Error("server still accepts connections after shutdown")
	}
	if err := m.Submit(ids[0]); !errors.Is(err, ErrStopped) {
		t.Errorf("submit after shutdown: expected ErrStopped, got %v", err)
	}
}

func TestRunServerShutdownTimeout(t *testing.T) {
	m, started, _ := ctxBlockingManager()
	m.Start(2, 5)
	baseURL, stop, result := startTestServer(t, m, 50*time.Millisecond)
	client := newTestClient()

	resp, err := client.Post(baseURL+"/tasks", "application/json", strings.NewReader(`{"title":"Go","pages":300}`))
	if err != nil {
		t.Fatalf("post: %v", err)
	}
	id := decodeTask(t, responseToRecorder(resp)).ID
	waitStarted(t, started, 1)

	stop()

	select {
	case err := <-result:
		if !errors.Is(err, ErrShutdownTimeout) {
			t.Fatalf("expected ErrShutdownTimeout, got %v", err)
		}
	case <-time.After(testTimeout * 2):
		t.Fatal("runServer did not return after the shutdown deadline")
	}

	waitFor(t, "workers", func() { m.wg.Wait() })

	book, _ := m.Get(id)
	if book.Status == StatusCompleted {
		t.Errorf("interrupted task must not be COMPLETED")
	}
	if book.Status != StatusCanceled {
		t.Errorf("expected CANCELED, got %s", book.Status)
	}
}
