package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"
)

func doRequest(t *testing.T, h http.Handler, method, path, body string) *httptest.ResponseRecorder {
	t.Helper()
	req := httptest.NewRequest(method, path, strings.NewReader(body))
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	return rec
}

func decodeTask(t *testing.T, rec *httptest.ResponseRecorder) taskResponse {
	t.Helper()
	var resp taskResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatalf("response is not valid JSON: %v (%s)", err, rec.Body.String())
	}
	return resp
}

func decodeError(t *testing.T, rec *httptest.ResponseRecorder) string {
	t.Helper()
	var resp errorResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatalf("error response is not valid JSON: %v (%s)", err, rec.Body.String())
	}
	return resp.Error
}

func waitFor(t *testing.T, what string, fn func()) {
	t.Helper()
	done := make(chan struct{})
	go func() {
		fn()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(testTimeout):
		t.Fatalf("%s did not finish in time", what)
	}
}

func TestCreateTaskHTTP(t *testing.T) {
	m := NewBookManager()
	m.Start(2, 5)
	h := NewHandler(m)

	rec := doRequest(t, h, http.MethodPost, "/tasks", `{"title":"Go in Action","pages":300}`)

	if rec.Code != http.StatusAccepted {
		t.Fatalf("expected 202, got %d (%s)", rec.Code, rec.Body.String())
	}
	if ct := rec.Header().Get("Content-Type"); ct != "application/json" {
		t.Errorf("expected application/json, got %q", ct)
	}
	resp := decodeTask(t, rec)
	if resp.ID == "" {
		t.Fatal("response has no id")
	}
	if resp.Status != "queued" {
		t.Errorf("expected status queued, got %q", resp.Status)
	}
	if loc := rec.Header().Get("Location"); loc != "/tasks/"+resp.ID {
		t.Errorf("unexpected Location header %q", loc)
	}

	m.Shutdown()

	book, err := m.Get(resp.ID)
	if err != nil {
		t.Fatalf("task was not stored: %v", err)
	}
	if book.Title != "Go in Action" || book.Pages != 300 {
		t.Errorf("wrong stored data: %+v", book)
	}
	if book.Status != StatusCompleted {
		t.Errorf("expected COMPLETED, got %s", book.Status)
	}
}

func TestCreateTaskInvalidInput(t *testing.T) {
	tests := []struct {
		name string
		body string
	}{
		{"empty body", ``},
		{"not json", `hello`},
		{"broken json", `{"title":`},
		{"json array", `[]`},
		{"missing title", `{"pages":10}`},
		{"blank title", `{"title":"   ","pages":10}`},
		{"missing pages", `{"title":"Go"}`},
		{"zero pages", `{"title":"Go","pages":0}`},
		{"negative pages", `{"title":"Go","pages":-5}`},
		{"wrong type", `{"title":"Go","pages":"ten"}`},
		{"unknown field", `{"title":"Go","pages":10,"author":"me"}`},
		{"trailing data", `{"title":"Go","pages":10}{"title":"Go2","pages":10}`},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			m := NewBookManager()
			m.Start(2, 5)
			defer m.Shutdown()
			h := NewHandler(m)

			rec := doRequest(t, h, http.MethodPost, "/tasks", tt.body)

			if rec.Code != http.StatusBadRequest {
				t.Fatalf("expected 400, got %d (%s)", rec.Code, rec.Body.String())
			}
			if decodeError(t, rec) == "" {
				t.Error("error message is empty")
			}
			if n := len(m.List()); n != 0 {
				t.Errorf("invalid input must not create tasks, got %d", n)
			}
		})
	}
}

func TestCreateTaskBodyTooLarge(t *testing.T) {
	m := NewBookManager()
	m.Start(2, 5)
	defer m.Shutdown()

	body := `{"title":"` + strings.Repeat("a", 2<<20) + `","pages":10}`
	rec := doRequest(t, NewHandler(m), http.MethodPost, "/tasks", body)

	if rec.Code != http.StatusRequestEntityTooLarge {
		t.Fatalf("expected 413, got %d", rec.Code)
	}
}

func TestGetTaskHTTP(t *testing.T) {
	m, started, release := blockingManager()
	m.Start(2, 5)
	h := NewHandler(m)

	created := decodeTask(t, doRequest(t, h, http.MethodPost, "/tasks", `{"title":"Go Book","pages":300}`))
	waitStarted(t, started, 1)

	rec := doRequest(t, h, http.MethodGet, "/tasks/"+created.ID, "")
	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d", rec.Code)
	}
	resp := decodeTask(t, rec)
	if resp.ID != created.ID || resp.Status != "processing" {
		t.Errorf("expected processing task %s, got %+v", created.ID, resp)
	}
	if resp.Result != nil {
		t.Errorf("result must not be present while processing, got %+v", resp.Result)
	}

	close(release)
	m.Shutdown()

	rec = doRequest(t, h, http.MethodGet, "/tasks/"+created.ID, "")
	resp = decodeTask(t, rec)
	if resp.Status != "completed" {
		t.Fatalf("expected completed, got %q", resp.Status)
	}
	if resp.Result == nil || resp.Result.ReadingMinutes != 600 || resp.Result.Category != "MEDIUM" {
		t.Errorf("wrong result: %+v", resp.Result)
	}
}

func TestGetTaskFailedHTTP(t *testing.T) {
	m := NewBookManager()
	m.Start(2, 5)
	h := NewHandler(m)

	created := decodeTask(t, doRequest(t, h, http.MethodPost, "/tasks", `{"title":"Huge","pages":9000}`))
	m.Shutdown()

	resp := decodeTask(t, doRequest(t, h, http.MethodGet, "/tasks/"+created.ID, ""))
	if resp.Status != "failed" || resp.Error == "" || resp.Result != nil {
		t.Errorf("expected failed task with error and no result, got %+v", resp)
	}
}

func TestGetTaskNotFound(t *testing.T) {
	m := NewBookManager()
	m.Start(2, 5)
	defer m.Shutdown()

	rec := doRequest(t, NewHandler(m), http.MethodGet, "/tasks/nope", "")

	if rec.Code != http.StatusNotFound {
		t.Fatalf("expected 404, got %d", rec.Code)
	}
	if decodeError(t, rec) == "" {
		t.Error("error message is empty")
	}
}

func TestWrongMethodsAndPaths(t *testing.T) {
	m := NewBookManager()
	m.Start(2, 5)
	defer m.Shutdown()
	h := NewHandler(m)

	tests := []struct {
		method, path string
		want         int
	}{
		{http.MethodPut, "/tasks", http.StatusMethodNotAllowed},
		{http.MethodGet, "/tasks", http.StatusMethodNotAllowed},
		{http.MethodPost, "/tasks/book-1", http.StatusMethodNotAllowed},
		{http.MethodGet, "/unknown", http.StatusNotFound},
	}
	for _, tt := range tests {
		rec := doRequest(t, h, tt.method, tt.path, "")
		if rec.Code != tt.want {
			t.Errorf("%s %s: expected %d, got %d", tt.method, tt.path, tt.want, rec.Code)
		}
	}
}

func TestHTTPUsesWorkerPool(t *testing.T) {
	m, started, release := blockingManager()
	m.Start(2, 5)
	h := NewHandler(m)

	var rec *httptest.ResponseRecorder
	waitFor(t, "POST /tasks (must not wait for processing)", func() {
		rec = doRequest(t, h, http.MethodPost, "/tasks", `{"title":"Go","pages":100}`)
	})
	if rec.Code != http.StatusAccepted {
		t.Fatalf("expected 202, got %d", rec.Code)
	}
	resp := decodeTask(t, rec)

	select {
	case id := <-started:
		if id != resp.ID {
			t.Errorf("worker got task %s, handler created %s", id, resp.ID)
		}
	case <-time.After(testTimeout):
		t.Fatal("the task was never taken by a worker")
	}

	close(release)
	m.Shutdown()
}

func TestConcurrentHTTPRequests(t *testing.T) {
	m := NewBookManager()
	const n = 50
	m.Start(4, n)
	h := NewHandler(m)

	var wg sync.WaitGroup
	var mu sync.Mutex
	ids := make(map[string]int)

	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(pages int) {
			defer wg.Done()

			body := fmt.Sprintf(`{"title":"Book %d","pages":%d}`, pages, pages)
			rec := doRequest(t, h, http.MethodPost, "/tasks", body)
			if rec.Code != http.StatusAccepted {
				t.Errorf("expected 202, got %d (%s)", rec.Code, rec.Body.String())
				return
			}
			resp := decodeTask(t, rec)

			mu.Lock()
			ids[resp.ID] = pages
			mu.Unlock()

			if got := doRequest(t, h, http.MethodGet, "/tasks/"+resp.ID, ""); got.Code != http.StatusOK {
				t.Errorf("GET %s: expected 200, got %d", resp.ID, got.Code)
			}
		}(10 + i*10)
	}
	wg.Wait()

	if len(ids) != n {
		t.Fatalf("expected %d unique ids, got %d", n, len(ids))
	}

	m.Shutdown()

	for id, pages := range ids {
		resp := decodeTask(t, doRequest(t, h, http.MethodGet, "/tasks/"+id, ""))
		if resp.Status != "completed" {
			t.Errorf("task %s: expected completed, got %q", id, resp.Status)
			continue
		}
		if resp.Result == nil || resp.Result.ReadingMinutes != pages*minutesPerPage {
			t.Errorf("task %s: wrong result %+v for %d pages", id, resp.Result, pages)
		}
	}
}

func TestQueueFullHTTP(t *testing.T) {
	m, started, release := blockingManager()
	m.Start(2, 1)
	h := NewHandler(m)
	const body = `{"title":"Go","pages":100}`

	for i := 0; i < 2; i++ {
		if rec := doRequest(t, h, http.MethodPost, "/tasks", body); rec.Code != http.StatusAccepted {
			t.Fatalf("worker task %d: expected 202, got %d", i, rec.Code)
		}
		waitStarted(t, started, 1)
	}
	if rec := doRequest(t, h, http.MethodPost, "/tasks", body); rec.Code != http.StatusAccepted {
		t.Fatalf("queued task: expected 202, got %d", rec.Code)
	}

	rec := doRequest(t, h, http.MethodPost, "/tasks", body)
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("full queue: expected 503, got %d", rec.Code)
	}
	if rec.Header().Get("Retry-After") == "" {
		t.Error("expected Retry-After header")
	}
	if decodeError(t, rec) == "" {
		t.Error("error message is empty")
	}
	if n := len(m.List()); n != 3 {
		t.Errorf("rejected task must not stay in storage: expected 3 tasks, got %d", n)
	}

	close(release)
	m.Shutdown()

	for _, b := range m.List() {
		if b.Status != StatusCompleted {
			t.Errorf("task %s: expected COMPLETED, got %s", b.ID, b.Status)
		}
	}
}

func TestRejectTasksAfterShutdownHTTP(t *testing.T) {
	m := NewBookManager()
	h := NewHandler(m)
	const body = `{"title":"Go","pages":100}`

	if rec := doRequest(t, h, http.MethodPost, "/tasks", body); rec.Code != http.StatusServiceUnavailable {
		t.Errorf("before start: expected 503, got %d", rec.Code)
	}

	m.Start(2, 5)
	if rec := doRequest(t, h, http.MethodPost, "/tasks", body); rec.Code != http.StatusAccepted {
		t.Fatalf("running: expected 202, got %d", rec.Code)
	}

	m.Shutdown()
	rec := doRequest(t, h, http.MethodPost, "/tasks", body)
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("after shutdown: expected 503, got %d", rec.Code)
	}
	if n := len(m.List()); n != 1 {
		t.Errorf("task rejected after shutdown must not be stored: expected 1 task, got %d", n)
	}
}

func TestRequestContextDoesNotCancelTask(t *testing.T) {
	m := NewBookManager()
	started := make(chan string, 1)
	release := make(chan struct{})
	ctxErr := make(chan error, 1)

	m.processFn = func(ctx context.Context, b Book) (BookResult, error) {
		started <- b.ID
		<-release
		ctxErr <- ctx.Err()
		return analyzeBook(b)
	}
	m.Start(2, 5)

	reqCtx, cancelReq := context.WithCancel(context.Background())
	req := httptest.NewRequest(http.MethodPost, "/tasks", strings.NewReader(`{"title":"Go","pages":100}`)).WithContext(reqCtx)
	rec := httptest.NewRecorder()
	NewHandler(m).ServeHTTP(rec, req)
	cancelReq()

	if rec.Code != http.StatusAccepted {
		t.Fatalf("expected 202, got %d", rec.Code)
	}
	id := decodeTask(t, rec).ID

	waitStarted(t, started, 1)
	close(release)
	m.Shutdown()

	if err := <-ctxErr; err != nil {
		t.Errorf("task context was canceled together with the request: %v", err)
	}
	book, _ := m.Get(id)
	if book.Status != StatusCompleted {
		t.Errorf("expected COMPLETED, got %s", book.Status)
	}
}

func responseToRecorder(resp *http.Response) *httptest.ResponseRecorder {
	defer resp.Body.Close()
	rec := httptest.NewRecorder()
	rec.Code = resp.StatusCode
	io.Copy(rec.Body, resp.Body)
	return rec
}
