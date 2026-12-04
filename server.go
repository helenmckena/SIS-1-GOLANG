package main

import (
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strings"
)

const maxBodyBytes = 1 << 20

type createRequest struct {
	Title string `json:"title"`
	Pages int    `json:"pages"`
}

type resultResponse struct {
	ReadingMinutes int    `json:"reading_minutes"`
	Category       string `json:"category"`
}

type taskResponse struct {
	ID     string          `json:"id"`
	Title  string          `json:"title,omitempty"`
	Pages  int             `json:"pages,omitempty"`
	Status string          `json:"status"`
	Result *resultResponse `json:"result,omitempty"`
	Error  string          `json:"error,omitempty"`
}

type errorResponse struct {
	Error string `json:"error"`
}

type apiServer struct {
	manager *BookManager
}

func NewHandler(m *BookManager) http.Handler {
	s := &apiServer{manager: m}

	mux := http.NewServeMux()
	mux.HandleFunc("POST /tasks", s.createTask)
	mux.HandleFunc("GET /tasks/{id}", s.getTask)
	mux.HandleFunc("DELETE /tasks/{id}", s.cancelTask)
	return mux
}

func newTaskResponse(b Book) taskResponse {
	resp := taskResponse{
		ID:     b.ID,
		Title:  b.Title,
		Pages:  b.Pages,
		Status: strings.ToLower(b.Status),
		Error:  b.Error,
	}
	if b.Status == StatusCompleted {
		resp.Result = &resultResponse{
			ReadingMinutes: b.Result.ReadingMinutes,
			Category:       b.Result.Category,
		}
	}
	return resp
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	json.NewEncoder(w).Encode(v)
}

func writeError(w http.ResponseWriter, status int, message string) {
	writeJSON(w, status, errorResponse{Error: message})
}

func (s *apiServer) addTask(title string, pages int) (string, error) {
	for {
		id := s.manager.newID()
		err := s.manager.Add(id, title, pages)
		if errors.Is(err, ErrExists) {
			continue
		}
		return id, err
	}
}

func (s *apiServer) createTask(w http.ResponseWriter, r *http.Request) {
	r.Body = http.MaxBytesReader(w, r.Body, maxBodyBytes)

	dec := json.NewDecoder(r.Body)
	dec.DisallowUnknownFields()

	var req createRequest
	if err := dec.Decode(&req); err != nil {
		var tooBig *http.MaxBytesError
		if errors.As(err, &tooBig) {
			writeError(w, http.StatusRequestEntityTooLarge, "request body is too large")
			return
		}
		writeError(w, http.StatusBadRequest, "malformed JSON: "+err.Error())
		return
	}
	if err := dec.Decode(&struct{}{}); err != io.EOF {
		writeError(w, http.StatusBadRequest, "malformed JSON: unexpected data after the object")
		return
	}

	title := strings.TrimSpace(req.Title)
	if title == "" {
		writeError(w, http.StatusBadRequest, "title is required")
		return
	}
	if req.Pages <= 0 {
		writeError(w, http.StatusBadRequest, "pages must be greater than 0")
		return
	}

	id, err := s.addTask(title, req.Pages)
	if err != nil {
		writeError(w, http.StatusInternalServerError, "cannot create task")
		return
	}

	if err := s.manager.Submit(id); err != nil {
		s.manager.discard(id)
		switch {
		case errors.Is(err, ErrQueueFull):
			w.Header().Set("Retry-After", "1")
			writeError(w, http.StatusServiceUnavailable, "task queue is full, try again later")
		case errors.Is(err, ErrStopped), errors.Is(err, ErrNotStarted):
			writeError(w, http.StatusServiceUnavailable, "server is not accepting tasks")
		default:
			writeError(w, http.StatusInternalServerError, "cannot submit task")
		}
		return
	}

	w.Header().Set("Location", "/tasks/"+id)
	writeJSON(w, http.StatusAccepted, taskResponse{
		ID:     id,
		Status: strings.ToLower(StatusQueued),
	})
}

func (s *apiServer) getTask(w http.ResponseWriter, r *http.Request) {
	book, err := s.manager.Get(r.PathValue("id"))
	if err != nil {
		writeError(w, http.StatusNotFound, "task not found")
		return
	}
	writeJSON(w, http.StatusOK, newTaskResponse(book))
}

func (s *apiServer) cancelTask(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")

	err := s.manager.Cancel(id)
	switch {
	case errors.Is(err, ErrNotFound):
		writeError(w, http.StatusNotFound, "task not found")
		return
	case errors.Is(err, ErrInvalidState):
		writeError(w, http.StatusConflict, "task cannot be canceled in its current state")
		return
	case err != nil:
		writeError(w, http.StatusInternalServerError, "cannot cancel task")
		return
	}

	book, err := s.manager.Get(id)
	if err != nil {
		writeError(w, http.StatusNotFound, "task not found")
		return
	}
	writeJSON(w, http.StatusAccepted, newTaskResponse(book))
}
