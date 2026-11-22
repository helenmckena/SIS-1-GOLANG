package main

import (
	"errors"
	"fmt"
	"sort"
	"sync"
)

const (
	StatusPending    = "PENDING"
	StatusQueued     = "QUEUED"
	StatusProcessing = "PROCESSING"
	StatusCompleted  = "COMPLETED"
	StatusFailed     = "FAILED"
)

const (
	minutesPerPage = 2
	maxPages       = 5000
)

var (
	ErrBadInput         = errors.New("bad input")
	ErrExists           = errors.New("already exists")
	ErrNotFound         = errors.New("not found")
	ErrAlreadyProcessed = errors.New("already processed")
	ErrInvalidState     = errors.New("invalid state for this operation")
	ErrQueueFull        = errors.New("queue is full")
	ErrStopped          = errors.New("worker pool is stopped")
	ErrNotStarted       = errors.New("worker pool is not started")
	ErrAlreadyStarted   = errors.New("worker pool already started")
	ErrAlreadyStopped   = errors.New("worker pool already stopped")
	ErrBadConfig        = errors.New("bad pool config")
)

type BookResult struct {
	ReadingMinutes int
	Category       string
}

type Book struct {
	ID     string
	Title  string
	Pages  int
	Status string
	Result BookResult
	Error  string
}

type BookManager struct {
	mu    sync.RWMutex
	books map[string]*Book

	processFn func(Book) (BookResult, error)

	state   int
	queue   chan string
	wg      sync.WaitGroup
	workers int
}

func NewBookManager() *BookManager {
	return &BookManager{
		books:     make(map[string]*Book),
		processFn: analyzeBook,
	}
}

func analyzeBook(b Book) (BookResult, error) {
	if b.Pages > maxPages {
		return BookResult{}, fmt.Errorf("book %s has %d pages, max is %d", b.ID, b.Pages, maxPages)
	}

	category := "LONG"
	if b.Pages < 100 {
		category = "SHORT"
	} else if b.Pages < 500 {
		category = "MEDIUM"
	}

	return BookResult{
		ReadingMinutes: b.Pages * minutesPerPage,
		Category:       category,
	}, nil
}

func (m *BookManager) Add(id, title string, pages int) error {
	if id == "" || title == "" || pages <= 0 {
		return ErrBadInput
	}

	m.mu.Lock()
	defer m.mu.Unlock()

	if _, ok := m.books[id]; ok {
		return ErrExists
	}

	m.books[id] = &Book{
		ID:     id,
		Title:  title,
		Pages:  pages,
		Status: StatusPending,
	}
	return nil
}

func (m *BookManager) Get(id string) (Book, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()

	book, ok := m.books[id]
	if !ok {
		return Book{}, ErrNotFound
	}
	return *book, nil
}

func (m *BookManager) List() []Book {
	m.mu.RLock()
	defer m.mu.RUnlock()

	list := make([]Book, 0, len(m.books))
	for _, book := range m.books {
		list = append(list, *book)
	}
	sort.Slice(list, func(i, j int) bool { return list[i].ID < list[j].ID })
	return list
}

func (m *BookManager) Process(id string) error {
	m.mu.Lock()
	book, ok := m.books[id]
	if !ok {
		m.mu.Unlock()
		return ErrNotFound
	}
	if book.Status != StatusPending {
		m.mu.Unlock()
		return ErrAlreadyProcessed
	}
	book.Status = StatusProcessing
	input := *book
	m.mu.Unlock()

	result, err := m.processFn(input)
	m.finish(book, result, err)
	return err
}

func (m *BookManager) finish(book *Book, result BookResult, err error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	if err != nil {
		book.Status = StatusFailed
		book.Error = err.Error()
		return
	}
	book.Result = result
	book.Status = StatusCompleted
}
