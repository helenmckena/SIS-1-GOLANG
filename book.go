package main

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"strconv"
	"sync"
	"sync/atomic"
	"time"
)

const (
	StatusPending    = "PENDING"
	StatusQueued     = "QUEUED"
	StatusProcessing = "PROCESSING"
	StatusCompleted  = "COMPLETED"
	StatusFailed     = "FAILED"
	StatusCanceled   = "CANCELED"
)

const (
	minutesPerPage       = 2
	maxPages             = 5000
	simulatedWorkPerPage = 20 * time.Microsecond
	defaultTaskTimeout   = 5 * time.Second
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
	ErrTaskTimeout      = errors.New("task timed out")
	ErrCanceled         = errors.New("task canceled")
	ErrShutdownTimeout  = errors.New("shutdown timed out")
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

	processFn   func(context.Context, Book) (BookResult, error)
	taskTimeout time.Duration

	baseCtx    context.Context
	baseCancel context.CancelFunc
	cancels    map[string]context.CancelFunc

	lastID atomic.Int64

	state   int
	queue   chan string
	wg      sync.WaitGroup
	workers int
}

func NewBookManager() *BookManager {
	baseCtx, baseCancel := context.WithCancel(context.Background())
	return &BookManager{
		books:       make(map[string]*Book),
		processFn:   analyzeBookCtx,
		taskTimeout: defaultTaskTimeout,
		baseCtx:     baseCtx,
		baseCancel:  baseCancel,
		cancels:     make(map[string]context.CancelFunc),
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

func analyzeBookCtx(ctx context.Context, b Book) (BookResult, error) {
	if err := ctx.Err(); err != nil {
		return BookResult{}, err
	}
	if b.Pages > maxPages {
		return analyzeBook(b)
	}

	timer := time.NewTimer(time.Duration(b.Pages) * simulatedWorkPerPage)
	defer timer.Stop()

	select {
	case <-timer.C:
		return analyzeBook(b)
	case <-ctx.Done():
		return BookResult{}, ctx.Err()
	}
}

func (m *BookManager) newID() string {
	return "book-" + strconv.FormatInt(m.lastID.Add(1), 10)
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

func (m *BookManager) discard(id string) {
	m.mu.Lock()
	defer m.mu.Unlock()

	if book, ok := m.books[id]; ok && book.Status == StatusPending {
		delete(m.books, id)
	}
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

	ctx, cancel := context.WithTimeout(m.baseCtx, m.taskTimeout)
	defer cancel()

	result, err := m.processFn(ctx, input)
	m.finish(book, result, err)
	return err
}

func (m *BookManager) Cancel(id string) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	book, ok := m.books[id]
	if !ok {
		return ErrNotFound
	}

	switch book.Status {
	case StatusQueued:
		book.Status = StatusCanceled
		book.Error = ErrCanceled.Error()
		return nil
	case StatusProcessing:
		cancel, ok := m.cancels[id]
		if !ok {
			return fmt.Errorf("%w: book %s cannot be canceled", ErrInvalidState, id)
		}
		cancel()
		return nil
	default:
		return fmt.Errorf("%w: book %s is %s", ErrInvalidState, id, book.Status)
	}
}

func (m *BookManager) finish(book *Book, result BookResult, err error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	delete(m.cancels, book.ID)

	switch {
	case err == nil:
		book.Result = result
		book.Status = StatusCompleted
	case errors.Is(err, context.DeadlineExceeded):
		book.Status = StatusFailed
		book.Error = ErrTaskTimeout.Error()
	case errors.Is(err, context.Canceled):
		book.Status = StatusCanceled
		book.Error = ErrCanceled.Error()
	default:
		book.Status = StatusFailed
		book.Error = err.Error()
	}
}
