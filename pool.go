package main

import (
	"context"
	"fmt"
)

const (
	stateIdle = iota
	stateRunning
	stateStopped
)

func (m *BookManager) Start(workers, queueSize int) error {
	if workers < 2 || queueSize < 1 {
		return fmt.Errorf("%w: need workers >= 2 and queueSize >= 1", ErrBadConfig)
	}

	m.mu.Lock()
	defer m.mu.Unlock()

	switch m.state {
	case stateRunning:
		return ErrAlreadyStarted
	case stateStopped:
		return ErrStopped
	}

	m.queue = make(chan string, queueSize)
	m.workers = workers
	m.state = stateRunning

	m.wg.Add(workers)
	for i := 0; i < workers; i++ {
		go m.worker(m.queue)
	}
	return nil
}

func (m *BookManager) Submit(id string) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	switch m.state {
	case stateIdle:
		return ErrNotStarted
	case stateStopped:
		return ErrStopped
	}

	book, ok := m.books[id]
	if !ok {
		return ErrNotFound
	}
	if book.Status != StatusPending {
		return fmt.Errorf("%w: book %s is %s", ErrInvalidState, id, book.Status)
	}

	select {
	case m.queue <- id:
		book.Status = StatusQueued
		return nil
	default:
		return ErrQueueFull
	}
}

func (m *BookManager) AddAndSubmit(id, title string, pages int) error {
	if err := m.Add(id, title, pages); err != nil {
		return err
	}
	return m.Submit(id)
}

func (m *BookManager) Shutdown() error {
	return m.ShutdownContext(context.Background())
}

func (m *BookManager) ShutdownContext(ctx context.Context) error {
	m.mu.Lock()
	if m.state == stateStopped {
		m.mu.Unlock()
		return ErrAlreadyStopped
	}
	wasRunning := m.state == stateRunning
	m.state = stateStopped
	if wasRunning {
		close(m.queue)
	}
	m.mu.Unlock()

	done := make(chan struct{})
	go func() {
		m.wg.Wait()
		close(done)
	}()

	select {
	case <-done:
		m.baseCancel()
		return nil
	case <-ctx.Done():
		m.baseCancel()
		return fmt.Errorf("%w: %w", ErrShutdownTimeout, ctx.Err())
	}
}

func (m *BookManager) worker(queue <-chan string) {
	defer m.wg.Done()

	for id := range queue {
		m.runTask(id)
	}
}

func (m *BookManager) runTask(id string) {
	ctx, cancel := context.WithTimeout(m.baseCtx, m.taskTimeout)
	defer cancel()

	m.mu.Lock()
	book, ok := m.books[id]

	if !ok || book.Status != StatusQueued {
		m.mu.Unlock()
		return
	}
	book.Status = StatusProcessing
	m.cancels[id] = cancel
	input := *book
	m.mu.Unlock()

	result, err := m.processFn(ctx, input)

	m.finish(book, result, err)
}
