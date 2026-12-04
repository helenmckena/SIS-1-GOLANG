package main

import (
	"errors"
	"testing"
)

func TestAdd(t *testing.T) {
	m := NewBookManager()

	err := m.Add("1", "Go Book", 100)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	book := m.books["1"]
	if book.Title != "Go Book" {
		t.Errorf("expected title Go Book, got %s", book.Title)
	}
	if book.Status != StatusPending {
		t.Errorf("expected status %s, got %s", StatusPending, book.Status)
	}
}

func TestAddError(t *testing.T) {
	m := NewBookManager()

	err := m.Add("1", "", 0)
	if err == nil {
		t.Error("expected error for empty title and 0 pages, got nil")
	}
}

func TestAddDuplicate(t *testing.T) {
	m := NewBookManager()
	m.Add("1", "Go Book", 100)

	err := m.Add("1", "Other", 50)
	if !errors.Is(err, ErrExists) {
		t.Errorf("expected ErrExists, got %v", err)
	}
}

func TestGet(t *testing.T) {
	m := NewBookManager()
	m.Add("1", "Go Book", 100)

	book, err := m.Get("1")
	if err != nil || book.Title != "Go Book" {
		t.Fatalf("unexpected result: %+v, %v", book, err)
	}

	if _, err := m.Get("nope"); !errors.Is(err, ErrNotFound) {
		t.Errorf("expected ErrNotFound, got %v", err)
	}
}

func TestProcess(t *testing.T) {
	m := NewBookManager()
	m.Add("1", "Go Book", 300)

	if err := m.Process("1"); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	book, _ := m.Get("1")
	if book.Status != StatusCompleted {
		t.Errorf("expected %s, got %s", StatusCompleted, book.Status)
	}
	if book.Result.ReadingMinutes != 600 || book.Result.Category != "MEDIUM" {
		t.Errorf("wrong result: %+v", book.Result)
	}
}

func TestProcessError(t *testing.T) {
	m := NewBookManager()

	if err := m.Process("nope"); !errors.Is(err, ErrNotFound) {
		t.Errorf("expected ErrNotFound, got %v", err)
	}

	m.Add("1", "Go Book", 100)
	m.Process("1")
	if err := m.Process("1"); !errors.Is(err, ErrAlreadyProcessed) {
		t.Errorf("expected ErrAlreadyProcessed, got %v", err)
	}
}

func TestProcessFailed(t *testing.T) {
	m := NewBookManager()
	m.Add("1", "Huge", maxPages+1)

	if err := m.Process("1"); err == nil {
		t.Fatal("expected processing error")
	}

	book, _ := m.Get("1")
	if book.Status != StatusFailed || book.Error == "" {
		t.Errorf("expected FAILED with error text, got %+v", book)
	}
}

func TestAnalyzeBook(t *testing.T) {
	tests := []struct {
		pages    int
		category string
	}{
		{1, "SHORT"},
		{99, "SHORT"},
		{100, "MEDIUM"},
		{499, "MEDIUM"},
		{500, "LONG"},
		{maxPages, "LONG"},
	}

	for _, tt := range tests {
		res, err := analyzeBook(Book{ID: "x", Pages: tt.pages})
		if err != nil {
			t.Fatalf("pages %d: unexpected error %v", tt.pages, err)
		}
		if res.Category != tt.category || res.ReadingMinutes != tt.pages*minutesPerPage {
			t.Errorf("pages %d: wrong result %+v", tt.pages, res)
		}
	}
}
