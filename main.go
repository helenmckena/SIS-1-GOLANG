package main

import (
	"errors"
	"fmt"
	"time"
)

func main() {
	m := NewBookManager()

	if err := m.Start(3, 4); err != nil {
		fmt.Println("start error:", err)
		return
	}

	books := []struct {
		id    string
		title string
		pages int
	}{
		{"1", "Go in Action", 300},
		{"2", "Short Story", 40},
		{"3", "War and Peace", 1200},
		{"4", "Clean Code", 464},
		{"5", "Learning Go", 380},
		{"6", "Huge Encyclopedia", 9000},
		{"7", "Pocket Guide", 80},
		{"8", "The Go Programming Language", 400},
	}

	for _, b := range books {
		if err := m.Add(b.id, b.title, b.pages); err != nil {
			fmt.Println("add error:", err)
			continue
		}

		for {
			err := m.Submit(b.id)
			if errors.Is(err, ErrQueueFull) {
				fmt.Println("queue is full, retry book", b.id)
				time.Sleep(5 * time.Millisecond)
				continue
			}
			if err != nil {
				fmt.Println("submit error:", err)
			}
			break
		}
	}

	if err := m.Shutdown(); err != nil {
		fmt.Println("shutdown error:", err)
	}

	for _, b := range m.List() {
		fmt.Printf("%s %-30s pages=%-5d %-10s result=%+v err=%q\n",
			b.ID, b.Title, b.Pages, b.Status, b.Result, b.Error)
	}
}
