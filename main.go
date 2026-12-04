package main

import (
	"context"
	"flag"
	"log"
	"net"
	"os"
	"os/signal"
	"syscall"
	"time"
)

func main() {
	addr := flag.String("addr", ":8080", "HTTP listen address")
	workers := flag.Int("workers", 3, "number of workers (at least 2)")
	queueSize := flag.Int("queue", 10, "task queue capacity (at least 1)")
	taskTimeout := flag.Duration("task-timeout", defaultTaskTimeout, "timeout for processing one task")
	shutdownTimeout := flag.Duration("shutdown-timeout", 10*time.Second, "time allowed for graceful shutdown")
	flag.Parse()

	if *taskTimeout <= 0 || *shutdownTimeout <= 0 {
		log.Fatal("timeouts must be greater than 0")
	}

	m := NewBookManager()
	m.taskTimeout = *taskTimeout

	if err := m.Start(*workers, *queueSize); err != nil {
		log.Fatalf("start worker pool: %v", err)
	}

	ln, err := net.Listen("tcp", *addr)
	if err != nil {
		m.Shutdown()
		log.Fatalf("listen: %v", err)
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	log.Printf("listening on %s (workers=%d, queue=%d)", ln.Addr(), *workers, *queueSize)

	if err := runServer(ctx, ln, m, *shutdownTimeout); err != nil {
		log.Printf("stopped with error: %v", err)
		stop()
		os.Exit(1)
	}
	log.Println("stopped gracefully")
}
