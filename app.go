package main

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"time"
)

func runServer(ctx context.Context, ln net.Listener, m *BookManager, shutdownTimeout time.Duration) error {
	srv := &http.Server{
		Handler:           NewHandler(m),
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       10 * time.Second,
		WriteTimeout:      10 * time.Second,
		IdleTimeout:       60 * time.Second,
	}

	serveErr := make(chan error, 1)
	go func() {
		serveErr <- srv.Serve(ln)
	}()

	select {
	case err := <-serveErr:
		stopCtx, cancel := context.WithTimeout(context.Background(), shutdownTimeout)
		defer cancel()
		m.ShutdownContext(stopCtx)
		return err
	case <-ctx.Done():
	}

	shutdownCtx, cancel := context.WithTimeout(context.Background(), shutdownTimeout)
	defer cancel()

	var errs []error

	if err := srv.Shutdown(shutdownCtx); err != nil {
		errs = append(errs, fmt.Errorf("http server shutdown: %w", err))
		srv.Close()
	}
	if err := m.ShutdownContext(shutdownCtx); err != nil {
		errs = append(errs, fmt.Errorf("worker pool shutdown: %w", err))
	}

	return errors.Join(errs...)
}
