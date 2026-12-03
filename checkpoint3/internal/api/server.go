// Package api is the HTTP layer of Qazaq Text Lab (Checkpoint 3).
//
// Handlers never process tasks themselves: POST /tasks only validates the
// input, creates a task and hands its ID to the worker pool, then returns
// 202 Accepted immediately. All analysis happens in the pool's workers.
package api

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"sync"
	"time"

	"sis/internal/task"
)

const (
	// maxBodyBytes limits the request body of POST /tasks. The text itself is
	// limited to task.MaxInputBytes; the rest is room for JSON escaping.
	maxBodyBytes = 1 << 20

	// maxWait caps the ?wait= parameter of GET /tasks/{id}.
	maxWait = 10 * time.Second
)

// Server connects the HTTP API to a task Manager and a worker Pool.
type Server struct {
	mgr  *task.Manager
	pool *task.Pool
	log  *slog.Logger
	http *http.Server

	// quit is closed when shutdown starts, so that long-polling requests
	// (GET /tasks/{id}?wait=...) return at once instead of delaying shutdown.
	quit     chan struct{}
	quitOnce sync.Once
}

// New creates a Server. A nil logger discards all log output.
func New(mgr *task.Manager, pool *task.Pool, logger *slog.Logger) *Server {
	if logger == nil {
		logger = slog.New(slog.NewTextHandler(io.Discard, nil))
	}
	s := &Server{mgr: mgr, pool: pool, log: logger, quit: make(chan struct{})}
	s.http = &http.Server{
		Handler:           s.Handler(),
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       15 * time.Second,
		WriteTimeout:      30 * time.Second,
		IdleTimeout:       60 * time.Second,
		ErrorLog:          slog.NewLogLogger(logger.Handler(), slog.LevelWarn),
	}
	return s
}

// Handler returns the routes wrapped in the logging and panic-recovery
// middleware. It can be used directly with httptest.
func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()

	// Method-specific patterns win over the method-less fallbacks below, so
	// a wrong method gets a JSON 405 with an Allow header, not a plain-text one.
	mux.HandleFunc("POST /tasks", s.createTask)
	mux.HandleFunc("GET /tasks", s.listTasks)
	mux.HandleFunc("/tasks", methodNotAllowed("GET, POST"))
	mux.HandleFunc("GET /tasks/{id}", s.getTask)
	mux.HandleFunc("DELETE /tasks/{id}", s.cancelTask)
	mux.HandleFunc("/tasks/{id}", methodNotAllowed("GET, DELETE"))
	mux.HandleFunc("GET /stats", s.stats)
	mux.HandleFunc("/stats", methodNotAllowed("GET"))
	mux.HandleFunc("GET /healthz", s.healthz)
	mux.HandleFunc("/healthz", methodNotAllowed("GET"))
	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		writeError(w, http.StatusNotFound, "not_found", "no such endpoint: "+r.URL.Path)
	})

	return s.recoverer(s.logRequests(mux))
}

// Serve accepts connections on ln until Shutdown or Close is called. It
// returns nil after a graceful shutdown.
func (s *Server) Serve(ln net.Listener) error {
	err := s.http.Serve(ln)
	if errors.Is(err, http.ErrServerClosed) {
		return nil
	}
	return err
}

// Shutdown stops the application gracefully, in this order:
//
//  1. the pool stops accepting tasks: POST /tasks now answers 503;
//  2. the HTTP server stops listening and waits for requests in progress;
//  3. the workers finish every accepted task and exit.
//
// All steps share the deadline of ctx. If it expires, running tasks are
// canceled and the returned error wraps task.ErrShutdownTimeout (or the HTTP
// shutdown error). Shutdown never waits longer than ctx allows (plus a short
// grace period) and is safe to call more than once.
func (s *Server) Shutdown(ctx context.Context) error {
	s.pool.Close() // step 1: no new submissions from this moment
	s.quitOnce.Do(func() { close(s.quit) })

	var errs []error
	if err := s.http.Shutdown(ctx); err != nil { // step 2
		errs = append(errs, fmt.Errorf("http server: %w", err))
		_ = s.http.Close() // drop connections that did not finish in time
	}
	if err := s.pool.ShutdownContext(ctx); err != nil { // step 3
		errs = append(errs, fmt.Errorf("worker pool: %w", err))
	}
	return errors.Join(errs...)
}
