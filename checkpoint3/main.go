// Qazaq Text Lab: a text analyzer with a Kazakh focus. It exposes an HTTP API
// backed by a concurrent worker pool (Checkpoint 3) and keeps the interactive
// terminal of Checkpoint 2 (flag -cli).
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"net"
	"os"
	"os/signal"
	"syscall"
	"time"

	"sis/internal/api"
	"sis/internal/cli"
	"sis/internal/task"
)

func main() {
	// The first SIGINT/SIGTERM cancels ctx and starts a graceful shutdown.
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	// After the first signal restore the default behaviour: a second Ctrl+C
	// kills the process at once if the graceful shutdown takes too long.
	go func() { <-ctx.Done(); stop() }()

	if err := run(ctx, os.Args[1:], os.Stdin, os.Stdout, os.Stderr, nil); err != nil {
		fmt.Fprintln(os.Stderr, "error:", err)
		os.Exit(1)
	}
}

// config holds the command-line settings.
type config struct {
	addr            string
	workers         int
	queue           int
	taskTimeout     time.Duration
	shutdownTimeout time.Duration
	terminal        bool
}

func parseFlags(args []string, stderr io.Writer) (config, error) {
	var c config
	fs := flag.NewFlagSet("sis", flag.ContinueOnError)
	fs.SetOutput(stderr)
	fs.StringVar(&c.addr, "addr", ":8080", "HTTP listen address")
	fs.IntVar(&c.workers, "workers", 3, "number of worker goroutines (at least 2)")
	fs.IntVar(&c.queue, "queue", 5, "capacity of the task queue")
	fs.DurationVar(&c.taskTimeout, "task-timeout", 30*time.Second, "processing timeout of one task (0 = none)")
	fs.DurationVar(&c.shutdownTimeout, "shutdown-timeout", 10*time.Second, "how long a graceful shutdown may take")
	fs.BoolVar(&c.terminal, "cli", false, "run the interactive terminal (Checkpoint 2) instead of the HTTP server")
	if err := fs.Parse(args); err != nil {
		return c, err
	}
	if c.shutdownTimeout <= 0 {
		return c, errors.New("-shutdown-timeout must be positive")
	}
	return c, nil
}

// run starts the application and returns after it has shut down. ready, if not
// nil, is called with the real listen address once the server accepts
// connections (used by tests with -addr 127.0.0.1:0).
func run(ctx context.Context, args []string, stdin io.Reader, stdout, stderr io.Writer, ready func(addr string)) error {
	cfg, err := parseFlags(args, stderr)
	if err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return nil
		}
		return err
	}
	if cfg.terminal {
		return cli.Run(stdin, stdout, cfg.workers, cfg.queue)
	}
	return runHTTP(ctx, cfg, stdout, stderr, ready)
}

func runHTTP(ctx context.Context, cfg config, stdout, stderr io.Writer, ready func(addr string)) error {
	logger := slog.New(slog.NewTextHandler(stderr, nil))

	mgr := task.NewManager(nil)
	pool, err := task.NewPool(mgr, cfg.workers, cfg.queue, task.WithTaskTimeout(cfg.taskTimeout))
	if err != nil {
		return err
	}
	srv := api.New(mgr, pool, logger)

	ln, err := net.Listen("tcp", cfg.addr)
	if err != nil {
		pool.Shutdown() // do not leave the workers running
		return fmt.Errorf("listen: %w", err)
	}
	serveErr := make(chan error, 1)
	go func() { serveErr <- srv.Serve(ln) }()

	fmt.Fprintf(stdout, "Qazaq Text Lab listening on http://%s (%d workers, queue %d, task timeout %s)\n",
		displayAddr(ln.Addr()), cfg.workers, cfg.queue, cfg.taskTimeout)
	fmt.Fprintln(stdout, "Press Ctrl+C for a graceful shutdown.")
	if ready != nil {
		ready(ln.Addr().String())
	}

	select {
	case <-ctx.Done():
		logger.Info("shutdown requested")
	case err := <-serveErr:
		// The server stopped by itself: stop the workers too.
		pool.Shutdown()
		return fmt.Errorf("server stopped: %w", err)
	}

	// A fresh context: ctx is already canceled, the shutdown has its own deadline.
	shutdownCtx, cancel := context.WithTimeout(context.Background(), cfg.shutdownTimeout)
	defer cancel()
	err = srv.Shutdown(shutdownCtx)
	<-serveErr // Serve returns right after the HTTP server is closed
	if err != nil {
		return fmt.Errorf("graceful shutdown did not finish cleanly: %w", err)
	}
	fmt.Fprintln(stdout, "Shutdown complete: all accepted tasks finished, workers stopped.")
	return nil
}

// displayAddr makes the listen address clickable: ":8080" listens on every
// interface, which is shown as localhost:8080.
func displayAddr(a net.Addr) string {
	host, port, err := net.SplitHostPort(a.String())
	if err != nil {
		return a.String()
	}
	if ip := net.ParseIP(host); host == "" || (ip != nil && ip.IsUnspecified()) {
		host = "localhost"
	}
	return net.JoinHostPort(host, port)
}
