package main

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"strings"
	"testing"
	"time"

	"sis/internal/task"
)

const testTimeout = 5 * time.Second

func TestRunServesAndShutsDownGracefully(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	addrCh := make(chan string, 1)
	var stdout, stderr bytes.Buffer
	done := make(chan error, 1)
	go func() {
		done <- run(ctx, []string{"-addr", "127.0.0.1:0", "-workers", "2", "-queue", "2"},
			strings.NewReader(""), &stdout, &stderr, func(addr string) { addrCh <- addr })
	}()

	var addr string
	select {
	case addr = <-addrCh:
	case err := <-done:
		t.Fatalf("run returned early: %v", err)
	case <-time.After(testTimeout):
		t.Fatal("the server did not start")
	}

	base := "http://" + addr
	// A client without keep-alive: no idle connection is left behind, so the
	// server's graceful shutdown does not depend on the client's connection pool.
	client := &http.Client{Transport: &http.Transport{DisableKeepAlives: true}}
	defer client.CloseIdleConnections()
	resp, err := client.Post(base+"/tasks", "application/json", strings.NewReader(`{"text":"Сәлем әлем"}`))
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusAccepted {
		t.Fatalf("POST = %d", resp.StatusCode)
	}
	resp, err = client.Get(base + "/tasks/1?wait=5s")
	if err != nil {
		t.Fatal(err)
	}
	body, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if !strings.Contains(string(body), `"status":"completed"`) {
		t.Fatalf("GET = %s", body)
	}

	cancel() // what SIGINT/SIGTERM does in main
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("run = %v, want nil after a graceful shutdown", err)
		}
	case <-time.After(testTimeout):
		t.Fatal("run did not return after the shutdown request")
	}
	if !strings.Contains(stdout.String(), "Shutdown complete") {
		t.Errorf("stdout = %q", stdout.String())
	}
	if _, err := client.Get(base + "/healthz"); err == nil {
		t.Error("the port is still open after shutdown")
	}
}

func TestRunRejectsBadConfiguration(t *testing.T) {
	// A port that is already taken.
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()

	tests := []struct {
		name string
		args []string
		want error
	}{
		{"too few workers", []string{"-addr", "127.0.0.1:0", "-workers", "1"}, task.ErrInvalidConfig},
		{"zero queue", []string{"-addr", "127.0.0.1:0", "-queue", "0"}, task.ErrInvalidConfig},
		{"unknown flag", []string{"-nope"}, nil},
		{"bad shutdown timeout", []string{"-shutdown-timeout", "0s"}, nil},
		{"port in use", []string{"-addr", ln.Addr().String()}, nil},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := run(context.Background(), tt.args, strings.NewReader(""), io.Discard, io.Discard, nil)
			if err == nil {
				t.Fatal("expected an error")
			}
			if tt.want != nil && !errors.Is(err, tt.want) {
				t.Errorf("err = %v, want %v", err, tt.want)
			}
		})
	}
}

func TestRunTerminalMode(t *testing.T) {
	in := strings.NewReader("run Сәлем әлем\nwait all\nquit\n")
	var out bytes.Buffer
	if err := run(context.Background(), []string{"-cli"}, in, &out, io.Discard, nil); err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{"Qazaq Text Lab", "Completed", "До свидания"} {
		if !strings.Contains(out.String(), want) {
			t.Errorf("terminal output misses %q:\n%s", want, out.String())
		}
	}
}

func TestHelpFlagIsNotAnError(t *testing.T) {
	var stderr bytes.Buffer
	if err := run(context.Background(), []string{"-h"}, strings.NewReader(""), io.Discard, &stderr, nil); err != nil {
		t.Errorf("-h returned %v", err)
	}
	if !strings.Contains(stderr.String(), "-addr") {
		t.Errorf("usage text misses the flags: %q", stderr.String())
	}
}
