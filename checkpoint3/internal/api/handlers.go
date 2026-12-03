package api

import (
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"runtime/debug"
	"strconv"
	"strings"
	"time"

	"sis/internal/task"
)

// ---- responses ----

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	// The status line is already sent; an encoding error can only mean that the
	// client went away, so there is nothing useful left to do with it.
	_ = json.NewEncoder(w).Encode(v)
}

func writeError(w http.ResponseWriter, status int, code, message string) {
	writeJSON(w, status, errorResponse{Error: errorBody{Code: code, Message: message}})
}

func methodNotAllowed(allow string) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Allow", allow)
		writeError(w, http.StatusMethodNotAllowed, "method_not_allowed",
			fmt.Sprintf("method %s is not allowed here; allowed: %s", r.Method, allow))
	}
}

// parseID reads the {id} path value.
func parseID(r *http.Request) (int, error) {
	id, err := strconv.Atoi(r.PathValue("id"))
	if err != nil || id < 1 {
		return 0, fmt.Errorf("task id must be a positive integer, got %q", r.PathValue("id"))
	}
	return id, nil
}

// ---- POST /tasks ----

// decodeCreate reads and validates the JSON body. It returns the text and the
// options, or an HTTP status with an error code and message.
func decodeCreate(w http.ResponseWriter, r *http.Request) (string, task.Options, int, string, string) {
	body := http.MaxBytesReader(w, r.Body, maxBodyBytes)
	dec := json.NewDecoder(body)
	dec.DisallowUnknownFields()

	var req createRequest
	if err := dec.Decode(&req); err != nil {
		var tooBig *http.MaxBytesError
		var syntax *json.SyntaxError
		var typeErr *json.UnmarshalTypeError
		switch {
		case errors.As(err, &tooBig):
			return "", task.Options{}, http.StatusRequestEntityTooLarge, "body_too_large",
				fmt.Sprintf("request body is larger than %d bytes", maxBodyBytes)
		case errors.Is(err, io.EOF):
			return "", task.Options{}, http.StatusBadRequest, "malformed_json", "request body is empty"
		case errors.As(err, &syntax):
			return "", task.Options{}, http.StatusBadRequest, "malformed_json",
				fmt.Sprintf("malformed JSON at byte %d", syntax.Offset)
		case errors.As(err, &typeErr):
			return "", task.Options{}, http.StatusBadRequest, "invalid_input",
				fmt.Sprintf("field %q has the wrong type (expected %s)", typeErr.Field, typeErr.Type)
		case strings.HasPrefix(err.Error(), "json: unknown field"):
			return "", task.Options{}, http.StatusBadRequest, "invalid_input",
				"unknown field: " + strings.TrimPrefix(err.Error(), "json: unknown field ")
		default:
			// For example the body ends in the middle of the JSON value.
			return "", task.Options{}, http.StatusBadRequest, "malformed_json", "malformed JSON: " + err.Error()
		}
	}
	// The body must be exactly one JSON object.
	if _, err := dec.Token(); !errors.Is(err, io.EOF) {
		return "", task.Options{}, http.StatusBadRequest, "malformed_json",
			"request body must contain a single JSON object"
	}

	var text string
	switch {
	case req.Text != nil && req.TextBase64 != nil:
		return "", task.Options{}, http.StatusBadRequest, "invalid_input",
			`use either "text" or "text_base64", not both`
	case req.Text != nil:
		text = *req.Text
	case req.TextBase64 != nil:
		raw, err := base64.StdEncoding.DecodeString(*req.TextBase64)
		if err != nil {
			return "", task.Options{}, http.StatusBadRequest, "invalid_input",
				`"text_base64" is not valid standard base64`
		}
		text = string(raw)
	default:
		return "", task.Options{}, http.StatusBadRequest, "invalid_input", `field "text" is required`
	}
	return text, task.Options{Delay: time.Duration(req.DelayMS) * time.Millisecond}, 0, "", ""
}

func (s *Server) createTask(w http.ResponseWriter, r *http.Request) {
	// Do not even read the body if the application is shutting down.
	if s.pool.IsClosed() {
		w.Header().Set("Retry-After", "5")
		writeError(w, http.StatusServiceUnavailable, "shutting_down",
			"the server is shutting down and no longer accepts tasks")
		return
	}

	text, opts, status, code, msg := decodeCreate(w, r)
	if status != 0 {
		writeError(w, status, code, msg)
		return
	}
	if opts.Delay < 0 || opts.Delay > task.MaxDelay {
		writeError(w, http.StatusBadRequest, "invalid_input",
			fmt.Sprintf(`"delay_ms" must be between 0 and %d`, task.MaxDelay.Milliseconds()))
		return
	}
	// The client may already be gone. Checking BEFORE the task is accepted is
	// the only place where the request context matters: once the task is in
	// the pool, nothing about this request can cancel it.
	if err := r.Context().Err(); err != nil {
		writeError(w, http.StatusRequestTimeout, "request_canceled", "the request was canceled before the task was created")
		return
	}

	t, err := s.mgr.CreateWith(text, opts)
	if err != nil {
		if errors.Is(err, task.ErrInvalidInput) {
			writeError(w, http.StatusBadRequest, "invalid_input", err.Error())
			return
		}
		s.internalError(w, r, err)
		return
	}

	if err := s.pool.Submit(t.ID); err != nil {
		// The task was never accepted: remove it so a rejected request leaves
		// no orphan Pending task behind.
		if derr := s.mgr.Discard(t.ID); derr != nil {
			s.log.Error("discard rejected task", "id", t.ID, "err", derr)
		}
		switch {
		case errors.Is(err, task.ErrQueueFull):
			w.Header().Set("Retry-After", "1")
			writeError(w, http.StatusServiceUnavailable, "queue_full",
				"the task queue is full, retry later")
		case errors.Is(err, task.ErrPoolClosed):
			w.Header().Set("Retry-After", "5")
			writeError(w, http.StatusServiceUnavailable, "shutting_down",
				"the server is shutting down and no longer accepts tasks")
		default:
			s.internalError(w, r, err)
		}
		return
	}

	// 202 reports the state at the moment of acceptance. The task is already
	// being handled by the pool; use GET /tasks/{id} to follow it.
	w.Header().Set("Location", "/tasks/"+strconv.Itoa(t.ID))
	writeJSON(w, http.StatusAccepted, taskResponse{ID: t.ID, Status: statusOf(task.Queued)})
}

// ---- GET /tasks/{id} ----

// getTask returns the current state of a task. With ?wait=<duration> (for
// example ?wait=2s, at most 10s) it waits for the task to reach a final state
// and returns earlier only if the client disconnects or the server shuts down.
// The wait is bound to the REQUEST context: when the client gives up, only the
// waiting stops, never the task.
func (s *Server) getTask(w http.ResponseWriter, r *http.Request) {
	id, err := parseID(r)
	if err != nil {
		writeError(w, http.StatusBadRequest, "invalid_id", err.Error())
		return
	}
	wait, err := parseWait(r)
	if err != nil {
		writeError(w, http.StatusBadRequest, "invalid_wait", err.Error())
		return
	}

	t, err := s.mgr.Get(id)
	if err != nil {
		s.taskError(w, r, err)
		return
	}
	if wait > 0 && !t.State.IsFinal() {
		done, err := s.mgr.Done(id)
		if err != nil {
			s.taskError(w, r, err)
			return
		}
		timer := time.NewTimer(wait)
		defer timer.Stop()
		select {
		case <-done:
		case <-timer.C:
		case <-s.quit:
		case <-r.Context().Done():
			return // the client is gone: nobody to answer
		}
		if t, err = s.mgr.Get(id); err != nil {
			s.taskError(w, r, err)
			return
		}
	}
	writeJSON(w, http.StatusOK, newTaskResponse(t))
}

func parseWait(r *http.Request) (time.Duration, error) {
	raw := r.URL.Query().Get("wait")
	if raw == "" {
		return 0, nil
	}
	d, err := time.ParseDuration(raw)
	if err != nil || d < 0 {
		return 0, fmt.Errorf(`"wait" must be a duration such as 500ms or 2s, got %q`, raw)
	}
	return min(d, maxWait), nil
}

// ---- DELETE /tasks/{id} ----

// cancelTask cancels a task that has not finished yet. 200: the task is
// Canceled. 202: cancellation of a running task was requested; the worker
// stops it cooperatively. 409: the task is already final.
func (s *Server) cancelTask(w http.ResponseWriter, r *http.Request) {
	id, err := parseID(r)
	if err != nil {
		writeError(w, http.StatusBadRequest, "invalid_id", err.Error())
		return
	}
	t, err := s.pool.Cancel(id)
	if err != nil {
		if errors.Is(err, task.ErrInvalidTransition) {
			writeError(w, http.StatusConflict, "already_finished", err.Error())
			return
		}
		s.taskError(w, r, err)
		return
	}
	status := http.StatusOK
	if t.State != task.Canceled {
		status = http.StatusAccepted
	}
	writeJSON(w, status, newTaskResponse(t))
}

// taskError maps manager errors to HTTP responses.
func (s *Server) taskError(w http.ResponseWriter, r *http.Request, err error) {
	if errors.Is(err, task.ErrTaskNotFound) {
		writeError(w, http.StatusNotFound, "task_not_found", err.Error())
		return
	}
	s.internalError(w, r, err)
}

func (s *Server) internalError(w http.ResponseWriter, r *http.Request, err error) {
	s.log.Error("internal error", "method", r.Method, "path", r.URL.Path, "err", err)
	writeError(w, http.StatusInternalServerError, "internal_error", "internal server error")
}

// ---- GET /tasks, /stats, /healthz ----

func (s *Server) listTasks(w http.ResponseWriter, r *http.Request) {
	tasks := s.mgr.List()
	out := make([]taskResponse, len(tasks))
	for i, t := range tasks {
		out[i] = newTaskResponse(t)
	}
	writeJSON(w, http.StatusOK, map[string]any{"tasks": out})
}

func (s *Server) stats(w http.ResponseWriter, r *http.Request) {
	ps := s.pool.Stats()
	counts := make(map[string]int)
	for state, n := range s.mgr.Counts() {
		counts[statusOf(state)] = n
	}
	writeJSON(w, http.StatusOK, statsResponse{
		Pool: poolStats{
			Workers: ps.Workers, WorkersRunning: ps.Running,
			QueueCapacity: ps.Capacity, QueueLength: ps.Queued,
			Completed: ps.Completed, Failed: ps.Failed, Canceled: ps.Canceled,
			PerWorker: ps.PerWorker, Closed: ps.Closed,
		},
		Tasks: counts,
	})
}

func (s *Server) healthz(w http.ResponseWriter, r *http.Request) {
	if s.pool.IsClosed() {
		writeJSON(w, http.StatusServiceUnavailable, map[string]string{"status": "shutting_down"})
		return
	}
	writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
}

// ---- middleware ----

// statusRecorder remembers the status code for the access log.
type statusRecorder struct {
	http.ResponseWriter
	status int
}

func (sr *statusRecorder) WriteHeader(code int) {
	sr.status = code
	sr.ResponseWriter.WriteHeader(code)
}

func (s *Server) logRequests(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		rec := &statusRecorder{ResponseWriter: w, status: http.StatusOK}
		next.ServeHTTP(rec, r)
		s.log.Info("request", "method", r.Method, "path", r.URL.Path,
			"status", rec.status, "duration", time.Since(start).Round(time.Microsecond))
	})
}

// recoverer turns a panic in a handler into a 500 response. Handlers do not
// panic on expected errors; this is only a safety net for bugs.
func (s *Server) recoverer(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		defer func() {
			if rec := recover(); rec != nil {
				s.log.Error("panic in handler", slog.Any("panic", rec), "stack", string(debug.Stack()))
				writeError(w, http.StatusInternalServerError, "internal_error", "internal server error")
			}
		}()
		next.ServeHTTP(w, r)
	})
}
