package api

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"sis/internal/task"
)

const testTimeout = 5 * time.Second

// ---- test processor: blocks until released or canceled, no sleeping ----

type blockProc struct {
	started chan string
	release chan struct{}
	once    sync.Once
}

func newBlockProc() *blockProc {
	return &blockProc{started: make(chan string, 1000), release: make(chan struct{})}
}

func (b *blockProc) Process(in string) (task.Result, error) {
	return b.ProcessContext(context.Background(), in)
}

func (b *blockProc) ProcessContext(ctx context.Context, in string) (task.Result, error) {
	b.started <- in
	select {
	case <-b.release:
		return task.TextAnalyzer{}.Process(in)
	case <-ctx.Done():
		return task.Result{}, ctx.Err()
	}
}

func (b *blockProc) Release() { b.once.Do(func() { close(b.release) }) }

func (b *blockProc) waitStarted(t *testing.T, n int) {
	t.Helper()
	for i := 0; i < n; i++ {
		select {
		case <-b.started:
		case <-time.After(testTimeout):
			t.Fatalf("only %d of %d tasks started", i, n)
		}
	}
}

// ---- environment ----

type env struct {
	mgr  *task.Manager
	pool *task.Pool
	srv  *Server
	ts   *httptest.Server
}

// newEnv builds a manager, a pool and a server behind httptest. The cleanup
// releases blocked tasks and stops everything, so no goroutine outlives a test.
func newEnv(t *testing.T, proc task.Processor, workers, queue int, opts ...task.Option) *env {
	t.Helper()
	mgr := task.NewManager(proc)
	pool, err := task.NewPool(mgr, workers, queue, opts...)
	if err != nil {
		t.Fatal(err)
	}
	srv := New(mgr, pool, nil)
	ts := httptest.NewServer(srv.Handler())
	t.Cleanup(func() {
		ts.Close()
		if b, ok := proc.(*blockProc); ok {
			b.Release()
		}
		pool.Shutdown()
	})
	return &env{mgr: mgr, pool: pool, srv: srv, ts: ts}
}

func (e *env) do(t *testing.T, method, path, body string) (*http.Response, []byte) {
	t.Helper()
	req, err := http.NewRequest(method, e.ts.URL+path, strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	return e.send(t, req)
}

func (e *env) send(t *testing.T, req *http.Request) (*http.Response, []byte) {
	t.Helper()
	resp, err := e.ts.Client().Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	data, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatal(err)
	}
	return resp, data
}

func decodeTask(t *testing.T, data []byte) taskResponse {
	t.Helper()
	var tr taskResponse
	if err := json.Unmarshal(data, &tr); err != nil {
		t.Fatalf("bad task JSON %q: %v", data, err)
	}
	return tr
}

func decodeErr(t *testing.T, data []byte) errorBody {
	t.Helper()
	var er errorResponse
	if err := json.Unmarshal(data, &er); err != nil || er.Error.Code == "" {
		t.Fatalf("not an error response: %q (%v)", data, err)
	}
	return er.Error
}

// post creates a task and returns its ID; it fails the test unless the answer is 202.
func (e *env) post(t *testing.T, body string) int {
	t.Helper()
	resp, data := e.do(t, http.MethodPost, "/tasks", body)
	if resp.StatusCode != http.StatusAccepted {
		t.Fatalf("POST %s = %d, body %s", body, resp.StatusCode, data)
	}
	return decodeTask(t, data).ID
}

// final waits (server-side, via ?wait=) until the task is final and returns it.
func (e *env) final(t *testing.T, id int) taskResponse {
	t.Helper()
	resp, data := e.do(t, http.MethodGet, fmt.Sprintf("/tasks/%d?wait=%ds", id, int(testTimeout.Seconds())), "")
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("GET /tasks/%d = %d, body %s", id, resp.StatusCode, data)
	}
	return decodeTask(t, data)
}

// ---- 1. successful task creation ----

func TestCreateTaskAccepted(t *testing.T) {
	e := newEnv(t, nil, 2, 4)
	resp, data := e.do(t, http.MethodPost, "/tasks", `{"text":"Сәлем, әлем! Қазақстан — менің Отаным."}`)

	if resp.StatusCode != http.StatusAccepted {
		t.Fatalf("status = %d, want 202; body %s", resp.StatusCode, data)
	}
	if ct := resp.Header.Get("Content-Type"); ct != "application/json" {
		t.Errorf("Content-Type = %q", ct)
	}
	got := decodeTask(t, data)
	if got.ID != 1 || got.Status != "queued" {
		t.Errorf("response = %+v, want id 1 and status queued", got)
	}
	if loc := resp.Header.Get("Location"); loc != "/tasks/1" {
		t.Errorf("Location = %q, want /tasks/1", loc)
	}
	if got.Result != nil {
		t.Error("202 must not wait for or contain a result")
	}
}

// ---- 2. invalid input and malformed JSON ----

func TestCreateTaskInvalidInput(t *testing.T) {
	e := newEnv(t, nil, 2, 4)
	tests := []struct {
		name     string
		body     string
		wantCode string
	}{
		{"empty body", ``, "malformed_json"},
		{"not JSON", `hello`, "malformed_json"},
		{"truncated JSON", `{"text":`, "malformed_json"},
		{"two objects", `{"text":"a"} {"text":"b"}`, "malformed_json"},
		{"array instead of object", `[]`, "invalid_input"},
		{"wrong field type", `{"text":123}`, "invalid_input"},
		{"unknown field", `{"txt":"a"}`, "invalid_input"},
		{"null", `null`, "invalid_input"},
		{"missing text", `{}`, "invalid_input"},
		{"empty text", `{"text":""}`, "invalid_input"},
		{"blank text", `{"text":"  \n\t "}`, "invalid_input"},
		{"text too long", `{"text":"` + strings.Repeat("a", task.MaxInputBytes+1) + `"}`, "invalid_input"},
		{"both text fields", `{"text":"a","text_base64":"YQ=="}`, "invalid_input"},
		{"bad base64", `{"text_base64":"!!!"}`, "invalid_input"},
		{"empty base64 text", `{"text_base64":""}`, "invalid_input"},
		{"negative delay", `{"text":"a","delay_ms":-1}`, "invalid_input"},
		{"huge delay", `{"text":"a","delay_ms":999999999}`, "invalid_input"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			resp, data := e.do(t, http.MethodPost, "/tasks", tt.body)
			if resp.StatusCode != http.StatusBadRequest {
				t.Fatalf("status = %d, want 400; body %s", resp.StatusCode, data)
			}
			if eb := decodeErr(t, data); eb.Code != tt.wantCode || eb.Message == "" {
				t.Errorf("error = %+v, want code %s and a message", eb, tt.wantCode)
			}
		})
	}
	if n := len(e.mgr.List()); n != 0 {
		t.Errorf("invalid requests created %d tasks", n)
	}
}

func TestCreateTaskBodyTooLarge(t *testing.T) {
	e := newEnv(t, nil, 2, 4)
	body := `{"text":"` + strings.Repeat("a", maxBodyBytes) + `"}`
	resp, data := e.do(t, http.MethodPost, "/tasks", body)
	if resp.StatusCode != http.StatusRequestEntityTooLarge {
		t.Fatalf("status = %d, want 413", resp.StatusCode)
	}
	if eb := decodeErr(t, data); eb.Code != "body_too_large" {
		t.Errorf("code = %s", eb.Code)
	}
}

// A client that does not set Content-Type (plain curl -d) must still work.
func TestCreateTaskWithoutContentType(t *testing.T) {
	e := newEnv(t, nil, 2, 4)
	req, _ := http.NewRequest(http.MethodPost, e.ts.URL+"/tasks", strings.NewReader(`{"text":"hello"}`))
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	if resp, data := e.send(t, req); resp.StatusCode != http.StatusAccepted {
		t.Fatalf("status = %d; body %s", resp.StatusCode, data)
	}
}

// ---- 3. + 5. retrieval of an existing task, statuses and data ----

func TestGetTaskReturnsResult(t *testing.T) {
	e := newEnv(t, nil, 2, 4)
	id := e.post(t, `{"text":"Сәлем, әлем! Қазақстан — менің Отаным."}`)

	got := e.final(t, id)
	if got.Status != "completed" || got.Result == nil {
		t.Fatalf("task = %+v, want completed with a result", got)
	}
	r := got.Result
	if r.Words != 6 || r.Characters != 38 || r.Bytes != 69 || r.Language != "kk" {
		t.Errorf("result = %+v, want 6 words, 38 characters, 69 bytes, language kk", r)
	}
	if got.WorkerID < 1 || got.WorkerID > 2 {
		t.Errorf("worker_id = %d, want 1 or 2", got.WorkerID)
	}
	if got.Error != "" {
		t.Errorf("a completed task has no error: %q", got.Error)
	}

	// Plain GET without ?wait= returns the same final state.
	resp, data := e.do(t, http.MethodGet, fmt.Sprintf("/tasks/%d", id), "")
	if resp.StatusCode != http.StatusOK || decodeTask(t, data).Status != "completed" {
		t.Errorf("GET = %d %s", resp.StatusCode, data)
	}
}

func TestInvalidUTF8TaskFailsOverHTTP(t *testing.T) {
	e := newEnv(t, nil, 2, 4)
	raw := base64.StdEncoding.EncodeToString([]byte{'a', 0xff, 0xfe})
	id := e.post(t, `{"text_base64":"`+raw+`"}`)

	got := e.final(t, id)
	if got.Status != "failed" || got.Result != nil || !strings.Contains(got.Error, "UTF-8") {
		t.Errorf("task = %+v, want failed because of invalid UTF-8", got)
	}
}

// ---- 4. retrieval of a nonexistent task ----

func TestGetTaskNotFoundAndBadID(t *testing.T) {
	e := newEnv(t, nil, 2, 4)
	tests := []struct {
		path     string
		want     int
		wantCode string
	}{
		{"/tasks/42", http.StatusNotFound, "task_not_found"},
		{"/tasks/abc", http.StatusBadRequest, "invalid_id"},
		{"/tasks/0", http.StatusBadRequest, "invalid_id"},
		{"/tasks/-5", http.StatusBadRequest, "invalid_id"},
		{"/tasks/1?wait=banana", http.StatusBadRequest, "invalid_wait"},
	}
	e.post(t, `{"text":"x"}`) // task 1 exists, so the last case reaches the wait check
	for _, tt := range tests {
		resp, data := e.do(t, http.MethodGet, tt.path, "")
		if resp.StatusCode != tt.want {
			t.Errorf("GET %s = %d, want %d; body %s", tt.path, resp.StatusCode, tt.want, data)
			continue
		}
		if eb := decodeErr(t, data); eb.Code != tt.wantCode {
			t.Errorf("GET %s code = %s, want %s", tt.path, eb.Code, tt.wantCode)
		}
	}
}

func TestMethodNotAllowedAndUnknownRoute(t *testing.T) {
	e := newEnv(t, nil, 2, 4)
	tests := []struct {
		method, path, allow string
		want                int
	}{
		{http.MethodPut, "/tasks", "GET, POST", http.StatusMethodNotAllowed},
		{http.MethodPost, "/tasks/1", "GET, DELETE", http.StatusMethodNotAllowed},
		{http.MethodPost, "/stats", "GET", http.StatusMethodNotAllowed},
		{http.MethodGet, "/nope", "", http.StatusNotFound},
	}
	for _, tt := range tests {
		resp, data := e.do(t, tt.method, tt.path, "")
		if resp.StatusCode != tt.want {
			t.Errorf("%s %s = %d, want %d", tt.method, tt.path, resp.StatusCode, tt.want)
		}
		if got := resp.Header.Get("Allow"); got != tt.allow {
			t.Errorf("%s %s Allow = %q, want %q", tt.method, tt.path, got, tt.allow)
		}
		decodeErr(t, data) // errors are always JSON
	}
}

// ---- 6. HTTP integration with asynchronous processing ----

// POST must return while the task is still being processed: the handler hands
// the task to the pool and does not process it itself.
func TestPostDoesNotWaitForProcessing(t *testing.T) {
	proc := newBlockProc()
	e := newEnv(t, proc, 2, 4)

	id := e.post(t, `{"text":"slow task"}`) // returns although the processor is blocked
	proc.waitStarted(t, 1)

	resp, data := e.do(t, http.MethodGet, fmt.Sprintf("/tasks/%d", id), "")
	got := decodeTask(t, data)
	if resp.StatusCode != http.StatusOK || got.Status != "processing" || got.Result != nil {
		t.Fatalf("while blocked: %d %+v, want processing without a result", resp.StatusCode, got)
	}

	proc.Release()
	if got := e.final(t, id); got.Status != "completed" || got.Result == nil || got.Result.Words != 2 {
		t.Errorf("after release: %+v, want completed with 2 words", got)
	}
}

// The wait is bounded: when the task does not finish in time, the current state
// is returned (200), not an error.
func TestWaitReturnsCurrentStateOnTimeout(t *testing.T) {
	proc := newBlockProc()
	e := newEnv(t, proc, 2, 4)
	id := e.post(t, `{"text":"blocked"}`)
	proc.waitStarted(t, 1)

	resp, data := e.do(t, http.MethodGet, fmt.Sprintf("/tasks/%d?wait=30ms", id), "")
	if got := decodeTask(t, data); resp.StatusCode != http.StatusOK || got.Status != "processing" {
		t.Errorf("got %d %+v, want 200 processing", resp.StatusCode, got)
	}
}

// ---- 7. concurrent HTTP requests ----

func TestConcurrentRequests(t *testing.T) {
	const n = 80
	e := newEnv(t, nil, 4, n)

	ids := make([]int, n)
	var wg sync.WaitGroup
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			ids[i] = e.post(t, fmt.Sprintf(`{"text":"задача номер %d"}`, i))
		}()
	}
	wg.Wait()

	seen := make(map[int]bool)
	for _, id := range ids {
		if id < 1 || seen[id] {
			t.Fatalf("IDs must be unique and positive, got %v", ids)
		}
		seen[id] = true
	}

	// Read every task concurrently as well.
	for _, id := range ids {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if got := e.final(t, id); got.Status != "completed" || got.Result.Words != 3 {
				t.Errorf("task %d = %+v", id, got)
			}
		}()
	}
	wg.Wait()

	if st := e.pool.Stats(); st.Completed != n || st.Failed != 0 {
		t.Errorf("stats = %+v, want %d completed", st, n)
	}
}

// ---- 8. full task queue ----

func TestFullQueueReturns503AndLeavesNoOrphan(t *testing.T) {
	proc := newBlockProc()
	e := newEnv(t, proc, 2, 1) // 2 running + 1 waiting = 3 accepted tasks

	e.post(t, `{"text":"one"}`)
	e.post(t, `{"text":"two"}`)
	proc.waitStarted(t, 2)
	e.post(t, `{"text":"three"}`) // fills the queue

	resp, data := e.do(t, http.MethodPost, "/tasks", `{"text":"four"}`)
	if resp.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("status = %d, want 503; body %s", resp.StatusCode, data)
	}
	if eb := decodeErr(t, data); eb.Code != "queue_full" {
		t.Errorf("code = %s, want queue_full", eb.Code)
	}
	if resp.Header.Get("Retry-After") == "" {
		t.Error("a full queue should say when to retry (Retry-After)")
	}
	if n := len(e.mgr.List()); n != 3 {
		t.Errorf("%d tasks stored, want 3: the rejected task must not stay behind", n)
	}

	// Once the workers are free, submissions work again.
	proc.Release()
	e.final(t, 1)
	e.final(t, 2)
	e.final(t, 3)
	if resp, data := e.do(t, http.MethodPost, "/tasks", `{"text":"five"}`); resp.StatusCode != http.StatusAccepted {
		t.Errorf("after the queue drained: %d %s", resp.StatusCode, data)
	}
}

// ---- 9. context cancellation ----

func TestCancelRunningTask(t *testing.T) {
	proc := newBlockProc() // never released: only cancellation can end the task
	e := newEnv(t, proc, 2, 2)
	id := e.post(t, `{"text":"to be canceled"}`)
	proc.waitStarted(t, 1)

	resp, data := e.do(t, http.MethodDelete, fmt.Sprintf("/tasks/%d", id), "")
	// 202: cancellation requested, the worker is stopping; 200: it already stopped.
	if resp.StatusCode != http.StatusAccepted && resp.StatusCode != http.StatusOK {
		t.Fatalf("DELETE = %d, body %s", resp.StatusCode, data)
	}
	got := e.final(t, id)
	if got.Status != "canceled" || got.Result != nil || got.Error == "" {
		t.Errorf("task = %+v, want canceled, no result, with a reason", got)
	}
}

func TestCancelQueuedTaskImmediately(t *testing.T) {
	proc := newBlockProc()
	e := newEnv(t, proc, 2, 2)
	e.post(t, `{"text":"a"}`)
	e.post(t, `{"text":"b"}`)
	proc.waitStarted(t, 2)
	queued := e.post(t, `{"text":"waiting"}`)

	resp, data := e.do(t, http.MethodDelete, fmt.Sprintf("/tasks/%d", queued), "")
	if got := decodeTask(t, data); resp.StatusCode != http.StatusOK || got.Status != "canceled" {
		t.Fatalf("DELETE = %d %+v, want 200 canceled", resp.StatusCode, got)
	}

	proc.Release()
	e.final(t, 1)
	e.final(t, 2)
	e.pool.Shutdown()
	select {
	case in := <-proc.started:
		t.Errorf("the canceled task was processed: %q", in)
	default:
	}
}

func TestCancelErrors(t *testing.T) {
	e := newEnv(t, nil, 2, 2)
	id := e.post(t, `{"text":"quick"}`)
	e.final(t, id)

	resp, data := e.do(t, http.MethodDelete, fmt.Sprintf("/tasks/%d", id), "")
	if resp.StatusCode != http.StatusConflict || decodeErr(t, data).Code != "already_finished" {
		t.Errorf("DELETE of a finished task = %d %s, want 409", resp.StatusCode, data)
	}
	if got := e.final(t, id); got.Status != "completed" {
		t.Errorf("a rejected cancel must not change the task: %+v", got)
	}
	if resp, _ := e.do(t, http.MethodDelete, "/tasks/99", ""); resp.StatusCode != http.StatusNotFound {
		t.Errorf("DELETE of an unknown task = %d, want 404", resp.StatusCode)
	}
	if resp, _ := e.do(t, http.MethodDelete, "/tasks/x", ""); resp.StatusCode != http.StatusBadRequest {
		t.Errorf("DELETE with a bad id = %d, want 400", resp.StatusCode)
	}
}

// The central requirement: the context of the HTTP request that created a task
// must not cancel the task. The client cancels its request right after the
// 202 and the task still completes.
func TestRequestContextDoesNotCancelAcceptedTask(t *testing.T) {
	proc := newBlockProc()
	e := newEnv(t, proc, 2, 2)

	ctx, cancel := context.WithCancel(context.Background())
	req, _ := http.NewRequestWithContext(ctx, http.MethodPost, e.ts.URL+"/tasks", strings.NewReader(`{"text":"survives"}`))
	resp, data := e.send(t, req)
	if resp.StatusCode != http.StatusAccepted {
		t.Fatalf("POST = %d %s", resp.StatusCode, data)
	}
	id := decodeTask(t, data).ID
	proc.waitStarted(t, 1)
	cancel() // the request context ends while the task is being processed

	proc.Release()
	if got := e.final(t, id); got.Status != "completed" || got.Result == nil {
		t.Errorf("task = %+v, want completed: the request context must not cancel it", got)
	}
}

func TestPostWithCanceledRequestCreatesNothing(t *testing.T) {
	e := newEnv(t, nil, 2, 2)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	req := httptest.NewRequest(http.MethodPost, "/tasks", strings.NewReader(`{"text":"x"}`)).WithContext(ctx)
	rec := httptest.NewRecorder()
	e.srv.Handler().ServeHTTP(rec, req)

	if rec.Code != http.StatusRequestTimeout {
		t.Errorf("status = %d, want 408", rec.Code)
	}
	if n := len(e.mgr.List()); n != 0 {
		t.Errorf("%d tasks created for a canceled request", n)
	}
}

// When the client of a long-poll disconnects, only the waiting stops: the
// handler returns and the task keeps running.
func TestLongPollStopsWhenClientGivesUp(t *testing.T) {
	proc := newBlockProc()
	e := newEnv(t, proc, 2, 2)
	id := e.post(t, `{"text":"keeps running"}`)
	proc.waitStarted(t, 1)

	ctx, cancel := context.WithCancel(context.Background())
	req := httptest.NewRequest(http.MethodGet, fmt.Sprintf("/tasks/%d?wait=10s", id), nil).WithContext(ctx)
	returned := make(chan struct{})
	go func() {
		defer close(returned)
		e.srv.Handler().ServeHTTP(httptest.NewRecorder(), req)
	}()
	cancel()
	select {
	case <-returned:
	case <-time.After(testTimeout):
		t.Fatal("the long-poll did not stop when its request context was canceled")
	}

	if got, _ := e.mgr.Get(id); got.State != task.Processing {
		t.Errorf("task = %s, want Processing: the client leaving must not cancel it", got.State)
	}
	proc.Release()
	if got := e.final(t, id); got.Status != "completed" {
		t.Errorf("task = %+v", got)
	}
}

// ---- 10. timeout behaviour ----

func TestTaskTimeoutOverHTTP(t *testing.T) {
	proc := newBlockProc() // never released: only the timeout can end the task
	e := newEnv(t, proc, 2, 2, task.WithTaskTimeout(30*time.Millisecond))
	id := e.post(t, `{"text":"too slow"}`)

	got := e.final(t, id)
	if got.Status != "failed" || got.Result != nil {
		t.Fatalf("task = %+v, want failed without a result", got)
	}
	if !strings.Contains(got.Error, "timed out") {
		t.Errorf("error = %q, want a timeout message", got.Error)
	}
}

func TestSimulatedDelayCanBeCanceledOverHTTP(t *testing.T) {
	e := newEnv(t, nil, 2, 2) // the real analyzer plus delay_ms
	id := e.post(t, `{"text":"demo","delay_ms":60000}`)
	if resp, data := e.do(t, http.MethodDelete, fmt.Sprintf("/tasks/%d", id), ""); resp.StatusCode >= 300 {
		t.Fatalf("DELETE = %d %s", resp.StatusCode, data)
	}
	if got := e.final(t, id); got.Status != "canceled" {
		t.Errorf("task = %+v, want canceled", got)
	}
}

// ---- list, stats, health ----

func TestListStatsAndHealth(t *testing.T) {
	e := newEnv(t, nil, 2, 4)
	e.final(t, e.post(t, `{"text":"one two"}`))
	e.final(t, e.post(t, `{"text":"three"}`))

	_, data := e.do(t, http.MethodGet, "/tasks", "")
	var list struct{ Tasks []taskResponse }
	if err := json.Unmarshal(data, &list); err != nil || len(list.Tasks) != 2 || list.Tasks[0].ID != 1 {
		t.Errorf("list = %s (%v)", data, err)
	}

	_, data = e.do(t, http.MethodGet, "/stats", "")
	var st statsResponse
	if err := json.Unmarshal(data, &st); err != nil {
		t.Fatal(err)
	}
	if st.Pool.Workers != 2 || st.Pool.QueueCapacity != 4 || st.Pool.Completed != 2 || st.Tasks["completed"] != 2 || st.Pool.Closed {
		t.Errorf("stats = %+v", st)
	}

	if resp, _ := e.do(t, http.MethodGet, "/healthz", ""); resp.StatusCode != http.StatusOK {
		t.Errorf("healthz = %d", resp.StatusCode)
	}
}

// ---- 11. + 12. graceful shutdown and rejection after shutdown begins ----

// startServer runs the real server on a loopback port (like main does).
func startServer(t *testing.T, e *env) (addr string, served <-chan error) {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	errc := make(chan error, 1)
	go func() { errc <- e.srv.Serve(ln) }()
	return ln.Addr().String(), errc
}

func TestGracefulShutdownFinishesAcceptedTasks(t *testing.T) {
	proc := newBlockProc()
	e := newEnv(t, proc, 2, 4)
	addr, served := startServer(t, e)

	// Submit through the real listener: two running, two queued.
	var ids []int
	for i := 0; i < 4; i++ {
		resp, err := http.Post("http://"+addr+"/tasks", "application/json", strings.NewReader(fmt.Sprintf(`{"text":"task %d"}`, i)))
		if err != nil {
			t.Fatal(err)
		}
		data, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		if resp.StatusCode != http.StatusAccepted {
			t.Fatalf("POST = %d %s", resp.StatusCode, data)
		}
		ids = append(ids, decodeTask(t, data).ID)
	}
	proc.waitStarted(t, 2)

	shutdownDone := make(chan error, 1)
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), testTimeout)
		defer cancel()
		shutdownDone <- e.srv.Shutdown(ctx)
	}()

	// Shutdown closes the pool before it signals quit, so once quit is closed
	// new submissions are already refused.
	<-e.srv.quit
	rec := httptest.NewRecorder()
	e.srv.Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/tasks", strings.NewReader(`{"text":"late"}`)))
	if rec.Code != http.StatusServiceUnavailable {
		t.Errorf("POST during shutdown = %d, want 503", rec.Code)
	}
	if eb := decodeErr(t, rec.Body.Bytes()); eb.Code != "shutting_down" {
		t.Errorf("code = %s, want shutting_down", eb.Code)
	}
	if rec.Header().Get("Retry-After") == "" {
		t.Error("a shutting-down server should send Retry-After")
	}
	if n := len(e.mgr.List()); n != 4 {
		t.Errorf("%d tasks stored, want 4: the late request must not create a task", n)
	}

	// The accepted tasks are still running, so Shutdown must still be waiting.
	select {
	case err := <-shutdownDone:
		t.Fatalf("Shutdown returned (%v) before accepted tasks finished", err)
	default:
	}

	proc.Release()
	if err := <-shutdownDone; err != nil {
		t.Fatalf("Shutdown = %v, want nil", err)
	}
	if err := <-served; err != nil {
		t.Errorf("Serve returned %v after a graceful shutdown, want nil", err)
	}
	for _, id := range ids {
		if got, _ := e.mgr.Get(id); got.State != task.Completed {
			t.Errorf("accepted task %d = %s, want Completed", id, got.State)
		}
	}
	if e.pool.Running() != 0 {
		t.Errorf("%d workers still running after Shutdown", e.pool.Running())
	}
	if _, err := http.Get("http://" + addr + "/healthz"); err == nil {
		t.Error("the server still accepts connections after Shutdown")
	}
}

func TestShutdownDeadlineCancelsTasksAndReportsTimeout(t *testing.T) {
	proc := newBlockProc() // never released
	e := newEnv(t, proc, 2, 2)
	_, served := startServer(t, e)
	var ids []int
	for i := 0; i < 3; i++ {
		ids = append(ids, e.post(t, fmt.Sprintf(`{"text":"t%d"}`, i)))
	}
	proc.waitStarted(t, 2)

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
	defer cancel()
	err := e.srv.Shutdown(ctx)
	if !errors.Is(err, task.ErrShutdownTimeout) {
		t.Fatalf("Shutdown = %v, want an error wrapping ErrShutdownTimeout", err)
	}
	<-served
	if e.pool.Running() != 0 {
		t.Errorf("%d workers still running after a forced shutdown", e.pool.Running())
	}
	for _, id := range ids {
		if got, _ := e.mgr.Get(id); got.State != task.Canceled {
			t.Errorf("task %d = %s, want Canceled (never Completed)", id, got.State)
		}
	}
}

func TestShutdownIsSafeToCallTwiceAndConcurrently(t *testing.T) {
	e := newEnv(t, nil, 2, 2)
	startServer(t, e)
	var wg sync.WaitGroup
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			ctx, cancel := context.WithTimeout(context.Background(), testTimeout)
			defer cancel()
			if err := e.srv.Shutdown(ctx); err != nil {
				t.Errorf("Shutdown: %v", err)
			}
		}()
	}
	wg.Wait()
	if resp, _ := e.do(t, http.MethodGet, "/healthz", ""); resp != nil && resp.StatusCode != http.StatusServiceUnavailable {
		t.Errorf("healthz after shutdown = %d, want 503", resp.StatusCode)
	}
}

// Long-polling requests must not hold up a shutdown.
func TestLongPollReturnsWhenShutdownStarts(t *testing.T) {
	proc := newBlockProc()
	e := newEnv(t, proc, 2, 2)
	id := e.post(t, `{"text":"slow"}`)
	proc.waitStarted(t, 1)

	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, fmt.Sprintf("/tasks/%d?wait=10s", id), nil)
	returned := make(chan struct{})
	go func() {
		defer close(returned)
		e.srv.Handler().ServeHTTP(rec, req)
	}()
	e.srv.quitOnce.Do(func() { close(e.srv.quit) }) // what Shutdown does first

	select {
	case <-returned:
	case <-time.After(testTimeout):
		t.Fatal("the long-poll kept waiting although shutdown started")
	}
	if rec.Code != http.StatusOK || decodeTask(t, rec.Body.Bytes()).Status != "processing" {
		t.Errorf("long-poll answer = %d %s", rec.Code, rec.Body.String())
	}
}

// ---- helpers of the package itself ----

func TestPreviewIsValidJSONForBrokenUTF8(t *testing.T) {
	p := preview("ok \xff\xfe " + strings.Repeat("я", 100))
	if _, err := json.Marshal(p); err != nil || !strings.HasSuffix(p, "...") {
		t.Errorf("preview = %q (%v)", p, err)
	}
	if got := newTaskResponse(task.Task{ID: 1, State: task.Failed, Input: "\xff", Err: "boom"}); got.Error != "boom" || got.Result != nil {
		t.Errorf("failed response = %+v", got)
	}
}

func TestRecovererTurnsPanicInto500(t *testing.T) {
	e := newEnv(t, nil, 2, 2)
	h := e.srv.recoverer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { panic("bug") }))
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/", bytes.NewReader(nil)))
	if rec.Code != http.StatusInternalServerError || decodeErr(t, rec.Body.Bytes()).Code != "internal_error" {
		t.Errorf("got %d %s", rec.Code, rec.Body.String())
	}
}
