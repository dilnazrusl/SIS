package task

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"
)

// ctxProc is a ContextProcessor that blocks every task until it is released or
// its context ends. It reports every task that has started, so tests never
// need time.Sleep to know that a worker is busy.
type ctxProc struct {
	started chan string
	release chan struct{}
	once    sync.Once
}

func newCtxProc() *ctxProc {
	return &ctxProc{started: make(chan string, 1000), release: make(chan struct{})}
}

func (c *ctxProc) Process(input string) (Result, error) {
	return c.ProcessContext(context.Background(), input)
}

func (c *ctxProc) ProcessContext(ctx context.Context, input string) (Result, error) {
	c.started <- input
	select {
	case <-c.release:
		return TextAnalyzer{}.Process(input)
	case <-ctx.Done():
		return Result{}, ctx.Err()
	}
}

func (c *ctxProc) Release() { c.once.Do(func() { close(c.release) }) }

func (c *ctxProc) waitStarted(t *testing.T, n int) {
	t.Helper()
	for i := 0; i < n; i++ {
		select {
		case <-c.started:
		case <-time.After(testTimeout):
			t.Fatalf("only %d of %d tasks started", i, n)
		}
	}
}

// newCtxPool creates a pool with options; the cleanup releases the processor
// and shuts the pool down, so no worker outlives the test.
func newCtxPool(t *testing.T, proc Processor, workers, capacity int, opts ...Option) (*Manager, *Pool) {
	t.Helper()
	m := NewManager(proc)
	p, err := NewPool(m, workers, capacity, opts...)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if c, ok := proc.(*ctxProc); ok {
			c.Release()
		}
		p.Shutdown()
	})
	return m, p
}

func TestCancelProcessingTask(t *testing.T) {
	proc := newCtxProc()
	m, p := newCtxPool(t, proc, 2, 2)

	id := mustCreate(t, m, "long running")
	mustSubmit(t, p, id)
	proc.waitStarted(t, 1) // the task is Processing

	if _, err := p.Cancel(id); err != nil {
		t.Fatalf("Cancel: %v", err)
	}
	got := waitDone(t, m, id)
	if got.State != Canceled {
		t.Fatalf("state = %s, want Canceled", got.State)
	}
	if got.Err == "" || got.Result.Words != 0 {
		t.Errorf("canceled task must have a reason and no result: %+v", got)
	}
	if st := p.Stats(); st.Canceled != 1 || st.Completed != 0 {
		t.Errorf("stats = %+v, want 1 canceled and 0 completed", st)
	}
}

func TestCancelQueuedTaskNeverRuns(t *testing.T) {
	proc := newCtxProc()
	m, p := newCtxPool(t, proc, 2, 2)

	// Occupy both workers, then queue a third task.
	a, b := mustCreate(t, m, "a"), mustCreate(t, m, "b")
	mustSubmit(t, p, a)
	mustSubmit(t, p, b)
	proc.waitStarted(t, 2)
	queued := mustCreate(t, m, "queued")
	mustSubmit(t, p, queued)

	got, err := p.Cancel(queued)
	if err != nil {
		t.Fatalf("Cancel: %v", err)
	}
	if got.State != Canceled {
		t.Fatalf("a queued task is canceled at once, got %s", got.State)
	}

	proc.Release() // workers finish a and b, then pop and skip the canceled ID
	waitDone(t, m, a)
	waitDone(t, m, b)
	p.Shutdown()

	select {
	case in := <-proc.started:
		t.Fatalf("the canceled task was processed: %q", in)
	default:
	}
	final, _ := m.Get(queued)
	if final.State != Canceled || final.WorkerID != 0 {
		t.Errorf("queued task = %+v, want Canceled and never assigned to a worker", final)
	}
}

func TestCancelPendingTask(t *testing.T) {
	m, p := newCtxPool(t, newCtxProc(), 2, 2)
	id := mustCreate(t, m, "never submitted")
	got, err := p.Cancel(id)
	if err != nil || got.State != Canceled {
		t.Fatalf("Cancel = %+v, %v; want Canceled", got, err)
	}
	if err := p.Submit(id); !errors.Is(err, ErrInvalidTransition) {
		t.Errorf("a canceled task cannot be submitted: %v", err)
	}
}

func TestCancelErrors(t *testing.T) {
	m, p := newCtxPool(t, TextAnalyzer{}, 2, 2)
	if _, err := p.Cancel(999); !errors.Is(err, ErrTaskNotFound) {
		t.Errorf("unknown task: %v", err)
	}
	id := mustCreate(t, m, "short")
	mustSubmit(t, p, id)
	waitDone(t, m, id)
	if _, err := p.Cancel(id); !errors.Is(err, ErrInvalidTransition) {
		t.Errorf("a finished task cannot be canceled: %v", err)
	}
	if got, _ := m.Get(id); got.State != Completed {
		t.Errorf("a failed Cancel must not change the task: %s", got.State)
	}
}

func TestTaskTimeoutMarksFailedNotCompleted(t *testing.T) {
	proc := newCtxProc() // never released: only the timeout can end the task
	m, p := newCtxPool(t, proc, 2, 2, WithTaskTimeout(20*time.Millisecond))

	id := mustCreate(t, m, "too slow")
	mustSubmit(t, p, id)
	got := waitDone(t, m, id)

	if got.State != Failed {
		t.Fatalf("state = %s, want Failed", got.State)
	}
	if !strings.Contains(got.Err, ErrTaskTimeout.Error()) {
		t.Errorf("error %q should mention the timeout", got.Err)
	}
	if got.Result.Words != 0 {
		t.Errorf("a timed-out task must not carry a result: %+v", got.Result)
	}
	if st := p.Stats(); st.Failed != 1 || st.Completed != 0 {
		t.Errorf("stats = %+v", st)
	}
}

func TestTimeoutDoesNotAffectFastTasks(t *testing.T) {
	m, p := newCtxPool(t, TextAnalyzer{}, 2, 2, WithTaskTimeout(time.Minute))
	id := mustCreate(t, m, "fast")
	mustSubmit(t, p, id)
	if got := waitDone(t, m, id); got.State != Completed {
		t.Errorf("state = %s, want Completed", got.State)
	}
}

// The timeout is per task and starts when processing starts: a task that waits
// in the queue longer than the timeout is not penalized.
func TestTimeoutStartsWhenProcessingStarts(t *testing.T) {
	proc := newCtxProc()
	m, p := newCtxPool(t, proc, 2, 2, WithTaskTimeout(time.Hour))
	a, b := mustCreate(t, m, "a"), mustCreate(t, m, "b")
	mustSubmit(t, p, a)
	mustSubmit(t, p, b)
	proc.waitStarted(t, 2)
	c := mustCreate(t, m, "c")
	mustSubmit(t, p, c)
	if got, _ := m.Get(c); got.State != Queued {
		t.Fatalf("task c should be waiting in the queue, got %s", got.State)
	}
	proc.Release()
	for _, id := range []int{a, b, c} {
		if got := waitDone(t, m, id); got.State != Completed {
			t.Errorf("task %d = %s, want Completed", id, got.State)
		}
	}
}

func TestSimulatedDelayHonoursCancellation(t *testing.T) {
	m, p := newCtxPool(t, TextAnalyzer{}, 2, 2)
	task, err := m.CreateWith("delayed", Options{Delay: time.Minute})
	if err != nil {
		t.Fatal(err)
	}
	mustSubmit(t, p, task.ID)
	// Cancel works in every state (queued, processing), so no waiting is needed.
	if _, err := p.Cancel(task.ID); err != nil {
		t.Fatal(err)
	}
	if got := waitDone(t, m, task.ID); got.State != Canceled {
		t.Errorf("state = %s, want Canceled", got.State)
	}
}

func TestCreateWithValidatesDelay(t *testing.T) {
	m := NewManager(nil)
	for _, d := range []time.Duration{-time.Second, MaxDelay + time.Second} {
		if _, err := m.CreateWith("text", Options{Delay: d}); !errors.Is(err, ErrInvalidInput) {
			t.Errorf("delay %s: err = %v, want ErrInvalidInput", d, err)
		}
	}
	if got, err := m.CreateWith("text", Options{Delay: time.Second}); err != nil || got.Delay != time.Second {
		t.Errorf("valid delay: %+v, %v", got, err)
	}
}

func TestDiscard(t *testing.T) {
	m := NewManager(nil)
	task, _ := m.Create("text")
	if err := m.Discard(task.ID); err != nil {
		t.Fatalf("Discard: %v", err)
	}
	if _, err := m.Get(task.ID); !errors.Is(err, ErrTaskNotFound) {
		t.Errorf("a discarded task must be gone: %v", err)
	}
	if err := m.Discard(task.ID); !errors.Is(err, ErrTaskNotFound) {
		t.Errorf("second Discard: %v", err)
	}
	done, _ := m.Create("text")
	if _, err := m.Process(done.ID); err != nil {
		t.Fatal(err)
	}
	if err := m.Discard(done.ID); !errors.Is(err, ErrInvalidTransition) {
		t.Errorf("only Pending tasks can be discarded: %v", err)
	}
}

func TestAnalyzerStopsOnCanceledContext(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	text := strings.Repeat("сөз ", 5000)
	if _, err := (TextAnalyzer{}).ProcessContext(ctx, text); !errors.Is(err, context.Canceled) {
		t.Errorf("err = %v, want context.Canceled", err)
	}
	ctx, cancel = context.WithTimeout(context.Background(), time.Nanosecond)
	defer cancel()
	<-ctx.Done()
	if _, err := (TextAnalyzer{}).ProcessContext(ctx, text); !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("err = %v, want context.DeadlineExceeded", err)
	}
	// Without cancellation the behaviour of Checkpoint 1/2 is unchanged.
	if _, err := (TextAnalyzer{}).Process(text); err != nil {
		t.Errorf("Process: %v", err)
	}
}

// ---- ShutdownContext ----

func TestShutdownContextWaitsForAcceptedTasks(t *testing.T) {
	proc := newCtxProc()
	m, p := newCtxPool(t, proc, 2, 4)
	var ids []int
	for _, text := range []string{"a", "b", "c", "d"} {
		id := mustCreate(t, m, text)
		mustSubmit(t, p, id)
		ids = append(ids, id)
	}
	proc.waitStarted(t, 2)

	result := make(chan error, 1)
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), testTimeout)
		defer cancel()
		result <- p.ShutdownContext(ctx)
	}()

	p.Close() // idempotent: guarantees that shutdown has begun, without polling
	extra := mustCreate(t, m, "late")
	if err := p.Submit(extra); !errors.Is(err, ErrPoolClosed) {
		t.Errorf("Submit during shutdown = %v, want ErrPoolClosed", err)
	}

	select {
	case err := <-result:
		t.Fatalf("ShutdownContext returned %v while tasks are still running", err)
	default: // still waiting for the accepted tasks: correct
	}

	proc.Release()
	if err := <-result; err != nil {
		t.Fatalf("ShutdownContext = %v, want nil", err)
	}
	for _, id := range ids {
		if got, _ := m.Get(id); got.State != Completed {
			t.Errorf("accepted task %d = %s, want Completed", id, got.State)
		}
	}
	if p.Running() != 0 {
		t.Errorf("%d workers still running", p.Running())
	}
}

func TestShutdownContextDeadlineCancelsRunningTasks(t *testing.T) {
	proc := newCtxProc() // never released
	m, p := newCtxPool(t, proc, 2, 4)
	var ids []int
	for _, text := range []string{"a", "b", "c", "d"} {
		id := mustCreate(t, m, text)
		mustSubmit(t, p, id)
		ids = append(ids, id)
	}
	proc.waitStarted(t, 2) // a and b run, c and d wait in the queue

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	err := p.ShutdownContext(ctx)
	if !errors.Is(err, ErrShutdownTimeout) {
		t.Fatalf("err = %v, want ErrShutdownTimeout", err)
	}
	if p.Running() != 0 {
		t.Errorf("%d workers still running after a forced shutdown", p.Running())
	}
	for _, id := range ids {
		got, _ := m.Get(id)
		if got.State != Canceled {
			t.Errorf("task %d = %s, want Canceled (never Completed)", id, got.State)
		}
	}
	select {
	case <-p.Done():
	default:
		t.Error("Done must be closed when all workers exited")
	}
}

func TestShutdownContextIsIdempotent(t *testing.T) {
	_, p := newCtxPool(t, TextAnalyzer{}, 2, 2)
	for i := 0; i < 3; i++ {
		if err := p.ShutdownContext(context.Background()); err != nil {
			t.Fatalf("call %d: %v", i, err)
		}
	}
}

// Many Cancel and Submit calls at once, under -race: no panic, no lost task,
// and every task ends in exactly one final state.
func TestConcurrentSubmitAndCancel(t *testing.T) {
	m, p := newCtxPool(t, TextAnalyzer{}, 4, 64)
	const n = 200
	ids := make([]int, n)
	for i := range ids {
		ids[i] = mustCreate(t, m, "сәлем әлем")
	}
	var wg sync.WaitGroup
	for _, id := range ids {
		wg.Add(2)
		go func() { defer wg.Done(); _ = p.Submit(id) }()
		go func() { defer wg.Done(); _, _ = p.Cancel(id) }()
	}
	wg.Wait()
	p.Shutdown()
	for _, id := range ids {
		got, _ := m.Get(id)
		if got.State == Queued || got.State == Processing {
			t.Fatalf("task %d stuck in %s after shutdown", id, got.State)
		}
	}
}
