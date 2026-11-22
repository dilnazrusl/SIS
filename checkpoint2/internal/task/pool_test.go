package task

import (
	"errors"
	"fmt"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

const testTimeout = 5 * time.Second

// funcProc adapts a function to the Processor interface.
type funcProc func(string) (Result, error)

func (f funcProc) Process(s string) (Result, error) { return f(s) }

// blockingProc blocks every task until Release is called, and reports every
// task that has started. It lets tests control and observe concurrency
// without any time.Sleep.
type blockingProc struct {
	started chan string
	release chan struct{}
	once    sync.Once
}

func newBlockingProc() *blockingProc {
	return &blockingProc{started: make(chan string, 1000), release: make(chan struct{})}
}

func (b *blockingProc) Process(input string) (Result, error) {
	b.started <- input
	<-b.release
	return TextAnalyzer{}.Process(input)
}

// Release unblocks all current and future tasks. Safe to call many times.
func (b *blockingProc) Release() { b.once.Do(func() { close(b.release) }) }

// waitStarted waits until n tasks have started processing.
func (b *blockingProc) waitStarted(t *testing.T, n int) {
	t.Helper()
	for i := 0; i < n; i++ {
		select {
		case <-b.started:
		case <-time.After(testTimeout):
			t.Fatalf("only %d of %d tasks started processing", i, n)
		}
	}
}

// newTestPool creates a manager and a pool, and always releases and shuts the
// pool down at the end of the test so no goroutine leaks.
func newTestPool(t *testing.T, proc Processor, workers, capacity int) (*Manager, *Pool) {
	t.Helper()
	m := NewManager(proc)
	p, err := NewPool(m, workers, capacity)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if b, ok := proc.(*blockingProc); ok {
			b.Release()
		}
		p.Shutdown()
	})
	return m, p
}

func mustCreate(t *testing.T, m *Manager, text string) int {
	t.Helper()
	task, err := m.Create(text)
	if err != nil {
		t.Fatal(err)
	}
	return task.ID
}

func mustSubmit(t *testing.T, p *Pool, id int) {
	t.Helper()
	if err := p.Submit(id); err != nil {
		t.Fatalf("Submit(%d): %v", id, err)
	}
}

func waitDone(t *testing.T, m *Manager, id int) Task {
	t.Helper()
	done, err := m.Done(id)
	if err != nil {
		t.Fatal(err)
	}
	select {
	case <-done:
	case <-time.After(testTimeout):
		t.Fatalf("task %d did not finish in time", id)
	}
	task, _ := m.Get(id)
	return task
}

func TestNewPoolValidatesConfiguration(t *testing.T) {
	m := NewManager(nil)
	tests := []struct {
		name              string
		manager           *Manager
		workers, capacity int
	}{
		{"one worker", m, 1, 5},
		{"zero workers", m, 0, 5},
		{"zero capacity", m, 3, 0},
		{"negative capacity", m, 3, -1},
		{"nil manager", nil, 3, 5},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if _, err := NewPool(tt.manager, tt.workers, tt.capacity); !errors.Is(err, ErrInvalidConfig) {
				t.Errorf("error = %v, want ErrInvalidConfig", err)
			}
		})
	}
}

func TestPoolStartsWorkers(t *testing.T) {
	_, p := newTestPool(t, nil, 3, 5)
	if p.Workers() != 3 || p.Capacity() != 5 {
		t.Errorf("workers=%d capacity=%d, want 3 and 5", p.Workers(), p.Capacity())
	}
	if p.Running() != 3 {
		t.Errorf("Running = %d, want 3", p.Running())
	}
	if p.IsClosed() {
		t.Error("a new pool must be open")
	}
}

func TestWorkersStayAliveAfterProcessingTasks(t *testing.T) {
	m, p := newTestPool(t, nil, 2, 2)
	first := mustCreate(t, m, "one")
	mustSubmit(t, p, first)
	waitDone(t, m, first)
	if p.Running() != 2 {
		t.Errorf("Running = %d after one task, want 2: workers must be reused", p.Running())
	}
	second := mustCreate(t, m, "two")
	mustSubmit(t, p, second)
	if got := waitDone(t, m, second); got.State != Completed {
		t.Errorf("second task state = %s, want Completed", got.State)
	}
}

func TestSubmitDoesNotWaitForProcessing(t *testing.T) {
	proc := newBlockingProc()
	m, p := newTestPool(t, proc, 2, 2)
	id := mustCreate(t, m, "Сәлем әлем")

	mustSubmit(t, p, id) // returns although the processor is blocked
	proc.waitStarted(t, 1)

	task, _ := m.Get(id)
	if task.State != Processing {
		t.Fatalf("state = %s, want Processing while the processor is blocked", task.State)
	}
	proc.Release()
	if got := waitDone(t, m, id); got.State != Completed || got.Result.Words != 2 {
		t.Errorf("task = %+v, want Completed with 2 words", got)
	}
}

func TestPoolProcessesManyTasksWithCorrectResults(t *testing.T) {
	const tasks, workers = 60, 4
	m, p := newTestPool(t, nil, workers, 10)

	ids := make([]int, tasks)
	for i := range ids {
		// Task i has exactly i+1 words, so any mix-up of results is detected.
		ids[i] = mustCreate(t, m, strings.TrimSpace(strings.Repeat("сөз ", i+1)))
	}
	deadline := time.Now().Add(testTimeout)
	for _, id := range ids {
		for {
			err := p.Submit(id)
			if err == nil {
				break
			}
			if !errors.Is(err, ErrQueueFull) || time.Now().After(deadline) {
				t.Fatalf("Submit(%d): %v", id, err)
			}
			runtime.Gosched() // queue is full: let the workers drain it
		}
	}

	for i, id := range ids {
		task := waitDone(t, m, id)
		if task.State != Completed {
			t.Fatalf("task %d state = %s, want Completed", id, task.State)
		}
		if task.Result.Words != i+1 {
			t.Errorf("task %d: words = %d, want %d (result of another task?)", id, task.Result.Words, i+1)
		}
		if task.WorkerID < 1 || task.WorkerID > workers {
			t.Errorf("task %d: worker ID %d out of range", id, task.WorkerID)
		}
	}

	stats := p.Stats()
	var sum int64
	for _, n := range stats.PerWorker {
		sum += n
	}
	if stats.Completed != tasks || stats.Failed != 0 || sum != tasks {
		t.Errorf("stats = %+v, want %d completed and the per-worker sum equal to it", stats, tasks)
	}
}

func TestTwoTasksAreProcessedConcurrently(t *testing.T) {
	proc := newBlockingProc()
	m, p := newTestPool(t, proc, 2, 2)
	a := mustCreate(t, m, "бірінші")
	b := mustCreate(t, m, "екінші")
	mustSubmit(t, p, a)
	mustSubmit(t, p, b)

	// Neither task is released, so both can only have started if two workers
	// run at the same time: this proves real overlap, not sequential work.
	proc.waitStarted(t, 2)

	ta, _ := m.Get(a)
	tb, _ := m.Get(b)
	if ta.State != Processing || tb.State != Processing {
		t.Fatalf("states = %s, %s; want both Processing", ta.State, tb.State)
	}
	if ta.WorkerID == tb.WorkerID {
		t.Errorf("both tasks have worker %d, want two different workers", ta.WorkerID)
	}
	proc.Release()
	waitDone(t, m, a)
	waitDone(t, m, b)
}

func TestConcurrencyNeverExceedsWorkerCount(t *testing.T) {
	const workers, tasks = 3, 60
	var current, peak atomic.Int32
	proc := funcProc(func(s string) (Result, error) {
		n := current.Add(1)
		for {
			old := peak.Load()
			if n <= old || peak.CompareAndSwap(old, n) {
				break
			}
		}
		runtime.Gosched() // give other workers the chance to overlap
		current.Add(-1)
		return TextAnalyzer{}.Process(s)
	})
	m, p := newTestPool(t, proc, workers, 4)

	ids := make([]int, tasks)
	for i := range ids {
		ids[i] = mustCreate(t, m, "сөз")
	}
	deadline := time.Now().Add(testTimeout)
	for _, id := range ids {
		for {
			err := p.Submit(id)
			if err == nil {
				break
			}
			if !errors.Is(err, ErrQueueFull) || time.Now().After(deadline) {
				t.Fatalf("Submit: %v", err)
			}
			runtime.Gosched()
		}
	}
	for _, id := range ids {
		waitDone(t, m, id)
	}
	if got := peak.Load(); got > workers {
		t.Errorf("peak concurrency = %d, must not exceed %d workers", got, workers)
	}
}

func TestFailedTasksAndSurvivingWorkers(t *testing.T) {
	proc := funcProc(func(s string) (Result, error) {
		switch s {
		case "panic":
			panic("boom")
		case "fail":
			return Result{}, errors.New("cannot analyze")
		}
		return TextAnalyzer{}.Process(s)
	})
	m, p := newTestPool(t, proc, 2, 4)

	bad := mustCreate(t, m, "Сәлем \xff\xfe")
	failing := mustCreate(t, m, "fail")
	panicking := mustCreate(t, m, "panic")
	good := mustCreate(t, m, "жақсы сөз")
	for _, id := range []int{bad, failing, panicking, good} {
		mustSubmit(t, p, id)
	}

	if got := waitDone(t, m, bad); got.State != Failed || !strings.Contains(got.Err, ErrInvalidUTF8.Error()) {
		t.Errorf("invalid UTF-8 task = %+v, want Failed with the UTF-8 reason", got)
	}
	if got := waitDone(t, m, failing); got.State != Failed || got.Err != "cannot analyze" {
		t.Errorf("failing task = %+v, want Failed", got)
	}
	if got := waitDone(t, m, panicking); got.State != Failed || !strings.Contains(got.Err, ErrProcessorPanic.Error()) {
		t.Errorf("panicking task = %+v, want Failed with the panic reason", got)
	}
	if got := waitDone(t, m, good); got.State != Completed || got.Result.Words != 2 {
		t.Errorf("good task = %+v, want Completed", got)
	}
	if got := waitDone(t, m, bad); got.Result.Words != 0 {
		t.Error("a failed task must not keep a result")
	}

	if p.Running() != 2 {
		t.Errorf("Running = %d, want 2: a panic must not kill a worker", p.Running())
	}
	again := mustCreate(t, m, "тағы бір")
	mustSubmit(t, p, again)
	if got := waitDone(t, m, again); got.State != Completed {
		t.Errorf("task after a panic = %s, want Completed", got.State)
	}
	if stats := p.Stats(); stats.Failed != 3 || stats.Completed != 2 {
		t.Errorf("stats = %+v, want 3 failed and 2 completed", stats)
	}
}

func TestInvalidAndDuplicateSubmissions(t *testing.T) {
	proc := newBlockingProc()
	m, p := newTestPool(t, proc, 2, 2)

	a := mustCreate(t, m, "a")
	b := mustCreate(t, m, "b")
	mustSubmit(t, p, a)
	mustSubmit(t, p, b)
	proc.waitStarted(t, 2) // a and b are Processing

	queued := mustCreate(t, m, "queued")
	mustSubmit(t, p, queued) // waits in the queue: both workers are busy

	if err := p.Submit(a); !errors.Is(err, ErrInvalidTransition) {
		t.Errorf("submitting a Processing task: error = %v, want ErrInvalidTransition", err)
	}
	if err := p.Submit(queued); !errors.Is(err, ErrInvalidTransition) {
		t.Errorf("submitting a Queued task: error = %v, want ErrInvalidTransition", err)
	}
	if _, err := m.Process(queued); !errors.Is(err, ErrInvalidTransition) {
		t.Errorf("synchronous Process of a Queued task: error = %v, want ErrInvalidTransition", err)
	}
	if err := p.Submit(999); !errors.Is(err, ErrTaskNotFound) {
		t.Errorf("submitting an unknown task: error = %v, want ErrTaskNotFound", err)
	}

	proc.Release()
	waitDone(t, m, a)
	waitDone(t, m, queued)
	if err := p.Submit(a); !errors.Is(err, ErrInvalidTransition) {
		t.Errorf("submitting a Completed task: error = %v, want ErrInvalidTransition", err)
	}

	failed := mustCreate(t, m, "x \xff")
	mustSubmit(t, p, failed)
	if got := waitDone(t, m, failed); got.State != Failed {
		t.Fatalf("state = %s, want Failed", got.State)
	}
	if err := p.Submit(failed); !errors.Is(err, ErrInvalidTransition) {
		t.Errorf("submitting a Failed task: error = %v, want ErrInvalidTransition", err)
	}
}

func TestFullQueueRejectsAndRollsBack(t *testing.T) {
	proc := newBlockingProc()
	m, p := newTestPool(t, proc, 2, 2)

	ids := make([]int, 5)
	for i := range ids {
		ids[i] = mustCreate(t, m, fmt.Sprintf("task %d", i))
	}
	mustSubmit(t, p, ids[0])
	mustSubmit(t, p, ids[1])
	proc.waitStarted(t, 2) // both workers are busy
	mustSubmit(t, p, ids[2])
	mustSubmit(t, p, ids[3]) // the queue (capacity 2) is now full

	if got := p.Stats().Queued; got != 2 {
		t.Fatalf("queue length = %d, want 2", got)
	}
	err := p.Submit(ids[4])
	if !errors.Is(err, ErrQueueFull) {
		t.Fatalf("error = %v, want ErrQueueFull", err)
	}
	rejected, _ := m.Get(ids[4])
	if rejected.State != Pending {
		t.Errorf("rejected task state = %s, want Pending (rolled back)", rejected.State)
	}
	if got := p.Stats().Queued; got != 2 {
		t.Errorf("queue length = %d after a rejection, want 2: the queue must stay bounded", got)
	}

	// After the workers free some space the rejected task can be submitted.
	proc.Release()
	for _, id := range ids[:4] {
		waitDone(t, m, id)
	}
	mustSubmit(t, p, ids[4])
	if got := waitDone(t, m, ids[4]); got.State != Completed {
		t.Errorf("resubmitted task state = %s, want Completed", got.State)
	}
}

func TestTasksCanBeReadWhileTheyAreProcessed(t *testing.T) {
	m, p := newTestPool(t, nil, 4, 8)

	const tasks = 100
	ids := make([]int, tasks)
	for i := range ids {
		ids[i] = mustCreate(t, m, "бір екі үш")
	}

	stop := make(chan struct{})
	var readers sync.WaitGroup
	for r := 0; r < 4; r++ {
		readers.Add(1)
		go func() {
			defer readers.Done()
			for {
				select {
				case <-stop:
					return
				default:
				}
				for _, task := range m.List() {
					switch task.State {
					case Completed:
						if task.Result.Words != 3 {
							t.Errorf("task %d: Completed with %d words", task.ID, task.Result.Words)
						}
					case Failed:
						t.Errorf("task %d unexpectedly Failed", task.ID)
					}
				}
				m.Counts()
				if _, err := m.Get(ids[0]); err != nil {
					t.Error(err)
				}
				runtime.Gosched() // let the writers (workers) in
			}
		}()
	}

	deadline := time.Now().Add(testTimeout)
	for _, id := range ids {
		for {
			err := p.Submit(id)
			if err == nil {
				break
			}
			if !errors.Is(err, ErrQueueFull) || time.Now().After(deadline) {
				t.Fatalf("Submit: %v", err)
			}
			runtime.Gosched()
		}
	}
	for _, id := range ids {
		waitDone(t, m, id)
	}
	close(stop)
	readers.Wait()

	if counts := m.Counts(); counts[Completed] != tasks {
		t.Errorf("counts = %v, want %d Completed", counts, tasks)
	}
}

func TestShutdownFinishesAcceptedTasksAndRejectsNewOnes(t *testing.T) {
	proc := newBlockingProc()
	m, p := newTestPool(t, proc, 2, 3)

	ids := make([]int, 5)
	for i := range ids {
		ids[i] = mustCreate(t, m, strings.TrimSpace(strings.Repeat("сөз ", i+1)))
	}
	mustSubmit(t, p, ids[0])
	mustSubmit(t, p, ids[1])
	proc.waitStarted(t, 2)
	for _, id := range ids[2:] { // 3 tasks fill the queue
		mustSubmit(t, p, id)
	}

	p.Close() // stop accepting, but do not drop what was accepted
	if !p.IsClosed() {
		t.Fatal("IsClosed must be true after Close")
	}
	late := mustCreate(t, m, "кеш қалды")
	if err := p.Submit(late); !errors.Is(err, ErrPoolClosed) {
		t.Errorf("Submit after Close: error = %v, want ErrPoolClosed", err)
	}
	if got, _ := m.Get(late); got.State != Pending {
		t.Errorf("rejected task state = %s, want Pending", got.State)
	}
	if p.Running() != 2 {
		t.Errorf("Running = %d, want 2: workers must finish the accepted tasks first", p.Running())
	}

	proc.Release()
	p.Wait()

	if p.Running() != 0 {
		t.Errorf("Running = %d after Wait, want 0", p.Running())
	}
	for i, id := range ids {
		task, _ := m.Get(id)
		if task.State != Completed || task.Result.Words != i+1 {
			t.Errorf("accepted task %d = %+v, want Completed with %d words", id, task, i+1)
		}
	}
	if stats := p.Stats(); stats.Completed != 5 || !stats.Closed {
		t.Errorf("stats = %+v", stats)
	}
}

func TestShutdownIsIdempotentAndSafeConcurrently(t *testing.T) {
	m, p := newTestPool(t, nil, 3, 3)
	id := mustCreate(t, m, "сәлем")
	mustSubmit(t, p, id)

	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			p.Shutdown()
		}()
	}
	wg.Wait()
	p.Shutdown() // once more: must be a harmless no-op

	if p.Running() != 0 {
		t.Errorf("Running = %d, want 0", p.Running())
	}
	if got, _ := m.Get(id); got.State != Completed {
		t.Errorf("accepted task state = %s, want Completed", got.State)
	}
	if err := p.Submit(id); !errors.Is(err, ErrPoolClosed) {
		t.Errorf("Submit after Shutdown: error = %v, want ErrPoolClosed", err)
	}
}

func TestSubmitRacingWithShutdown(t *testing.T) {
	for round := 0; round < 30; round++ {
		m := NewManager(nil)
		p, err := NewPool(m, 4, 8)
		if err != nil {
			t.Fatal(err)
		}

		const tasks = 120
		ids := make([]int, tasks)
		for i := range ids {
			ids[i] = mustCreate(t, m, "сөз")
		}

		var mu sync.Mutex
		accepted := make(map[int]bool)
		var wg sync.WaitGroup
		for s := 0; s < 6; s++ {
			wg.Add(1)
			go func(part []int) {
				defer wg.Done()
				for _, id := range part {
					err := p.Submit(id)
					switch {
					case err == nil:
						mu.Lock()
						accepted[id] = true
						mu.Unlock()
					case errors.Is(err, ErrQueueFull), errors.Is(err, ErrPoolClosed):
					default:
						t.Errorf("unexpected Submit error: %v", err)
					}
				}
			}(ids[s*20 : (s+1)*20])
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			runtime.Gosched()
			p.Shutdown() // closes the queue while Submit calls are running
		}()
		wg.Wait()
		p.Shutdown()

		for _, id := range ids {
			task, _ := m.Get(id)
			if accepted[id] {
				if task.State != Completed {
					t.Fatalf("round %d: accepted task %d is %s: it was lost", round, id, task.State)
				}
			} else if task.State != Pending {
				t.Fatalf("round %d: rejected task %d is %s, want Pending", round, id, task.State)
			}
		}
		if p.Running() != 0 {
			t.Fatalf("round %d: %d workers still running", round, p.Running())
		}
	}
}
