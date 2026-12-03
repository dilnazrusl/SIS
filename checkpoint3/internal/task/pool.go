package task

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"time"
)

// MinWorkers is the smallest allowed number of workers.
const MinWorkers = 2

// abortGrace is how long ShutdownContext waits for workers after it has
// canceled the running tasks because the shutdown deadline expired.
const abortGrace = 500 * time.Millisecond

// Pool is a fixed-size worker pool with a bounded queue.
//
// Ownership of the channel: the Pool owns p.queue. Producers (Submit) only
// send to it, workers only receive from it, and ONLY Close() closes it.
//
// Lock order is always p.mu -> m.mu, and ctlMu is a leaf lock that is never
// held while calling into the Manager. Workers never touch p.mu, so there is
// no lock cycle and no deadlock.
//
// Contexts (Checkpoint 3). The pool owns the lifetime of background work, so
// it owns a root context (rootCtx). Every accepted task gets its own child
// context derived from rootCtx at Submit time. It is NEVER derived from an HTTP
// request context: a client that disconnects or whose request ends must not
// cancel a task that has already been accepted. A task context is canceled
// only by Pool.Cancel, by the per-task timeout, or by a forced shutdown.
// (Storing a context in a struct is normally discouraged; here it is the
// root of the pool's own long-lived work, like http.Server's base context,
// not a per-request value.)
type Pool struct {
	m     *Manager
	queue chan int // bounded queue of task IDs
	size  int

	wg      sync.WaitGroup
	stopped chan struct{} // closed when every worker has exited
	alive   atomic.Int32  // workers that are still running

	// mu protects "closed" and, more importantly, makes sending to the queue
	// and closing it mutually exclusive: Submit holds the read lock while it
	// sends, Close takes the write lock before closing. So a Submit can never
	// send to a closed channel (no panic), and many Submits run in parallel.
	mu     sync.RWMutex
	closed bool

	rootCtx     context.Context
	abort       context.CancelFunc // cancels rootCtx and with it every task
	taskTimeout time.Duration      // per-task processing timeout, 0 = none

	ctlMu sync.Mutex
	ctls  map[int]taskCtl // cancel handles of accepted, unfinished tasks

	completed atomic.Int64
	failed    atomic.Int64
	canceled  atomic.Int64
	perWorker []atomic.Int64 // tasks handled by every worker (index = worker ID-1)
}

// taskCtl is the context of one accepted task.
type taskCtl struct {
	ctx    context.Context
	cancel context.CancelFunc
}

// Option configures a Pool.
type Option func(*Pool)

// WithTaskTimeout limits the processing time of every task. The timer starts
// when a worker begins processing, not while the task waits in the queue. A
// task that exceeds the limit is stopped and becomes Failed (ErrTaskTimeout).
// A zero or negative value means no limit.
func WithTaskTimeout(d time.Duration) Option {
	return func(p *Pool) { p.taskTimeout = d }
}

// Stats is a snapshot of the pool.
type Stats struct {
	Workers   int
	Capacity  int
	Queued    int // tasks waiting in the queue right now
	Running   int // worker goroutines still alive
	Completed int64
	Failed    int64
	Canceled  int64
	PerWorker []int64
	Closed    bool
}

// NewPool validates the configuration and starts the workers immediately.
// Workers stay alive and take task after task until Close is called.
func NewPool(m *Manager, workers, capacity int, opts ...Option) (*Pool, error) {
	if m == nil {
		return nil, fmt.Errorf("%w: manager is nil", ErrInvalidConfig)
	}
	if workers < MinWorkers {
		return nil, fmt.Errorf("%w: need at least %d workers, got %d", ErrInvalidConfig, MinWorkers, workers)
	}
	if capacity < 1 {
		return nil, fmt.Errorf("%w: queue capacity must be positive, got %d", ErrInvalidConfig, capacity)
	}

	root, abort := context.WithCancel(context.Background())
	p := &Pool{
		m:         m,
		queue:     make(chan int, capacity),
		size:      workers,
		stopped:   make(chan struct{}),
		rootCtx:   root,
		abort:     abort,
		ctls:      make(map[int]taskCtl),
		perWorker: make([]atomic.Int64, workers),
	}
	for _, opt := range opts {
		opt(p)
	}

	p.wg.Add(workers)
	p.alive.Store(int32(workers))
	for id := 1; id <= workers; id++ {
		go p.worker(id)
	}
	// One helper goroutine turns "all workers exited" into a channel that can
	// be used in select (WaitGroup.Wait cannot be combined with a deadline).
	// It ends together with the last worker.
	go func() {
		p.wg.Wait()
		abort() // release the root context: nothing is running any more
		close(p.stopped)
	}()
	return p, nil
}

// Submit puts a Pending task into the queue and returns immediately; it never
// waits for the processing. Behaviour when the queue is full (Option A of the
// specification): the submission is REJECTED with ErrQueueFull and the task is
// rolled back to Pending, so it can be submitted again later.
func (p *Pool) Submit(id int) error {
	p.mu.RLock()
	defer p.mu.RUnlock()

	if p.closed {
		return fmt.Errorf("task %d: %w", id, ErrPoolClosed)
	}

	// Pending -> Queued is atomic, so the same task cannot be queued twice and
	// a worker will always see the state Queued after it receives the ID.
	if _, err := p.m.move(id, Pending, Queued, nil); err != nil {
		return err
	}

	// The task context exists BEFORE the ID is visible to workers.
	ctx, cancel := context.WithCancel(p.rootCtx)
	p.ctlMu.Lock()
	p.ctls[id] = taskCtl{ctx: ctx, cancel: cancel}
	p.ctlMu.Unlock()

	select {
	case p.queue <- id:
		return nil
	default:
		// Queue is full. No worker has seen this ID, so rolling back is safe.
		p.dropCtl(id)
		if _, err := p.m.move(id, Queued, Pending, nil); err != nil {
			return err
		}
		return fmt.Errorf("task %d: %w", id, ErrQueueFull)
	}
}

// dropCtl cancels (releasing its resources) and forgets the context of a task.
func (p *Pool) dropCtl(id int) {
	p.ctlMu.Lock()
	ctl, ok := p.ctls[id]
	delete(p.ctls, id)
	p.ctlMu.Unlock()
	if ok {
		ctl.cancel()
	}
}

// Cancel cancels a task that has not finished yet.
//
//   - Pending or Queued: the task becomes Canceled immediately and no worker
//     will ever process it (its ID stays in the queue until a worker pops and
//     skips it).
//   - Processing: the task context is canceled; the worker notices it, stops
//     the work and moves the task to Canceled. The task returned here may
//     still show Processing for a moment: cancellation is cooperative.
//   - already Completed, Failed or Canceled: ErrInvalidTransition.
func (p *Pool) Cancel(id int) (Task, error) {
	t, err := p.m.Get(id)
	if err != nil {
		return Task{}, err
	}
	if t.State.IsFinal() {
		return Task{}, fmt.Errorf("task %d is already %s: %w", id, t.State, ErrInvalidTransition)
	}

	// Cancel the context first: if a worker has just taken the task, it will
	// see the cancellation. The entry stays in p.ctls on purpose: the worker
	// removes it when it is done with the task and must still find the canceled
	// context (deleting it here would let a racing worker run the task with the
	// uncanceled root context).
	p.ctlMu.Lock()
	ctl, hasCtl := p.ctls[id]
	p.ctlMu.Unlock()
	if hasCtl {
		ctl.cancel()
	}
	// Then try to cancel a task that has not started yet.
	reason := func(t *Task) {
		t.Err = ErrTaskCanceled.Error()
		p.canceled.Add(1) // under the same lock as the state change
	}
	for _, from := range []State{Queued, Pending} {
		if ct, err := p.m.move(id, from, Canceled, reason); err == nil {
			return ct, nil
		}
	}
	// A worker owns the task now (Processing) or it has just finished.
	return p.m.Get(id)
}

// worker takes IDs from the queue until the queue is closed AND drained.
func (p *Pool) worker(workerID int) {
	defer p.wg.Done()
	defer p.alive.Add(-1)

	for id := range p.queue {
		p.handle(workerID, id)
	}
}

func (p *Pool) handle(workerID, id int) {
	// The task context stays registered in p.ctls for the WHOLE processing, so
	// Pool.Cancel can find it at any moment. dropCtl at the end cancels it
	// (releasing its resources) and forgets it.
	ctx := p.rootCtx
	p.ctlMu.Lock()
	if ctl, ok := p.ctls[id]; ok {
		ctx = ctl.ctx
	}
	p.ctlMu.Unlock()
	defer p.dropCtl(id)

	// A task canceled while it waited in the queue (or because the pool is
	// being aborted) is skipped without running the processor.
	if ctx.Err() != nil {
		_, _ = p.m.move(id, Queued, Canceled, func(t *Task) {
			t.Err = ErrTaskCanceled.Error()
			p.canceled.Add(1)
		})
		return
	}

	t, err := p.m.move(id, Queued, Processing, func(t *Task) { t.WorkerID = workerID })
	if err != nil {
		// Pool.Cancel won the race and already moved the task to Canceled.
		return
	}

	if p.taskTimeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, p.taskTimeout)
		defer cancel()
	}

	// The counters are updated inside the transition to the final state
	// (onFinal), so a reader that sees a final task also sees the counters.
	_, _ = p.m.execute(ctx, id, t.Input, t.Delay, func(final State) {
		switch final {
		case Completed:
			p.completed.Add(1)
		case Canceled:
			p.canceled.Add(1)
		default:
			p.failed.Add(1)
		}
		p.perWorker[workerID-1].Add(1)
	})
}

// Close stops accepting new tasks. Tasks that are already in the queue are
// still processed. It is idempotent: calling it again does nothing.
func (p *Pool) Close() {
	p.mu.Lock()
	defer p.mu.Unlock()
	if !p.closed {
		p.closed = true
		close(p.queue)
	}
}

// Wait blocks until all workers have terminated (they exit after the queue is
// closed and empty).
func (p *Pool) Wait() { <-p.stopped }

// Done returns a channel that is closed when every worker has terminated.
func (p *Pool) Done() <-chan struct{} { return p.stopped }

// Shutdown = Close + Wait. Safe to call several times and from several
// goroutines: every caller returns only after all workers have finished.
func (p *Pool) Shutdown() {
	p.Close()
	p.Wait()
}

// ShutdownContext is a graceful shutdown with a deadline.
//
//  1. It stops accepting tasks (Close).
//  2. It lets the workers finish every task that was already accepted.
//  3. If ctx expires first, it cancels all running tasks (they become
//     Canceled), lets the workers drain the rest of the queue as Canceled,
//     waits a short grace period and returns an error wrapping
//     ErrShutdownTimeout. Completion of accepted tasks is then not guaranteed.
//
// It never waits forever and is safe to call several times.
func (p *Pool) ShutdownContext(ctx context.Context) error {
	p.Close()
	select {
	case <-p.stopped:
		return nil
	case <-ctx.Done():
	}

	p.abort() // cancel the root context: every task context is canceled
	grace := time.NewTimer(abortGrace)
	defer grace.Stop()
	select {
	case <-p.stopped:
		return fmt.Errorf("%w (%v): unfinished tasks were canceled", ErrShutdownTimeout, ctx.Err())
	case <-grace.C:
		return fmt.Errorf("%w (%v): %d worker(s) did not stop in %s",
			ErrShutdownTimeout, ctx.Err(), p.Running(), abortGrace)
	}
}

// IsClosed reports whether the pool stopped accepting tasks.
func (p *Pool) IsClosed() bool {
	p.mu.RLock()
	defer p.mu.RUnlock()
	return p.closed
}

// Workers returns the number of workers the pool was started with.
func (p *Pool) Workers() int { return p.size }

// Capacity returns the capacity of the queue.
func (p *Pool) Capacity() int { return cap(p.queue) }

// Running returns the number of worker goroutines that are still alive.
func (p *Pool) Running() int { return int(p.alive.Load()) }

// Stats returns a snapshot of the pool.
func (p *Pool) Stats() Stats {
	per := make([]int64, len(p.perWorker))
	for i := range p.perWorker {
		per[i] = p.perWorker[i].Load()
	}
	return Stats{
		Workers:   p.size,
		Capacity:  cap(p.queue),
		Queued:    len(p.queue),
		Running:   p.Running(),
		Completed: p.completed.Load(),
		Failed:    p.failed.Load(),
		Canceled:  p.canceled.Load(),
		PerWorker: per,
		Closed:    p.IsClosed(),
	}
}
