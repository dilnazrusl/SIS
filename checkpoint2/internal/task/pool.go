package task

import (
	"fmt"
	"sync"
	"sync/atomic"
)

// MinWorkers is the smallest allowed number of workers.
const MinWorkers = 2

// Pool is a fixed-size worker pool with a bounded queue.
//
// Ownership of the channel: the Pool owns p.queue. Producers (Submit) only
// send to it, workers only receive from it, and ONLY Close() closes it.
//
// Lock order is always p.mu -> m.mu. Workers never touch p.mu, so there is no
// lock cycle and no deadlock.
type Pool struct {
	m     *Manager
	queue chan int // bounded queue of task IDs
	size  int

	wg    sync.WaitGroup
	alive atomic.Int32 // workers that are still running

	// mu protects "closed" and, more importantly, makes sending to the queue
	// and closing it mutually exclusive: Submit holds the read lock while it
	// sends, Close takes the write lock before closing. So a Submit can never
	// send to a closed channel (no panic), and many Submits run in parallel.
	mu     sync.RWMutex
	closed bool

	completed atomic.Int64
	failed    atomic.Int64
	perWorker []atomic.Int64 // tasks handled by every worker (index = worker ID-1)
}

// Stats is a snapshot of the pool.
type Stats struct {
	Workers   int
	Capacity  int
	Queued    int // tasks waiting in the queue right now
	Running   int // worker goroutines still alive
	Completed int64
	Failed    int64
	PerWorker []int64
	Closed    bool
}

// NewPool validates the configuration and starts the workers immediately.
// Workers stay alive and take task after task until Close is called.
func NewPool(m *Manager, workers, capacity int) (*Pool, error) {
	if m == nil {
		return nil, fmt.Errorf("%w: manager is nil", ErrInvalidConfig)
	}
	if workers < MinWorkers {
		return nil, fmt.Errorf("%w: need at least %d workers, got %d", ErrInvalidConfig, MinWorkers, workers)
	}
	if capacity < 1 {
		return nil, fmt.Errorf("%w: queue capacity must be positive, got %d", ErrInvalidConfig, capacity)
	}

	p := &Pool{
		m:         m,
		queue:     make(chan int, capacity),
		size:      workers,
		perWorker: make([]atomic.Int64, workers),
	}
	p.wg.Add(workers)
	p.alive.Store(int32(workers))
	for id := 1; id <= workers; id++ {
		go p.worker(id)
	}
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

	select {
	case p.queue <- id:
		return nil
	default:
		// Queue is full. No worker has seen this ID, so rolling back is safe.
		if _, err := p.m.move(id, Queued, Pending, nil); err != nil {
			return err
		}
		return fmt.Errorf("task %d: %w", id, ErrQueueFull)
	}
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
	t, err := p.m.move(id, Queued, Processing, func(t *Task) { t.WorkerID = workerID })
	if err != nil {
		// Cannot happen: only Submit enqueues IDs, always after Pending->Queued.
		return
	}

	_, perr := p.m.execute(id, t.Input)
	if perr != nil {
		p.failed.Add(1)
	} else {
		p.completed.Add(1)
	}
	p.perWorker[workerID-1].Add(1)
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
func (p *Pool) Wait() { p.wg.Wait() }

// Shutdown = Close + Wait. Safe to call several times and from several
// goroutines: every caller returns only after all workers have finished.
func (p *Pool) Shutdown() {
	p.Close()
	p.Wait()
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
		PerWorker: per,
		Closed:    p.IsClosed(),
	}
}
