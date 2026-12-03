package task

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"sync"
	"time"
)

// Manager is the in-memory task storage. It is safe for concurrent use.
//
// What mu protects: the maps tasks and done, the counter nextID AND every
// field of every *Task stored in tasks. Protecting only the map would not be
// enough: workers change the State/Result of tasks that other goroutines read.
// That is why Get and List return copies and no *Task ever leaves the Manager.
//
// The processor always runs OUTSIDE the lock, so a slow task never blocks
// Create/Get/List or other workers.
type Manager struct {
	mu     sync.RWMutex
	tasks  map[int]*Task
	done   map[int]chan struct{} // closed when the task reaches a final state
	nextID int
	proc   Processor
}

// NewManager creates a manager. A nil processor means TextAnalyzer.
func NewManager(p Processor) *Manager {
	if p == nil {
		p = TextAnalyzer{}
	}
	return &Manager{
		tasks:  make(map[int]*Task),
		done:   make(map[int]chan struct{}),
		nextID: 1,
		proc:   p,
	}
}

// Options are optional settings of a new task.
type Options struct {
	// Delay is simulated extra work before the analysis (demo and tests only).
	Delay time.Duration
}

// MaxDelay is the largest accepted Options.Delay.
const MaxDelay = time.Minute

// Create validates the input, assigns a unique ID and stores a Pending task.
func (m *Manager) Create(input string) (Task, error) {
	return m.CreateWith(input, Options{})
}

// CreateWith is Create with options. A negative or too large delay is rejected
// with ErrInvalidInput.
func (m *Manager) CreateWith(input string, opts Options) (Task, error) {
	text, err := ValidateInput(input)
	if err != nil {
		return Task{}, err
	}
	if opts.Delay < 0 || opts.Delay > MaxDelay {
		return Task{}, fmt.Errorf("%w: delay must be between 0 and %s", ErrInvalidInput, MaxDelay)
	}

	m.mu.Lock()
	defer m.mu.Unlock()
	id := m.nextID
	m.nextID++
	t := &Task{ID: id, Input: text, State: Pending, Delay: opts.Delay}
	m.tasks[id] = t
	m.done[id] = make(chan struct{})
	return t.clone(), nil
}

// Discard removes a task that is still Pending, i.e. was never accepted by the
// pool. The HTTP layer uses it when a submission is rejected (queue full, pool
// closed), so that rejected requests leave no orphan tasks behind. A task in
// any other state cannot be discarded (ErrInvalidTransition).
func (m *Manager) Discard(id int) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	t, ok := m.tasks[id]
	if !ok {
		return fmt.Errorf("task %d: %w", id, ErrTaskNotFound)
	}
	if t.State != Pending {
		return fmt.Errorf("task %d is %s, cannot discard: %w", id, t.State, ErrInvalidTransition)
	}
	delete(m.tasks, id)
	delete(m.done, id)
	return nil
}

// Get returns a copy of the task.
func (m *Manager) Get(id int) (Task, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	t, ok := m.tasks[id]
	if !ok {
		return Task{}, fmt.Errorf("task %d: %w", id, ErrTaskNotFound)
	}
	return t.clone(), nil
}

// List returns copies of all tasks ordered by ID.
func (m *Manager) List() []Task {
	m.mu.RLock()
	defer m.mu.RUnlock()
	list := make([]Task, 0, len(m.tasks))
	for _, t := range m.tasks {
		list = append(list, t.clone())
	}
	sort.Slice(list, func(i, j int) bool { return list[i].ID < list[j].ID })
	return list
}

// Counts returns how many tasks are in each state.
func (m *Manager) Counts() map[State]int {
	m.mu.RLock()
	defer m.mu.RUnlock()
	counts := make(map[State]int)
	for _, t := range m.tasks {
		counts[t.State]++
	}
	return counts
}

// Done returns a channel that is closed when the task reaches Completed or
// Failed. A task that was never submitted never closes it.
func (m *Manager) Done(id int) (<-chan struct{}, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	ch, ok := m.done[id]
	if !ok {
		return nil, fmt.Errorf("task %d: %w", id, ErrTaskNotFound)
	}
	return ch, nil
}

// move atomically checks the current state and changes it. The check and the
// change happen under one lock, so two goroutines can never both move the same
// task out of the same state: exactly one wins, the other gets
// ErrInvalidTransition. This is what prevents duplicate processing.
func (m *Manager) move(id int, from, to State, mutate func(*Task)) (Task, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	t, ok := m.tasks[id]
	if !ok {
		return Task{}, fmt.Errorf("task %d: %w", id, ErrTaskNotFound)
	}
	if t.State != from || !from.CanTransitionTo(to) {
		return Task{}, fmt.Errorf("task %d is %s, cannot move to %s: %w",
			id, t.State, to, ErrInvalidTransition)
	}
	t.State = to
	if mutate != nil {
		mutate(t)
	}
	if to.IsFinal() {
		close(m.done[id]) // safe: a final state is entered only once
	}
	return t.clone(), nil
}

// run executes one task body: the optional simulated delay, then the
// processor. Every wait honours ctx, so a canceled or timed-out task stops
// promptly instead of finishing in the background.
func (m *Manager) run(ctx context.Context, input string, delay time.Duration) (res Result, err error) {
	defer func() {
		if r := recover(); r != nil {
			res = Result{}
			err = fmt.Errorf("%w: %v", ErrProcessorPanic, r)
		}
	}()
	if delay > 0 {
		timer := time.NewTimer(delay)
		select {
		case <-timer.C:
		case <-ctx.Done():
			timer.Stop() // do not leave the timer behind
			return Result{}, ctx.Err()
		}
	}
	if err := ctx.Err(); err != nil {
		return Result{}, err
	}
	if cp, ok := m.proc.(ContextProcessor); ok {
		return cp.ProcessContext(ctx, input)
	}
	return m.proc.Process(input)
}

// execute runs the processor (outside the lock) for a task that is already in
// the Processing state and records the outcome:
//
//   - success                     -> Completed (with the result)
//   - context.DeadlineExceeded    -> Failed   (ErrTaskTimeout)
//   - context.Canceled            -> Canceled (ErrTaskCanceled)
//   - any other processing error  -> Failed
//
// A canceled or timed-out task is therefore never marked as Completed. The
// processing error is returned together with the final task.
//
// onFinal (may be nil) is called with the final state INSIDE the same locked
// transition that makes the state visible. The pool uses it to update its
// counters, so nobody can observe a final task whose counters are not yet
// updated. It must be quick and must not call back into the Manager.
func (m *Manager) execute(ctx context.Context, id int, input string, delay time.Duration, onFinal func(State)) (Task, error) {
	start := time.Now()
	res, perr := m.run(ctx, input, delay)
	elapsed := time.Since(start)

	to := Completed
	switch {
	case perr == nil:
	case errors.Is(perr, context.DeadlineExceeded):
		to = Failed
		perr = fmt.Errorf("%w after %s", ErrTaskTimeout, elapsed.Round(time.Millisecond))
	case errors.Is(perr, context.Canceled):
		to = Canceled
		perr = ErrTaskCanceled
	default:
		to = Failed
	}

	t, err := m.move(id, Processing, to, func(t *Task) {
		if onFinal != nil {
			onFinal(to)
		}
		t.Elapsed = elapsed
		if perr != nil {
			t.Err = perr.Error()
		} else {
			t.Result = res
		}
	})
	if err != nil {
		return Task{}, err
	}
	return t, perr
}

// Process analyzes a Pending task synchronously in the calling goroutine
// (the Checkpoint 1 behaviour). Queued or finished tasks are rejected with
// ErrInvalidTransition. If processing fails the task becomes Failed and the
// processing error is returned together with the task.
func (m *Manager) Process(id int) (Task, error) {
	t, err := m.move(id, Pending, Processing, nil)
	if err != nil {
		return Task{}, err
	}
	return m.execute(context.Background(), id, t.Input, t.Delay, nil)
}
