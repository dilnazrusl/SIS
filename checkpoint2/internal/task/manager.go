package task

import (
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

// Create validates the input, assigns a unique ID and stores a Pending task.
func (m *Manager) Create(input string) (Task, error) {
	text, err := ValidateInput(input)
	if err != nil {
		return Task{}, err
	}

	m.mu.Lock()
	defer m.mu.Unlock()
	id := m.nextID
	m.nextID++
	t := &Task{ID: id, Input: text, State: Pending}
	m.tasks[id] = t
	m.done[id] = make(chan struct{})
	return t.clone(), nil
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

// safeProcess runs the processor and turns a panic into an error, so a buggy
// processor can never kill a worker goroutine.
func safeProcess(p Processor, input string) (res Result, err error) {
	defer func() {
		if r := recover(); r != nil {
			res = Result{}
			err = fmt.Errorf("%w: %v", ErrProcessorPanic, r)
		}
	}()
	return p.Process(input)
}

// execute runs the processor (outside the lock) for a task that is already in
// the Processing state and records the outcome: Completed or Failed.
// A processing failure is returned as the error, together with the Failed task.
func (m *Manager) execute(id int, input string) (Task, error) {
	start := time.Now()
	res, perr := safeProcess(m.proc, input)
	elapsed := time.Since(start)

	if perr != nil {
		t, err := m.move(id, Processing, Failed, func(t *Task) {
			t.Err = perr.Error()
			t.Elapsed = elapsed
		})
		if err != nil {
			return Task{}, err
		}
		return t, perr
	}
	t, err := m.move(id, Processing, Completed, func(t *Task) {
		t.Result = res
		t.Elapsed = elapsed
	})
	return t, err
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
	return m.execute(id, t.Input)
}
