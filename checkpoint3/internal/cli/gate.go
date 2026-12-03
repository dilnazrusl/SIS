package cli

import (
	"context"
	"sync"

	"sis/internal/task"
)

// Gate lets the user pause and resume the workers from the terminal. While the
// gate is paused, every task that reaches the processor waits (stays in the
// Processing state). It is a demo tool: it makes it easy to see a full queue
// without any artificial sleeping.
type Gate struct {
	mu      sync.Mutex
	cond    *sync.Cond
	paused  bool
	blocked int
	release chan struct{}
}

// NewGate creates an open (not paused) gate.
func NewGate() *Gate {
	g := &Gate{}
	g.cond = sync.NewCond(&g.mu)
	return g
}

// Pause closes the gate. It reports false if it was already paused.
func (g *Gate) Pause() bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.paused {
		return false
	}
	g.paused = true
	g.release = make(chan struct{})
	return true
}

// Resume opens the gate and wakes up every waiting worker.
func (g *Gate) Resume() {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.paused {
		g.paused = false
		close(g.release)
	}
}

// Paused reports whether the gate is closed.
func (g *Gate) Paused() bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.paused
}

// AwaitBlocked waits until at least n workers are waiting at the gate.
func (g *Gate) AwaitBlocked(n int) {
	g.mu.Lock()
	defer g.mu.Unlock()
	for g.blocked < n {
		g.cond.Wait()
	}
}

// wait blocks while the gate is paused. It returns ctx.Err() if the context is
// canceled first, so a paused task can still be canceled or time out.
func (g *Gate) wait(ctx context.Context) error {
	g.mu.Lock()
	if !g.paused {
		g.mu.Unlock()
		return nil
	}
	release := g.release
	g.blocked++
	g.cond.Broadcast()
	g.mu.Unlock()

	defer func() {
		g.mu.Lock()
		g.blocked--
		g.mu.Unlock()
	}()
	select {
	case <-release:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// GatedProcessor wraps a Processor and waits at the gate before each task.
// It implements task.ContextProcessor, so waiting at the gate is cancelable.
type GatedProcessor struct {
	Inner task.Processor
	Gate  *Gate
}

// Process implements task.Processor.
func (g GatedProcessor) Process(input string) (task.Result, error) {
	return g.ProcessContext(context.Background(), input)
}

// ProcessContext implements task.ContextProcessor.
func (g GatedProcessor) ProcessContext(ctx context.Context, input string) (task.Result, error) {
	if err := g.Gate.wait(ctx); err != nil {
		return task.Result{}, err
	}
	if cp, ok := g.Inner.(task.ContextProcessor); ok {
		return cp.ProcessContext(ctx, input)
	}
	return g.Inner.Process(input)
}
