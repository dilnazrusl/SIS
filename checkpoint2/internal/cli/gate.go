package cli

import (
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

func (g *Gate) wait() {
	g.mu.Lock()
	if !g.paused {
		g.mu.Unlock()
		return
	}
	release := g.release
	g.blocked++
	g.cond.Broadcast()
	g.mu.Unlock()

	<-release

	g.mu.Lock()
	g.blocked--
	g.mu.Unlock()
}

// GatedProcessor wraps a Processor and waits at the gate before each task.
type GatedProcessor struct {
	Inner task.Processor
	Gate  *Gate
}

// Process implements task.Processor.
func (g GatedProcessor) Process(input string) (task.Result, error) {
	g.Gate.wait()
	return g.Inner.Process(input)
}
