// Package task implements the domain of the SIS project: Qazaq Text Lab.
//
// A task is one unit of work: analyze a piece of text (with special attention
// to Kazakh) and store the statistics in the task. Tasks can be processed
// synchronously (Manager.Process, Checkpoint 1) or concurrently by a worker
// pool (Pool, Checkpoint 2). Since Checkpoint 3 accepted tasks can be canceled,
// can time out, and the pool can be shut down with a deadline; the HTTP layer
// lives in the sibling package internal/api.
package task

import (
	"errors"
	"time"
)

// State is the lifecycle state of a task.
type State string

// Task states.
const (
	Pending    State = "Pending"    // created, not submitted yet
	Queued     State = "Queued"     // accepted by the pool, waiting in the queue
	Processing State = "Processing" // a worker (or Manager.Process) is working on it
	Completed  State = "Completed"  // finished successfully (final)
	Failed     State = "Failed"     // processing failed or timed out (final)
	Canceled   State = "Canceled"   // canceled before it finished (final, Checkpoint 3)
)

// Errors returned by the package. Callers should use errors.Is.
var (
	ErrInvalidInput      = errors.New("invalid input")
	ErrTaskNotFound      = errors.New("task not found")
	ErrInvalidTransition = errors.New("invalid state transition")
	ErrInvalidUTF8       = errors.New("input is not valid UTF-8")
	ErrQueueFull         = errors.New("task queue is full")
	ErrPoolClosed        = errors.New("worker pool is closed")
	ErrInvalidConfig     = errors.New("invalid pool configuration")
	ErrProcessorPanic    = errors.New("processor panicked")

	// Checkpoint 3.
	ErrTaskTimeout     = errors.New("task timed out")
	ErrTaskCanceled    = errors.New("task canceled")
	ErrShutdownTimeout = errors.New("shutdown deadline exceeded")
)

// transitions lists the allowed next states for every state.
//
//	Pending    -> Queued     (Submit)
//	Pending    -> Processing (synchronous Manager.Process, Checkpoint 1)
//	Pending    -> Canceled   (Pool.Cancel before submission)
//	Queued     -> Processing (a worker took the task)
//	Queued     -> Pending    (rollback: the queue turned out to be full)
//	Queued     -> Canceled   (Pool.Cancel while waiting in the queue)
//	Processing -> Completed | Failed | Canceled
//
// Completed, Failed and Canceled are final.
var transitions = map[State][]State{
	Pending:    {Queued, Processing, Canceled},
	Queued:     {Processing, Pending, Canceled},
	Processing: {Completed, Failed, Canceled},
}

// CanTransitionTo reports whether the move s -> next is allowed.
func (s State) CanTransitionTo(next State) bool {
	for _, allowed := range transitions[s] {
		if allowed == next {
			return true
		}
	}
	return false
}

// IsFinal reports whether no further transitions are possible.
func (s State) IsFinal() bool { return s == Completed || s == Failed || s == Canceled }

// WordCount is a word and how many times it occurs.
type WordCount struct {
	Word  string
	Count int
}

// Result is the outcome of analyzing a text.
type Result struct {
	// Checkpoint 1 statistics.
	Words   int
	Letters int // Unicode letters (as in Checkpoint 1)
	Runes   int
	Bytes   int

	// Qazaq Text Lab statistics.
	Language         string // "kk", "ru", "en", "mixed" or "unknown"
	CyrillicLetters  int
	LatinLetters     int
	KazakhLetters    int // letters that exist only in Kazakh: ә ғ қ ң ө ұ ү һ і
	MixedScriptWords int // words that mix Cyrillic and Latin letters (homoglyphs)
	TopWords         []WordCount
	HarmonicWords    int // words whose vowels are all hard or all soft
	ClassifiedWords  int // words that contain at least one hard or soft vowel
}

// HarmonyIndex returns the share (0..1) of classified words that obey
// vowel harmony. It is 0 when there are no classified words.
func (r Result) HarmonyIndex() float64 {
	if r.ClassifiedWords == 0 {
		return 0
	}
	return float64(r.HarmonicWords) / float64(r.ClassifiedWords)
}

// Task is one unit of work. Values returned by Manager are copies, so callers
// can read them without any locking.
type Task struct {
	ID       int
	Input    string
	State    State
	Result   Result
	Err      string // reason of failure or cancellation (Failed / Canceled states)
	WorkerID int    // worker that processed the task, 0 if none
	Elapsed  time.Duration

	// Delay is simulated extra work before the analysis (demo and tests only).
	// It makes it possible to watch cancellation and timeouts on a text that
	// the analyzer would otherwise process in microseconds. 0 by default.
	Delay time.Duration
}

// clone returns a deep copy of the task (the Result contains a slice).
func (t *Task) clone() Task {
	c := *t
	c.Result.TopWords = append([]WordCount(nil), t.Result.TopWords...)
	return c
}
