package task

import "testing"

func TestStateTransitions(t *testing.T) {
	all := []State{Pending, Queued, Processing, Completed, Failed}
	allowed := map[[2]State]bool{
		{Pending, Queued}:       true,
		{Pending, Processing}:   true,
		{Queued, Processing}:    true,
		{Queued, Pending}:       true,
		{Processing, Completed}: true,
		{Processing, Failed}:    true,
	}
	for _, from := range all {
		for _, to := range all {
			want := allowed[[2]State{from, to}]
			if got := from.CanTransitionTo(to); got != want {
				t.Errorf("%s -> %s: got %v, want %v", from, to, got, want)
			}
		}
	}
}

func TestFinalStates(t *testing.T) {
	for _, s := range []State{Completed, Failed} {
		if !s.IsFinal() {
			t.Errorf("%s must be final", s)
		}
	}
	for _, s := range []State{Pending, Queued, Processing} {
		if s.IsFinal() {
			t.Errorf("%s must not be final", s)
		}
	}
}
