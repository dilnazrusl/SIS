package task

import (
	"errors"
	"sync"
	"testing"
)

func TestCreateAssignsUniqueIDsAndPendingState(t *testing.T) {
	m := NewManager(nil)
	a, err := m.Create("  Сәлем әлем  ")
	if err != nil {
		t.Fatal(err)
	}
	b, _ := m.Create("Hello")
	if a.ID != 1 || b.ID != 2 {
		t.Errorf("IDs = %d, %d; want 1, 2", a.ID, b.ID)
	}
	if a.State != Pending {
		t.Errorf("state = %s, want Pending", a.State)
	}
	if a.Input != "Сәлем әлем" {
		t.Errorf("input = %q, want trimmed text", a.Input)
	}
}

func TestCreateRejectsInvalidInputWithoutConsumingID(t *testing.T) {
	m := NewManager(nil)
	if _, err := m.Create("   "); !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("error = %v, want ErrInvalidInput", err)
	}
	task, _ := m.Create("ok")
	if task.ID != 1 {
		t.Errorf("ID = %d, want 1 (rejected input must not use an ID)", task.ID)
	}
}

func TestGetAndList(t *testing.T) {
	m := NewManager(nil)
	for _, text := range []string{"a", "b", "c"} {
		if _, err := m.Create(text); err != nil {
			t.Fatal(err)
		}
	}
	got, err := m.Get(2)
	if err != nil || got.Input != "b" {
		t.Fatalf("Get(2) = %+v, %v", got, err)
	}
	if _, err := m.Get(99); !errors.Is(err, ErrTaskNotFound) {
		t.Errorf("Get(99) error = %v, want ErrTaskNotFound", err)
	}
	list := m.List()
	if len(list) != 3 || list[0].ID != 1 || list[2].ID != 3 {
		t.Errorf("List = %+v, want 3 tasks ordered by ID", list)
	}
}

func TestGetReturnsCopy(t *testing.T) {
	m := NewManager(nil)
	created, _ := m.Create("а а б")
	if _, err := m.Process(created.ID); err != nil {
		t.Fatal(err)
	}
	copy1, _ := m.Get(created.ID)
	copy1.State = Failed
	copy1.Result.TopWords[0].Count = 999
	copy2, _ := m.Get(created.ID)
	if copy2.State != Completed || copy2.Result.TopWords[0].Count == 999 {
		t.Error("changing a returned copy must not change the stored task")
	}
}

func TestProcessSynchronouslyCompletes(t *testing.T) {
	m := NewManager(nil)
	created, _ := m.Create("Сәлем әлем")
	got, err := m.Process(created.ID)
	if err != nil {
		t.Fatal(err)
	}
	if got.State != Completed || got.Result.Words != 2 || got.Result.Runes != 10 {
		t.Errorf("got %+v", got)
	}
	stored, _ := m.Get(created.ID)
	if stored.State != Completed || stored.Result.Language != LangKazakh {
		t.Errorf("stored task = %+v", stored)
	}
}

func TestProcessInvalidUTF8MakesTaskFailed(t *testing.T) {
	m := NewManager(nil)
	created, err := m.Create("Сәлем \xff\xfe")
	if err != nil {
		t.Fatalf("invalid UTF-8 must be accepted at creation: %v", err)
	}
	got, err := m.Process(created.ID)
	if !errors.Is(err, ErrInvalidUTF8) {
		t.Fatalf("error = %v, want ErrInvalidUTF8", err)
	}
	if got.State != Failed || got.Err == "" {
		t.Errorf("task = %+v, want Failed with a reason", got)
	}
	if got.Result.Words != 0 {
		t.Error("a failed task must not have a result")
	}
}

func TestProcessRejectsInvalidTransitions(t *testing.T) {
	m := NewManager(nil)
	created, _ := m.Create("hello")
	if _, err := m.Process(created.ID); err != nil {
		t.Fatal(err)
	}
	if _, err := m.Process(created.ID); !errors.Is(err, ErrInvalidTransition) {
		t.Errorf("processing a Completed task: error = %v, want ErrInvalidTransition", err)
	}
	if _, err := m.Process(42); !errors.Is(err, ErrTaskNotFound) {
		t.Errorf("unknown task: error = %v, want ErrTaskNotFound", err)
	}
	stored, _ := m.Get(created.ID)
	if stored.State != Completed {
		t.Errorf("state changed to %s after a rejected operation", stored.State)
	}
}

func TestCountsAndDone(t *testing.T) {
	m := NewManager(nil)
	a, _ := m.Create("a")
	m.Create("b")
	if _, err := m.Process(a.ID); err != nil {
		t.Fatal(err)
	}
	counts := m.Counts()
	if counts[Completed] != 1 || counts[Pending] != 1 {
		t.Errorf("counts = %v", counts)
	}
	done, err := m.Done(a.ID)
	if err != nil {
		t.Fatal(err)
	}
	select {
	case <-done:
	default:
		t.Error("Done channel of a Completed task must be closed")
	}
	if _, err := m.Done(99); !errors.Is(err, ErrTaskNotFound) {
		t.Errorf("Done(99) error = %v, want ErrTaskNotFound", err)
	}
}

func TestConcurrentCreateGivesUniqueIDs(t *testing.T) {
	m := NewManager(nil)
	const n = 200
	ids := make(chan int, n)
	var wg sync.WaitGroup
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			task, err := m.Create("text")
			if err != nil {
				t.Error(err)
				return
			}
			ids <- task.ID
		}()
	}
	wg.Wait()
	close(ids)

	seen := make(map[int]bool)
	for id := range ids {
		if seen[id] {
			t.Fatalf("duplicate ID %d", id)
		}
		seen[id] = true
	}
	if len(seen) != n || len(m.List()) != n {
		t.Errorf("got %d unique IDs and %d tasks, want %d", len(seen), len(m.List()), n)
	}
}
