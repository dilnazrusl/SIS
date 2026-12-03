package cli

import (
	"bytes"
	"errors"
	"strings"
	"testing"
	"time"

	"sis/internal/task"
)

// session runs the terminal with the given input and returns everything it
// printed. It fails the test if the session does not finish in time.
func session(t *testing.T, input string) string {
	t.Helper()
	var out bytes.Buffer
	finished := make(chan error, 1)
	go func() { finished <- Run(strings.NewReader(input), &out, 3, 5) }()
	select {
	case err := <-finished:
		if err != nil {
			t.Fatalf("Run: %v", err)
		}
	case <-time.After(15 * time.Second):
		t.Fatal("the session did not finish: shutdown is stuck")
	}
	return out.String()
}

func mustContain(t *testing.T, out string, parts ...string) {
	t.Helper()
	for _, p := range parts {
		if !strings.Contains(out, p) {
			t.Errorf("output does not contain %q\n--- output ---\n%s", p, out)
		}
	}
}

func TestRunRejectsInvalidConfiguration(t *testing.T) {
	var out bytes.Buffer
	if err := Run(strings.NewReader(""), &out, 1, 5); !errors.Is(err, task.ErrInvalidConfig) {
		t.Errorf("error = %v, want ErrInvalidConfig", err)
	}
}

func TestRunSubmitWaitShow(t *testing.T) {
	out := session(t, "run Сәлем әлем\nwait 1\nshow 1\nquit\n")
	mustContain(t, out,
		"Задача #1 принята в очередь.",
		"Completed",
		"казахский (kk)",
		"Слов / букв / символов / байт: 2 / 9 / 10 / 19",
		"Пул остановлен. Воркеров осталось: 0.",
	)
}

func TestAddThenSubmitAndValidation(t *testing.T) {
	out := session(t, "add    \nadd Hello Go world\nsubmit 1\nwait all\nsubmit 1\nsubmit 77\nquit\n")
	mustContain(t, out,
		"invalid input", // empty text is rejected
		"Создана задача #1 (Pending)", // the valid one is created
		"Completed",
		"cannot move to Queued", // duplicate submission
		"task not found",        // unknown ID
	)
}

func TestBrokenUTF8TaskFails(t *testing.T) {
	out := session(t, "addhex d0a1 ff fe\nsubmit 1\nwait 1\nshow 1\nquit\n")
	mustContain(t, out, "Failed", "ОШИБКА", "input is not valid UTF-8")

	out = session(t, "addhex zz\nquit\n")
	mustContain(t, out, "некорректный hex")
}

func TestSynchronousProcessing(t *testing.T) {
	out := session(t, "add Привет мир\nsync 1\nsync 1\nquit\n")
	mustContain(t, out, "Completed", "ru", "invalid state transition")
}

func TestFloodShowsQueueFullAndRecovers(t *testing.T) {
	out := session(t, "flood\nlist\nresume\nwait all\nsubmit all\nwait all\nstats\nquit\n")
	if n := strings.Count(out, "task queue is full"); n != 3 {
		t.Errorf("ErrQueueFull shown %d times, want 3\n%s", n, out)
	}
	mustContain(t, out,
		"Очередь:  5 / 5",
		"Pending 3, Queued 5, Processing 3",
		"Completed 11, Failed 0", // after resume everything, including the rejected ones, completes
	)
}

func TestDemoCommand(t *testing.T) {
	out := session(t, "demo\nstats\nquit\n")
	mustContain(t, out,
		"Отклонено при создании",
		"Failed",
		"mixed",
		"Completed 7, Failed 1",
	)
}

func TestWaitAndSyncRefusedWhilePaused(t *testing.T) {
	out := session(t, "pause\nrun текст\nwait all\nsync 1\nstats\nquit\n")
	mustContain(t, out, "Воркеры поставлены на паузу", "Пул на паузе: воркеры не работают", "Пул на паузе: сначала выполните resume", "Пул: на паузе")
}

func TestQuitWhilePausedDoesNotHang(t *testing.T) {
	// The paused worker holds a task; quit must resume it and finish cleanly.
	out := session(t, "pause\nrun первый\nrun второй\nquit\n")
	mustContain(t, out, "Пул остановлен. Воркеров осталось: 0. Обработано: 2 успешно")
}

func TestEndOfInputShutsDownPool(t *testing.T) {
	out := session(t, "run сәлем\n") // no quit: input just ends
	mustContain(t, out, "Пул остановлен.", "До свидания!")
}

func TestShutdownThenSubmitIsRejected(t *testing.T) {
	out := session(t, "run а\nwait all\nshutdown\nrun б\nshutdown\nquit\n")
	mustContain(t, out, "worker pool is closed", "Пул уже остановлен.")
}

func TestUnknownCommandAndHelp(t *testing.T) {
	out := session(t, "foo\nhelp\nquit\n")
	mustContain(t, out, `Неизвестная команда "foo"`, "flood", "shutdown")
}

func TestQuitIsCaseInsensitive(t *testing.T) {
	for _, cmd := range []string{"QUIT", "Quit", "EXIT", "Exit"} {
		out := session(t, cmd+"\n")
		if strings.Contains(out, "Неизвестная команда") {
			t.Errorf("%q was not recognized:\n%s", cmd, out)
		}
		mustContain(t, out, "До свидания!")
	}
}

func TestUppercaseCommandsWork(t *testing.T) {
	out := session(t, "RUN Hello Go world\nWAIT 1\nSHOW 1\nQuit\n")
	mustContain(t, out, "Задача #1 принята в очередь.", "Слов / букв / символов / байт: 3 / 12 / 14 / 14")
}

func TestTooLongLineEndsSessionWithMessage(t *testing.T) {
	long := "run " + strings.Repeat("a", 3*task.MaxInputBytes) + "\n"
	out := session(t, long)
	mustContain(t, out, "строка слишком длинная", "Пул остановлен.")
}

func TestPlural(t *testing.T) {
	tests := []struct {
		n    int
		want string
	}{{1, "воркер"}, {2, "воркера"}, {4, "воркера"}, {5, "воркеров"}, {11, "воркеров"}, {12, "воркеров"}, {21, "воркер"}, {22, "воркера"}, {100, "воркеров"}}
	for _, tt := range tests {
		if got := plural(tt.n, "воркер", "воркера", "воркеров"); got != tt.want {
			t.Errorf("plural(%d) = %q, want %q", tt.n, got, tt.want)
		}
	}
}

func TestStartupMessageGrammar(t *testing.T) {
	var out bytes.Buffer
	if err := Run(strings.NewReader("quit\n"), &out, 5, 1); err != nil {
		t.Fatal(err)
	}
	mustContain(t, out.String(), "5 воркеров, очередь на 1 задачу")
}

// Checkpoint 3: a task that waits at the gate (paused workers) can be canceled.
func TestCancelCommand(t *testing.T) {
	out := session(t, "pause\nrun Сәлем әлем\ncancel 1\nresume\nwait all\nshow 1\ncancel 1\ncancel 99\ncancel x\nstats\nquit\n")
	mustContain(t, out,
		"ОТМЕНЕНА",
		"Состояние:   Canceled",
		"Причина:     task canceled",
		"invalid state transition", // canceling an already canceled task
		"task not found",
		"Использование: cancel <id>",
		"1 отменено",
	)
	if strings.Contains(out, "Состояние:   Completed") {
		t.Errorf("a canceled task must never be Completed:\n%s", out)
	}
}
