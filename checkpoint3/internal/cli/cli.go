// Package cli implements the interactive terminal of Qazaq Text Lab.
package cli

import (
	"bufio"
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"strconv"
	"strings"
	"text/tabwriter"
	"time"
	"unicode/utf8"

	"sis/internal/task"
)

// waitTimeout is how long the terminal waits for tasks in "wait" and "demo".
const waitTimeout = 5 * time.Second

// shutdownTimeout bounds the pool shutdown of the terminal session.
const shutdownTimeout = 10 * time.Second

const prompt = "sis> "

// app is the state of one terminal session.
type app struct {
	mgr     *task.Manager
	pool    *task.Pool
	gate    *Gate
	out     io.Writer
	workers int
}

// Run starts the interactive session: it reads commands from in until "quit"
// or end of input, writes to out, and shuts the pool down before returning.
func Run(in io.Reader, out io.Writer, workers, capacity int) error {
	gate := NewGate()
	mgr := task.NewManager(GatedProcessor{Inner: task.TextAnalyzer{}, Gate: gate})
	pool, err := task.NewPool(mgr, workers, capacity)
	if err != nil {
		return err
	}
	a := &app{mgr: mgr, pool: pool, gate: gate, out: out, workers: workers}

	fmt.Fprintln(out, "=== Qazaq Text Lab ===")
	fmt.Fprintf(out, "Пул запущен: %d %s, очередь на %d %s. Введите help для списка команд.\n",
		workers, plural(workers, "воркер", "воркера", "воркеров"),
		capacity, plural(capacity, "задачу", "задачи", "задач"))

	scanner := bufio.NewScanner(in)
	scanner.Buffer(make([]byte, 0, 64*1024), 2*task.MaxInputBytes)
	for {
		fmt.Fprint(out, prompt)
		if !scanner.Scan() {
			fmt.Fprintln(out)
			break
		}
		line := strings.TrimSpace(scanner.Text())
		if line == "" {
			continue
		}
		cmd, arg, _ := strings.Cut(line, " ")
		cmd = strings.ToLower(cmd) // Quit, QUIT, Exit ... work too
		if cmd == "quit" || cmd == "exit" {
			break
		}
		a.dispatch(cmd, strings.TrimSpace(arg))
	}
	if err := scanner.Err(); err != nil {
		if errors.Is(err, bufio.ErrTooLong) {
			fmt.Fprintln(out, "Ошибка ввода: строка слишком длинная. Сессия завершается, принятые задачи будут доделаны.")
		} else {
			fmt.Fprintf(out, "Ошибка чтения ввода: %v\n", err)
		}
	}
	a.quit()
	return nil
}

func (a *app) dispatch(cmd, arg string) {
	switch cmd {
	case "help":
		a.help()
	case "add":
		a.add(arg)
	case "addhex":
		a.addHex(arg)
	case "run":
		a.run(arg)
	case "submit":
		a.submit(arg)
	case "sync":
		a.syncProcess(arg)
	case "cancel":
		a.cancel(arg)
	case "wait":
		a.wait(arg)
	case "list":
		a.printTasks(a.mgr.List())
	case "show":
		a.show(arg)
	case "stats":
		a.stats()
	case "pause":
		a.pause()
	case "resume":
		a.resume()
	case "flood":
		a.flood()
	case "demo":
		a.demo()
	case "shutdown":
		a.shutdown()
	default:
		fmt.Fprintf(a.out, "Неизвестная команда %q. Введите help.\n", cmd)
	}
}

func (a *app) help() {
	fmt.Fprint(a.out, `Команды:
  add <текст>        создать задачу (состояние Pending), в пул не отправляется
  addhex <hex>       создать задачу из сырых байтов, например: addhex d0a1 ff fe
  run <текст>        создать задачу и сразу отправить в пул
  submit <id...|all> отправить Pending-задачи в очередь пула
  sync <id>          обработать задачу синхронно (как в Checkpoint 1)
  cancel <id>        отменить задачу (Pending, Queued или Processing)
  wait <id...|all>   дождаться завершения задач (до 5 секунд)
  list               таблица всех задач
  show <id>          подробный результат одной задачи
  stats              состояние пула: очередь, воркеры, счётчики
  pause / resume     остановить / продолжить воркеры (для демонстрации)
  flood              показать переполнение очереди (ErrQueueFull)
  demo               загрузить готовые казахские/русские/английские тексты
  shutdown           остановить пул (принятые задачи будут доделаны)
                     (HTTP API: запустите программу без флага -cli)
  quit / exit        корректно завершить работу (shutdown + выход)
`)
}

// plural picks the Russian word form for n: 1 воркер, 2 воркера, 5 воркеров.
func plural(n int, one, few, many string) string {
	if n < 0 {
		n = -n
	}
	if n%100 >= 11 && n%100 <= 14 {
		return many
	}
	switch n % 10 {
	case 1:
		return one
	case 2, 3, 4:
		return few
	}
	return many
}

// ---- creating and submitting tasks ----

func (a *app) add(text string) {
	t, err := a.mgr.Create(text)
	if err != nil {
		fmt.Fprintf(a.out, "Ошибка: %v\n", err)
		return
	}
	fmt.Fprintf(a.out, "Создана задача #%d (%s). Отправьте её: submit %d\n", t.ID, t.State, t.ID)
}

func (a *app) addHex(arg string) {
	raw, err := hex.DecodeString(strings.ReplaceAll(arg, " ", ""))
	if err != nil {
		fmt.Fprintf(a.out, "Ошибка: некорректный hex: %v\n", err)
		return
	}
	a.add(string(raw))
}

func (a *app) run(text string) {
	t, err := a.mgr.Create(text)
	if err != nil {
		fmt.Fprintf(a.out, "Ошибка: %v\n", err)
		return
	}
	a.submitOne(t.ID)
}

func (a *app) submitOne(id int) bool {
	err := a.pool.Submit(id)
	switch {
	case err == nil:
		fmt.Fprintf(a.out, "Задача #%d принята в очередь.\n", id)
		return true
	case errors.Is(err, task.ErrQueueFull):
		fmt.Fprintf(a.out, "Отказ: %v. Задача #%d осталась Pending, повторите submit %d позже.\n", err, id, id)
	default:
		fmt.Fprintf(a.out, "Отказ: %v\n", err)
	}
	return false
}

func (a *app) submit(arg string) {
	ids, ok := a.parseIDs(arg, func(t task.Task) bool { return t.State == task.Pending })
	if !ok {
		return
	}
	if len(ids) == 0 {
		fmt.Fprintln(a.out, "Нет задач в состоянии Pending.")
		return
	}
	for _, id := range ids {
		a.submitOne(id)
	}
}

func (a *app) syncProcess(arg string) {
	if a.gate.Paused() {
		fmt.Fprintln(a.out, "Пул на паузе: сначала выполните resume.")
		return
	}
	id, err := strconv.Atoi(arg)
	if err != nil {
		fmt.Fprintln(a.out, "Использование: sync <id>")
		return
	}
	t, err := a.mgr.Process(id)
	if err != nil && t.State != task.Failed {
		fmt.Fprintf(a.out, "Ошибка: %v\n", err)
		return
	}
	a.printTasks([]task.Task{t})
}

func (a *app) cancel(arg string) {
	id, err := strconv.Atoi(arg)
	if err != nil {
		fmt.Fprintln(a.out, "Использование: cancel <id>")
		return
	}
	t, err := a.pool.Cancel(id)
	if err != nil {
		fmt.Fprintf(a.out, "Ошибка: %v\n", err)
		return
	}
	if t.State == task.Canceled {
		fmt.Fprintf(a.out, "Задача #%d отменена.\n", id)
		return
	}
	fmt.Fprintf(a.out, "Отмена задачи #%d запрошена (сейчас %s): воркер остановит её. Проверьте: show %d\n", id, t.State, id)
}

// parseIDs turns "1 2 3" or "all" into a list of IDs. For "all" the filter
// selects the tasks. It prints a message and returns false on bad input.
func (a *app) parseIDs(arg string, all func(task.Task) bool) ([]int, bool) {
	fields := strings.Fields(arg)
	if len(fields) == 0 {
		fmt.Fprintln(a.out, "Укажите id задач или all.")
		return nil, false
	}
	if len(fields) == 1 && strings.EqualFold(fields[0], "all") {
		var ids []int
		for _, t := range a.mgr.List() {
			if all(t) {
				ids = append(ids, t.ID)
			}
		}
		return ids, true
	}
	ids := make([]int, 0, len(fields))
	for _, f := range fields {
		id, err := strconv.Atoi(f)
		if err != nil {
			fmt.Fprintf(a.out, "Некорректный id %q.\n", f)
			return nil, false
		}
		ids = append(ids, id)
	}
	return ids, true
}

// ---- waiting ----

func (a *app) wait(arg string) {
	if a.gate.Paused() {
		fmt.Fprintln(a.out, "Пул на паузе: воркеры не работают. Сначала выполните resume.")
		return
	}
	ids, ok := a.parseIDs(arg, func(t task.Task) bool { return t.State != task.Pending })
	if !ok {
		return
	}
	finished, err := a.waitIDs(ids)
	if err != nil {
		fmt.Fprintf(a.out, "Ошибка: %v\n", err)
	}
	a.printTasks(finished)
}

// waitIDs waits (with one shared timeout) until the tasks are final. Tasks that
// were never submitted are skipped with a message.
func (a *app) waitIDs(ids []int) ([]task.Task, error) {
	timeout := time.After(waitTimeout)
	var result []task.Task
	for _, id := range ids {
		t, err := a.mgr.Get(id)
		if err != nil {
			return result, err
		}
		if t.State == task.Pending {
			fmt.Fprintf(a.out, "Задача #%d ещё не отправлена (Pending), пропускаю.\n", id)
			continue
		}
		done, err := a.mgr.Done(id)
		if err != nil {
			return result, err
		}
		select {
		case <-done:
		case <-timeout:
			fmt.Fprintf(a.out, "Время ожидания истекло на задаче #%d.\n", id)
		}
		t, _ = a.mgr.Get(id)
		result = append(result, t)
	}
	return result, nil
}

// ---- output ----

func (a *app) printTasks(tasks []task.Task) {
	if len(tasks) == 0 {
		fmt.Fprintln(a.out, "Задач нет.")
		return
	}
	tw := tabwriter.NewWriter(a.out, 0, 0, 2, ' ', 0)
	fmt.Fprintln(tw, "ID\tСОСТОЯНИЕ\tВОРКЕР\tСЛОВ\tБУКВ\tСИМВОЛОВ\tБАЙТ\tЯЗЫК\tТЕКСТ")
	for _, t := range tasks {
		worker, words, letters, runes, bytes, lang := "-", "-", "-", "-", "-", "-"
		if t.WorkerID > 0 {
			worker = strconv.Itoa(t.WorkerID)
		}
		switch t.State {
		case task.Completed:
			words, letters, runes, bytes = strconv.Itoa(t.Result.Words), strconv.Itoa(t.Result.Letters), strconv.Itoa(t.Result.Runes), strconv.Itoa(t.Result.Bytes)
			lang = t.Result.Language
		case task.Failed:
			lang = "ОШИБКА"
		case task.Canceled:
			lang = "ОТМЕНЕНА"
		}
		fmt.Fprintf(tw, "%d\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\n", t.ID, t.State, worker, words, letters, runes, bytes, lang, preview(t.Input))
	}
	tw.Flush()
}

// preview shortens the text for tables; broken UTF-8 is shown escaped.
func preview(s string) string {
	if !utf8.ValidString(s) {
		s = strconv.Quote(s)
	}
	runes := []rune(s)
	if len(runes) > 28 {
		return string(runes[:28]) + "..."
	}
	return s
}

var languageNames = map[string]string{
	task.LangKazakh:  "казахский (kk)",
	task.LangRussian: "русский (ru)",
	task.LangEnglish: "английский / латиница (en)",
	task.LangMixed:   "смешанный (mixed)",
	task.LangUnknown: "не определён (unknown)",
}

func (a *app) show(arg string) {
	id, err := strconv.Atoi(arg)
	if err != nil {
		fmt.Fprintln(a.out, "Использование: show <id>")
		return
	}
	t, err := a.mgr.Get(id)
	if err != nil {
		fmt.Fprintf(a.out, "Ошибка: %v\n", err)
		return
	}
	w := a.out
	fmt.Fprintf(w, "Задача #%d\n", t.ID)
	fmt.Fprintf(w, "  Текст:       %s\n", preview(t.Input))
	fmt.Fprintf(w, "  Состояние:   %s\n", t.State)
	if t.WorkerID > 0 {
		fmt.Fprintf(w, "  Воркер:      #%d, время обработки %s\n", t.WorkerID, t.Elapsed)
	}
	switch t.State {
	case task.Failed, task.Canceled:
		fmt.Fprintf(w, "  Причина:     %s\n", t.Err)
	case task.Completed:
		r := t.Result
		fmt.Fprintf(w, "  Слов / букв / символов / байт: %d / %d / %d / %d\n", r.Words, r.Letters, r.Runes, r.Bytes)
		fmt.Fprintf(w, "  Язык:        %s\n", languageNames[r.Language])
		fmt.Fprintf(w, "  Буквы:       кириллица %d, латиница %d, казахские (ә ғ қ ң ө ұ ү һ і) %d\n",
			r.CyrillicLetters, r.LatinLetters, r.KazakhLetters)
		fmt.Fprintf(w, "  Слова со смесью кириллицы и латиницы: %d\n", r.MixedScriptWords)
		if len(r.TopWords) > 0 {
			parts := make([]string, len(r.TopWords))
			for i, wc := range r.TopWords {
				parts[i] = fmt.Sprintf("%s x%d", wc.Word, wc.Count)
			}
			fmt.Fprintf(w, "  Частые слова: %s\n", strings.Join(parts, ", "))
		}
		if r.ClassifiedWords > 0 {
			fmt.Fprintf(w, "  Сингармонизм: %d из %d слов (%.0f%%)\n",
				r.HarmonicWords, r.ClassifiedWords, r.HarmonyIndex()*100)
		}
	}
}

func (a *app) stats() {
	s := a.pool.Stats()
	counts := a.mgr.Counts()
	state := "работает"
	switch {
	case s.Closed:
		state = "остановлен (shutdown)"
	case a.gate.Paused():
		state = "на паузе"
	}
	fmt.Fprintf(a.out, "Пул: %s\n", state)
	fmt.Fprintf(a.out, "  Воркеры:  %d запущено из %d\n", s.Running, s.Workers)
	fmt.Fprintf(a.out, "  Очередь:  %d / %d\n", s.Queued, s.Capacity)
	fmt.Fprintf(a.out, "  Задачи:   Pending %d, Queued %d, Processing %d, Completed %d, Failed %d, Canceled %d\n",
		counts[task.Pending], counts[task.Queued], counts[task.Processing], counts[task.Completed], counts[task.Failed], counts[task.Canceled])
	fmt.Fprintf(a.out, "  Итого обработано пулом: %d успешно, %d с ошибкой, %d отменено\n", s.Completed, s.Failed, s.Canceled)
	for i, n := range s.PerWorker {
		fmt.Fprintf(a.out, "  Воркер #%d обработал задач: %d\n", i+1, n)
	}
}

// ---- demo helpers ----

func (a *app) pause() {
	if a.gate.Pause() {
		fmt.Fprintln(a.out, "Воркеры поставлены на паузу: новые задачи будут ждать. Продолжить: resume.")
	} else {
		fmt.Fprintln(a.out, "Уже на паузе.")
	}
}

func (a *app) resume() {
	if !a.gate.Paused() {
		fmt.Fprintln(a.out, "Пул не на паузе.")
		return
	}
	a.gate.Resume()
	fmt.Fprintln(a.out, "Воркеры продолжили работу. Дождаться результатов: wait all.")
}

// flood shows a full queue deterministically: it pauses the workers, gives
// every worker one task, fills the queue and then submits extra tasks.
func (a *app) flood() {
	if a.pool.IsClosed() {
		fmt.Fprintln(a.out, "Пул остановлен.")
		return
	}
	counts := a.mgr.Counts()
	if a.gate.Paused() || counts[task.Queued] > 0 || counts[task.Processing] > 0 {
		fmt.Fprintln(a.out, "Сначала дождитесь завершения текущих задач (resume, затем wait all).")
		return
	}

	a.gate.Pause()
	workers, capacity := a.pool.Workers(), a.pool.Capacity()
	fmt.Fprintf(a.out, "Пауза. Отправляю по одной задаче на каждого воркера (%d шт.).\n", workers)
	n := 0
	submit := func() {
		n++
		t, err := a.mgr.Create(fmt.Sprintf("Тест %d: Қазақстан — менің Отаным", n))
		if err != nil {
			fmt.Fprintf(a.out, "Ошибка: %v\n", err)
			return
		}
		a.submitOne(t.ID)
	}
	for i := 0; i < workers; i++ {
		submit()
	}
	a.gate.AwaitBlocked(workers) // every worker holds one task and waits at the gate

	fmt.Fprintf(a.out, "Все воркеры заняты. Заполняю очередь (%d мест).\n", capacity)
	for i := 0; i < capacity; i++ {
		submit()
	}
	fmt.Fprintln(a.out, "Очередь заполнена. Отправляю ещё 3 задачи:")
	for i := 0; i < 3; i++ {
		submit()
	}
	fmt.Fprintln(a.out)
	a.stats()
	fmt.Fprintln(a.out, "\nОтклонённые задачи остались в состоянии Pending (откат).")
	fmt.Fprintln(a.out, "Пул на паузе. Посмотрите list, затем resume, wait all и submit all.")
}

var demoTexts = []string{
	"Сәлем, әлем! Қазақстан — менің Отаным.",
	"Привет, мир! Сегодня хорошая погода.",
	"Hello Go world, concurrency is fun",
	"Абай Құнанбайұлы — қазақтың ұлы ақыны",
	"Қазақ тілі, қазақ жаны, қазақ елі, тіл — ұлттың жаны",
	"Мен Go тілін үйренемін, goroutine өте ыңғайлы",
	"Қ\u0061зақстан — біздің ел", // Latin "a" inside a Cyrillic word
	"Сәлем \xff\xfe", // broken UTF-8: this task must fail
	"   ",            // empty: rejected when the task is created
}

func (a *app) demo() {
	if a.gate.Paused() {
		fmt.Fprintln(a.out, "Пул на паузе: сначала выполните resume.")
		return
	}
	if a.pool.IsClosed() {
		fmt.Fprintln(a.out, "Пул остановлен.")
		return
	}

	var accepted []int
	for _, text := range demoTexts {
		t, err := a.mgr.Create(text)
		if err != nil {
			fmt.Fprintf(a.out, "Отклонено при создании: %v\n", err)
			continue
		}
		for attempt := 0; attempt < 50; attempt++ {
			err = a.pool.Submit(t.ID)
			if !errors.Is(err, task.ErrQueueFull) {
				break
			}
			fmt.Fprintf(a.out, "Очередь полна: жду, пока воркер освободит место (задача #%d).\n", t.ID)
			a.waitFirstUnfinished(accepted)
		}
		if err != nil {
			fmt.Fprintf(a.out, "Отказ для задачи #%d: %v\n", t.ID, err)
			continue
		}
		accepted = append(accepted, t.ID)
		fmt.Fprintf(a.out, "Задача #%d принята в очередь.\n", t.ID)
	}

	finished, err := a.waitIDs(accepted)
	if err != nil {
		fmt.Fprintf(a.out, "Ошибка: %v\n", err)
	}
	fmt.Fprintln(a.out)
	a.printTasks(finished)
	fmt.Fprintln(a.out, "\nПодробности: show <id>. Задача с битым UTF-8 завершилась как Failed.")
}

// waitFirstUnfinished waits for the earliest accepted task that is not final yet.
func (a *app) waitFirstUnfinished(ids []int) {
	for _, id := range ids {
		done, err := a.mgr.Done(id)
		if err != nil {
			continue
		}
		select {
		case <-done:
			continue
		default:
		}
		select {
		case <-done:
		case <-time.After(waitTimeout):
		}
		return
	}
}

// ---- shutdown ----

func (a *app) shutdown() {
	if a.pool.IsClosed() {
		fmt.Fprintln(a.out, "Пул уже остановлен.")
		return
	}
	a.gate.Resume() // a paused worker would never finish otherwise
	fmt.Fprintln(a.out, "Останавливаю пул: новые задачи не принимаются, принятые доделываются...")
	ctx, cancel := context.WithTimeout(context.Background(), shutdownTimeout)
	defer cancel()
	if err := a.pool.ShutdownContext(ctx); err != nil {
		fmt.Fprintf(a.out, "Предупреждение: %v\n", err)
	}
	s := a.pool.Stats()
	fmt.Fprintf(a.out, "Пул остановлен. Воркеров осталось: %d. Обработано: %d успешно, %d с ошибкой, %d отменено.\n",
		s.Running, s.Completed, s.Failed, s.Canceled)
}

func (a *app) quit() {
	a.shutdown()
	fmt.Fprintln(a.out, "До свидания!")
}
