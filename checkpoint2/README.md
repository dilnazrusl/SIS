# SIS Project - Qazaq Text Lab (Checkpoint 2: Concurrent Processing)

An interactive **text analyzer with a Kazakh focus**, now processing tasks
concurrently with a worker pool and a bounded queue.

Checkpoint 1 was a text analyzer (words, runes, bytes). Checkpoint 2 keeps that
logic and extends it: the analyzer detects the language (Kazakh / Russian /
English / mixed), counts Kazakh-only letters (ә ғ қ ң ө ұ ү һ і), finds words that
mix Cyrillic and Latin letters (homoglyphs such as a Latin `a` inside a Cyrillic
word), lists the most frequent words, and estimates vowel harmony.

## 1. Purpose and task-processing logic

A **task** is one unit of work: analyze one piece of text.

- Input: a text string. Leading/trailing whitespace is trimmed. Empty or
  too long (> 100 000 bytes) text is rejected with `ErrInvalidInput`.
- Processing (`TextAnalyzer`):
  - `Words`, `Letters`, `Runes`, `Bytes` (all Checkpoint 1 statistics are kept);
  - `Language`: `kk`, `ru`, `en` (any Latin text), `mixed`, `unknown`;
  - letters per script and the number of Kazakh-only letters;
  - `MixedScriptWords`: words that contain both Cyrillic and Latin letters;
  - `TopWords`: the 3 most frequent words (case-insensitive, ties sorted alphabetically);
  - vowel harmony: how many words have only hard vowels (а о ұ ы) or only soft
    vowels (ә ө ү і е э). This is a simple heuristic: loanwords break the rule.
- **Real failure:** text that is not valid UTF-8 is accepted as a task but its
  processing fails with `ErrInvalidUTF8` and the task becomes `Failed`.

Language detection is also a heuristic: Cyrillic text with at least 5% Kazakh-only
letters is `kk`, otherwise `ru`; text that is at least 90% Latin is `en`.

## 2. How tasks are created and submitted

```
Manager.Create(text)   -> Task{ID, State: Pending}   (validation, unique ID)
Pool.Submit(id)        -> Pending -> Queued          (returns immediately)
Manager.Get / List     -> copies of tasks
Manager.Done(id)       -> channel closed when the task is Completed or Failed
Manager.Process(id)    -> synchronous processing, the Checkpoint 1 behaviour
```

`Submit` never waits for the processing. Submitting a task that is not `Pending`
(queued, processing, completed, failed) returns `ErrInvalidTransition`; an
unknown ID returns `ErrTaskNotFound`.

## 3. How the worker pool operates

```
                 Submit(id)
 Manager  ----------------------->  queue (chan int, bounded)
 (task storage,                           |      |      |
  sync.RWMutex)                           v      v      v
     ^                               worker 1  worker 2  worker 3
     |  Queued->Processing                |      |      |
     |  Processing->Completed/Failed      |      |      |
     +------------------------------------+------+------+
```

- `NewPool` starts the workers immediately; they stay alive and take task after
  task: `for id := range queue`.
- The queue carries task **IDs**, not tasks, so workers always work with the
  current, synchronized state stored in the `Manager`.
- A worker moves the task `Queued -> Processing`, runs the analyzer **outside
  any lock**, then moves it to `Completed` or `Failed` and stores the result.
- A panic inside a processor is recovered and turns the task into `Failed`;
  the worker keeps running.

## 4. Number of workers and 5. queue capacity

Defaults: **3 workers** and a queue for **5 tasks** (`-workers`, `-queue` flags).
At least 2 workers are required (`NewPool` returns `ErrInvalidConfig` otherwise).
At most 3 tasks are processed at the same time; at most 5 more wait in the queue.

## 6. What happens when the queue is full

`Submit` is **non-blocking** and **rejects** the task with `ErrQueueFull`
(checked with `errors.Is`). The task is rolled back `Queued -> Pending`, so it
is not lost and can be submitted again later. The queue never grows beyond its
capacity.

## 7. Task lifecycle

```
              Submit                 worker takes it
 Pending ------------> Queued -----------------------> Processing --> Completed
    |  ^                  |                                 |
    |  +------------------+  (queue full: rollback)         +-------> Failed
    |
    +--> Processing   (synchronous Manager.Process, Checkpoint 1)
```

| From       | Allowed next states        |
|------------|----------------------------|
| Pending    | Queued, Processing         |
| Queued     | Processing, Pending (rollback) |
| Processing | Completed, Failed          |
| Completed  | none (final)               |
| Failed     | none (final)               |

Every change goes through one function (`Manager.move`) that checks the current
state and changes it under one lock. Any other transition returns
`ErrInvalidTransition` and leaves the task unchanged. This is what prevents
duplicate processing: when two goroutines try to move the same task out of the
same state, exactly one wins.

## 8. How shared data is synchronized

| Shared data | Protection |
|-------------|------------|
| `Manager` maps and **every field of every `Task`** | `sync.RWMutex` (`Manager.mu`) |
| `closed` flag + sending to / closing the queue | `sync.RWMutex` (`Pool.mu`) |
| statistics counters, live worker count | `sync/atomic` |
| the queue | a buffered channel (channels are synchronized) |

- `Get` and `List` return **copies** (including a copy of the `TopWords` slice),
  so callers never touch shared data.
- The processor runs outside the lock, so a slow task never blocks other workers
  or readers.
- `Submit` holds the **read** lock of `Pool.mu` while it sends, and `Close` takes
  the **write** lock before closing the channel. So a send on a closed channel
  (a panic) is impossible, and many submitters still run in parallel.
- Lock order is always `Pool.mu -> Manager.mu`; workers never take `Pool.mu`,
  so there is no deadlock.

## 9. How workers are stopped

- `Pool.Close()` stops accepting tasks (`Submit` returns `ErrPoolClosed`) and
  closes the queue. It is idempotent.
- Workers finish every task that was **already accepted** (the channel is
  drained), then `range` ends and the goroutine exits. **Accepted tasks are not lost.**
- `Pool.Wait()` waits for all workers (`sync.WaitGroup`); `Pool.Shutdown()` =
  `Close()` + `Wait()`. It is safe to call it several times and from several goroutines.
- `Pool.Running()` returns the number of live workers (0 after shutdown).

## 10. Run and check

This project lives in the `checkpoint2` folder of the repository (Checkpoint 1 is in the
repository root). Open a terminal in that folder first:

```
cd checkpoint2
go run .                    # interactive terminal
go run . -workers 4 -queue 8
gofmt -l .                  # must print nothing
go vet ./...
go test ./...
go test -race ./...
```

### Terminal commands

| Command | What it does |
|---------|--------------|
| `help` | list of commands |
| `run <text>` | create a task and submit it to the pool |
| `add <text>` / `submit <id...\|all>` | create a task / submit Pending tasks |
| `addhex d0a1 ff fe` | create a task from raw bytes (to try invalid UTF-8) |
| `wait <id...\|all>` | wait until tasks finish (up to 5 seconds) |
| `list`, `show <id>`, `stats` | tasks table, detailed result, pool state |
| `sync <id>` | process a task synchronously (Checkpoint 1 behaviour) |
| `demo` | submit ready-made Kazakh/Russian/English texts |
| `pause`, `resume` | pause / resume the workers (demo tool, see below) |
| `flood` | deterministic demo of a full queue (`ErrQueueFull`) |
| `shutdown`, `quit` / `exit` | stop the pool / stop the pool and exit (commands are case-insensitive) |

`pause`/`resume` use a small `Gate` wrapped around the processor (`internal/cli`).
It exists only to demonstrate a full queue without sleeping; the core
(`internal/task`) knows nothing about it.

## Relation to Checkpoint 1

Checkpoint 1 stays unchanged in the repository root and in the git history. In Checkpoint 2 the same
domain and the same statistics (`Words`, `Letters`, `Runes`, `Bytes`), the same
validation, the same errors and the same `Pending -> Processing ->
Completed/Failed` lifecycle are kept; `Manager.Process` is still the
synchronous Checkpoint 1 behaviour (terminal command `sync`). Because tasks are
now shared between goroutines, `Create` returns a `Task` copy instead of an ID
and `Process` returns the finished `Task`; the Checkpoint 1 test scenarios
(create, trim, invalid input, get, copy semantics, process, not found, repeated
processing, failure, independent tasks) were adapted to this API and still pass.

## Structure

- `main.go` - flags and start of the terminal.
- `internal/task/task.go` - `Task`, `State`, `Result`, errors, allowed transitions.
- `internal/task/processor.go` - `Processor` interface, `TextAnalyzer`, validation.
- `internal/task/manager.go` - in-memory storage, `Create/Get/List/Done/Process`, `move`.
- `internal/task/pool.go` - worker pool, bounded queue, `Submit/Close/Wait/Shutdown`.
- `internal/cli/` - interactive terminal and the demo `Gate`.
- `*_test.go` - unit tests. `pool_test.go` covers the concurrent behaviour:
  startup, async submission, many tasks with correct results, **overlapping
  processing** (two tasks blocked at the same time in two workers), concurrency
  limit, states, invalid/duplicate submissions, full queue, concurrent readers,
  shutdown (no lost tasks, workers terminate, new submissions rejected) and
  `Submit` racing with `Shutdown`. Tests coordinate with channels, not sleeps.
