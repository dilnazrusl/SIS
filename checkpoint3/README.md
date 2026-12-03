# SIS Project - Qazaq Text Lab (Checkpoint 3: Application Integration)

A **text analyzer with a Kazakh focus**, now available as an **HTTP API** (`net/http`)
on top of the concurrent worker pool from Checkpoint 2, with **context-based
cancellation and timeouts**, **graceful shutdown** and automated tests.

- Checkpoint 1: in-memory text analyzer (words, letters, runes, bytes).
- Checkpoint 2: worker pool, bounded queue, synchronization, interactive terminal.
- **Checkpoint 3: HTTP API, `context` cancellation and timeouts, graceful shutdown, integration tests.**

All Checkpoint 1 and 2 behaviour is kept (the analyzer, the lifecycle, the worker pool and its bounded queue,
the interactive terminal with `-cli`) and all their tests still pass.

Contents: [1. Build and run](#1-build-and-run) | [2. HTTP API](#2-http-api) |
[3. HTTP and the worker pool](#3-how-the-http-api-interacts-with-the-worker-pool) |
[4. Cancellation and timeouts](#4-cancellation-and-timeouts) | [5. Graceful shutdown](#5-graceful-shutdown) |
[6. Tests](#6-running-the-tests) | [7. Task processing logic](#7-task-processing-logic-and-lifecycle) |
[8. Synchronization](#8-how-shared-data-is-synchronized) | [9. Structure](#9-project-structure) |
[10. Terminal mode](#10-interactive-terminal-checkpoint-2)

## 1. Build and run

Requires Go 1.22 or newer. The project is a Go module named `sis` and has no external dependencies.
It lives in the `checkpoint3` folder of the repository (Checkpoint 1 is in the repository root, Checkpoint 2 in `checkpoint2`).

```
cd checkpoint3
go build -o sis .          # build a binary (optional)
go run .                   # start the HTTP server on :8080
go run . -addr :9000 -workers 4 -queue 10 -task-timeout 5s -shutdown-timeout 15s
go run . -cli              # the interactive terminal of Checkpoint 2
```

| Flag | Default | Meaning |
|------|---------|---------|
| `-addr` | `:8080` | HTTP listen address |
| `-workers` | `3` | number of worker goroutines (at least 2) |
| `-queue` | `5` | capacity of the bounded task queue |
| `-task-timeout` | `30s` | processing timeout of one task (`0` = none) |
| `-shutdown-timeout` | `10s` | how long a graceful shutdown may take |
| `-cli` | off | run the interactive terminal instead of the HTTP server |

Stop the server with **Ctrl+C** (or `SIGTERM`): it shuts down gracefully (see section 5).
A second Ctrl+C during the shutdown kills the process immediately.

## 2. HTTP API

All bodies are JSON (`Content-Type: application/json`). Statuses are lowercase:
`queued`, `processing`, `completed`, `failed`, `canceled`. Every error has the same shape:

```json
{"error": {"code": "task_not_found", "message": "task 42: task not found"}}
```

| Method and path | Purpose | Success |
|-----------------|---------|---------|
| `POST /tasks` | create a task and submit it to the worker pool | `202 Accepted` |
| `GET /tasks/{id}` | current state and result (`?wait=2s` waits for the end) | `200 OK` |
| `DELETE /tasks/{id}` | cancel a task that has not finished | `200` / `202` |
| `GET /tasks` | all tasks, ordered by ID | `200 OK` |
| `GET /stats` | pool and task counters | `200 OK` |
| `GET /healthz` | `200 ok`, or `503 shutting_down` during shutdown | `200 OK` |

### Create a task - `POST /tasks`

```
curl -i -X POST localhost:8080/tasks -d '{"text":"Сәлем, әлем! Қазақстан — менің Отаным."}'
```
```
HTTP/1.1 202 Accepted
Content-Type: application/json
Location: /tasks/1

{"id":1,"status":"queued"}
```

The response comes **immediately**, without waiting for the analysis. `queued` is the state at the
moment of acceptance; use `GET /tasks/{id}` to follow the task.

Request fields:

| Field | Meaning |
|-------|---------|
| `text` | the text to analyze (trimmed; must not be empty; at most 100 000 bytes) |
| `text_base64` | alternative to `text`: raw bytes in base64. JSON strings are always valid UTF-8, so this is how to send **invalid UTF-8** and see a `failed` task (for example `"text_base64":"//4="`) |
| `delay_ms` | optional, demo/testing only: simulated extra work of 0..60000 ms before the analysis, so that cancellation and timeouts can be watched on a short text |

Exactly one of `text` and `text_base64` is required. Unknown fields are rejected.

| Situation | Status | Error `code` |
|-----------|--------|--------------|
| malformed JSON, empty body, more than one JSON object | `400` | `malformed_json` |
| missing/empty/blank/too long text, wrong field type, unknown field, bad base64, bad `delay_ms` | `400` | `invalid_input` |
| body larger than 1 MiB | `413` | `body_too_large` |
| task queue is full (`Retry-After: 1`) | `503` | `queue_full` |
| server is shutting down (`Retry-After: 5`) | `503` | `shutting_down` |
| client already canceled the request | `408` | `request_canceled` |

```
curl -X POST localhost:8080/tasks -d '{"text":"   "}'
{"error":{"code":"invalid_input","message":"invalid input: text is empty"}}

curl -X POST localhost:8080/tasks -d '{bad'
{"error":{"code":"malformed_json","message":"malformed JSON at byte 2"}}
```

A request that is rejected because the queue is full or the server is closing does **not** leave a task
behind (the task is discarded), so `GET /tasks` contains only accepted tasks.

### Get a task - `GET /tasks/{id}`

```
curl localhost:8080/tasks/1
```
```json
{
  "id": 1,
  "status": "completed",
  "text_preview": "Сәлем, әлем! Қазақстан — менің Отаным.",
  "worker_id": 1,
  "elapsed_ms": 0.019,
  "result": {
    "words": 6, "letters": 29, "characters": 38, "bytes": 69,
    "language": "kk",
    "cyrillic_letters": 29, "latin_letters": 0, "kazakh_letters": 6,
    "mixed_script_words": 0,
    "top_words": [{"word":"менің","count":1},{"word":"отаным","count":1},{"word":"сәлем","count":1}],
    "harmonic_words": 5, "classified_words": 5, "harmony_index": 1
  }
}
```

- `result` is present only when the status is `completed`; `error` only for `failed` and `canceled`.
- `?wait=<duration>` (for example `?wait=2s`, at most 10 s) waits until the task is final and then answers.
  If the task is still running when the time is over, the **current state** is returned (`200`).
  The wait ends early if the client disconnects or the server starts shutting down.
- Unknown ID: `404 task_not_found`. ID that is not a positive integer: `400 invalid_id`.
  Bad `wait`: `400 invalid_wait`. Wrong method: `405` with an `Allow` header. Unknown path: `404 not_found`.

A task that failed:

```
curl -X POST localhost:8080/tasks -d '{"text_base64":"//4="}'     # bytes ff fe: not UTF-8
curl localhost:8080/tasks/2
{"id":2,"status":"failed","text_preview":"�","worker_id":2,"elapsed_ms":0.004,"error":"input is not valid UTF-8"}
```

### Cancel a task - `DELETE /tasks/{id}`

| Task is | Result |
|---------|--------|
| `queued` | `200`, status `canceled` at once; no worker will ever process it |
| `processing` | `202`, cancellation requested; the worker stops the work and the task becomes `canceled` (poll `GET`) |
| already `completed`, `failed` or `canceled` | `409 already_finished` (the task is not changed) |
| unknown | `404 task_not_found` |

```
curl -X POST localhost:8080/tasks -d '{"text":"slow","delay_ms":30000}'
curl -X DELETE localhost:8080/tasks/3
curl localhost:8080/tasks/3
{"id":3,"status":"canceled","text_preview":"slow","worker_id":1,"elapsed_ms":212.4,"delay_ms":30000,"error":"task canceled"}
```

### Statistics - `GET /stats`

```json
{"pool":{"workers":3,"workers_running":3,"queue_capacity":5,"queue_length":0,"completed":2,"failed":1,"canceled":1,"per_worker":[2,1,1],"closed":false},
 "tasks":{"canceled":1,"completed":2,"failed":1}}
```

## 3. How the HTTP API interacts with the worker pool

```
 client            HTTP handler (internal/api)                 Pool (internal/task)
   |  POST /tasks          |                                          |
   |---------------------->| 1 decode + validate JSON                 |
   |                       | 2 Manager.CreateWith -> Task{Pending}    |
   |                       | 3 Pool.Submit(id) -----------------------+--> Pending -> Queued,
   |                       |      (non-blocking)                      |    create task context,
   |<----- 202 queued -----|                                          |    send ID to the bounded queue
   |                       |                                          |        |      |      |
   |                       |                                          |     worker1 worker2 worker3
   |  GET /tasks/1         |                                          |        |  Queued -> Processing
   |---------------------->| Manager.Get -> copy of the task          |        |  run the analyzer (no lock)
   |<----- 200 result -----|                                          |        v  Completed / Failed / Canceled
```

- **Handlers never process tasks.** `POST /tasks` only validates, creates and *submits*; the analysis
  always runs in a worker goroutine, so the answer does not depend on how long the analysis takes.
- The queue carries task **IDs**; all task state lives in the `Manager` under one `sync.RWMutex`.
  Handlers read it with `Get`/`List`, which return **copies**, so concurrent requests never share mutable data.
- A full queue is detected by a non-blocking `select` in `Submit` and answered with `503 queue_full`
  plus `Retry-After`; the HTTP goroutine is never blocked.
- `net/http` runs every request in its own goroutine, so handlers are called concurrently. They are safe
  because all shared state is behind the `Manager` mutex, the pool's lock and atomics (section 8).

## 4. Cancellation and timeouts

Three kinds of context are used; every one is derived in a deliberate place.

| What | Context | Effect |
|------|---------|--------|
| **Per-task context** | `context.WithCancel(pool root context)`, created in `Submit` | canceled by `DELETE /tasks/{id}` (`Pool.Cancel`) or by a forced shutdown |
| **Per-task timeout** | `context.WithTimeout(task context, -task-timeout)`, created when a worker starts the task | a task that runs too long is stopped and becomes `failed` with `task timed out after ...` |
| **Request context** | `r.Context()` of the HTTP request | stops only the *waiting* of the request (`?wait=`) and is checked before a task is created |
| **Shutdown deadline** | `context.WithTimeout` in `main` (`-shutdown-timeout`) | bounds the graceful shutdown |

**An HTTP request context never cancels an accepted task.** Task contexts are derived from the
pool's own root context (`Pool.rootCtx`), not from `r.Context()`. A client that disconnects right
after the `202` does not affect its task (tested in `TestRequestContextDoesNotCancelAcceptedTask`).

How cancellation reaches the code that does the work:

- `Manager.run` waits for the optional simulated delay with `select { <-timer.C; <-ctx.Done() }`
  and calls `TextAnalyzer.ProcessContext(ctx, ...)`, which checks the context every 256 words.
  Cancellation is **cooperative**: nothing is killed, the worker notices the context and returns.
- `Manager.execute` maps the outcome to a state: success -> `Completed`; `context.DeadlineExceeded` ->
  `Failed` (`ErrTaskTimeout`); `context.Canceled` -> `Canceled` (`ErrTaskCanceled`). **A canceled or
  timed-out task is never marked `Completed` and carries no result.**
- `Pool.Cancel` for a `Pending`/`Queued` task moves it to `Canceled` atomically; the worker that later
  pops its ID finds it no longer `Queued` and skips it. For a `Processing` task it cancels the task
  context and the worker finishes the transition. The state change always goes through `Manager.move`,
  so a task can never end in two final states, and a race between `Cancel` and a worker has exactly one winner.
- No leaks: every task context is canceled (`dropCtl`) when the task ends, every timer is stopped, and
  `Pool.Done()` closes only when all workers have exited.

The timeout of a task starts when processing starts, **not** while the task waits in the queue.

Try it:

```
go run . -task-timeout 2s
curl -X POST localhost:8080/tasks -d '{"text":"slow","delay_ms":10000}'
curl 'localhost:8080/tasks/1?wait=5s'
{"id":1,"status":"failed",...,"error":"task timed out after 2s"}
```

## 5. Graceful shutdown

`SIGINT` (Ctrl+C) or `SIGTERM` cancels the context created by `signal.NotifyContext` in `main`, which calls
`Server.Shutdown(ctx)` with a fresh `context.WithTimeout(-shutdown-timeout)`. In order:

1. **Stop accepting new submissions.** `Pool.Close()` closes the queue; from this moment `POST /tasks` answers
   `503 shutting_down` and `/healthz` answers `503`. (Under the pool's lock, so `Submit` can never send on a closed
   channel: no panic.)
2. **Stop the HTTP server gracefully.** `http.Server.Shutdown(ctx)` closes the listener and waits for requests that are in progress.
   Long-polling requests (`?wait=`) are released immediately.
3. **Let accepted tasks finish and stop the workers.** Workers drain the queue (`for id := range queue`),
   finish every accepted task and exit. `Pool.ShutdownContext(ctx)` waits for them.
4. **Deadline.** If `ctx` expires first, running tasks are **canceled** (they become `Canceled`, never `Completed`),
   the rest of the queue is drained as `Canceled`, and the shutdown returns an error wrapping
   `ErrShutdownTimeout`; `main` prints it and exits with code 1. So the program never waits forever, and completion of
   accepted tasks is guaranteed only before the deadline.

Note: Go's `http.Server.Shutdown` treats a connection that was opened but never sent a request (browsers and Go's
`http.Client` sometimes open such spare connections) as busy for up to 5 seconds. So with such clients Ctrl+C can take a
few seconds; it is still bounded by `-shutdown-timeout`. The tests use a client without keep-alive for that reason.

Shutdown is idempotent and safe to call from several goroutines. All steps share the one deadline.
`main` waits for `Serve` and the workers before it returns, so nothing is cut off silently.

```
$ go run .
^C
time=... level=INFO msg="shutdown requested"
Shutdown complete: all accepted tasks finished, workers stopped.
```

## 6. Running the tests

```
cd checkpoint3
gofmt -l .                  # must print nothing
go vet ./...
go test ./...
go test -race ./...
go test -race -count=20 ./...   # optional: repeat to look for flaky tests
```

Tests check behaviour (statuses, bodies, states), and coordinate goroutines with channels and `select`,
not with `time.Sleep`. HTTP tests use `net/http/httptest`; the blocking test processor reports when a task has started
and waits until it is released or its context is canceled.

| Requirement | Where |
|-------------|-------|
| task creation via HTTP | `TestCreateTaskAccepted`, `TestCreateTaskWithoutContentType` |
| invalid input, malformed JSON | `TestCreateTaskInvalidInput` (17 cases), `TestCreateTaskBodyTooLarge` |
| retrieving an existing task | `TestGetTaskReturnsResult`, `TestInvalidUTF8TaskFailsOverHTTP` |
| nonexistent task / bad id | `TestGetTaskNotFoundAndBadID`, `TestCancelErrors` |
| status codes and data | all of the above, `TestMethodNotAllowedAndUnknownRoute`, `TestListStatsAndHealth` |
| HTTP + asynchronous processing | `TestPostDoesNotWaitForProcessing`, `TestWaitReturnsCurrentStateOnTimeout` |
| concurrent requests | `TestConcurrentRequests` (80 parallel POST and GET under `-race`) |
| full queue | `TestFullQueueReturns503AndLeavesNoOrphan` |
| context cancellation | `TestCancelRunningTask`, `TestCancelQueuedTaskImmediately`, `TestRequestContextDoesNotCancelAcceptedTask`, `TestLongPollStopsWhenClientGivesUp`, `internal/task/ctx_test.go` |
| timeouts | `TestTaskTimeoutOverHTTP`, `TestTaskTimeoutMarksFailedNotCompleted`, `TestTimeoutStartsWhenProcessingStarts` |
| graceful shutdown, worker termination | `TestGracefulShutdownFinishesAcceptedTasks`, `TestShutdownDeadlineCancelsTasksAndReportsTimeout`, `TestShutdownIsSafeToCallTwiceAndConcurrently`, `main_test.go` |
| rejection after shutdown begins | `TestGracefulShutdownFinishesAcceptedTasks` (503 `shutting_down`), `TestShutdownContextWaitsForAcceptedTasks` |

## 7. Task processing logic and lifecycle

A **task** is one unit of work: analyze one text. Input is trimmed; empty or too long (> 100 000 bytes) text is
rejected with `ErrInvalidInput`. `TextAnalyzer` computes `Words`, `Letters`, `Runes` (`characters` in JSON), `Bytes`
(Checkpoint 1) and the Qazaq Text Lab statistics: language (`kk`, `ru`, `en`, `mixed`, `unknown`), letters per script,
Kazakh-only letters (ә ғ қ ң ө ұ ү һ і), words mixing Cyrillic and Latin letters (homoglyphs), the 3 most frequent
words and a vowel-harmony index (a simple heuristic). Text that is not valid UTF-8 is accepted but **fails** during
processing (`ErrInvalidUTF8`).

```
              Submit                 worker takes it
 Pending ------------> Queued -----------------------> Processing --> Completed
    |  ^                  |                                 |
    |  +------------------+  (queue full: rollback)         +-------> Failed     (error or timeout)
    |                     |                                 +-------> Canceled
    +--> Processing       +--> Canceled (Pool.Cancel)
    |    (synchronous Manager.Process, Checkpoint 1)
    +--> Canceled (Pool.Cancel before submission)
```

Every change goes through `Manager.move`, which checks the current state and changes it under one lock; any other
transition returns `ErrInvalidTransition`. `Completed`, `Failed` and `Canceled` are final. The pool has a
fixed number of workers and a bounded queue; when the queue is full, `Submit` rejects with `ErrQueueFull`
(HTTP `503`) and the task is rolled back to `Pending`.

## 8. How shared data is synchronized

| Shared data | Protection |
|-------------|------------|
| `Manager` maps and **every field of every `Task`** | `sync.RWMutex` (`Manager.mu`) |
| `closed` flag + sending to / closing the queue | `sync.RWMutex` (`Pool.mu`): `Submit` holds the read lock, `Close` the write lock |
| per-task cancel handles (`Pool.ctls`) | `sync.Mutex` (`Pool.ctlMu`), a leaf lock |
| statistics counters, live worker count | `sync/atomic`; counters change inside the same locked state transition as the task |
| the queue | a buffered channel; owned and closed only by the pool |
| long-poll early exit on shutdown | `quit` channel, closed once with `sync.Once` |

`Get`/`List` return deep copies. The processor runs outside every lock. Lock order is `Pool.mu -> Manager.mu`;
`ctlMu` is never held while calling the manager; workers never take `Pool.mu`: no lock cycle.

## 9. Project structure

```
checkpoint3/
  main.go                   flags, signals, wiring, graceful shutdown of the whole application
  main_test.go              start/stop of the real application, bad configuration, -cli mode
  internal/
    api/
      server.go             Server, routes, Shutdown (3 ordered steps)
      handlers.go           handlers, JSON decoding/validation, error mapping, middleware
      dto.go                JSON request/response types
      server_test.go        HTTP integration tests (httptest, real listener for shutdown)
    task/
      task.go               Task, State, Result, errors, allowed transitions
      processor.go          Processor / ContextProcessor, TextAnalyzer, validation
      manager.go            in-memory storage, Create/Get/List/Done/Discard/Process, move, execute
      pool.go               worker pool, bounded queue, Submit/Cancel/Close/ShutdownContext
      *_test.go             unit tests (pool_test.go, ctx_test.go: cancellation, timeouts, shutdown)
    cli/                    interactive terminal of Checkpoint 2 (+ cancel command)
```

## 10. Interactive terminal (Checkpoint 2)

`go run . -cli` starts the terminal from Checkpoint 2 (Russian prompts). Main commands: `run <text>`,
`add`/`submit`, `wait <id|all>`, `list`, `show <id>`, `stats`, `demo`, `pause`/`resume`, `flood` (a deterministic
full-queue demo), `sync <id>`, **`cancel <id>`** (new), `shutdown`, `quit`. Type `help` for the list.
The terminal and the HTTP server use the same `internal/task` core.

## Relation to Checkpoints 1 and 2

The analyzer, validation, errors, lifecycle (`Pending -> Queued -> Processing -> Completed/Failed`), `Manager.Process`
(synchronous), the worker pool, the bounded queue and `Pool.Shutdown()` are unchanged in behaviour. Checkpoint 3 adds:
the `Canceled` state, `ContextProcessor` (optional extension of `Processor`), `Manager.CreateWith/Discard`,
`Pool.Cancel`, `Pool.ShutdownContext`, `WithTaskTimeout`, the `internal/api` package and the new `main`.
