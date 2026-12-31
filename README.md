# JavaTaskQueue

A small task scheduler written in plain Java 17+, using only the standard
library. You submit tasks with a priority, a pool of worker threads runs
them highest-priority first, failed tasks are retried with exponential
backoff, and finished outcomes are saved to a file.

## Why I built this

I'm a CSE student preparing for SDE internships, and my DSA and Java
concurrency basics needed real practice, not just notes. A task queue is a
good exercise because it forces several core concepts into one small program:
a heap for ordering, a hash map for lookups, a thread pool for parallelism,
and locks/conditions so workers wait instead of spinning. It's also the
kind of system design topic that comes up in interviews ("how would you
schedule background jobs?"), so building a simple version myself means I can
talk about the trade-offs honestly.

## How it works

- **Priority queue (binary heap):** submitted tasks wait in a
  `PriorityQueue`. The highest priority number runs first; if two tasks tie,
  the one submitted earlier goes first, so ordering is predictable. Adding
  or taking a task costs O(log n).
- **Worker thread pool:** a fixed pool (`ExecutorService`) pulls tasks from
  the heap. When the heap is empty, workers block on a `Condition` instead
  of busy-waiting, so idle workers don't burn CPU.
- **Task states:** every task moves `PENDING -> RUNNING -> SUCCEEDED` or
  `FAILED`. If an attempt throws and retries remain, it goes back to
  `PENDING`.
- **Retry with exponential backoff:** a failed task waits
  `base, 2*base, 4*base, ...` before its next attempt. The waiting is done
  by a `ScheduledExecutorService`, so the worker thread stays free to run
  other tasks in the meantime. Total attempts = 1 + maxRetries.
- **Lookup by id (hash map):** tasks are also stored in a
  `ConcurrentHashMap`, so checking a task's state or result by id is O(1)
  and safe from any thread.
- **Persistence:** when a task finishes, one line is appended to
  `results.log` (`id | name | state | attempts | result-or-error`, with
  escaping so results containing `|` don't break the format). The file can
  be loaded back into a map of outcomes.

## How to run

You only need a JDK (17 or newer). No Maven, no Gradle, no downloads.

```bash
# from the project root
javac -d out src/taskqueue/*.java

# run the demo (6 tasks: mixed priorities, one flaky, one always failing)
java -cp out taskqueue.Main

# run the self-tests (plain Java harness, exits non-zero on failure)
java -cp out taskqueue.TaskQueueTest
```

The tests cover priority ordering (including FIFO tie-breaking),
retry-then-succeed, retry exhaustion, and the persistence round-trip.

## Honest limits

- **Single node, in-memory queue.** Everything runs in one JVM. This is not
  a distributed job system like SQS or Celery, and I wouldn't claim it is.
- **A crash loses pending tasks.** Only finished outcomes are written to
  disk; unfinished work is not resumed after a restart.
- **No delayed/scheduled tasks** beyond retry backoff, no task
  cancellation, and no fairness or rate limiting between submitters.
- **Results file is append-only text**, fine for a demo, not a database.

## Interview questions I should be able to answer

1. Why a heap for the queue instead of sorting a list every time? What are
   the costs of insert and take-next in each approach?
2. How do workers avoid busy-waiting when the queue is empty, and why is
   the queue guarded by a lock even though there's only one heap?
3. Why exponential backoff instead of retrying immediately? What goes wrong
   if every client retries at once (thundering herd), and how does jitter
   help?
4. Why is the retry delay handled by a separate scheduler instead of
   `Thread.sleep` inside the worker?
5. What would break first if this had to run on multiple machines, and how
   would you change the design (durable queue, visibility timeout,
   idempotent tasks)?

## License

MIT — see [LICENSE](LICENSE).
