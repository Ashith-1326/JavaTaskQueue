package taskqueue;

import java.io.IOException;
import java.util.Comparator;
import java.util.Map;
import java.util.PriorityQueue;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;

/**
 * A small in-memory task scheduler.
 *
 * How it works, in plain words:
 *  - Submitted tasks wait in a PriorityQueue (a binary heap). The task with
 *    the highest priority number is always at the head; ties go to the task
 *    submitted first. Taking the head costs O(log n).
 *  - A fixed pool of worker threads (ExecutorService) pulls tasks from the
 *    heap. Workers block on a Condition when the heap is empty instead of
 *    busy-waiting, so idle workers cost no CPU.
 *  - If a task throws and retries remain, it is put back after an
 *    exponential backoff delay (base, 2*base, 4*base, ...). The delay is
 *    handled by a ScheduledExecutorService so the worker thread itself is
 *    free to run other tasks while this one waits.
 *  - Every task is also kept in a ConcurrentHashMap by id, so looking up a
 *    task's state/result is O(1) and safe from any thread.
 *  - When a task reaches SUCCEEDED or FAILED, the outcome is appended to a
 *    results file (see ResultStore).
 *
 * Honest limits: single JVM, single node. The queue itself lives in memory,
 * so a crash loses pending tasks; only finished outcomes are persisted.
 * This is a learning project, not a distributed job system.
 */
public class TaskScheduler {
    private final int workerCount;
    private final long baseBackoffMillis;
    private final ResultStore store; // may be null = no persistence

    private final PriorityQueue<Task> queue = new PriorityQueue<>(
            Comparator.comparingInt(Task::getPriority).reversed()
                    .thenComparingLong(Task::getSequence));
    private final Map<String, Task> tasksById = new ConcurrentHashMap<>();

    private final ReentrantLock lock = new ReentrantLock();
    private final Condition taskAvailable = lock.newCondition();
    private final Condition allDone = lock.newCondition();

    private ExecutorService workers;
    private ScheduledExecutorService retryTimer;
    private boolean started = false;
    private boolean shutdown = false;
    private int unfinished = 0; // submitted but not yet SUCCEEDED/FAILED

    public TaskScheduler(int workerCount, long baseBackoffMillis, ResultStore store) {
        if (workerCount < 1) throw new IllegalArgumentException("need at least 1 worker");
        this.workerCount = workerCount;
        this.baseBackoffMillis = baseBackoffMillis;
        this.store = store;
    }

    /** Submit before or after start(). Tasks submitted before start() simply
     *  wait in the heap, which also makes priority ordering easy to test. */
    public void submit(Task task) {
        lock.lock();
        try {
            if (shutdown) throw new IllegalStateException("scheduler is shut down");
            tasksById.put(task.getId(), task);
            queue.add(task);
            unfinished++;
            taskAvailable.signal();
        } finally {
            lock.unlock();
        }
    }

    public synchronized void start() {
        if (started) return;
        started = true;
        workers = Executors.newFixedThreadPool(workerCount);
        retryTimer = Executors.newSingleThreadScheduledExecutor();
        for (int i = 0; i < workerCount; i++) {
            workers.submit(this::workerLoop);
        }
    }

    private void workerLoop() {
        while (true) {
            Task task;
            lock.lock();
            try {
                while (queue.isEmpty()) {
                    if (shutdown) return;
                    taskAvailable.await();
                }
                task = queue.poll();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return;
            } finally {
                lock.unlock();
            }
            runTask(task);
        }
    }

    private void runTask(Task task) {
        task.markRunning();
        try {
            String value = task.runWork();
            task.markSucceeded(value);
            finish(task);
        } catch (Exception e) {
            if (task.hasRetriesLeft()) {
                task.markPendingForRetry();
                long delay = baseBackoffMillis * (1L << (task.getAttempts() - 1));
                retryTimer.schedule(() -> requeue(task), delay, TimeUnit.MILLISECONDS);
            } else {
                task.markFailed(String.valueOf(e.getMessage()));
                finish(task);
            }
        }
    }

    private void requeue(Task task) {
        lock.lock();
        try {
            queue.add(task);
            taskAvailable.signal();
        } finally {
            lock.unlock();
        }
    }

    private void finish(Task task) {
        if (store != null) {
            try {
                store.append(task);
            } catch (IOException e) {
                System.err.println("warning: could not persist result for "
                        + task.getId() + ": " + e.getMessage());
            }
        }
        lock.lock();
        try {
            unfinished--;
            if (unfinished == 0) allDone.signalAll();
        } finally {
            lock.unlock();
        }
    }

    /** Waits until every submitted task has SUCCEEDED or FAILED. */
    public boolean awaitCompletion(long timeout, TimeUnit unit) throws InterruptedException {
        long deadline = System.nanoTime() + unit.toNanos(timeout);
        lock.lock();
        try {
            while (unfinished > 0) {
                long remaining = deadline - System.nanoTime();
                if (remaining <= 0) return false;
                allDone.awaitNanos(remaining);
            }
            return true;
        } finally {
            lock.unlock();
        }
    }

    public void shutdown() throws InterruptedException {
        lock.lock();
        try {
            shutdown = true;
            taskAvailable.signalAll();
        } finally {
            lock.unlock();
        }
        if (workers != null) {
            workers.shutdown();
            workers.awaitTermination(10, TimeUnit.SECONDS);
        }
        if (retryTimer != null) {
            retryTimer.shutdown();
        }
    }

    public Task getTask(String id) {
        return tasksById.get(id);
    }

    public Map<String, Task> getAllTasks() {
        return tasksById;
    }
}
