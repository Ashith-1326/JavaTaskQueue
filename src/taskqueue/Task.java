package taskqueue;

import java.util.concurrent.Callable;
import java.util.concurrent.atomic.AtomicLong;

/**
 * One unit of work.
 *
 * Priority: higher number runs first. If two tasks have the same priority,
 * the one submitted earlier runs first (FIFO tie-break using a sequence
 * number), so ordering is predictable instead of heap-arbitrary.
 */
public class Task {
    private static final AtomicLong SEQUENCE = new AtomicLong();

    private final String id;
    private final String name;
    private final int priority;
    private final int maxRetries;
    private final Callable<String> work;
    private final long sequence;

    private volatile TaskState state = TaskState.PENDING;
    private volatile int attempts = 0;
    private volatile String result;
    private volatile String error;

    public Task(String id, String name, int priority, int maxRetries, Callable<String> work) {
        if (maxRetries < 0) throw new IllegalArgumentException("maxRetries cannot be negative");
        this.id = id;
        this.name = name;
        this.priority = priority;
        this.maxRetries = maxRetries;
        this.work = work;
        this.sequence = SEQUENCE.incrementAndGet();
    }

    /** Convenience: a task with no retries. */
    public Task(String id, String name, int priority, Callable<String> work) {
        this(id, name, priority, 0, work);
    }

    String runWork() throws Exception {
        return work.call();
    }

    void markRunning() {
        state = TaskState.RUNNING;
        attempts++;
    }

    void markPendingForRetry() {
        state = TaskState.PENDING;
    }

    void markSucceeded(String value) {
        result = value;
        error = null;
        state = TaskState.SUCCEEDED;
    }

    void markFailed(String message) {
        error = message;
        state = TaskState.FAILED;
    }

    boolean hasRetriesLeft() {
        // attempts counts tries already made; total allowed = 1 + maxRetries
        return attempts <= maxRetries;
    }

    public String getId() { return id; }
    public String getName() { return name; }
    public int getPriority() { return priority; }
    public int getMaxRetries() { return maxRetries; }
    public long getSequence() { return sequence; }
    public TaskState getState() { return state; }
    public int getAttempts() { return attempts; }
    public String getResult() { return result; }
    public String getError() { return error; }

    @Override
    public String toString() {
        return id + " [" + name + "] priority=" + priority
                + " state=" + state + " attempts=" + attempts
                + (result != null ? " result=" + result : "")
                + (error != null ? " error=" + error : "");
    }
}
