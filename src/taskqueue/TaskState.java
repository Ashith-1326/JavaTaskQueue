package taskqueue;

/** Lifecycle of a task. A task moves PENDING -> RUNNING -> SUCCEEDED or FAILED.
 *  If an attempt fails but retries remain, it goes back to PENDING. */
public enum TaskState {
    PENDING,
    RUNNING,
    SUCCEEDED,
    FAILED
}
