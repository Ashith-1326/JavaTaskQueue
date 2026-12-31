package taskqueue;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Self-test harness. Plain Java on purpose: no JUnit download needed, so the
 * project builds with nothing but a JDK. Each test prints PASS/FAIL and the
 * process exits non-zero if anything failed.
 *
 * Run from the project root:
 *   javac -d out src/taskqueue/*.java
 *   java -cp out taskqueue.TaskQueueTest
 */
public class TaskQueueTest {
    private static int passed = 0;
    private static int failed = 0;

    public static void main(String[] args) throws Exception {
        testPriorityOrdering();
        testRetryThenSucceed();
        testRetryExhaustion();
        testPersistenceRoundTrip();

        System.out.println("\n" + passed + " passed, " + failed + " failed");
        if (failed > 0) System.exit(1);
    }

    /** One worker, tasks submitted before start: execution order must be
     *  highest priority first, FIFO within the same priority. */
    private static void testPriorityOrdering() throws Exception {
        List<String> order = Collections.synchronizedList(new ArrayList<>());
        TaskScheduler scheduler = new TaskScheduler(1, 10, null);
        scheduler.submit(record(order, "low", 1));
        scheduler.submit(record(order, "high", 10));
        scheduler.submit(record(order, "mid-a", 5));
        scheduler.submit(record(order, "mid-b", 5)); // same priority: FIFO after mid-a
        scheduler.start();
        boolean done = scheduler.awaitCompletion(10, TimeUnit.SECONDS);
        scheduler.shutdown();

        check("priority ordering completes", done);
        check("priority ordering is high, mid-a, mid-b, low",
                order.equals(List.of("high", "mid-a", "mid-b", "low")));
    }

    private static Task record(List<String> order, String name, int priority) {
        return new Task(name, name, priority, () -> {
            order.add(name);
            return name + " done";
        });
    }

    /** A task that fails twice then succeeds must end SUCCEEDED with 3 attempts. */
    private static void testRetryThenSucceed() throws Exception {
        AtomicInteger calls = new AtomicInteger();
        TaskScheduler scheduler = new TaskScheduler(2, 10, null);
        scheduler.submit(new Task("flaky", "flaky", 5, 3, () -> {
            if (calls.incrementAndGet() < 3) throw new RuntimeException("not yet");
            return "ok";
        }));
        scheduler.start();
        boolean done = scheduler.awaitCompletion(10, TimeUnit.SECONDS);
        scheduler.shutdown();

        Task task = scheduler.getTask("flaky");
        check("retry-then-succeed completes", done);
        check("retry-then-succeed state is SUCCEEDED", task.getState() == TaskState.SUCCEEDED);
        check("retry-then-succeed took 3 attempts", task.getAttempts() == 3);
        check("retry-then-succeed result kept", "ok".equals(task.getResult()));
    }

    /** A task that always fails with maxRetries=2 must end FAILED after
     *  exactly 3 attempts (1 first try + 2 retries), error recorded. */
    private static void testRetryExhaustion() throws Exception {
        TaskScheduler scheduler = new TaskScheduler(1, 10, null);
        scheduler.submit(new Task("doomed", "doomed", 5, 2, () -> {
            throw new RuntimeException("always broken");
        }));
        scheduler.start();
        boolean done = scheduler.awaitCompletion(10, TimeUnit.SECONDS);
        scheduler.shutdown();

        Task task = scheduler.getTask("doomed");
        check("retry-exhaustion completes", done);
        check("retry-exhaustion state is FAILED", task.getState() == TaskState.FAILED);
        check("retry-exhaustion took 1 + 2 attempts", task.getAttempts() == 3);
        check("retry-exhaustion error recorded", "always broken".equals(task.getError()));
    }

    /** Finished outcomes written to a file must load back with the same
     *  states, including a result containing a "|" character. */
    private static void testPersistenceRoundTrip() throws Exception {
        Path file = Files.createTempFile("taskqueue-results", ".log");
        try {
            TaskScheduler scheduler = new TaskScheduler(2, 10, new ResultStore(file));
            scheduler.submit(new Task("ok-task", "ok-task", 5, () -> "value|with|pipes"));
            scheduler.submit(new Task("bad-task", "bad-task", 5, () -> {
                throw new RuntimeException("nope");
            }));
            scheduler.start();
            boolean done = scheduler.awaitCompletion(10, TimeUnit.SECONDS);
            scheduler.shutdown();

            Map<String, String> loaded = new ResultStore(file).load();
            check("persistence completes", done);
            check("persistence has both tasks", loaded.size() == 2);
            check("persistence keeps SUCCEEDED + pipe result",
                    loaded.getOrDefault("ok-task", "").contains("SUCCEEDED")
                            && loaded.get("ok-task").contains("value|with|pipes"));
            check("persistence keeps FAILED + error",
                    loaded.getOrDefault("bad-task", "").contains("FAILED")
                            && loaded.get("bad-task").contains("nope"));
        } finally {
            Files.deleteIfExists(file);
        }
    }

    private static void check(String name, boolean condition) {
        if (condition) {
            passed++;
            System.out.println("PASS  " + name);
        } else {
            failed++;
            System.out.println("FAIL  " + name);
        }
    }
}
