package taskqueue;

import java.nio.file.Path;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * CLI demo. Submits a mix of tasks so you can see priority ordering,
 * parallel workers, and a flaky task succeeding after retries.
 *
 * Run from the project root:
 *   javac -d out src/taskqueue/*.java
 *   java -cp out taskqueue.Main
 */
public class Main {
    public static void main(String[] args) throws Exception {
        Path resultsFile = Path.of("results.log");
        TaskScheduler scheduler = new TaskScheduler(3, 100, new ResultStore(resultsFile));

        AtomicInteger flakyCalls = new AtomicInteger();

        // Submitted in scrambled priority order on purpose. With 3 workers the
        // first three to run are the three highest priorities.
        scheduler.submit(new Task("t1", "resize-images", 2, () -> sleepAndReturn("images resized", 150)));
        scheduler.submit(new Task("t2", "send-otp-email", 10, () -> sleepAndReturn("otp sent", 100)));
        scheduler.submit(new Task("t3", "nightly-report", 1, () -> sleepAndReturn("report generated", 200)));
        scheduler.submit(new Task("t4", "charge-payment", 9, () -> sleepAndReturn("payment charged", 120)));
        scheduler.submit(new Task("t5", "flaky-api-call", 5, 3, () -> {
            int call = flakyCalls.incrementAndGet();
            if (call < 3) throw new RuntimeException("api timeout (call " + call + ")");
            return "api responded on call " + call;
        }));
        scheduler.submit(new Task("t6", "always-fails", 4, 2, () -> {
            throw new RuntimeException("downstream service down");
        }));

        System.out.println("Starting scheduler with 3 workers...");
        long start = System.currentTimeMillis();
        scheduler.start();

        boolean done = scheduler.awaitCompletion(30, TimeUnit.SECONDS);
        long elapsed = System.currentTimeMillis() - start;
        scheduler.shutdown();

        System.out.println("\nFinished=" + done + " in " + elapsed + " ms\n");
        scheduler.getAllTasks().values().stream()
                .sorted((a, b) -> a.getId().compareTo(b.getId()))
                .forEach(t -> System.out.println("  " + t));

        System.out.println("\nPersisted outcomes in " + resultsFile + ":");
        new ResultStore(resultsFile).load().forEach(
                (id, line) -> System.out.println("  " + id + " -> " + line));
    }

    private static String sleepAndReturn(String value, long millis) throws InterruptedException {
        Thread.sleep(millis); // pretend this is real work, e.g. an I/O call
        return value;
    }
}
