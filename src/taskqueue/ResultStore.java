package taskqueue;

import java.io.BufferedWriter;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.HashMap;
import java.util.Map;

/**
 * File-based persistence for finished tasks.
 *
 * Each finished task is appended as one line:
 *   id | name | state | attempts | result-or-error
 * Fields are escaped so a "|" or newline inside a result cannot break the
 * format. Loading reads the file back into a map keyed by task id; if the
 * same id appears twice, the last line wins.
 *
 * This is deliberately simple: it records outcomes, it does not resume
 * unfinished work after a crash. That limit is stated in the README.
 */
public class ResultStore {
    private final Path file;

    public ResultStore(Path file) {
        this.file = file;
    }

    public synchronized void append(Task task) throws IOException {
        if (file.getParent() != null) {
            Files.createDirectories(file.getParent());
        }
        String detail = task.getState() == TaskState.SUCCEEDED
                ? task.getResult()
                : task.getError();
        String line = String.join("|",
                escape(task.getId()),
                escape(task.getName()),
                task.getState().name(),
                Integer.toString(task.getAttempts()),
                escape(detail == null ? "" : detail));
        try (BufferedWriter writer = Files.newBufferedWriter(file, StandardCharsets.UTF_8,
                StandardOpenOption.CREATE, StandardOpenOption.APPEND)) {
            writer.write(line);
            writer.newLine();
        }
    }

    /** Returns id -> "STATE attempts detail" for every line in the file. */
    public Map<String, String> load() throws IOException {
        Map<String, String> results = new HashMap<>();
        if (!Files.exists(file)) {
            return results;
        }
        for (String line : Files.readAllLines(file, StandardCharsets.UTF_8)) {
            if (line.isBlank()) continue;
            String[] parts = line.split("\\|", -1);
            if (parts.length < 5) continue; // skip a corrupt/partial line
            String id = unescape(parts[0]);
            results.put(id, parts[2] + " attempts=" + parts[3] + " " + unescape(parts[4]));
        }
        return results;
    }

    private static String escape(String value) {
        return value.replace("\\", "\\\\").replace("|", "\\p").replace("\n", "\\n");
    }

    private static String unescape(String value) {
        return value.replace("\\n", "\n").replace("\\p", "|").replace("\\\\", "\\");
    }
}
