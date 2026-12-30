package tailcopy;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.SQLException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Random;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.BooleanSupplier;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

/**
 * Runs the whole pipeline in Docker, crashes Tailcopy again and again while Postgres keeps changing, and checks that
 * the copy still ends up identical to Postgres.
 */
@Tag("crash")
@Timeout(value = 5, unit = TimeUnit.MINUTES, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
class CrashTest {

    private static final int KILLS = 3;

    @TempDir
    Path folder;

    private final List<Process> started = new ArrayList<>();

    @AfterEach
    void stopEverythingWeStarted() {
        started.forEach(Process::destroyForcibly);
    }

    @Test
    void theCopyMatchesPostgresAfterCrashes() throws Exception {
        try (Pipeline pipeline = new Pipeline(); Connection source = pipeline.connect()) {
            // Changes keep coming until the last crash, so every crash happens with work still to do.
            AtomicBoolean keepChanging = new AtomicBoolean(true);
            CompletableFuture<Integer> changes =
                    CompletableFuture.supplyAsync(() -> changeUntilStopped(pipeline, keepChanging));
            try {
                for (int crash = 1; crash <= KILLS; crash++) {
                    Path log = folder.resolve("run-" + crash + ".log");
                    Process tailcopy = start(Main.class, pipeline.kafkaAddress(), log);
                    waitUntil("run " + crash + " applied 300 changes", () -> applied(log) >= 300);
                    kill(tailcopy); // The same as kill -9: no chance to tidy up.
                    System.out.println("Crash " + crash + ": killed after " + applied(log) + " changes, "
                            + skipped(log) + " of them repeats");
                }
                Process unlucky = start(CrashAfterSaving.class, pipeline.kafkaAddress(), folder.resolve("unlucky.log"));
                assertTrue(unlucky.waitFor(1, TimeUnit.MINUTES), "CrashAfterSaving never got a change to save");
                System.out.println("Crash " + (KILLS + 1) + ": died after saving a batch, before telling Kafka");
            } finally {
                keepChanging.set(false);
            }
            System.out.println("Postgres took " + changes.get() + " random changes during the crashes");

            Path log = folder.resolve("last-run.log");
            Process tailcopy = start(Main.class, pipeline.kafkaAddress(), log);
            // Changes to a table arrive in order, so once this row shows up, everything before it has too.
            // Each table has its own topic, so mark the end of both.
            Pipeline.execute(source, "INSERT INTO customers VALUES (999999, 'last', 'last@example.com')");
            Pipeline.execute(source, "INSERT INTO orders (id, customer_id, amount, status) VALUES (999999, 1, 1, 'last')");
            waitUntil("the last changes arrived", () -> contains(log, "customers 999999")
                    && contains(log, "orders 999999"));
            tailcopy.destroy();
            assertTrue(tailcopy.waitFor(30, TimeUnit.SECONDS), "Tailcopy didn't stop when asked");
            System.out.println("Last run: " + skipped(log) + " repeats skipped");
            assertTrue(skipped(log) > 0, "the batch saved just before the last crash should have arrived again");

            try (AnalyticsCopy copy = new AnalyticsCopy(copyFile().toString())) {
                assertEquals(List.of(), Comparison.differences(source, copy.connection()));
                int rows = copy.rows(Table.named("customers")).size() + copy.rows(Table.named("orders")).size();
                assertTrue(rows > 100, "expected plenty of rows to compare, got " + rows);
                System.out.println("All " + rows + " rows match after " + (KILLS + 1) + " crashes");
            }
        }
    }

    private static int changeUntilStopped(Pipeline pipeline, AtomicBoolean keepChanging) {
        Random random = new Random(42);
        int made = 0;
        try (Connection source = pipeline.connect()) {
            while (keepChanging.get()) {
                Pipeline.execute(source, Pipeline.randomChange(random, made));
                made++;
                Thread.sleep(1); // About as fast as a busy shop. Going flat out would only build up a backlog.
            }
        } catch (SQLException | InterruptedException e) {
            throw new IllegalStateException("Couldn't keep changing Postgres", e);
        }
        return made;
    }

    private Process start(Class<?> program, String kafkaAddress, Path log) throws IOException {
        ProcessBuilder builder = new ProcessBuilder(
                Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                "--enable-native-access=ALL-UNNAMED",
                "-cp", System.getProperty("java.class.path"),
                program.getName(), "sync");
        builder.environment().put("TAILCOPY_KAFKA", kafkaAddress);
        builder.environment().put("TAILCOPY_FILE", copyFile().toString());
        Process process = builder.redirectErrorStream(true).redirectOutput(log.toFile()).start();
        started.add(process);
        return process;
    }

    private static void kill(Process process) throws InterruptedException {
        assertTrue(process.destroyForcibly().waitFor(30, TimeUnit.SECONDS), "Tailcopy wouldn't die");
    }

    private Path copyFile() {
        return folder.resolve("copy.duckdb");
    }

    private static void waitUntil(String what, BooleanSupplier done) throws InterruptedException {
        long deadline = System.nanoTime() + Duration.ofMinutes(2).toNanos();
        while (!done.getAsBoolean()) {
            assertTrue(System.nanoTime() < deadline, "Gave up waiting until " + what);
            Thread.sleep(20);
        }
    }

    private static List<String> lines(Path log) {
        try {
            return Files.exists(log) ? Files.readAllLines(log) : List.of();
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    private static boolean contains(Path log, String text) {
        return lines(log).stream().anyMatch(line -> line.contains(text));
    }

    /** Every change prints one line, after the "Copying changes" line at the top. */
    private static long applied(Path log) {
        return Math.max(0, lines(log).size() - 1);
    }

    private static long skipped(Path log) {
        return lines(log).stream().filter(line -> line.startsWith("SKIP")).count();
    }
}
