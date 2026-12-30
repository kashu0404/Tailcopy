package tailcopy;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.file.Path;
import java.sql.Connection;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

/**
 * Measures Tailcopy on this computer.
 *
 * <p>Throughput: the changes are already waiting in Kafka, and we time how fast Tailcopy saves them to DuckDB.
 * <p>Delay: we make one change at a time in Postgres, and time how long until it is saved in DuckDB.
 */
@Tag("speed")
@Timeout(value = 15, unit = TimeUnit.MINUTES, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
class SpeedTest {

    private static final int RUNS = 3;
    private static final int DELAY_SAMPLES = 200;

    @TempDir
    Path folder;

    @Test
    void measure() throws Exception {
        try (Pipeline pipeline = new Pipeline(); Connection source = pipeline.connect()) {
            Pipeline.makeChanges(source, 20_000);

            // Not reported. It lets Java warm up, and makes sure the changes are all in Kafka before we time anything.
            throughput(pipeline, "warm-up", 500, 15_000);

            report(pipeline, "one at a time", 1, 2_000);
            report(pipeline, "in batches of up to 500", 500, 15_000);
            delay(pipeline, source);
        }
    }

    private void report(Pipeline pipeline, String label, int batchSize, int changes) throws Exception {
        List<Double> speeds = new ArrayList<>();
        for (int run = 1; run <= RUNS; run++) {
            speeds.add(throughput(pipeline, "batch-" + batchSize + "-run-" + run, batchSize, changes));
        }
        speeds.sort(null);
        System.out.printf("Saved %s: %,.0f changes a second (middle of %d runs, which ranged from %,.0f to %,.0f)%n",
                label, speeds.get(RUNS / 2), RUNS, speeds.getFirst(), speeds.getLast());
    }

    /** Copies into a new, empty DuckDB file and returns the changes saved per second. */
    private double throughput(Pipeline pipeline, String name, int batchSize, int changes) throws Exception {
        CountDownLatch done = new CountDownLatch(1);
        long[] clock = new long[2];
        int[] applied = {0};
        int[] beforeClock = {0};
        try (AnalyticsCopy copy = new AnalyticsCopy(folder.resolve(name + ".duckdb").toString())) {
            SyncService service = new SyncService(pipeline.kafkaAddress(), name, batchSize, copy, (event, action) -> {
                if (applied[0] >= changes) {
                    return;
                }
                clock[1] = System.nanoTime();
                applied[0]++;
                if (applied[0] <= batchSize) {
                    // The clock starts when the first batch is saved, so connecting to Kafka isn't counted.
                    clock[0] = clock[1];
                    beforeClock[0]++;
                }
                if (applied[0] == changes) {
                    done.countDown();
                }
            });
            runUntil(service, () -> assertTrue(done.await(5, TimeUnit.MINUTES), "Timed out"));
        }
        return (applied[0] - beforeClock[0]) / ((clock[1] - clock[0]) / 1e9);
    }

    private void delay(Pipeline pipeline, Connection source) throws Exception {
        Map<String, Long> savedAt = new ConcurrentHashMap<>();
        CountDownLatch caughtUp = new CountDownLatch(1);
        CountDownLatch allSaved = new CountDownLatch(DELAY_SAMPLES);
        try (AnalyticsCopy copy = new AnalyticsCopy(folder.resolve("delay.duckdb").toString())) {
            SyncService service = new SyncService(pipeline.kafkaAddress(), "delay", 500, copy, (event, action) -> {
                if (event.id().equals("1000000")) {
                    caughtUp.countDown();
                } else if (event.table().equals("customers") && Integer.parseInt(event.id()) > 1_000_000) {
                    savedAt.put(event.id(), System.nanoTime());
                    allSaved.countDown();
                }
            });
            List<Double> delays = new ArrayList<>();
            runUntil(service, () -> {
                Pipeline.execute(source, "INSERT INTO customers VALUES (1000000, 'start', 'x')");
                assertTrue(caughtUp.await(2, TimeUnit.MINUTES), "Timed out");
                Map<String, Long> committedAt = new ConcurrentHashMap<>();
                for (int i = 1; i <= DELAY_SAMPLES; i++) {
                    String id = Integer.toString(1_000_000 + i);
                    Pipeline.execute(source, "INSERT INTO customers VALUES (" + id + ", 'x', 'x')");
                    committedAt.put(id, System.nanoTime());
                    Thread.sleep(37); // Not a round number, so we don't fall into step with anything's timer.
                }
                assertTrue(allSaved.await(1, TimeUnit.MINUTES), "Timed out");
                committedAt.forEach((id, start) -> delays.add((savedAt.get(id) - start) / 1e6));
            });
            assertEquals(DELAY_SAMPLES, delays.size());
            delays.sort(null);
            System.out.printf("Delay from Postgres to DuckDB: %.0f ms typical (median), %.0f ms for the slowest 5%% (%d changes)%n",
                    delays.get(DELAY_SAMPLES / 2), delays.get(DELAY_SAMPLES * 95 / 100), DELAY_SAMPLES);
        }
    }

    private interface Work {
        void run() throws Exception;
    }

    private static void runUntil(SyncService service, Work work) throws Exception {
        Thread thread = Thread.ofPlatform().start(() -> {
            try {
                service.run();
            } catch (Exception e) {
                e.printStackTrace();
            }
        });
        try {
            work.run();
        } finally {
            service.stop();
            thread.join();
        }
    }
}
