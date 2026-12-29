package tailcopy;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.util.List;
import java.util.Random;
import java.util.function.BooleanSupplier;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.Network;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.postgresql.PostgreSQLContainer;
import org.testcontainers.utility.MountableFile;

/**
 * Runs the whole pipeline in Docker, kills Tailcopy several times while it is copying, and checks that the copy
 * still ends up identical to Postgres.
 */
@Tag("crash")
class CrashTest {

    private static final int CHANGES = 3000;
    private static final int CRASHES = 3;

    @TempDir
    Path folder;

    @Test
    void theCopyMatchesPostgresAfterCrashes() throws Exception {
        try (Network network = Network.newNetwork();
             PostgreSQLContainer postgres = new PostgreSQLContainer("postgres:18")
                     .withNetwork(network).withNetworkAliases("postgres")
                     .withDatabaseName("shop").withUsername("shop").withPassword("shop")
                     .withCommand("postgres", "-c", "wal_level=logical")
                     .withCopyFileToContainer(MountableFile.forHostPath("db/init.sql", 0644),
                             "/docker-entrypoint-initdb.d/init.sql");
             KafkaContainer kafka = new KafkaContainer("apache/kafka:4.4.0")
                     .withNetwork(network).withListener("kafka:19092");
             GenericContainer<?> connect = new GenericContainer<>("tailcopy-connect")
                     .withNetwork(network)
                     .waitingFor(Wait.forLogMessage(".*Starting streaming.*", 1)
                             .withStartupTimeout(Duration.ofMinutes(3)))) {
            postgres.start();
            kafka.start();
            connect.start();

            try (Connection source = DriverManager.getConnection(
                    postgres.getJdbcUrl(), postgres.getUsername(), postgres.getPassword())) {
                makeChanges(source);

                for (int crash = 1; crash <= CRASHES; crash++) {
                    Path log = folder.resolve("run-" + crash + ".log");
                    Process tailcopy = start(kafka.getBootstrapServers(), log);
                    int target = 300 * crash;
                    waitUntil("run " + crash + " applied " + target + " changes", () -> applied(log) >= target);
                    tailcopy.destroyForcibly().waitFor(); // The same as kill -9: no chance to tidy up.
                    System.out.println("Crash " + crash + ": killed after " + applied(log) + " changes, "
                            + skipped(log) + " of them repeats");
                }

                Path log = folder.resolve("last-run.log");
                Process tailcopy = start(kafka.getBootstrapServers(), log);
                // Changes to a table arrive in order, so once this row shows up, everything before it has too.
                // Orders are the busier table and are read separately, so mark the end of both.
                execute(source, "INSERT INTO customers VALUES (999999, 'last', 'last@example.com')");
                execute(source, "INSERT INTO orders (id, customer_id, amount, status) VALUES (999999, 1, 1, 'last')");
                waitUntil("the last changes arrived", () -> contains(log, "customers 999999")
                        && contains(log, "orders 999999"));
                tailcopy.destroy();
                tailcopy.waitFor();
                System.out.println("Last run: " + skipped(log) + " repeats");

                try (AnalyticsCopy copy = new AnalyticsCopy(copyFile().toString())) {
                    assertEquals(List.of(), Comparison.differences(source, copy.connection()));
                    int rows = copy.rows(Table.named("customers")).size() + copy.rows(Table.named("orders")).size();
                    assertTrue(rows > 100, "expected plenty of rows to compare, got " + rows);
                    System.out.println("All " + rows + " rows match after " + CRASHES + " crashes");
                }
            }
        }
    }

    /** A random but repeatable mix of inserts, updates and deletes. Ids are reused on purpose. */
    private static void makeChanges(Connection source) throws SQLException {
        Random random = new Random(42);
        try (Statement statement = source.createStatement()) {
            for (int i = 0; i < CHANGES; i++) {
                int id = 100 + random.nextInt(400);
                statement.execute(switch (random.nextInt(4)) {
                    case 0 -> "DELETE FROM orders WHERE id = " + id;
                    case 1 -> "UPDATE customers SET name = 'name " + i + "' WHERE id = " + (1 + random.nextInt(2));
                    default -> "INSERT INTO orders (id, customer_id, amount, status) VALUES (" + id + ", 1, " + i
                            + ".25, 'paid') ON CONFLICT (id) DO UPDATE SET amount = excluded.amount, status = 'changed'";
                });
            }
        }
    }

    private Process start(String kafkaAddress, Path log) throws IOException {
        ProcessBuilder builder = new ProcessBuilder(
                Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                "--enable-native-access=ALL-UNNAMED",
                "-cp", System.getProperty("java.class.path"),
                "tailcopy.Main", "sync");
        builder.environment().put("TAILCOPY_KAFKA", kafkaAddress);
        builder.environment().put("TAILCOPY_FILE", copyFile().toString());
        return builder.redirectErrorStream(true).redirectOutput(log.toFile()).start();
    }

    private Path copyFile() {
        return folder.resolve("copy.duckdb");
    }

    private static void execute(Connection source, String sql) throws SQLException {
        try (Statement statement = source.createStatement()) {
            statement.execute(sql);
        }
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
