package tailcopy;

import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.util.List;

public class Main {

    // The defaults match compose.yaml. The crash test points these at its own containers.
    private static final Path COPY_FILE = Path.of(setting("TAILCOPY_FILE", "data/copy.duckdb"));
    private static final String KAFKA_ADDRESS = setting("TAILCOPY_KAFKA", "localhost:9092");
    private static final String POSTGRES_URL =
            setting("TAILCOPY_POSTGRES", "jdbc:postgresql://localhost:5433/shop?user=shop&password=shop");

    private static final int CHANGES_PER_TRANSACTION = 500;

    public static void main(String[] args) throws Exception {
        String command = args.length == 1 ? args[0] : "";
        Files.createDirectories(COPY_FILE.toAbsolutePath().getParent());
        switch (command) {
            case "sync" -> sync();
            case "show" -> withCopy(Main::show);
            case "compare" -> withCopy(Main::compare);
            default -> {
                System.err.println("Usage: tailcopy sync      copy changes until you press Ctrl+C");
                System.err.println("       tailcopy show      print the copy (stop sync first)");
                System.err.println("       tailcopy compare   check every row against Postgres (stop sync first)");
                System.exit(2);
            }
        }
    }

    private static void sync() throws Exception {
        try (AnalyticsCopy copy = new AnalyticsCopy(COPY_FILE.toString())) {
            SyncService service = new SyncService(KAFKA_ADDRESS, "tailcopy", CHANGES_PER_TRANSACTION, copy, Main::print);
            Thread main = Thread.currentThread();
            // Ctrl+C runs this hook. It asks the loop to stop, then waits so DuckDB closes cleanly.
            Runtime.getRuntime().addShutdownHook(new Thread(() -> {
                service.stop();
                try {
                    main.join();
                } catch (InterruptedException ignored) {
                    Thread.currentThread().interrupt();
                }
            }));
            System.out.println("Copying changes. Press Ctrl+C to stop.");
            service.run();
        }
    }

    private static void print(ChangeEvent event, Action action) {
        System.out.println(action + " " + event.table() + " " + event.id()
                + (event.after() == null ? "" : ": " + event.after()));
    }

    private static void show(AnalyticsCopy copy) throws SQLException {
        for (Table table : Table.ALL) {
            System.out.println(table.name());
            copy.rows(table).forEach(row -> System.out.println("  " + row));
        }
    }

    private static void compare(AnalyticsCopy copy) throws SQLException {
        List<String> differences;
        try (Connection postgres = DriverManager.getConnection(POSTGRES_URL)) {
            differences = Comparison.differences(postgres, copy.connection());
        }
        if (!differences.isEmpty()) {
            differences.forEach(System.out::println);
            System.out.println("The copy does NOT match Postgres: " + differences.size() + " differences.");
            System.exit(1);
        }
        for (Table table : Table.ALL) {
            System.out.println(table.name() + ": all " + copy.rows(table).size() + " rows match");
        }
    }

    private interface Command {
        void run(AnalyticsCopy copy) throws SQLException;
    }

    private static void withCopy(Command command) throws SQLException {
        try (AnalyticsCopy copy = new AnalyticsCopy(COPY_FILE.toString())) {
            command.run(copy);
        } catch (SQLException e) {
            if (e.getMessage().contains("Could not set lock")) {
                System.err.println("The copy is in use. Stop sync first, then try again.");
                System.exit(1);
            }
            throw e;
        }
    }

    private static String setting(String name, String ifMissing) {
        return System.getenv().getOrDefault(name, ifMissing);
    }
}
