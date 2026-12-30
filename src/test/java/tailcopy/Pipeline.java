package tailcopy;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.util.Random;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.Network;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.postgresql.PostgreSQLContainer;
import org.testcontainers.utility.MountableFile;

/** Everything in front of Tailcopy, running in Docker: Postgres, Kafka and Debezium. */
class Pipeline implements AutoCloseable {

    private final Network network = Network.newNetwork();
    private final PostgreSQLContainer postgres = new PostgreSQLContainer("postgres:18")
            .withNetwork(network).withNetworkAliases("postgres")
            .withDatabaseName("shop").withUsername("shop").withPassword("shop")
            .withCommand("postgres", "-c", "wal_level=logical")
            .withCopyFileToContainer(MountableFile.forHostPath("db/init.sql", 0644),
                    "/docker-entrypoint-initdb.d/init.sql");
    private final KafkaContainer kafka = new KafkaContainer("apache/kafka:4.4.0")
            .withNetwork(network).withListener("kafka:19092");
    private final GenericContainer<?> connect = new GenericContainer<>("tailcopy-connect")
            .withNetwork(network)
            .waitingFor(Wait.forLogMessage(".*Starting streaming.*", 1).withStartupTimeout(Duration.ofMinutes(3)));

    Pipeline() {
        try {
            postgres.start();
            kafka.start();
            connect.start();
        } catch (RuntimeException e) {
            close();
            throw e;
        }
    }

    Connection connect() throws SQLException {
        return DriverManager.getConnection(postgres.getJdbcUrl(), postgres.getUsername(), postgres.getPassword());
    }

    String kafkaAddress() {
        return kafka.getBootstrapServers();
    }

    static void makeChanges(Connection source, int changes) throws SQLException {
        Random random = new Random(42);
        for (int i = 0; i < changes; i++) {
            execute(source, randomChange(random, i));
        }
    }

    /** One insert, update or delete. Ids are reused on purpose. */
    static String randomChange(Random random, int number) {
        int id = 100 + random.nextInt(400);
        return switch (random.nextInt(4)) {
            case 0 -> "DELETE FROM orders WHERE id = " + id;
            case 1 -> "UPDATE customers SET name = 'name " + number + "' WHERE id = " + (1 + random.nextInt(2));
            default -> "INSERT INTO orders (id, customer_id, amount, status) VALUES (" + id + ", 1, " + number
                    + ".25, 'paid') ON CONFLICT (id) DO UPDATE SET amount = excluded.amount, status = 'changed'";
        };
    }

    static void execute(Connection source, String sql) throws SQLException {
        try (Statement statement = source.createStatement()) {
            statement.execute(sql);
        }
    }

    @Override
    public void close() {
        connect.stop();
        kafka.stop();
        postgres.stop();
        network.close();
    }
}
