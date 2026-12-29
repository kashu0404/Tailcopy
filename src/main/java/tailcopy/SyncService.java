package tailcopy;

import java.sql.SQLException;
import java.time.Duration;
import java.util.Map;
import org.apache.kafka.clients.consumer.CloseOptions;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.errors.WakeupException;
import org.apache.kafka.common.serialization.StringDeserializer;

/** Reads changes from Kafka and applies them to the analytics copy, until it is stopped. */
public class SyncService {

    private final KafkaConsumer<String, String> consumer;
    private final AnalyticsCopy copy;

    public SyncService(String kafkaAddress, AnalyticsCopy copy) {
        this.copy = copy;
        this.consumer = new KafkaConsumer<>(Map.of(
                ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, kafkaAddress,
                // Kafka remembers how far each group has read, so a restart carries on from there.
                ConsumerConfig.GROUP_ID_CONFIG, "tailcopy",
                // With no remembered place yet, start from the oldest message.
                ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest",
                // We save our place ourselves, after the rows are safely in DuckDB.
                ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false,
                // If the service crashes, Kafka waits this long before letting a new copy take over.
                // The default is 45 seconds, which is slow when you are restarting it by hand.
                ConsumerConfig.SESSION_TIMEOUT_MS_CONFIG, 10_000,
                // Notice new topics within seconds, in case we start before Debezium has made them.
                ConsumerConfig.METADATA_MAX_AGE_CONFIG, 5000,
                ConsumerConfig.ALLOW_AUTO_CREATE_TOPICS_CONFIG, false,
                ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class,
                ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class));
    }

    public void run() throws SQLException {
        try {
            consumer.subscribe(Table.ALL.stream().map(Table::topic).toList());
            while (true) {
                ConsumerRecords<String, String> records = consumer.poll(Duration.ofSeconds(1));
                for (ConsumerRecord<String, String> record : records) {
                    apply(record);
                }
                if (!records.isEmpty()) {
                    // The order matters: write first, save our place second. A crash between the two
                    // means we read some changes again, never that we miss one.
                    consumer.commitSync();
                }
            }
        } catch (WakeupException stopped) {
            System.out.println("Stopped.");
        } finally {
            consumer.close(CloseOptions.timeout(Duration.ofSeconds(3)));
        }
    }

    private void apply(ConsumerRecord<String, String> record) throws SQLException {
        if (record.value() == null) {
            return; // After a delete, Debezium also sends an empty message so Kafka can clean up old ones.
        }
        ChangeEvent event = ChangeEvent.parse(record.value());
        Action action = copy.apply(event);
        System.out.println(action + " " + event.table() + " " + event.id()
                + (event.after() == null ? "" : ": " + event.after()));
    }

    /** Safe to call from another thread: makes the waiting poll() throw, which ends run(). */
    public void stop() {
        consumer.wakeup();
    }
}
