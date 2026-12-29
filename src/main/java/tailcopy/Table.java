package tailcopy;

import java.util.List;
import java.util.stream.Collectors;

/** A table we copy: its name and its columns in the analytics copy. The first column is the primary key. */
public record Table(String name, List<Column> columns) {

    public record Column(String name, String type) {}

    public static final List<Table> ALL = List.of(
            new Table("customers", List.of(
                    new Column("id", "INTEGER"),
                    new Column("name", "VARCHAR"),
                    new Column("email", "VARCHAR"))),
            new Table("orders", List.of(
                    new Column("id", "INTEGER"),
                    new Column("customer_id", "INTEGER"),
                    new Column("amount", "DECIMAL(10,2)"),
                    new Column("status", "VARCHAR"),
                    new Column("created_at", "TIMESTAMPTZ"))));

    public static Table named(String name) {
        return ALL.stream()
                .filter(table -> table.name().equals(name))
                .findFirst()
                .orElseThrow(() -> new IllegalArgumentException("We don't copy a table called " + name));
    }

    /** The Kafka topic Debezium writes this table's changes to. */
    public String topic() {
        return "shop.public." + name;
    }

    String createSql() {
        String body = columns.stream()
                .map(column -> column.name() + " " + column.type())
                .collect(Collectors.joining(", "));
        return "CREATE TABLE IF NOT EXISTS " + name + " (" + body + ", PRIMARY KEY (" + columns.getFirst().name() + "))";
    }

    String insertSql() {
        String values = columns.stream().map(Table::placeholder).collect(Collectors.joining(", "));
        return "INSERT INTO " + name + " VALUES (" + values + ")";
    }

    /** Sets every column except the key, then takes the key as the last value. */
    String updateSql() {
        String changes = columns.stream().skip(1)
                .map(column -> column.name() + " = " + placeholder(column))
                .collect(Collectors.joining(", "));
        return "UPDATE " + name + " SET " + changes + whereKey();
    }

    String deleteSql() {
        return "DELETE FROM " + name + whereKey();
    }

    String existsSql() {
        return "SELECT count(*) FROM " + name + whereKey();
    }

    private String whereKey() {
        Column key = columns.getFirst();
        return " WHERE " + key.name() + " = " + placeholder(key);
    }

    private static String placeholder(Column column) {
        return "CAST(? AS " + column.type() + ")";
    }
}
