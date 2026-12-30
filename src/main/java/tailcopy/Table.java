package tailcopy;

import java.util.Collections;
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

    /** Adds whole rows, or replaces them if their key is already there. */
    String saveSql(int rows) {
        String row = columns.stream().map(Table::placeholder).collect(Collectors.joining(", ", "(", ")"));
        return "INSERT OR REPLACE INTO " + name + " VALUES " + String.join(", ", Collections.nCopies(rows, row));
    }

    String deleteSql(int rows) {
        return "DELETE FROM " + name + whereKeyIn(rows);
    }

    /** Which of these keys are in the copy? */
    String existingSql(int rows) {
        return "SELECT " + columns.getFirst().name() + " FROM " + name + whereKeyIn(rows);
    }

    private String whereKeyIn(int rows) {
        Column key = columns.getFirst();
        return " WHERE " + key.name() + " IN (" + String.join(", ", Collections.nCopies(rows, placeholder(key))) + ")";
    }

    private static String placeholder(Column column) {
        return "CAST(? AS " + column.type() + ")";
    }
}
