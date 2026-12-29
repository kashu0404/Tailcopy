package tailcopy;

import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.OffsetDateTime;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

/** Checks the analytics copy against Postgres, row by row and column by column. */
public class Comparison {

    /** One line per difference. An empty list means the two match exactly. */
    public static List<String> differences(Connection postgres, Connection copy) throws SQLException {
        List<String> differences = new ArrayList<>();
        for (Table table : Table.ALL) {
            Map<Integer, List<Object>> expected = read(postgres, table);
            Map<Integer, List<Object>> actual = read(copy, table);
            expected.forEach((id, row) -> {
                List<Object> copied = actual.remove(id);
                if (copied == null) {
                    differences.add(table.name() + " " + id + ": missing from the copy");
                } else if (!copied.equals(row)) {
                    differences.add(table.name() + " " + id + ": Postgres has " + row + ", the copy has " + copied);
                }
            });
            // Whatever is left in the copy has no matching row in Postgres.
            actual.keySet().forEach(id -> differences.add(table.name() + " " + id + ": should have been deleted"));
        }
        return differences;
    }

    private static Map<Integer, List<Object>> read(Connection database, Table table) throws SQLException {
        Map<Integer, List<Object>> rows = new TreeMap<>();
        try (Statement statement = database.createStatement();
             ResultSet result = statement.executeQuery("SELECT * FROM " + table.name())) {
            while (result.next()) {
                List<Object> row = new ArrayList<>();
                for (Table.Column column : table.columns()) {
                    row.add(value(result, column));
                }
                rows.put(result.getInt(table.columns().getFirst().name()), row);
            }
        }
        return rows;
    }

    /** Reads times as instants, because the two databases may report the same moment in different time zones. */
    private static Object value(ResultSet result, Table.Column column) throws SQLException {
        if (column.type().equals("TIMESTAMPTZ")) {
            OffsetDateTime time = result.getObject(column.name(), OffsetDateTime.class);
            return time == null ? null : time.toInstant();
        }
        return result.getObject(column.name());
    }
}
