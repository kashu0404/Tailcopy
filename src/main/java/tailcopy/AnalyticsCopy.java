package tailcopy;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.List;

/** The DuckDB file that holds the analytics copy. Only one program can have it open for writing at a time. */
public class AnalyticsCopy implements AutoCloseable {

    private final Connection connection;

    /** @param file path to the DuckDB file, or an empty string to keep everything in memory */
    public AnalyticsCopy(String file) throws SQLException {
        connection = DriverManager.getConnection("jdbc:duckdb:" + file);
        try (Statement statement = connection.createStatement()) {
            for (Table table : Table.ALL) {
                statement.execute(table.createSql());
            }
            // The newest change applied to each row. It outlives the row, so an old insert that arrives
            // again after a delete can still be recognised.
            statement.execute("""
                    CREATE TABLE IF NOT EXISTS applied_positions (
                        table_name VARCHAR, row_id VARCHAR, position BIGINT,
                        PRIMARY KEY (table_name, row_id))""");
        }
    }

    /**
     * Applies one change and remembers its position. Both happen in one transaction, so a crash can never save one
     * without the other.
     */
    public Action apply(ChangeEvent event) throws SQLException {
        Table table = Table.named(event.table());
        connection.setAutoCommit(false);
        try {
            Action action = ApplyLogic.decide(event, stateOf(table, event.id()));
            switch (action) {
                case INSERT -> execute(table.insertSql(), values(table, event));
                case UPDATE -> {
                    List<String> values = values(table, event);
                    values.add(values.removeFirst()); // The key goes last, in the WHERE.
                    execute(table.updateSql(), values);
                }
                case DELETE -> execute(table.deleteSql(), List.of(event.id()));
                case SKIP -> { }
            }
            if (action != Action.SKIP) {
                execute("INSERT OR REPLACE INTO applied_positions VALUES (?, ?, CAST(? AS BIGINT))",
                        List.of(table.name(), event.id(), Long.toString(event.position())));
            }
            connection.commit();
            return action;
        } catch (SQLException | RuntimeException e) {
            connection.rollback();
            throw e;
        } finally {
            connection.setAutoCommit(true);
        }
    }

    private RowState stateOf(Table table, String id) throws SQLException {
        long matches = queryLong(table.existsSql(), List.of(id), 0);
        long position = queryLong("SELECT position FROM applied_positions WHERE table_name = ? AND row_id = ?",
                List.of(table.name(), id), RowState.NEVER);
        return new RowState(matches > 0, position);
    }

    private static List<String> values(Table table, ChangeEvent event) {
        List<String> values = new ArrayList<>();
        for (Table.Column column : table.columns()) {
            values.add(event.after().get(column.name()));
        }
        return values;
    }

    private void execute(String sql, List<String> values) throws SQLException {
        try (PreparedStatement statement = prepare(sql, values)) {
            statement.executeUpdate();
        }
    }

    private long queryLong(String sql, List<String> values, long ifMissing) throws SQLException {
        try (PreparedStatement statement = prepare(sql, values); ResultSet result = statement.executeQuery()) {
            return result.next() ? result.getLong(1) : ifMissing;
        }
    }

    private PreparedStatement prepare(String sql, List<String> values) throws SQLException {
        PreparedStatement statement = connection.prepareStatement(sql);
        for (int i = 0; i < values.size(); i++) {
            statement.setString(i + 1, values.get(i));
        }
        return statement;
    }

    /** Every row of a table as text, ordered by primary key. */
    public List<String> rows(Table table) throws SQLException {
        List<String> rows = new ArrayList<>();
        try (Statement statement = connection.createStatement();
             ResultSet result = statement.executeQuery("SELECT * FROM " + table.name() + " ORDER BY 1")) {
            while (result.next()) {
                List<String> values = new ArrayList<>();
                for (int i = 1; i <= table.columns().size(); i++) {
                    values.add(result.getString(i));
                }
                rows.add(String.join(" | ", values));
            }
        }
        return rows;
    }

    Connection connection() {
        return connection;
    }

    @Override
    public void close() throws SQLException {
        connection.close();
    }
}
