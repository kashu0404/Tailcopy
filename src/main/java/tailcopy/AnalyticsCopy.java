package tailcopy;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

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
     * Applies changes in order and remembers their positions, all in one transaction. A crash can never save half of
     * them, or a row without its position.
     *
     * <p>DuckDB is much faster at one big statement than at many small ones. So the decisions are made in memory, one
     * change at a time, and only the final result for each row is written.
     *
     * @return what was decided for each change
     */
    public List<Action> applyAll(List<ChangeEvent> events) throws SQLException {
        connection.setAutoCommit(false);
        try {
            Action[] actions = new Action[events.size()];
            for (Table table : Table.ALL) {
                applyTable(table, events, actions);
            }
            connection.commit();
            return List.of(actions);
        } catch (SQLException | RuntimeException e) {
            connection.rollback();
            throw e;
        } finally {
            connection.setAutoCommit(true);
        }
    }

    public Action apply(ChangeEvent event) throws SQLException {
        return applyAll(List.of(event)).getFirst();
    }

    private void applyTable(Table table, List<ChangeEvent> events, Action[] actions) throws SQLException {
        Set<String> ids = new LinkedHashSet<>();
        for (ChangeEvent event : events) {
            if (event.table().equals(table.name())) {
                ids.add(event.id());
            }
        }
        if (ids.isEmpty()) {
            return;
        }

        Map<String, RowState> states = statesOf(table, ids);
        Map<String, ChangeEvent> newest = new LinkedHashMap<>(); // The last change that counted, for each row.
        for (int i = 0; i < events.size(); i++) {
            ChangeEvent event = events.get(i);
            if (event.table().equals(table.name())) {
                actions[i] = ApplyLogic.decide(event, states.get(event.id()));
                if (actions[i] != Action.SKIP) {
                    states.put(event.id(), new RowState(actions[i] != Action.DELETE, event.position()));
                    newest.put(event.id(), event);
                }
            }
        }

        List<String> deletedIds = new ArrayList<>();
        List<String> savedValues = new ArrayList<>();
        List<String> positions = new ArrayList<>();
        int saved = 0;
        for (ChangeEvent event : newest.values()) {
            if (states.get(event.id()).exists()) {
                table.columns().forEach(column -> savedValues.add(event.after().get(column.name())));
                saved++;
            } else {
                deletedIds.add(event.id());
            }
            positions.addAll(Arrays.asList(table.name(), event.id(), Long.toString(event.position())));
        }
        if (!deletedIds.isEmpty()) {
            execute(table.deleteSql(deletedIds.size()), deletedIds);
        }
        if (saved > 0) {
            execute(table.saveSql(saved), savedValues);
        }
        if (!newest.isEmpty()) {
            execute("INSERT OR REPLACE INTO applied_positions VALUES "
                    + String.join(", ", Collections.nCopies(newest.size(), "(?, ?, CAST(? AS BIGINT))")), positions);
        }
    }

    private Map<String, RowState> statesOf(Table table, Set<String> ids) throws SQLException {
        List<String> idList = List.copyOf(ids);
        Set<String> existing = new HashSet<>();
        try (PreparedStatement statement = prepare(table.existingSql(ids.size()), idList);
             ResultSet result = statement.executeQuery()) {
            while (result.next()) {
                existing.add(result.getString(1));
            }
        }
        Map<String, Long> positions = new HashMap<>();
        String sql = "SELECT row_id, position FROM applied_positions WHERE table_name = '" + table.name()
                + "' AND row_id IN (" + String.join(", ", Collections.nCopies(ids.size(), "?")) + ")";
        try (PreparedStatement statement = prepare(sql, idList); ResultSet result = statement.executeQuery()) {
            while (result.next()) {
                positions.put(result.getString(1), result.getLong(2));
            }
        }
        Map<String, RowState> states = new HashMap<>();
        for (String id : ids) {
            states.put(id, new RowState(existing.contains(id), positions.getOrDefault(id, RowState.NEVER)));
        }
        return states;
    }

    private void execute(String sql, List<String> values) throws SQLException {
        try (PreparedStatement statement = prepare(sql, values)) {
            statement.executeUpdate();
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
