package tailcopy;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.sql.SQLException;
import java.sql.Statement;
import java.util.List;
import org.junit.jupiter.api.Test;

/** Two in-memory DuckDB databases stand in for Postgres and the copy. */
class ComparisonTest {

    @Test
    void findsMissingChangedAndLeftoverRows() throws Exception {
        try (AnalyticsCopy source = new AnalyticsCopy(""); AnalyticsCopy copy = new AnalyticsCopy("")) {
            run(source, "INSERT INTO customers VALUES (1, 'Amara', 'a@x'), (2, 'Leo', 'l@x'), (3, 'Noor', 'n@x')");
            run(copy, "INSERT INTO customers VALUES (1, 'Amara', 'a@x'), (2, 'Leon', 'l@x'), (4, 'Mei', 'm@x')");

            assertEquals(List.of(
                    "customers 2: Postgres has [2, Leo, l@x], the copy has [2, Leon, l@x]",
                    "customers 3: missing from the copy",
                    "customers 4: should have been deleted"),
                    Comparison.differences(source.connection(), copy.connection()));
        }
    }

    private static void run(AnalyticsCopy database, String sql) throws SQLException {
        try (Statement statement = database.connection().createStatement()) {
            statement.execute(sql);
        }
    }
}
