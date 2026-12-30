package tailcopy;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

/** Runs whole histories through your logic and a real in-memory DuckDB. Get ApplyLogicTest passing first. */
class AnalyticsCopyTest {

    private static final Table CUSTOMERS = Table.named("customers");

    private static final List<ChangeEvent> HISTORY = List.of(
            saved(ChangeEvent.Kind.SNAPSHOT, 100, "1", "Amara"),
            saved(ChangeEvent.Kind.INSERT, 200, "2", "Leo"),
            saved(ChangeEvent.Kind.UPDATE, 300, "1", "Amara B"),
            deleted(400, "2"),
            saved(ChangeEvent.Kind.INSERT, 500, "3", "Noor"));

    private static final List<String> EXPECTED = List.of(
            "1 | Amara B | 1@example.com",
            "3 | Noor | 3@example.com");

    @Test
    void appliesInsertsUpdatesAndDeletes() throws Exception {
        try (AnalyticsCopy copy = new AnalyticsCopy("")) {
            applyAll(copy, HISTORY);
            assertEquals(EXPECTED, copy.rows(CUSTOMERS));
        }
    }

    @Test
    void theCopyIsNeverWrongWhileOldChangesArriveAgain() throws Exception {
        try (AnalyticsCopy copy = new AnalyticsCopy("")) {
            applyAll(copy, HISTORY);
            for (ChangeEvent repeated : HISTORY) {
                copy.apply(repeated);
                assertEquals(EXPECTED, copy.rows(CUSTOMERS), "after repeating position " + repeated.position());
            }
        }
    }

    @Test
    void oneBigBatchGivesTheSameCopyAsOneAtATime() throws Exception {
        List<ChangeEvent> historyTwice = new ArrayList<>(HISTORY);
        historyTwice.addAll(HISTORY);
        try (AnalyticsCopy copy = new AnalyticsCopy("")) {
            List<Action> actions = copy.applyAll(historyTwice);
            assertEquals(EXPECTED, copy.rows(CUSTOMERS));
            assertEquals(List.of(Action.INSERT, Action.INSERT, Action.UPDATE, Action.DELETE, Action.INSERT,
                    Action.SKIP, Action.SKIP, Action.SKIP, Action.SKIP, Action.SKIP), actions);
        }
    }

    private static void applyAll(AnalyticsCopy copy, List<ChangeEvent> events) throws Exception {
        for (ChangeEvent event : events) {
            copy.apply(event);
        }
    }

    private static ChangeEvent saved(ChangeEvent.Kind kind, long position, String id, String name) {
        return new ChangeEvent("customers", kind, position, null,
                Map.of("id", id, "name", name, "email", id + "@example.com"));
    }

    private static ChangeEvent deleted(long position, String id) {
        return new ChangeEvent("customers", ChangeEvent.Kind.DELETE, position,
                Map.of("id", id, "name", "", "email", ""), null);
    }
}
