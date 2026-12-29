package tailcopy;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static tailcopy.ChangeEvent.Kind.DELETE;
import static tailcopy.ChangeEvent.Kind.INSERT;
import static tailcopy.ChangeEvent.Kind.SNAPSHOT;
import static tailcopy.ChangeEvent.Kind.UPDATE;

import java.util.Map;
import org.junit.jupiter.api.MethodOrderer;
import org.junit.jupiter.api.Order;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestMethodOrder;

/** Work through these from top to bottom. Each one adds a single idea. */
@TestMethodOrder(MethodOrderer.OrderAnnotation.class)
class ApplyLogicTest {

    private static final RowState NEVER_SEEN = new RowState(false, RowState.NEVER);

    // Part 1: normal life

    @Test @Order(1)
    void aNewRowIsInserted() {
        assertEquals(Action.INSERT, ApplyLogic.decide(change(INSERT, 100), NEVER_SEEN));
    }

    @Test @Order(2)
    void aRowFromTheFirstFullCopyIsInserted() {
        assertEquals(Action.INSERT, ApplyLogic.decide(change(SNAPSHOT, 100), NEVER_SEEN));
    }

    @Test @Order(3)
    void anUpdateChangesTheRow() {
        assertEquals(Action.UPDATE, ApplyLogic.decide(change(UPDATE, 200), new RowState(true, 100)));
    }

    @Test @Order(4)
    void aDeleteRemovesTheRow() {
        assertEquals(Action.DELETE, ApplyLogic.decide(change(DELETE, 200), new RowState(true, 100)));
    }

    // Part 2: the same change arrives again after a crash

    @Test @Order(5)
    void theSameChangeTwiceIsSkipped() {
        assertEquals(Action.SKIP, ApplyLogic.decide(change(UPDATE, 200), new RowState(true, 200)));
    }

    @Test @Order(6)
    void anOlderChangeIsSkipped() {
        assertEquals(Action.SKIP, ApplyLogic.decide(change(UPDATE, 200), new RowState(true, 300)));
    }

    @Test @Order(7)
    void anOldInsertDoesNotBringBackADeletedRow() {
        assertEquals(Action.SKIP, ApplyLogic.decide(change(INSERT, 100), new RowState(false, 300)));
    }

    // Part 3: the change is new, but the copy isn't in the state you'd expect

    @Test @Order(8)
    void anIdUsedAgainAfterADeleteIsInserted() {
        assertEquals(Action.INSERT, ApplyLogic.decide(change(INSERT, 400), new RowState(false, 300)));
    }

    @Test @Order(9)
    void anUpdateForAMissingRowInsertsIt() {
        assertEquals(Action.INSERT, ApplyLogic.decide(change(UPDATE, 200), NEVER_SEEN));
    }

    @Test @Order(10)
    void aSecondFullCopyUpdatesRowsWeAlreadyHave() {
        assertEquals(Action.UPDATE, ApplyLogic.decide(change(SNAPSHOT, 400), new RowState(true, 100)));
    }

    @Test @Order(11)
    void aDeleteForAMissingRowIsSkipped() {
        assertEquals(Action.SKIP, ApplyLogic.decide(change(DELETE, 200), NEVER_SEEN));
    }

    private static ChangeEvent change(ChangeEvent.Kind kind, long position) {
        Map<String, String> row = Map.of("id", "1", "name", "Amara", "email", "amara@example.com");
        return new ChangeEvent("customers", kind, position,
                kind == DELETE ? row : null,
                kind == DELETE ? null : row);
    }
}
