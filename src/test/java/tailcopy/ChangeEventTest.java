package tailcopy;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;

import org.junit.jupiter.api.Test;

class ChangeEventTest {

    @Test
    void readsAnInsert() {
        ChangeEvent event = ChangeEvent.parse("""
                {"before": null,
                 "after": {"id": 3, "name": "Noor", "email": null},
                 "source": {"table": "customers", "lsn": 123},
                 "op": "c"}""");

        assertEquals("customers", event.table());
        assertEquals(ChangeEvent.Kind.INSERT, event.kind());
        assertEquals(123, event.position());
        assertNull(event.before());
        assertEquals("3", event.after().get("id"));
        assertEquals("Noor", event.after().get("name"));
        assertNull(event.after().get("email"));
    }

    @Test
    void rejectsAChangeTypeItDoesNotKnow() {
        assertThrows(IllegalArgumentException.class, () -> ChangeEvent.parse("{\"op\": \"x\"}"));
    }
}
