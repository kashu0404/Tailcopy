package tailcopy;

import java.util.LinkedHashMap;
import java.util.Map;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;

/**
 * One change to one row, read from a Debezium message.
 *
 * @param table    the Postgres table that changed
 * @param kind     what happened to the row
 * @param position where the change sits in the Postgres change log; later changes have higher numbers
 * @param before   the row before the change, or null. By default Postgres fills in only the key for a delete, and
 *                 nothing for an update.
 * @param after    the row after the change, or null for a delete
 */
public record ChangeEvent(String table, Kind kind, long position,
                          Map<String, String> before, Map<String, String> after) {

    public enum Kind { SNAPSHOT, INSERT, UPDATE, DELETE }

    private static final ObjectMapper JSON = new ObjectMapper();

    public static ChangeEvent parse(String message) {
        JsonNode root = JSON.readTree(message);
        JsonNode source = root.path("source");
        String op = root.path("op").asString();
        Kind kind = switch (op) {
            case "r" -> Kind.SNAPSHOT;
            case "c" -> Kind.INSERT;
            case "u" -> Kind.UPDATE;
            case "d" -> Kind.DELETE;
            default -> throw new IllegalArgumentException("Unknown change type: " + op);
        };
        return new ChangeEvent(source.path("table").asString(), kind, source.path("lsn").asLong(),
                row(root.path("before")), row(root.path("after")));
    }

    /** The primary key of the row that changed. A delete has no "after", so its key comes from "before". */
    public String id() {
        return (after != null ? after : before).get("id");
    }

    private static Map<String, String> row(JsonNode node) {
        if (!node.isObject()) {
            return null;
        }
        Map<String, String> row = new LinkedHashMap<>();
        node.properties().forEach(field ->
                row.put(field.getKey(), field.getValue().isNull() ? null : field.getValue().asString()));
        return row;
    }
}
