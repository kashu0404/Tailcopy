package tailcopy;

/**
 * What the analytics copy knows about one row before the next change is applied.
 *
 * @param exists       whether the row is in the copy right now
 * @param lastPosition the position of the newest change already applied to this row, or {@link #NEVER}.
 *                     It is remembered even after the row is deleted.
 */
public record RowState(boolean exists, long lastPosition) {

    /** Lower than any real position in the Postgres change log. */
    public static final long NEVER = -1;
}
