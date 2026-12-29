
package tailcopy;

/**
 * Decides what each change should do to the analytics copy.
 */
public class ApplyLogic {

    public static Action decide(ChangeEvent event, RowState state) {

        // Ignore changes that have already been applied.
        if (event.position() <= state.lastPosition()) {
            return Action.SKIP;
        }

        // Decide based on the incoming change and current row state.
        return switch (event.kind()) {
            case SNAPSHOT, INSERT -> state.exists()
                    ? Action.UPDATE
                    : Action.INSERT;

            case UPDATE -> state.exists()
                    ? Action.UPDATE
                    : Action.INSERT;

            case DELETE -> state.exists()
                    ? Action.DELETE
                    : Action.SKIP;
        };
    }
}
