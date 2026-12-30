package tailcopy;

/**
 * Tailcopy, but it dies at the worst moment: a batch has just been saved to DuckDB, and Kafka hasn't been told yet.
 * A kill from outside rarely lands in that gap, so the crash test uses this to hit it every time.
 */
class CrashAfterSaving {

    public static void main(String[] args) throws Exception {
        AnalyticsCopy copy = new AnalyticsCopy(System.getenv("TAILCOPY_FILE"));
        // halt() ends Java at once, without closing files or running any cleanup.
        new SyncService(System.getenv("TAILCOPY_KAFKA"), "tailcopy", 500, copy,
                (event, action) -> Runtime.getRuntime().halt(1)).run();
    }
}
