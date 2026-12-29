# Tailcopy

Tailcopy copies changes from a Postgres database to a DuckDB analytics copy as they happen.

```
Postgres -> Debezium -> Kafka -> Tailcopy (Java) -> DuckDB
```

**Status:** milestone 3 of 5. Inserts, updates and deletes are copied, and a test proves the copy survives crashes.

## Run it

You need [Docker Desktop](https://www.docker.com/products/docker-desktop/) (running) and [Java 25](https://adoptium.net/temurin/releases/?version=25).

1. Start Postgres, Kafka and Debezium. The first time downloads a few images.

   ```
   docker compose up -d --build
   ```

2. Build Tailcopy and start copying. The three starting rows appear within about 30 seconds.

   ```
   ./gradlew installDist
   build/install/tailcopy/bin/tailcopy sync
   ```

3. In a second terminal, in this folder, add a customer. The first window prints it.

   ```
   docker compose exec postgres psql -U shop -c "INSERT INTO customers VALUES (3, 'Noor', 'noor@example.com')"
   ```

4. Press Ctrl+C in the first window, then print the copy.

   ```
   build/install/tailcopy/bin/tailcopy show
   ```

5. Check every row against Postgres. Stop `sync` first, because only one program can open the DuckDB file.

   ```
   build/install/tailcopy/bin/tailcopy compare
   ```

## Tests

- `./gradlew test` runs the quick tests. They don't need Docker.
- `./gradlew crashTest` starts its own Postgres, Kafka and Debezium, makes 3,000 random changes, kills Tailcopy three times while it copies, then compares every row. It needs Docker running.

To wipe everything and start again: `docker compose down -v && rm -rf data`.

## How a row travels

1. Postgres writes every change to its change log (the write-ahead log, or WAL) before saving it.
2. Debezium follows that log and sends each change to a Kafka topic, one topic per table.
3. `SyncService` reads the messages, and `ChangeEvent` turns each one into a Java object.
4. `ApplyLogic` decides whether to insert, update, delete or skip.
5. `AnalyticsCopy` makes that change in DuckDB and remembers its position. Only then does `SyncService` save its place in Kafka.
