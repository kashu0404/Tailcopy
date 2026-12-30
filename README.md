# Tailcopy

Tailcopy copies changes from a Postgres database to a DuckDB analytics copy as they happen.

```
Postgres -> Debezium -> Kafka -> Tailcopy (Java) -> DuckDB
```

**Status:** milestone 4 of 5. Changes are copied, crashes are survived, and speed is being measured.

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
- `./gradlew crashTest` starts its own Postgres, Kafka and Debezium, keeps changing the data at random, crashes Tailcopy four times while it copies, then compares every row. It needs Docker running.
- `./gradlew speedTest` measures changes per second and delay on your computer. It needs Docker too, and takes a few minutes. Close other heavy apps first.

To wipe everything and start again: `docker compose down -v && rm -rf data`.

## How a row travels

1. Postgres writes every change to its change log (the write-ahead log, or WAL) before saving it.
2. Debezium follows that log and sends each change to a Kafka topic, one topic per table.
3. `SyncService` reads the messages, and `ChangeEvent` turns each one into a Java object.
4. `ApplyLogic` decides whether each change is an insert, update, delete or skip.
5. `AnalyticsCopy` saves up to 500 changes to DuckDB in one transaction, with their positions. Only then does `SyncService` save its place in Kafka.
