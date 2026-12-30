# Problem log

Problems met while building Tailcopy, and how they were fixed. Add yours at the top as you hit them.

## Template

- **What I saw:**
- **Why it happened:**
- **How I fixed it:**

## Milestone 4

Claude hit the other two. Their speeds are from Claude's cloud machine, not the Mac.

### The crash test hung for 20 minutes (Kashmala)

- **What I saw:** `crashTest` printed three crashes, then nothing. Gradle still said "Executing" after 20 minutes.
- **Why it happened:** the test made a fixed 3,000 changes. The faster Tailcopy had applied 2,678 of them by the third crash, so nothing was left for the fourth. The test waited for a change that would never come, with no time limit. Tailcopy itself was fine.
- **How we found it:** I saved a `jstack` snapshot that Claude suggested. It shows what every thread in a Java program is doing, and here the test waiting for `CrashAfterSaving`, which was itself waiting for messages.
- **How it was fixed:** Claude changed the test so Postgres keeps changing until the last crash, and gave every wait a time limit. It passes in the cloud. Not confirmed on the Mac yet.

### Tailcopy could only save about 100 changes a second

- **What we saw:** the speed test crawled. Putting 500 changes in one transaction barely helped: 137 a second became 159.
- **Why it happened:** each change still ran several small SQL statements. DuckDB is built for a few big statements, not many small ones.
- **How it was fixed:** `AnalyticsCopy.applyAll` now makes all the decisions in memory, then writes only the final result for each row in one big statement. The speed test then went from 107 changes a second one at a time to 5,317 in batches.

### The crash test stopped testing repeats

- **What we saw:** after the speed-up, the crash test still passed, but with 0 repeats. It no longer proved that repeats are skipped.
- **Why it happened:** a repeat needs a crash after DuckDB saves a batch and before Kafka is told. That gap became so short that a random kill rarely hit it.
- **How it was fixed:** `CrashAfterSaving` dies in that gap on purpose, and the test now fails if no repeats arrive afterwards.

## Milestone 1

### `docker: command not found` (Kashmala)

- **What I saw:** `docker compose up` failed with `zsh: command not found: docker`, even after `pip install docker`.
- **Why it happened:** the pip package only lets Python code talk to Docker. It doesn't include Docker or the `docker` command.
- **How I fixed it:** installed and opened Docker Desktop. `docker compose` then started Postgres and Kafka.

### `Unable to locate a Java Runtime` (Kashmala)

- **What I saw:** the build stopped with that message. Then `tailcopy sync` failed with `no such file or directory`.
- **Why it happened:** Java wasn't installed on the Mac. The second error came from the first: the build creates the `tailcopy` command, so without a build there was nothing to run.
- **How I fixed it:** installed Java. `./gradlew installDist` then worked, and so did `tailcopy sync`.

### No rows arrived because Debezium had stopped (Kashmala)

- **What I saw:** Postgres had my rows, but Kafka had no `shop.public` topics. `docker compose ps -a` showed `connect` as `Exited (2)`, and its logs said `AccessDeniedException: /opt/connect/worker.properties`.
- **Why it happened:** Claude's copy to the Mac left the config files readable only by their owner. Docker's `COPY` kept that setting but made root the owner, and Connect runs as `appuser`, so it couldn't read them.
- **How I fixed it:** `connect/Dockerfile` now copies the files with `--chown=appuser:appuser`. Claude reproduced the error and this fix in the cloud. After rebuilding `connect` on the Mac, all the waiting rows arrived, and so did a new customer (Sam) added live.

### Found by Claude

Claude hit these two while testing. Reproduce them yourself before telling the story in an interview.

### After a crash, the restarted service sat idle

- **What we saw:** after `kill -9`, the new process started but printed nothing for a long time.
- **Why it happened:** a killed process never tells Kafka it left. Kafka kept its partitions reserved until the session timeout, which is 45 seconds by default.
- **How it was fixed:** `session.timeout.ms` is now 10 seconds. After that change, one test run picked up the next row about 10 seconds after a crash. The cost is that a long pause could be mistaken for a crash.

### Ctrl+C hung after a crash and quick restart

- **What we saw:** one run took 37 seconds to exit when stopped while it was still waiting to rejoin.
- **Why it happened:** closing the Kafka consumer waits up to 30 seconds by default for a reply.
- **How it was fixed:** closing now waits at most 3 seconds. The next run stopped in about 5.
