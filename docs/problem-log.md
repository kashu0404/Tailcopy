# Problem log

Problems met while building Tailcopy, and how they were fixed. Add yours at the top as you hit them.

## Template

- **What I saw:**
- **Why it happened:**
- **How I fixed it:**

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
