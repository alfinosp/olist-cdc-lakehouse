# Postmortem (drill): streaming job stopped for 8 minutes

**Type:** planned failure drill, not a production incident
**Severity if real:** P2 (Gold going stale, still correct)
**Setup:** full CDC stack on a laptop (WSL2, 9 GB), simulator at 30 events per minute
**Runbook entry:** [runbook](../runbook.md), entry 1d

## Summary

The Spark Structured Streaming job was stopped for 8 minutes while the simulator kept writing to Postgres. `cdc_health` flagged the stall once the last checkpoint commit was more than 5 minutes old, and the Slack alert named the cause. On restart, Spark resumed from its checkpoint and wrote the 688-event backlog in one micro-batch. Bronze had no duplicates and Gold's `unique` tests passed. No data was lost.

The drill also showed a gap: in normal operation the alert can arrive up to about **20 minutes** after the stall, not 5. The health check runs only as part of the 15-minute pipeline DAG. In the drill the DAG was triggered by hand, which hid this.

## Timeline (relative)

| Time | Event |
|---|---|
| T+0 | `docker compose ... stop spark`. Debezium keeps publishing changes and heartbeats to Kafka; nothing consumes them |
| T+0 to T+8 | Kafka holds the backlog. Postgres keeps WAL for the replication slot, far below the 2 GB `max_slot_wal_keep_size` cap. Bronze stops growing; Silver and Gold keep serving the last data |
| T+5 | Last checkpoint commit is now older than `--max-stream-lag-minutes 5`. The next `cdc_health` run will fail |
| T+5+ | `olist_cdc_pipeline` triggered by hand: `cdc_health` fails, `notify_failure` posts the alert: `streaming job last committed at HH:MM UTC (make cdc-logs)`. `dbt_build` still runs on what Bronze already has, by design (no dependency on `cdc_health`) |
| T+8 | `make cdc-up`. Spark restarts from its checkpoint offsets |
| T+8, first trigger | The whole backlog, 688 events, lands in one micro-batch. Checkpoint commits resume every 30 s |
| Next DAG run | `cdc_health` passes, `dbt_build` brings Silver and Gold up to date. Gold `unique` tests pass |

## Impact

- **Freshness:** Bronze was up to 8 minutes behind. Gold was already on a 15-minute schedule, so at most one refresh missed changes.
- **Correctness:** none. No lost events: Kafka retained them, and Spark's offsets were in its checkpoint. No duplicates: the replayed micro-batch has the same `_source_ts`/`_lsn`, and Silver keeps one row per key.
- **Source:** WAL retained for the slot grew for 8 minutes. At 30 events per minute this is negligible. The 2 GB cap is what protects the source disk in a long outage, at the cost of a re-snapshot (runbook 1b).

## Root cause

Deliberate: the container was stopped. The question the drill answered is whether the pipeline **detects** and **recovers** from a dead consumer without help. It does both.

How detection works: Debezium writes a heartbeat row every 10 s and the job consumes it. So even with no business changes, a healthy job commits a checkpoint every 30-second trigger, and "no commit in 5 minutes" means the job is down, not that the source is quiet. Without the heartbeat, a quiet night would look like an outage.

## What went well

- The alert said what broke and where to look (`make cdc-logs`). The checkpoint timestamp is in the message.
- Recovery was a single command, with no manual offset handling and no cleanup.
- `dbt_build` kept running while CDC was down, so Gold did not go any staler than it had to.
- At-least-once replay was proven harmless by the Gold `unique` tests, not just argued.

## What did not go well

| Finding | Why it matters |
|---|---|
| Worst-case detection is about 20 minutes (5-minute lag threshold + up to 15 minutes until the next DAG run), not the 5 minutes the drill suggested | A stall that starts just after a run goes unnoticed for most of a cycle |
| No "recovered" message | Whoever saw the red alert has to check by hand whether the next run passed |
| The drill was run by hand and its results were copied into the README | It can silently stop being true after a change to the streaming job |

## Actions

| Action | Type | Status |
|---|---|---|
| Run `cdc_health` in its own DAG every 5 minutes, separate from the 15-minute build | Detect faster | Open |
| Post a green "recovered" message when a task passes after a failure on the previous run | Alert hygiene | Open |
| Automate this drill as an integration test against the Compose stack (stop Spark, assert alert, restart, assert no duplicates) | Prevent regression | Open, also in README "Limitations" |
| Runbook entry 1d with the commands used here | Document | Done |
