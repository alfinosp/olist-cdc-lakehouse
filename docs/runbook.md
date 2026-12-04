# Runbook

What to do when the pipeline alerts. Each entry gives what the alert means, what to check first, how to fix it, and when to hand it to someone else.

**Severity**

| Level | Meaning | Response |
|---|---|---|
| **P1** | Gold is wrong or personal data is exposed | Act now. Stop the DAG if Gold keeps getting worse |
| **P2** | Gold is going stale but is still correct | Same working day |
| **P3** | Warning; the pipeline keeps running | Look within the week, or when it repeats |

**Escalation contacts** (roles; a team would put names and channels here)

| Role | Owns |
|---|---|
| Source DB owner | Postgres `olist_app`, schema changes, WAL and replication slots |
| Data platform | Kafka, Kafka Connect, Spark, Airflow, the lake |
| Data owner / DPO | Personal data, erasure requests, anything in [ADR 0005](adr/0005-pii-and-right-to-erasure.md) |

**Commands used below** run from the repo root. The CDC stack commands assume `make cdc-up` was used.

```bash
make cdc-status      # connector + task state, CDC topics
make cdc-logs        # Spark streaming log (batch N: ... records)
make cdc-register    # re-apply the connector config (safe to repeat)
duckdb -readonly data/warehouse/olist.duckdb   # stop Airflow first if a run is writing
```

---

## 1. `olist_cdc_pipeline` failed at `cdc_health`

The Slack alert lists the problems `olist.cdc_health` found. The same text is in `data/lake/_health/cdc_health.json`. Match the line:

### 1a. `connector olist-postgres is not registered` (P2)

Kafka Connect restarted without its config, or someone ran `make cdc-reset`.

1. `make cdc-register`, then `make cdc-status`: connector and task `RUNNING`.
2. If the replication slot was also dropped, Debezium takes a new snapshot (about 15 minutes at full size). Silver absorbs the repeated rows; nothing to clean up.

### 1b. `connector state is FAILED` / `task 0 state is FAILED: <reason>` (P2)

Read the reason. It is the first line of the task's stack trace.

| Reason contains | Cause | Fix |
|---|---|---|
| `replication slot ... has been invalidated` / `requested WAL segment ... has already been removed` | The stack was stopped long enough to pass `max_slot_wal_keep_size=2GB`, so Postgres dropped the WAL the slot needed | `make cdc-reset && make cdc-up`. This takes a fresh snapshot, and Silver dedups it. Changes made while the slot was dead are covered by the snapshot |
| `Connection refused` / `password authentication failed` | Postgres down or credentials changed | Check `docker compose ps postgres`; fix `.env`; `make cdc-register` |
| `column ... does not exist`, schema errors | Source schema changed | Escalate to the **source DB owner** before restarting. Bronze accepts new columns (`schema_mode="merge"`); a dropped or renamed column needs a dbt change |

After the fix: `curl -X POST localhost:8083/connectors/olist-postgres/restart?includeTasks=true`, then `make cdc-status`.

### 1c. `Kafka Connect unreachable at ...` (P2)

`docker compose -f docker-compose.yml -f docker-compose.cdc.yml ps connect`. If it exited, check memory first (`docker stats`; Connect uses about 0.6 GB). Start it again with `make cdc-up`.

### 1d. `streaming job last committed at HH:MM` / `has never committed` (P2)

Spark stopped or is stuck. Debezium sends a heartbeat every 10 s, so a healthy job commits every 30-second trigger even when the source is idle. No commit for 5 minutes means the job is not running.

1. `make cdc-logs`. Look for an exception, or for the log stopping at a `batch N` line.
2. Container gone or restarting: `make cdc-up`. Spark resumes from its checkpoint, and the backlog lands in the next micro-batch. In the drill this was 688 events in one batch ([postmortem](postmortems/drill-streaming-job-stopped.md)).
3. Running but stuck on one huge batch (initial snapshot): wait. `maxOffsetsPerTrigger=20000` bounds each batch.
4. Fails again right after restart with the same exception: escalate to **data platform**. Do **not** delete the checkpoint to "unstick" it. That re-reads every topic from the start, which is safe but slow, and it hides the cause.

Delivery is at-least-once. A restart may write a micro-batch twice, and Silver keeps one row per key, so no cleanup is needed.

### 1e. `N event(s) quarantined in bronze/_quarantine since HH:MM` (P2, P1 if N keeps growing)

Events that could not be decoded. The stream keeps running and skips them.

```sql
select _ingested_at, topic, partition, "offset", error
from delta_scan('data/lake/bronze/_quarantine')
order by _ingested_at desc limit 20;
```

- A handful from a manual test (`echo '{broken' | kafka-console-producer ...`): expected; no action.
- Many with the same `error`: a source type the decoder does not handle (a new column type, for example). Fix `olist/cdc.py` and add a unit test with the quarantined `value` as the fixture. The lost changes are still in Postgres: the row's next update carries its full state, or `make cdc-reset && make cdc-up` re-snapshots everything. Escalate to the **source DB owner** if a schema change caused it.
- Quarantined events are raw payloads. They are dropped after 30 days by `olist_retention`. Do not copy them into tickets.

---

## 2. `olist_*_pipeline` failed at `dbt_build`

The alert lists the failed dbt nodes. Failed rows are in the `dq_failures` schema, and every result is in `audit.dq_audit_log`. Gold is **not** refreshed past the failed node, so dashboards keep the last good data.

| Failed node | Severity | Meaning | Action |
|---|---|---|---|
| `assert_quarantine_ratio_below_limit` | P1 | More than 1% of a Silver table failed validation; the source is broken, not a few bad rows | `select model_name, _dq_errors, count(*) from quarantine.quarantine_rows group by all order by 3 desc`. One rule dominating means a source change: escalate to the **source DB owner**. Do not raise `quarantine_error_ratio` to get green |
| `assert_orders_reconcile_with_source` | P1 | Active orders in Silver differ from Postgres at the point Silver has caught up to | CDC mode: check 1d/1e first (events missing). Batch mode: check `ops.ingest_watermark`. Persists after ingestion is healthy: `make dbt-build ARGS="--full-refresh --select silver+"` |
| `unique_*` / `not_null_*` on Gold keys | P1 | Duplicate or missing keys in Gold | Usually a Silver ordering problem; compare `_source_ts`/`_lsn` for the key in Bronze. Escalate to **data platform** with the key |
| `no_direct_pii_<model>` | **P1, privacy** | A column tagged `pii: direct` or `free_text` reached a Gold model | Revert the model change. If Gold was exposed to users, tell the **data owner / DPO** (who saw it, for how long). Fix: drop the column or wrap it in `pseudonymize()` |
| `assert_erased_keys_purged` | **P1, privacy** | A key in `bronze/_erasure_log` is still in Silver or the snapshot | The `purge_erased` post-hook did not run or failed; check the dbt log of that model. Run `make dbt-build ARGS="--select silver snap_orders"` to re-run the hooks. Tell the **data owner / DPO** if it lasted more than a day |
| Model error `PII hash key must be at least 16 characters` | P2 | `DBT_ENV_SECRET_PII_HASH_KEY` missing in the environment dbt ran in | Set it in `.env` (Airflow gets it from docker-compose). Use the **same** key as before, or every `customer_key` changes |
| `accepted_values`, `non_negative`, `relationships` to `dim_date` | P2 | A value outside the contract got past Silver validation | Add the case to the Silver `_dq_errors` rules so it is quarantined instead of reaching Gold |

A failed data test does not pass on retry (`retries=0`). Fix the data or the code, then trigger the DAG.

---

## 3. Yellow Slack message: `N data quality warning(s)` (P3)

The pipeline ran and Gold is refreshed. Look at the trend, not a single run.

| Warning | Usually means |
|---|---|
| `assert_quarantine_has_rows` | A few bad rows were held back. Expected with `SIM_BAD_RATE > 0` |
| `assert_payment_matches_items` (>275 orders) | The baseline is 249 (vouchers, installment interest). A jump points to a payment-side change |
| `assert_order_volume_not_dropped` | Orders in the last 24 h are below half the daily average: the simulator or the source stopped |
| `assert_order_status_never_moves_back` | An order went backwards in its SCD2 history: source bug or out-of-order events |
| `relationships` on `fct_orders.customer_id`, `not_in_future` | Late-arriving dimension rows or clock skew; clears on the next run if transient |

---

## 4. `olist_batch_pipeline` failed at `ingest_bronze` (P2)

Postgres unreachable or a Delta write failed. The watermark moves only after a successful write, so a retry never skips rows. Check `docker compose ps postgres` and the task log, then trigger the DAG.

---

## 5. `olist_retention` failed at `erase_and_vacuum` (P2)

Erasure is late, but nothing is exposed that was not already in the lake. The task retries twice, 10 minutes apart.

- `CommitFailedError` after all retries: the streaming job kept committing to the same table. Trigger the DAG again. Repeated failures: escalate to **data platform**.
- Anything else: run `make retention ARGS="--dry-run"` to see what it would erase, then fix and re-run. The job is idempotent: the erasure log is written before Bronze is purged, so re-running after a crash finishes the work.
- Late by more than a few days: tell the **data owner / DPO**. The documented erasure time is about 15 days end to end ([ADR 0005](adr/0005-pii-and-right-to-erasure.md)).

---

## 6. CI `security` job failed

| Step | Action |
|---|---|
| gitleaks | Treat the secret as leaked even if the PR is not merged: **rotate it first**, then remove it from history. A false positive gets an entry in `.gitleaksignore` with the reason |
| bandit | Fix the code. If the finding is wrong for this context, mark the line `# nosec <id>` with a comment saying why, as in `simulator.py` |
| pip-audit | Bump the package to the fixed version. If no fix exists and the vulnerable path is not used, `pip-audit --ignore-vuln <ID>` in `ci.yml` with a comment and a date to revisit |

---

## After an incident

For anything P1, or P2 lasting more than a day, write a short postmortem in `docs/postmortems/`: timeline, impact, root cause, what went well, and actions with owners. No blame. See the [streaming drill](postmortems/drill-streaming-job-stopped.md) for the format.
