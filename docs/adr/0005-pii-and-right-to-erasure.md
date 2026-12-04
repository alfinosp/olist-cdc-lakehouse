# ADR 0005: Personal data in Gold, and making a delete final

**Status:** Accepted

## Context

Olist is a Brazilian marketplace, so its customer data falls under the LGPD, Brazil's equivalent of the GDPR. Two of its requirements matter to this pipeline: process no more personal data than a purpose needs, and erase a person's data when they ask.

The pipeline as built did neither well:

- `gold.dim_customer` carried `customer_unique_id`, the one column that links every order of the same person. Analysts need to count and join on "the same customer". They do not need the real id.
- A hard delete in Postgres reached Gold correctly (the row disappears), but **Bronze is append-only**: every earlier version of the row, and the delete event itself (`REPLICA IDENTITY FULL` puts the whole row in it), stayed in Bronze forever. Silver kept the latest version as a tombstone, and the SCD2 snapshot kept the order's history. Delta time travel could bring back anything a plain delete removed.
- Quarantined CDC events are raw payloads and were never cleaned up.

## Decision

### 1. Classify personal columns once, in YAML

Silver columns carry `meta.pii`: `direct` (`customer_unique_id`), `free_text` (review title and message), `quasi` (zip prefix, city) or `pseudonymous` (`customer_id`, an opaque per-order key). The model-level test `no_direct_pii` runs on every Gold model and fails if a column tagged `direct` or `free_text` anywhere in the project appears in it. If no tags are found at all, the test fails too, so a broken YAML file cannot make it pass silently.

### 2. Pseudonymize with a keyed hash, and keep the key out of SQL

`dim_customer.customer_key = pseudonymize(customer_unique_id)`, where `pseudonymize` is HMAC-SHA256 registered as a DuckDB function by a dbt-duckdb plugin (`dbt/olist/plugins/olist_pii.py`).

- **Keyed, not a plain hash.** Anyone holding a real `customer_unique_id`, from a support ticket or an export for example, can compute `sha256(id)` and find that person in Gold. For guessable values (emails, phone numbers) they can hash every candidate. Without the key, an HMAC allows neither.
- **The key never reaches compiled SQL.** Writing `sha256('{{ env_var("KEY") }}' || id)` in a model would put the key in `target/compiled`, `manifest.json` and the dbt docs artifact that CI uploads. Instead the profile passes `DBT_ENV_SECRET_PII_HASH_KEY` to the plugin. dbt scrubs `DBT_ENV_SECRET_*` values from its logs, and the run fails if the key is missing or shorter than 16 characters.
- Cost: DuckDB needs numpy for Python UDFs, so numpy became a dependency.

### 3. Erase hard-deleted keys from every layer

A hard delete in Postgres (`_op = 'd'`) is treated as an erasure request for that row. `olist.retention` runs daily (`olist_retention` DAG):

1. It finds keys whose newest Bronze event is a delete older than a **7-day grace period**. The grace period leaves time to notice a wrong delete and restore it from Bronze.
2. It appends them to `bronze/_erasure_log` (`source_table`, `_pk`, `erased_through`, `erased_at`). The log holds only the primary key, an opaque id, never the row.
3. It deletes the key's Bronze rows with `_source_ts <= erased_through`. A key re-created later keeps its new rows.
4. It drops quarantined events older than 30 days.
5. It runs `VACUUM` with the 168-hour minimum, so files removed a week earlier are deleted from disk and time travel can no longer reach them.

Silver and the snapshot are cleaned by the `purge_erased` post-hook on the next dbt run, which reads the same log. Gold is a full rebuild from Silver. `assert_erased_keys_purged` fails if any logged key is still in Silver or the snapshot. Kafka topics already expire after 7 days.

The log is written **before** Bronze is purged. If the job crashes in between, the next run finds the same keys and repeats the purge, which is idempotent. In the opposite order, a crash would leave Silver holding rows that no Bronze event would ever point to again.

The job writes Bronze only, never DuckDB, so it does not compete with the pipeline DAG for DuckDB's single writer. A commit conflict with the streaming job, which appends to the same Delta tables, is retried.

## Consequences

- **Erasure time, end to end:** a deleted key leaves Gold on the next 15-minute run. It leaves Bronze and Silver after the grace period plus at most one day, and the bytes leave disk one vacuum retention (7 days) later. That is about 15 days with the defaults, and every step is a setting.
- **Only CDC sees hard deletes.** In batch mode a hard-deleted row is simply never read again, so its earlier versions stay in Bronze. This limit already applied to the batch path (ADR 0002). A production batch source would need a delete feed.
- **Soft deletes are not erasure.** A row with `deleted_at` set still exists in the application, so it stays in the lake, flagged `_is_deleted`.
- **Rotating the key changes every `customer_key`.** Rotation means a full refresh of Gold and telling downstream users their stored keys changed.
- The erasure log grows by one row per erased key. It is small and is vacuumed with the rest of Bronze.

## Not done here

- Column-level access control (masking `quasi` columns per role). DuckDB has no roles. In a warehouse this would be masking policies driven by the same `meta.pii` tags.
- An erasure request for a person (`customer_unique_id`) rather than for a row. With the log in place, this means expanding the person to their `customer_id`s and orders and logging each key.
