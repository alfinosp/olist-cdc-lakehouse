"""Right to erasure and retention for the lake (ADR 0005).

Bronze is append-only, so a row hard-deleted in Postgres would otherwise live there,
and in Silver's tombstone, forever. This job makes the delete final:

1. For each Bronze table, find keys whose newest event is a hard delete (`_op = 'd'`)
   older than the grace period.
2. Append them to bronze/_erasure_log (table, _pk, erased_through, erased_at). The log
   holds only the primary key, which is an opaque id, never the row's content.
3. Delete every Bronze row of those keys up to erased_through. A key re-created
   later (newer _source_ts) is left alone.
4. Drop quarantined raw events older than the quarantine retention: they are raw
   payloads and may hold personal data.
5. VACUUM each Bronze table, so files removed more than --vacuum-retention-hours ago
   are deleted from disk and time travel can no longer bring them back.

Silver and the SCD2 snapshot are cleaned by the purge_erased post-hook on the next
dbt run, which reads the same log; Gold is rebuilt from Silver. Kafka topics age out
after their 7-day retention (infra/debezium/olist-postgres-connector.json).

The log is written before Bronze is purged, so a crash in between is safe: the next
run finds the same keys again and the purge is repeated, which is idempotent.

Usage:
    python -m olist.retention --dry-run
    python -m olist.retention --grace-days 7 --quarantine-days 30 --vacuum-retention-hours 168
"""

import argparse
import logging
import sys
import time
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from pathlib import Path

import polars as pl
from deltalake import DeltaTable, write_deltalake
from deltalake.exceptions import CommitFailedError

from olist.bronze import UTC_TS, bronze_path
from olist.cdc import QUARANTINE_TABLE
from olist.config import LAKE_ROOT
from olist.tables import TABLES

log = logging.getLogger("retention")

ERASURE_LOG = "_erasure_log"
PK_SEPARATOR = "|"  # must match silver_latest() in dbt/olist/macros/silver_latest.sql
NULL_KEY = "<null>"
DELETE_BATCH = 500  # keys per Delta delete predicate
COMMIT_RETRIES = 5  # the streaming job appends to the same tables concurrently

# Delta refuses shorter: files younger than this may still be read by a running query.
MIN_VACUUM_RETENTION_HOURS = 168


@dataclass
class Report:
    erased_keys: dict[str, int] = field(default_factory=dict)
    deleted_rows: dict[str, int] = field(default_factory=dict)
    quarantine_rows_dropped: int = 0
    vacuumed_files: dict[str, int] = field(default_factory=dict)


def pk_expr(pk: list[str]) -> pl.Expr:
    """The `_pk` string Silver uses: key columns joined by '|', nulls as '<null>'."""
    return pl.concat_str([pl.col(c).fill_null(NULL_KEY) for c in pk], separator=PK_SEPARATOR)


def find_erasable(events: pl.LazyFrame, pk: list[str], cutoff: datetime) -> pl.DataFrame:
    """Keys whose newest Bronze event is a hard delete committed at or before `cutoff`.

    Ordering matches Silver: newest _source_ts, then _lsn, then _ingested_at.
    Returns the key columns, `_pk` and `erased_through` (the delete's _source_ts).
    """
    latest = (
        events.with_columns(pk_expr(pk).alias("_pk"))
        .sort(["_source_ts", "_lsn", "_ingested_at"], descending=True, nulls_last=True)
        .group_by("_pk", maintain_order=True)
        .first()
    )
    return (
        latest.filter((pl.col("_op") == "d") & (pl.col("_source_ts") <= cutoff))
        .select(*pk, "_pk", pl.col("_source_ts").alias("erased_through"))
        .collect()
    )


def _sql_literal(value: str | None) -> str:
    if value is None:
        return "NULL"
    return "'" + value.replace("'", "''") + "'"


def delete_predicate(keys: pl.DataFrame, pk: list[str]) -> str:
    """Delta predicate matching each key's rows up to its erased_through."""
    clauses = []
    for row in keys.iter_rows(named=True):
        parts = [f"{c} IS NULL" if row[c] is None else f"{c} = {_sql_literal(row[c])}" for c in pk]
        parts.append(f"_source_ts <= '{row['erased_through'].isoformat()}'")
        clauses.append("(" + " AND ".join(parts) + ")")
    return " OR ".join(clauses)


def _with_retry(action, what: str):
    for attempt in range(1, COMMIT_RETRIES + 1):
        try:
            return action()
        except CommitFailedError:
            if attempt == COMMIT_RETRIES:
                raise
            log.warning("%s: concurrent commit, retry %d/%d", what, attempt, COMMIT_RETRIES - 1)
            time.sleep(2 * attempt)


def purge_keys(path: Path, keys: pl.DataFrame, pk: list[str]) -> int:
    deleted = 0
    for offset in range(0, keys.height, DELETE_BATCH):
        batch = keys.slice(offset, DELETE_BATCH)
        predicate = delete_predicate(batch, pk)
        metrics = _with_retry(lambda p=predicate: DeltaTable(str(path)).delete(p), f"delete {path.name}")
        deleted += metrics.get("num_deleted_rows", 0)
    return deleted


def append_erasure_log(lake_root: Path, table: str, keys: pl.DataFrame, erased_at: datetime) -> None:
    frame = keys.select(
        pl.lit(table, dtype=pl.Utf8).alias("source_table"),
        "_pk",
        pl.col("erased_through").cast(UTC_TS),
        pl.lit(erased_at, dtype=UTC_TS).alias("erased_at"),
    )
    path = bronze_path(lake_root, ERASURE_LOG)
    path.parent.mkdir(parents=True, exist_ok=True)
    _with_retry(
        lambda: write_deltalake(str(path), frame.to_arrow(), mode="append"),
        "append erasure log",
    )


def drop_old_quarantine(lake_root: Path, before: datetime, dry_run: bool) -> int:
    path = bronze_path(lake_root, QUARANTINE_TABLE)
    if not path.exists():
        return 0
    if dry_run:
        return (
            pl.scan_delta(str(path)).filter(pl.col("_ingested_at") < before).select(pl.len()).collect().item()
        )
    predicate = f"_ingested_at < '{before.isoformat()}'"
    metrics = _with_retry(lambda: DeltaTable(str(path)).delete(predicate), "delete quarantine")
    return metrics.get("num_deleted_rows", 0)


def run(
    lake_root: Path,
    now: datetime,
    grace: timedelta,
    quarantine_retention: timedelta,
    vacuum_retention_hours: int | None,
    dry_run: bool = False,
) -> Report:
    report = Report()
    cutoff = now - grace

    for table, spec in TABLES.items():
        path = bronze_path(lake_root, table)
        if not path.exists():
            continue
        keys = find_erasable(pl.scan_delta(str(path)), spec["pk"], cutoff)
        report.erased_keys[table] = keys.height
        if keys.is_empty() or dry_run:
            continue
        append_erasure_log(lake_root, table, keys, now)
        report.deleted_rows[table] = purge_keys(path, keys, spec["pk"])

    report.quarantine_rows_dropped = drop_old_quarantine(lake_root, now - quarantine_retention, dry_run)

    if vacuum_retention_hours is not None and not dry_run:
        for table in [*TABLES, QUARANTINE_TABLE, ERASURE_LOG]:
            path = bronze_path(lake_root, table)
            if path.exists():
                removed = DeltaTable(str(path)).vacuum(
                    retention_hours=vacuum_retention_hours, dry_run=False, enforce_retention_duration=True
                )
                report.vacuumed_files[table] = len(removed)
    return report


def main() -> int:
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    parser.add_argument("--lake-root", type=Path, default=LAKE_ROOT)
    parser.add_argument("--grace-days", type=float, default=7, help="wait this long after a delete")
    parser.add_argument("--quarantine-days", type=float, default=30, help="keep quarantined events")
    parser.add_argument(
        "--vacuum-retention-hours",
        type=int,
        default=MIN_VACUUM_RETENTION_HOURS,
        help="Delta VACUUM retention; at least 168 (Delta's safety minimum for concurrent readers)",
    )
    parser.add_argument("--no-vacuum", action="store_true", help="skip VACUUM (CI, fixture lakes)")
    parser.add_argument("--dry-run", action="store_true", help="report what would be erased, change nothing")
    args = parser.parse_args()
    if args.vacuum_retention_hours < MIN_VACUUM_RETENTION_HOURS:
        parser.error(f"--vacuum-retention-hours must be at least {MIN_VACUUM_RETENTION_HOURS}")
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")

    report = run(
        lake_root=args.lake_root,
        now=datetime.now(UTC),
        grace=timedelta(days=args.grace_days),
        quarantine_retention=timedelta(days=args.quarantine_days),
        vacuum_retention_hours=None if args.no_vacuum else args.vacuum_retention_hours,
        dry_run=args.dry_run,
    )
    for table, n in report.erased_keys.items():
        if n and args.dry_run:
            log.info("[dry run] would erase %d key(s) from %s", n, table)
        elif n:
            log.info("erased %d key(s) from %s (%d Bronze rows)", n, table, report.deleted_rows[table])
    log.info(
        "quarantine: %d event(s) older than %s days dropped",
        report.quarantine_rows_dropped,
        args.quarantine_days,
    )
    for table, n in report.vacuumed_files.items():
        if n:
            log.info("vacuum %s: %d file(s) removed", table, n)
    if not any(report.erased_keys.values()):
        log.info("no hard-deleted keys past the grace period")
    return 0


if __name__ == "__main__":
    sys.exit(main())
