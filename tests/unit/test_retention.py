from datetime import UTC, datetime, timedelta

import polars as pl
import pytest

from olist.bronze import UTC_TS, add_metadata, bronze_path, write_bronze
from olist.cdc import QUARANTINE_TABLE
from olist.retention import ERASURE_LOG, delete_predicate, find_erasable, run

NOW = datetime(2026, 6, 1, tzinfo=UTC)
PK = ["order_id", "order_item_id"]


def ts(days_ago: float) -> datetime:
    return NOW - timedelta(days=days_ago)


def events(rows: list[tuple]) -> pl.DataFrame:
    """rows: (order_id, order_item_id, price, _op, _source_ts, _lsn)"""
    return pl.DataFrame(
        rows,
        schema={
            "order_id": pl.Utf8,
            "order_item_id": pl.Utf8,
            "price": pl.Utf8,
            "_op": pl.Utf8,
            "_source_ts": UTC_TS,
            "_lsn": pl.Int64,
        },
        orient="row",
    )


def write(lake, table: str, df: pl.DataFrame) -> None:
    write_bronze(add_metadata(df, "cdc", NOW - timedelta(days=30)), lake, table)


def keys_of(df: pl.DataFrame) -> set[str]:
    return set(df["_pk"].to_list())


class TestFindErasable:
    def test_latest_delete_older_than_cutoff_is_erasable(self):
        df = events(
            [
                ("a", "1", "10", "c", ts(20), 1),
                ("a", "1", "10", "d", ts(10), 2),
            ]
        )
        out = find_erasable(df.lazy().with_columns(_ingested_at=pl.lit(NOW)), PK, cutoff=ts(7))
        assert keys_of(out) == {"a|1"}
        assert out["erased_through"].item() == ts(10)

    def test_delete_inside_grace_period_waits(self):
        df = events([("a", "1", "10", "d", ts(2), 1)])
        assert find_erasable(df.lazy().with_columns(_ingested_at=pl.lit(NOW)), PK, ts(7)).is_empty()

    def test_key_recreated_after_delete_is_kept(self):
        df = events(
            [
                ("a", "1", "10", "d", ts(20), 1),
                ("a", "1", "12", "c", ts(15), 2),
            ]
        )
        assert find_erasable(df.lazy().with_columns(_ingested_at=pl.lit(NOW)), PK, ts(7)).is_empty()

    def test_lsn_breaks_ties_like_silver(self):
        same = ts(20)
        df = events(
            [
                ("a", "1", "10", "d", same, 2),
                ("a", "1", "10", "u", same, 1),
            ]
        )
        assert keys_of(find_erasable(df.lazy().with_columns(_ingested_at=pl.lit(NOW)), PK, ts(7))) == {"a|1"}


class TestDeletePredicate:
    def test_quotes_are_escaped_and_nulls_use_is_null(self):
        keys = pl.DataFrame(
            {
                "order_id": ["o'1"],
                "order_item_id": [None],
                "erased_through": [ts(10)],
            },
            schema={"order_id": pl.Utf8, "order_item_id": pl.Utf8, "erased_through": UTC_TS},
        )
        predicate = delete_predicate(keys, PK)
        assert "order_id = 'o''1'" in predicate
        assert "order_item_id IS NULL" in predicate
        assert "_source_ts <= '2026-05-22T00:00:00+00:00'" in predicate


class TestRun:
    @pytest.fixture
    def lake(self, tmp_path):
        write(
            tmp_path,
            "order_items",
            events(
                [
                    ("gone", "1", "10", "c", ts(30), 1),
                    ("gone", "1", "10", "d", ts(10), 2),  # erased: deleted 10 days ago
                    ("recent", "1", "5", "d", ts(1), 3),  # kept: inside the 7-day grace
                    ("back", "1", "7", "d", ts(20), 4),
                    ("back", "1", "8", "c", ts(15), 5),  # kept: re-created after the delete
                    ("live", "1", "9", "c", ts(10), 6),  # kept: never deleted
                ]
            ),
        )
        quarantine = pl.DataFrame(
            {
                "_ingested_at": [ts(40), ts(5)],
                "error": ["old", "new"],
            },
            schema={"_ingested_at": UTC_TS, "error": pl.Utf8},
        ).with_columns(pl.col("_ingested_at").dt.strftime("%Y-%m-%d").alias("_ingest_date"))
        write_bronze(quarantine, tmp_path, QUARANTINE_TABLE)
        return tmp_path

    def go(self, lake, dry_run=False):
        return run(lake, NOW, timedelta(days=7), timedelta(days=30), None, dry_run=dry_run)

    def test_erases_only_finished_deletes(self, lake):
        report = self.go(lake)
        assert report.erased_keys["order_items"] == 1
        assert report.deleted_rows["order_items"] == 2
        left = pl.read_delta(str(bronze_path(lake, "order_items")))
        assert sorted(set(left["order_id"])) == ["back", "live", "recent"]

    def test_writes_erasure_log_with_key_only(self, lake):
        self.go(lake)
        erasure_log = pl.read_delta(str(bronze_path(lake, ERASURE_LOG)))
        assert erasure_log.columns == ["source_table", "_pk", "erased_through", "erased_at"]
        assert erasure_log.select("source_table", "_pk").rows() == [("order_items", "gone|1")]

    def test_drops_old_quarantine_only(self, lake):
        assert self.go(lake).quarantine_rows_dropped == 1
        left = pl.read_delta(str(bronze_path(lake, QUARANTINE_TABLE)))
        assert left["error"].to_list() == ["new"]

    def test_second_run_is_a_no_op(self, lake):
        self.go(lake)
        again = self.go(lake)
        assert again.erased_keys["order_items"] == 0
        assert again.quarantine_rows_dropped == 0

    def test_dry_run_changes_nothing(self, lake):
        report = self.go(lake, dry_run=True)
        assert report.erased_keys["order_items"] == 1
        assert report.quarantine_rows_dropped == 1
        assert pl.read_delta(str(bronze_path(lake, "order_items"))).height == 6
        assert not bronze_path(lake, ERASURE_LOG).exists()
