from unittest.mock import Mock

import pytest

from airflow_ingestion_stats import sql
from airflow_ingestion_stats.recorder import StreamRecorder


class FakeCursor:
    description = None
    rowcount = -1

    def execute(self, rows):
        self.rowcount = rows

    executemany = execute


class FakeConnection:
    autocommit = False

    def __init__(self):
        self.commits = 0

    def cursor(self):
        return FakeCursor()

    def commit(self):
        self.commits += 1

    def rollback(self):
        pass


class FakeHook:
    """Inserts each item of ``rows`` as one statement affecting that many rows, then commits it."""

    log = Mock()

    def __init__(self, table_counts=()):
        self.get_first = Mock(side_effect=[[n] for n in table_counts])

    def get_conn(self):
        return FakeConnection()

    def insert_rows(self, table, rows):
        conn = self.get_conn()
        cursor = conn.cursor()
        for affected in rows:
            cursor.executemany(affected)
            conn.commit()


@pytest.fixture
def trusted(monkeypatch):
    monkeypatch.setattr(sql, "EXACT_ROWCOUNT_DRIVERS", {FakeConnection.__module__.partition(".")[0]})


def written(recorder):
    return None if recorder.is_unknown("rows_written") else recorder._counts["rows_written"]


def test_only_committed_rows_count(trusted):
    recorder = StreamRecorder()
    conn = sql.CountingConnection(FakeConnection(), recorder)
    cursor = conn.cursor()
    cursor.executemany(10)
    assert written(recorder) is None
    conn.commit()
    cursor.execute(3)
    conn.rollback()
    cursor.execute(2)
    conn.commit()
    assert written(recorder) == 12


def test_autocommit_counts_immediately(trusted):
    recorder = StreamRecorder()
    conn = sql.CountingConnection(FakeConnection(), recorder)
    conn.autocommit = True
    conn.cursor().execute(4)
    assert written(recorder) == 4


def test_selects_do_not_count_as_writes(trusted):
    recorder = StreamRecorder()
    recorder.add("rows_written", 0)
    conn = sql.CountingConnection(FakeConnection(), recorder)
    cursor = conn.cursor()
    cursor._wrapped.description = [("id",)]
    cursor.execute(9)
    conn.commit()
    assert written(recorder) == 0


def test_missing_rowcount_makes_the_total_unknown(trusted):
    recorder = StreamRecorder()
    conn = sql.CountingConnection(FakeConnection(), recorder)
    conn.cursor().execute(-1)
    conn.commit()
    assert written(recorder) is None


def test_writes_accumulate_across_batches_and_the_hook_is_restored(trusted):
    recorder, hook = StreamRecorder(), FakeHook()
    sql.count_writes(hook, recorder)
    hook.insert_rows("t", [1000, 500])
    hook.insert_rows(table="t", rows=[1])
    assert written(recorder) == 1501
    assert isinstance(hook.get_conn(), FakeConnection)


def test_untrusted_driver_reports_nothing_by_default():
    recorder, hook = StreamRecorder(), FakeHook()
    sql.count_writes(hook, recorder)
    hook.insert_rows("t", [5])
    assert written(recorder) is None
    hook.get_first.assert_not_called()


def test_requery_is_labelled():
    recorder, hook = StreamRecorder(), FakeHook(table_counts=[100, 105, 105, 107])
    sql.count_writes(hook, recorder, requery=True)
    hook.insert_rows("t", [5])
    hook.insert_rows("t", [2])
    assert written(recorder) == 7
    assert recorder.requeried_fields == {"rows_written"}


def test_reads_and_cursor():
    recorder = StreamRecorder(cursor_field="id")
    hook = Mock(last_description=[("name",), ("id",)])
    hook.get_records = Mock(side_effect=[[("a", 3), ("b", None)], [("c", 2)], []])
    sql.count_reads(hook, recorder)
    for _ in range(3):
        hook.get_records("select")
    assert recorder._counts["rows_read"] == 3
    assert recorder._cursor == 3


def test_missing_cursor_column_does_not_fail_the_transfer():
    recorder = StreamRecorder(cursor_field="nope")
    hook = Mock(last_description=[("id",)])
    hook.get_records = Mock(return_value=[(1,)])
    sql.count_reads(hook, recorder)
    assert hook.get_records("select") == [(1,)]
    assert recorder._cursor is None
