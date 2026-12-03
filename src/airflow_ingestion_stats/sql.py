from __future__ import annotations

from typing import Any

from airflow_ingestion_stats.recorder import StreamRecorder

# Drivers whose cursor.rowcount is the total across an executemany() call.
EXACT_ROWCOUNT_DRIVERS = frozenset({"psycopg"})


class _Proxy:
    def __init__(self, wrapped: Any, **state: Any) -> None:
        self.__dict__.update(_wrapped=wrapped, **state)

    def __getattr__(self, name: str) -> Any:
        return getattr(self._wrapped, name)

    def __setattr__(self, name: str, value: Any) -> None:
        setattr(self._wrapped, name, value)


class CountingCursor(_Proxy):
    def execute(self, *args: Any, **kwargs: Any) -> Any:
        result = self._wrapped.execute(*args, **kwargs)
        self._connection.count(self._wrapped)
        return result

    def executemany(self, *args: Any, **kwargs: Any) -> Any:
        result = self._wrapped.executemany(*args, **kwargs)
        self._connection.count(self._wrapped)
        return result


class CountingConnection(_Proxy):
    """Adds the rows each statement affected to ``rows_written``, once they are committed."""

    def __init__(self, wrapped: Any, recorder: StreamRecorder) -> None:
        super().__init__(wrapped, _recorder=recorder, _pending=[0])
        if type(wrapped).__module__.partition(".")[0] not in EXACT_ROWCOUNT_DRIVERS:
            recorder.mark_unknown("rows_written")

    def cursor(self, *args: Any, **kwargs: Any) -> CountingCursor:
        return CountingCursor(self._wrapped.cursor(*args, **kwargs), _connection=self)

    def count(self, cursor: Any) -> None:
        if cursor.description is not None:
            return
        if cursor.rowcount < 0:
            self._recorder.mark_unknown("rows_written")
        elif getattr(self._wrapped, "autocommit", False):
            self._recorder.add("rows_written", cursor.rowcount)
        else:
            self._pending[0] += cursor.rowcount

    def commit(self) -> None:
        self._wrapped.commit()
        self._recorder.add("rows_written", self._pending[0])
        self._pending[0] = 0

    def rollback(self) -> None:
        self._wrapped.rollback()
        self._pending[0] = 0


def count_reads(hook: Any, recorder: StreamRecorder) -> None:
    """Count the rows ``hook.get_records`` returns, on this hook instance only."""
    get_records = hook.get_records
    recorder.add("rows_read", 0)

    def counted(*args: Any, **kwargs: Any) -> Any:
        rows = get_records(*args, **kwargs)
        recorder.add("rows_read", len(rows or ()))
        if rows and recorder.cursor_field:
            _observe_cursor(hook, rows, recorder)
        return rows

    hook.get_records = counted


def _observe_cursor(hook: Any, rows: Any, recorder: StreamRecorder) -> None:
    columns = [column[0] for column in hook.last_description or ()]
    try:
        index = columns.index(recorder.cursor_field)
        recorder.observe_cursor(max((r[index] for r in rows if r[index] is not None), default=None))
    except (ValueError, TypeError) as e:
        hook.log.warning("No cursor value for %r: %s", recorder.cursor_field, e)


def count_writes(hook: Any, recorder: StreamRecorder, *, requery: bool = False) -> None:
    """Count the rows ``hook.insert_rows`` commits, on this hook instance only.

    With ``requery``, a count the driver cannot give is replaced by the growth of the table. That is wrong
    if other writers touch the table or if rows are updated, so the field is labelled as requeried.
    """
    insert_rows, get_conn = hook.insert_rows, hook.get_conn
    recorder.add("rows_written", 0)
    growth = 0

    def counted(table: str, rows: Any, *args: Any, **kwargs: Any) -> Any:
        nonlocal growth
        before = _table_count(hook, table) if requery else None
        hook.get_conn = lambda: CountingConnection(get_conn(), recorder)
        try:
            return insert_rows(table, rows, *args, **kwargs)
        finally:
            hook.get_conn = get_conn
            if before is not None and recorder.is_unknown("rows_written"):
                after = _table_count(hook, table)
                if after is not None and after >= before:
                    growth += after - before
                    recorder.set_requeried("rows_written", growth)

    hook.insert_rows = counted


def _table_count(hook: Any, table: str) -> int | None:
    try:
        return hook.get_first(f"SELECT count(*) FROM {table}")[0]
    except Exception as e:
        hook.log.warning("Could not re-query the row count of %s: %s", table, e)
        return None


def database_uri(hook: Any, conn_id: str, table: str | None = None) -> str:
    """Return ``scheme://host:port/database[/table]``, with the table exactly as the operator got it."""
    conn = hook.get_connection(conn_id)
    host = f"{conn.host or ''}:{conn.port}" if conn.port else conn.host or ""
    path = "/".join(part for part in (getattr(hook, "database", None) or conn.schema, table) if part)
    return f"{conn.conn_type}://{host}/{path}"


def sql_datasets(hook: Any, conn_id: str, sql: str | list[str]) -> list[Any]:
    """Return the OpenLineage datasets a query reads, named the way the OpenLineage provider names them."""
    from airflow.providers.openlineage.sqlparser import get_openlineage_facets_with_sql

    lineage = get_openlineage_facets_with_sql(
        hook=hook, sql=sql, conn_id=conn_id, database=getattr(hook, "database", None)
    )
    return lineage.inputs if lineage else []
