"""Overhead benchmark: stock operator, wrapped with stats off, wrapped with stats on.

``on_progress`` is stats on plus time-based progress snapshots. The interval is
``BENCH_PROGRESS_INTERVAL`` seconds, or the package's recommended 30 when that is unset.

Every run is a fresh ``airflow dags test`` process. Task wall time is the task instance's
end_date - start_date from the Airflow database. Peak RSS is the process's own, read from
wait4. ``ru_maxrss`` is bytes on macOS and KiB on Linux; it is stored here as bytes.
"""

from __future__ import annotations

import argparse
import csv
import json
import os
import platform
import socket
import statistics
import subprocess
import sys
import time
from datetime import UTC, datetime
from importlib.metadata import version
from pathlib import Path

ROOT = Path(__file__).parents[1]
sys.path.insert(0, str(Path(__file__).parent))
import seed  # noqa: E402

RESULTS = ROOT / "bench" / "results"
RUN_LOG = ROOT / ".airflow" / "bench_last_run.log"
CASES = {
    "pg_full": {
        "dag": "bench_pg_full",
        "table": ("target_pg", "public.orders"),
        "modes": ["stock", "off", "on", "on_progress"],
    },
    "pg_incremental": {
        "dag": "bench_pg_incremental",
        "table": ("target_pg", "public.orders_incremental"),
        "modes": ["stock", "off", "on", "on_progress"],
    },
    "s3_pg": {
        "dag": "bench_s3_pg",
        "table": ("target_pg", "public.orders_from_s3"),
        "modes": ["stock", "off", "on", "on_progress"],
    },
    "http_s3": {
        "dag": "bench_http_s3",
        "table": None,
        "modes": ["stock", "off", "on", "on_count_rows", "on_progress"],
    },
}


def sql(conn_id: str, statement: str, params: tuple = ()):
    with seed.connect(conn_id) as conn:
        cursor = conn.execute(statement, params)
        return cursor.fetchall() if cursor.description else None


def prepare(sizes: list[int]) -> None:
    seed.create_tables()
    sql("source_pg", "TRUNCATE public.orders")
    for table in ("orders", "orders_incremental", "orders_from_s3"):
        sql("target_pg", f"TRUNCATE public.{table}")
    seed.append_orders(max(sizes))
    s3 = seed.s3_client()
    if seed.BUCKET not in [b["Name"] for b in s3.list_buckets()["Buckets"]]:
        s3.create_bucket(Bucket=seed.BUCKET)
    for size in sizes:
        with seed.connect("source_pg") as conn:
            with open(f"/tmp/bench_orders_{size}.csv", "wb") as file:
                query = f"COPY (SELECT * FROM orders WHERE id <= {size} ORDER BY id) TO STDOUT (FORMAT csv)"
                with conn.cursor().copy(query) as copy:
                    for chunk in copy:
                        file.write(chunk)
        s3.upload_file(f"/tmp/bench_orders_{size}.csv", seed.BUCKET, f"bench/orders_{size}.csv")
        os.unlink(f"/tmp/bench_orders_{size}.csv")


def free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def start_api(total: int) -> tuple[subprocess.Popen, int]:
    port = free_port()
    env = os.environ | {"TOTAL_EVENTS": str(total), "HOST": "127.0.0.1", "PORT": str(port)}
    process = subprocess.Popen([sys.executable, str(ROOT / "scripts" / "demo_api.py")], env=env)
    for _ in range(100):
        try:
            socket.create_connection(("127.0.0.1", port), timeout=0.2).close()
            return process, port
        except OSError:
            time.sleep(0.1)
    process.kill()
    raise RuntimeError("demo API did not start")


def run_once(case: str, mode: str, size: int, source_rows: int, api_port: int, sink_port: int) -> dict:
    spec = CASES[case]
    lineage = Path("/tmp/bench_lineage.jsonl")
    lineage.unlink(missing_ok=True)
    env = os.environ | {
        "AIRFLOW__CORE__DAGS_FOLDER": str(ROOT / "bench" / "dags"),
        "BENCH_MODE": mode,
        "BENCH_ROWS": str(size),
        "BENCH_SOURCE_ROWS": str(source_rows),
        "AIRFLOW_CONN_DEMO_API": f"http://127.0.0.1:{api_port}",
        "AIRFLOW__METRICS__STATSD_ON": "True",
        "AIRFLOW__METRICS__STATSD_HOST": "127.0.0.1",
        "AIRFLOW__METRICS__STATSD_PORT": str(sink_port),
        "AIRFLOW__METRICS__STATSD_INFLUXDB_ENABLED": "True",
        "AIRFLOW__OPENLINEAGE__NAMESPACE": "bench",
        "AIRFLOW__OPENLINEAGE__TRANSPORT": json.dumps(
            {"type": "file", "log_file_path": str(lineage), "append": True}
        ),
    }
    progress_interval = _progress_interval(mode)
    if progress_interval is not None:
        env["AIRFLOW_INGESTION_STATS_PROGRESS_INTERVAL"] = progress_interval
    if case == "s3_pg":
        sql("target_pg", "TRUNCATE public.orders_from_s3")
    before = sql("airflow_db", "SELECT now()")[0][0]
    load_before = os.getloadavg()[0]
    started = time.perf_counter()
    airflow = str(Path(sys.executable).parent / "airflow")
    with RUN_LOG.open("wb") as log:
        process = subprocess.Popen(
            [airflow, "dags", "test", spec["dag"]], env=env, stdout=log, stderr=subprocess.STDOUT
        )
        _, status, usage = os.wait4(process.pid, 0)
    process_s = time.perf_counter() - started
    returncode = os.waitstatus_to_exitcode(status)
    # wait4 reports bytes on macOS and KiB on Linux.
    peak_rss_bytes = usage.ru_maxrss if platform.system() == "Darwin" else usage.ru_maxrss * 1024
    tasks = sql(
        "airflow_db",
        "SELECT extract(epoch FROM end_date - start_date)::float8, state FROM task_instance "
        "WHERE dag_id = %s AND task_id = 'transfer' AND start_date >= %s",
        (spec["dag"], before),
    )
    if returncode or [state for _, state in tasks] != ["success"]:
        tail = RUN_LOG.read_text(errors="replace")[-6000:]
        raise RuntimeError(
            f"{case} {size} {mode} failed: exit code {returncode}, task {tasks}. Full log: {RUN_LOG}\n{tail}"
        )
    (task,) = tasks
    stats = read_stats(spec["dag"], before)
    result = {
        "case": case,
        "mode": mode,
        "size": size,
        "returncode": returncode,
        "state": task[1],
        "task_s": task[0],
        "process_s": process_s,
        "peak_rss_bytes": peak_rss_bytes,
        "progress_interval_s": None if progress_interval is None else float(progress_interval),
        "load1_before": load_before,
        "load1_after": os.getloadavg()[0],
        "stats": stats,
        "lineage_bytes": lineage.stat().st_size if lineage.exists() else 0,
    }
    verify(result, spec, size)
    return result


def read_stats(dag_id: str, since) -> dict | None:
    from airflow.models.xcom import get_xcom_model
    from airflow.utils.session import create_session
    from sqlalchemy import select

    from airflow_ingestion_stats.contract import XCOM_KEY

    xcom = get_xcom_model()
    with create_session() as session:
        values = (
            session.execute(
                select(xcom.value).where(xcom.dag_id == dag_id, xcom.key == XCOM_KEY, xcom.timestamp >= since)
            )
            .scalars()
            .all()
        )
    if not values:
        return None
    value = json.loads(values[0]) if isinstance(values[0], str | bytes) else values[0]
    (stream,) = value["streams"]
    return stream


def verify(result: dict, spec: dict, size: int) -> None:
    mode, stats = result["mode"], result["stats"]
    if (mode in ("stock", "off")) != (stats is None):
        raise RuntimeError(f"unexpected transfer_stats for mode {mode}: {stats}")
    if spec["table"]:
        conn_id, table = spec["table"]
        rows = sql(conn_id, f"SELECT count(*) FROM {table}")[0][0]
        result["target_rows"] = rows
        if rows != size:
            raise RuntimeError(f"target holds {rows} rows, expected {size}")
        if stats and (stats["rows_written"], stats["rows_read"]) != (size, size):
            raise RuntimeError(f"stats disagree with the target: {stats}")
    else:
        key = f"bench/events_{size}.json"
        stored = seed.s3_client().head_object(Bucket=seed.BUCKET, Key=key)["ContentLength"]
        result["stored_bytes"] = stored
        if stats and stats["bytes_written"] != stored:
            raise RuntimeError(f"stats disagree with the object: {stats}")
        if mode == "on_count_rows" and stats["rows_written"] != size:
            raise RuntimeError(f"stats disagree with the payload: {stats}")


def environment() -> dict:
    def out(*cmd: str) -> str:
        return subprocess.run(cmd, capture_output=True, text=True).stdout.strip()

    system = platform.system()
    if system == "Darwin":

        def sysctl(name: str) -> str:
            return subprocess.run(["sysctl", "-n", name], capture_output=True, text=True).stdout.strip()

        machine = {
            "model": sysctl("hw.model"),
            "cpu": sysctl("machdep.cpu.brand_string"),
            "cores": int(sysctl("hw.ncpu")),
            "memory_bytes": int(sysctl("hw.memsize")),
            "os": f"macOS {out('sw_vers', '-productVersion')}",
        }
    else:
        cpu = next(
            (
                line.split(":", 1)[1].strip()
                for line in Path("/proc/cpuinfo").read_text().splitlines()
                if line.startswith("model name")
            ),
            platform.processor(),
        )
        mem_kb = next(
            (
                int(line.split()[1])
                for line in Path("/proc/meminfo").read_text().splitlines()
                if line.startswith("MemTotal")
            ),
            0,
        )
        machine = {
            "model": platform.node(),
            "cpu": cpu,
            "cores": os.cpu_count(),
            "memory_bytes": mem_kb * 1024,
            "os": platform.platform(),
        }
    return machine | {
        "system": system,
        "docker_client": out("docker", "version", "--format", "{{.Client.Version}}"),
        "docker_server": out("docker", "version", "--format", "{{.Server.Version}}"),
        "docker_vm": out("docker", "info", "--format", "ncpu={{.NCPU}} mem={{.MemTotal}}"),
        "postgres_image": "postgres:17.6",
        "object_store_image": "rustfs/rustfs:1.0.7",
        "python": platform.python_version(),
        "packages": {
            name: version(name)
            for name in (
                "apache-airflow",
                "apache-airflow-providers-common-sql",
                "apache-airflow-providers-amazon",
                "apache-airflow-providers-http",
                "apache-airflow-providers-postgres",
                "apache-airflow-providers-openlineage",
                "psycopg",
                "airflow-ingestion-stats",
            )
        },
        "running_containers": len([line for line in out("docker", "ps", "-q").splitlines() if line]),
        "load_average_start": os.getloadavg(),
    }


def _progress_interval(mode: str) -> str | None:
    if mode != "on_progress":
        return None
    from airflow_ingestion_stats.recorder import RECOMMENDED_PROGRESS_INTERVAL_S

    return os.environ.get("BENCH_PROGRESS_INTERVAL", f"{RECOMMENDED_PROGRESS_INTERVAL_S:g}")


def _modes(case: str, requested: list[str] | None) -> list[str]:
    modes = CASES[case]["modes"]
    if not requested:
        return modes
    return [mode for mode in modes if mode in requested]


def run(args: argparse.Namespace) -> None:
    cases = args.cases or list(CASES)
    source_rows = max(args.sizes)
    prepare(args.sizes)
    api, api_port = start_api(source_rows)
    started = datetime.now(UTC)
    results: list[dict] = []
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sink:
        sink.bind(("127.0.0.1", 0))
        sink_port = sink.getsockname()[1]
        meta = environment() | {"command": " ".join(sys.argv), "runs_per_case": args.runs}
        if not args.modes or "on_progress" in args.modes:
            meta["on_progress_interval_s"] = float(_progress_interval("on_progress"))
        try:
            for case in cases:
                for size in args.sizes:
                    modes = _modes(case, args.modes)
                    if not modes:
                        continue
                    for mode in modes:
                        run_once(case, mode, size, source_rows, api_port, sink_port)
                    for index in range(args.runs):
                        order = modes[index % len(modes) :] + modes[: index % len(modes)]
                        for mode in order:
                            result = run_once(case, mode, size, source_rows, api_port, sink_port)
                            result["round"] = index + 1
                            results.append(result)
                            print(
                                f"{case} {size} {mode} round {index + 1}: task {result['task_s']:.2f}s "
                                f"process {result['process_s']:.2f}s "
                                f"rss {result['peak_rss_bytes'] / 2**20:.0f}MiB "
                                f"load {result['load1_after']:.1f}",
                                flush=True,
                            )
        finally:
            api.terminate()
            api.wait()
            meta["load_average_end"] = os.getloadavg()
            meta["started_at"] = started.isoformat()
            meta["ended_at"] = datetime.now(UTC).isoformat()
            RESULTS.mkdir(parents=True, exist_ok=True)
            out = RESULTS / (args.out or f"{started:%Y%m%dT%H%M%SZ}.json")
            out.write_text(json.dumps({"environment": meta, "runs": results}, indent=2) + "\n")
            csv_path = out.with_suffix(".csv")
            _write_csv(csv_path, results)
            print(f"wrote {out} and {csv_path}")


def _write_csv(path: Path, runs: list[dict]) -> None:
    fields = (
        "case",
        "size",
        "mode",
        "round",
        "returncode",
        "state",
        "task_s",
        "process_s",
        "peak_rss_bytes",
        "load1_before",
        "load1_after",
        "target_rows",
        "stored_bytes",
        "lineage_bytes",
        "progress_interval_s",
        "rows_read",
        "rows_written",
        "bytes_read",
        "bytes_written",
        "files_read",
        "files_written",
        "cursor_value",
        "status",
    )
    with path.open("w", newline="") as file:
        writer = csv.DictWriter(file, fieldnames=fields, extrasaction="ignore")
        writer.writeheader()
        for run in runs:
            stats = run.get("stats") or {}
            writer.writerow({**run, **stats})


def median_by(runs: list[dict], key: str) -> dict[tuple, float]:
    groups: dict[tuple, list[float]] = {}
    for r in runs:
        groups.setdefault((r["case"], r["size"], r["mode"]), []).append(r[key])
    return {k: statistics.median(v) for k, v in groups.items()}


def report(args: argparse.Namespace) -> None:
    data = json.loads(Path(args.file).read_text())
    runs = data["runs"]
    baseline = args.baseline
    task, process, rss = (median_by(runs, k) for k in ("task_s", "process_s", "peak_rss_bytes"))
    counts: dict[tuple, int] = {}
    for r in runs:
        counts[(r["case"], r["size"], r["mode"])] = counts.get((r["case"], r["size"], r["mode"]), 0) + 1
    lines = [
        "| Case | Rows | Mode | Runs | Task wall time, median (s) | vs "
        + baseline
        + " | Process wall time, median (s) | Peak RSS, median (MiB) | vs "
        + baseline
        + " |",
        "|---|---|---|---|---|---|---|---|---|",
    ]
    for key in sorted(task, key=lambda k: (list(CASES).index(k[0]), k[1], CASES[k[0]]["modes"].index(k[2]))):
        case, size, mode = key
        base = (case, size, baseline)

        def delta(table: dict, scale: float = 1.0, key=key, base=base) -> str:
            if key[2] == baseline:
                return "baseline"
            if base not in table or not table[base]:
                return "n/a"
            diff = table[key] - table[base]
            return f"{diff / scale:+.3f} ({diff / table[base] * 100:+.1f}%)"

        lines.append(
            f"| {case} | {size} | {mode} | {counts[key]} | {task[key]:.3f} | {delta(task)} "
            f"| {process[key]:.3f} | {rss[key] / 2**20:.1f} | {delta(rss, 2**20)} |"
        )
    print("\n".join(lines))


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    sub = parser.add_subparsers(required=True)
    p = sub.add_parser("run")
    p.add_argument("--runs", type=int, default=5)
    p.add_argument("--sizes", type=int, nargs="+", default=[100_000, 1_000_000])
    p.add_argument("--cases", nargs="+", choices=list(CASES))
    p.add_argument(
        "--modes",
        nargs="+",
        choices=["stock", "off", "on", "on_count_rows", "on_progress"],
    )
    p.add_argument("--out")
    p.set_defaults(func=run)
    p = sub.add_parser("report")
    p.add_argument("file")
    p.add_argument("--baseline", default="stock")
    p.set_defaults(func=report)
    ns = parser.parse_args()
    ns.func(ns)
