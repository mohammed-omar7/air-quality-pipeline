"""The daily flow: ingest, validate, load, then dbt run and test, in that order.

    python -m flows.daily_pipeline           # run the pipeline once, now
    python -m flows.daily_pipeline --serve   # keep a daily 04:30 UTC schedule

Each step is a Prefect task, so a failure stops the run where it happened and
the UI shows which task failed, its logs and the retries it used.
"""
from __future__ import annotations

import argparse
import os
import shutil
import subprocess
import sys
from pathlib import Path

from prefect import flow, task

from aqpipe import config, ingest, load, validate

DBT_DIR = config.REPO_ROOT / "dbt"
DBT_BIN = shutil.which("dbt") or str(Path(sys.executable).parent / "dbt")


def run_dbt(command: str) -> str:
    """Run one dbt command against the project's warehouse. Non-zero exit = failure."""
    env = {
        **os.environ,
        "AQPIPE_DB_PATH": str(config.DB_PATH),
        "DBT_PROFILES_DIR": str(DBT_DIR),
        "DBT_SEND_ANONYMOUS_USAGE_STATS": "false",
    }
    result = subprocess.run(
        [DBT_BIN, command, "--no-use-colors"],
        cwd=DBT_DIR,
        env=env,
        capture_output=True,
        text=True,
    )
    tail = "\n".join((result.stdout + result.stderr).strip().splitlines()[-6:])
    print(f"dbt {command} (exit {result.returncode})\n{tail}")
    if result.returncode != 0:
        raise RuntimeError(f"dbt {command} failed with exit code {result.returncode}")
    return tail


@task(retries=2, retry_delay_seconds=60, log_prints=True)
def ingest_task() -> list[dict]:
    return ingest.run_ingest()


@task(log_prints=True)
def validate_task(records: list[dict]) -> list[dict]:
    return validate.validate_records(records)


@task(log_prints=True)
def load_task(records: list[dict]) -> dict:
    return load.load_records(records)


@task(log_prints=True)
def dbt_seed_task() -> str:
    return run_dbt("seed")


@task(log_prints=True)
def dbt_run_task() -> str:
    return run_dbt("run")


@task(log_prints=True)
def dbt_snapshot_task() -> str:
    return run_dbt("snapshot")


@task(log_prints=True)
def dbt_test_task() -> str:
    return run_dbt("test")


@task(log_prints=True)
def summarize_task() -> dict:
    """Read the marts back and print what the run produced. Also the flow's result."""
    from aqpipe import db

    con = db.connect(read_only=True)
    try:
        counts = {
            "cities": con.execute("select count(*) from marts.dim_city").fetchone()[0],
            "hourly_rows": con.execute("select count(*) from marts.fct_city_hourly").fetchone()[0],
            "daily_rows": con.execute("select count(*) from marts.fct_city_daily").fetchone()[0],
        }
        rows = con.execute(
            """select c.city_name,
                      round(avg(d.avg_pm2_5_ugm3), 1)                       as avg_pm2_5,
                      sum(case when d.exceeds_who_guideline then 1 else 0 end) as days_over_who
               from marts.fct_city_daily d
               join marts.dim_city c on c.city_key = d.city_key
               group by 1 order by avg_pm2_5 desc"""
        ).fetchall()
    finally:
        con.close()
    for name, avg_pm2_5, days_over_who in rows:
        print(f"{name:12s} avg PM2.5 {avg_pm2_5:7.1f} ug/m3   days over WHO guideline: {days_over_who}")
    return {**counts, "city_summary": [{"city": r[0], "avg_pm2_5": r[1], "days_over_who": r[2]} for r in rows]}


@flow(name="air-quality-daily", log_prints=True)
def daily_pipeline() -> dict:
    records = ingest_task()
    validate_task(records)
    load_task(records)
    dbt_seed_task()
    dbt_run_task()
    dbt_snapshot_task()
    dbt_test_task()
    return summarize_task()


def main() -> None:
    parser = argparse.ArgumentParser(description="Run the air-quality pipeline.")
    parser.add_argument("--serve", action="store_true", help="run forever on a daily schedule")
    args = parser.parse_args()
    if args.serve:
        from prefect.client.schemas.schedules import CronSchedule

        daily_pipeline.serve(
            name="air-quality-daily",
            schedule=CronSchedule(cron="30 4 * * *", timezone="UTC"),
        )
    else:
        daily_pipeline()


if __name__ == "__main__":
    main()
