"""
"""Seed 60 days of CLEAN data into Databricks (local fallback).

⚠️  PRIMARY METHOD: Use the **Databricks notebook** ``notebooks/seed_data.sql``
    (import into your workspace and Run All). The notebook uses Spark to create
    Delta tables at ``/Workspace/Users/<you>/…``, which bypasses DBFS-root
    restrictions on newer workspaces.

    This script is kept as a **fallback** for environments where DBFS writes
    are allowed.  It seeds via ``databricks-sql-connector`` + Entra token.

    python -m setup.seed_data
"""

from __future__ import annotations

import math
import os
import sys

from azure.identity import DefaultAzureCredential
from databricks import sql as dbsql
from dotenv import load_dotenv

load_dotenv()

# ── connection ──────────────────────────────────────────────────────────────

DATABRICKS_HOST = os.environ["DATABRICKS_HOST"]
DATABRICKS_HTTP_PATH = (
    os.environ["DATABRICKS_HTTP_PATH"]
    if os.environ.get("DATABRICKS_HTTP_PATH")
    else f"/sql/protocolv1/o/{os.environ['DATABRICKS_ORG_ID']}/{os.environ['DATABRICKS_CLUSTER_ID']}"
)
CATALOG = os.getenv("DATABRICKS_CATALOG", "hive_metastore")
SCHEMA = os.getenv("DATABRICKS_SCHEMA", "default")
TOKEN_SCOPE = "2ff814a6-3304-4ab8-85cb-cd0e6f879c1d/.default"

KPI_TABLE = f"{CATALOG}.{SCHEMA}.daily_kpi_log"
FINDINGS_TABLE = f"{CATALOG}.{SCHEMA}.agent_findings"


def _connect() -> dbsql.Connection:
    tok = DefaultAzureCredential().get_token(TOKEN_SCOPE)
    return dbsql.connect(
        server_hostname=DATABRICKS_HOST,
        http_path=DATABRICKS_HTTP_PATH,
        access_token=tok.token,
    )


# ── DDL ─────────────────────────────────────────────────────────────────────

DDL_KPI = f"""
CREATE TABLE IF NOT EXISTS {KPI_TABLE} (
    Id                  BIGINT,
    RunDate             DATE,
    PipelineName        STRING,
    PipelineStatus      STRING,
    DurationSeconds     INT,
    AvgDurationSeconds  INT,
    RowsRead            INT,
    RowsWritten         INT,
    ErrorMessage        STRING,
    KPIName             STRING,
    KPIValue            DOUBLE,
    PreviousDayValue    DOUBLE,
    DayOverDayChangePct DOUBLE,
    ExpectedMin         DOUBLE,
    ExpectedMax         DOUBLE,
    AggregationType     STRING
) USING DELTA
"""

DDL_FINDINGS = f"""
CREATE TABLE IF NOT EXISTS {FINDINGS_TABLE} (
    Id              BIGINT,
    SourceRowId     BIGINT,
    RunDate         DATE,
    PipelineName    STRING,
    KPIName         STRING,
    AggregationType STRING,
    AgentName       STRING,
    AnomalyType     STRING,
    Severity        STRING,
    Description     STRING,
    Hypothesis      STRING,
    NotifiedTeam    STRING,
    NotifiedUsers   STRING,
    NotificationMsg STRING,
    DetectedAt      TIMESTAMP
) USING DELTA
"""


# ── deterministic data generation (same logic as the SQL Server seed) ──────

PIPELINES = {
    "Revenue":     ("PL_Revenue_Daily",  "Daily",  80000.0, 150000.0, 180),
    "Revenue_YTD": ("PL_Revenue_Daily",  "YTD",    None,    None,     180),
    "Orders":      ("PL_Orders_Daily",   "Daily",  800.0,   1500.0,   120),
    "Returns":     ("PL_Returns_Daily",  "Daily",  20.0,    80.0,     60),
    "AOV":         ("PL_Revenue_Daily",  "Daily",  95.0,    115.0,    180),
}

DAYS = 60  # 60 days of history


def _generate_rows() -> list[str]:
    """Produce INSERT value tuples for 60 days × 5 KPIs (clean data)."""
    values: list[str] = []
    cumulative_revenue = 0.0
    prev: dict[str, float] = {}
    row_id = 0

    for day_offset in range(DAYS, 0, -1):
        # sin-based jitter seeded on day offset
        jitter = math.sin(day_offset * 2.7) * 0.08
        # Weekday factor: 0=Mon … 6=Sun  (simplified: offset mod 7)
        weekday = day_offset % 7
        wk_factor = 0.65 if weekday >= 5 else 1.0

        for kpi, (pipe, agg, exp_min, exp_max, avg_dur) in PIPELINES.items():
            if kpi == "Revenue":
                base_val = round(115000 * wk_factor + 115000 * jitter, 2)
            elif kpi == "Orders":
                base_val = round(1150 * wk_factor + 1150 * jitter * 0.5, 0)
            elif kpi == "Returns":
                base_val = round(50 + 30 * jitter, 0)
            elif kpi == "AOV":
                base_val = round(105 + 10 * jitter, 2)
            elif kpi == "Revenue_YTD":
                cumulative_revenue += prev.get("Revenue", 115000.0)
                base_val = round(cumulative_revenue, 2)
            else:
                base_val = 0

            prev_val = prev.get(kpi)
            d_o_d = None
            if prev_val and prev_val != 0:
                d_o_d = round((base_val - prev_val) / prev_val * 100, 2)
            prev[kpi] = base_val

            # Duration jitter
            dur = max(30, int(avg_dur + avg_dur * jitter * 0.3))
            rows_base = int(base_val) if kpi in ("Orders", "Returns") else int(base_val / 10)
            rows_read = rows_base + int(rows_base * jitter * 0.1)
            rows_written = rows_read

            exp_min_s = str(exp_min) if exp_min is not None else "NULL"
            exp_max_s = str(exp_max) if exp_max is not None else "NULL"
            d_o_d_s   = str(d_o_d)  if d_o_d is not None  else "NULL"
            prev_s    = str(prev_val) if prev_val is not None else "NULL"

            values.append(
                f"({row_id}, date_sub(current_date(), {day_offset}), "
                f"'{pipe}', 'Succeeded', {dur}, {avg_dur}, "
                f"{rows_read}, {rows_written}, NULL, "
                f"'{kpi}', {base_val}, {prev_s}, {d_o_d_s}, "
                f"{exp_min_s}, {exp_max_s}, '{agg}')"
            )
            row_id += 1
    return values


# ── main ────────────────────────────────────────────────────────────────────

def main() -> None:
    print(f"🔌  Connecting to {DATABRICKS_HOST}…")
    conn = _connect()
    cur = conn.cursor()

    # Ensure catalog + schema exist (skip for hive_metastore – it's built-in)
    if CATALOG.lower() != "hive_metastore":
        print(f"📂  Ensuring catalog={CATALOG} schema={SCHEMA}")
        cur.execute(f"CREATE CATALOG IF NOT EXISTS {CATALOG}")
        cur.execute(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.{SCHEMA}")
    elif SCHEMA.lower() != "default":
        print(f"📂  Ensuring schema={CATALOG}.{SCHEMA}")
        cur.execute(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.{SCHEMA}")
    else:
        print(f"📂  Using {CATALOG}.{SCHEMA} (built-in, no DDL needed)")

    # Create tables
    print(f"📋  Creating table {KPI_TABLE}")
    cur.execute(DDL_KPI)
    print(f"📋  Creating table {FINDINGS_TABLE}")
    cur.execute(DDL_FINDINGS)

    # Truncate existing data
    cur.execute(f"TRUNCATE TABLE {KPI_TABLE}")
    cur.execute(f"TRUNCATE TABLE {FINDINGS_TABLE}")

    # Seed clean data
    rows = _generate_rows()
    print(f"🌱  Inserting {len(rows)} clean rows …")

    # Insert in batches of 50 (Databricks SQL has statement size limits)
    BATCH = 50
    for i in range(0, len(rows), BATCH):
        batch = rows[i : i + BATCH]
        insert = f"""
            INSERT INTO {KPI_TABLE}
                (Id, RunDate, PipelineName, PipelineStatus, DurationSeconds,
                 AvgDurationSeconds, RowsRead, RowsWritten, ErrorMessage,
                 KPIName, KPIValue, PreviousDayValue, DayOverDayChangePct,
                 ExpectedMin, ExpectedMax, AggregationType)
            VALUES {', '.join(batch)}
        """
        cur.execute(insert)

    cur.execute(f"SELECT COUNT(*) FROM {KPI_TABLE}")
    count = cur.fetchone()[0]
    print(f"✅  Seeded {count} rows of clean data in {KPI_TABLE}")
    print(f"✅  {FINDINGS_TABLE} is empty and ready for agents")

    cur.close()
    conn.close()


if __name__ == "__main__":
    main()
