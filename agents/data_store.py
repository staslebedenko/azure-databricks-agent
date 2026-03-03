"""
Databricks data store — creates Delta tables on agent startup.

Tables are created under ``hive_metastore.default`` with Delta data
stored at ``/Workspace/Users/<you>/…`` to bypass DBFS-root restrictions.

A **single persistent connection** is reused for all queries during
the agent's lifetime. On startup the module:

1. Creates ``daily_kpi_log`` and ``agent_findings`` Delta tables
2. Seeds 60 days × 5 KPIs of clean data

Call ``inject_anomalies()`` mid-demo to dirty the data.
Call ``reset_data()`` to wipe and re-seed clean data.
Call ``teardown()`` at shutdown to DROP the tables (optional).
"""

from __future__ import annotations

import math
from datetime import date, timedelta

from azure.identity import DefaultAzureCredential
from databricks import sql as dbsql

from agents.config import settings

# ─────────────────────────────────────────────────────────────────────────────
# Singleton connection
# ─────────────────────────────────────────────────────────────────────────────

_TOKEN_SCOPE = "2ff814a6-3304-4ab8-85cb-cd0e6f879c1d/.default"
_credential = DefaultAzureCredential()
_conn: dbsql.Connection | None = None

_KPI = settings.fq_kpi_table
_FINDINGS = settings.fq_findings_table
_WS_PATH = settings.workspace_path  # e.g. /Workspace/Users/user@example.com


def _open_connection() -> dbsql.Connection:
    token = _credential.get_token(_TOKEN_SCOPE)
    return dbsql.connect(
        server_hostname=settings.databricks_host,
        http_path=settings.databricks_http_path,
        access_token=token.token,
    )


def get_connection() -> dbsql.Connection:
    """Return the shared Databricks connection (lazy init + seed on first call)."""
    global _conn
    if _conn is None:
        print("🔌  Connecting to Databricks…")
        _conn = _open_connection()
        _create_tables()
        _seed_clean_data()
    return _conn


def close_connection() -> None:
    global _conn
    if _conn is not None:
        _conn.close()
        _conn = None


# ─────────────────────────────────────────────────────────────────────────────
# DDL  — tables stored in Workspace path (bypasses DBFS root block)
# ─────────────────────────────────────────────────────────────────────────────

def _create_tables() -> None:
    assert _conn is not None
    cur = _conn.cursor()

    # Create schema with Workspace LOCATION (bypasses DBFS-root block on
    # the built-in 'default' database whose warehouse is /user/hive/warehouse).
    cur.execute(
        f"CREATE DATABASE IF NOT EXISTS {settings.catalog}.{settings.schema} "
        f"LOCATION '{_WS_PATH}/{settings.schema}'"
    )

    # Drop previous runs (clean demo slate)
    cur.execute(f"DROP TABLE IF EXISTS {_KPI}")
    cur.execute(f"DROP TABLE IF EXISTS {_FINDINGS}")

    cur.execute(f"""
        CREATE TABLE {_KPI} (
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
        LOCATION '{_WS_PATH}/daily_kpi_log'
    """)

    cur.execute(f"""
        CREATE TABLE {_FINDINGS} (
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
        LOCATION '{_WS_PATH}/agent_findings'
    """)

    # Delta files at LOCATION survive DROP TABLE — truncate to ensure clean slate
    cur.execute(f"TRUNCATE TABLE {_KPI}")
    cur.execute(f"TRUNCATE TABLE {_FINDINGS}")

    cur.close()
    print(f"📋  Created {_KPI} and {_FINDINGS}")


# ─────────────────────────────────────────────────────────────────────────────
# Seed 60 days × 5 KPIs  (deterministic)
# ─────────────────────────────────────────────────────────────────────────────

PIPELINES = {
    "Revenue":     ("PL_Revenue_Daily",  "Daily",  80000.0, 150000.0, 180),
    "Revenue_YTD": ("PL_Revenue_Daily",  "YTD",    None,    None,     180),
    "Orders":      ("PL_Orders_Daily",   "Daily",  800.0,   1500.0,   120),
    "Returns":     ("PL_Returns_Daily",  "Daily",  20.0,    80.0,     60),
    "AOV":         ("PL_Revenue_Daily",  "Daily",  95.0,    115.0,    180),
}

DAYS = 60


def _seed_clean_data() -> None:
    assert _conn is not None
    today = date.today()
    cumulative_revenue = 0.0
    prev: dict[str, float] = {}
    row_id = 0

    values: list[str] = []

    for day_offset in range(DAYS, 0, -1):
        jitter = math.sin(day_offset * 2.7) * 0.08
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

    # Insert in batches of 50
    cur = _conn.cursor()
    BATCH = 50
    for i in range(0, len(values), BATCH):
        batch = values[i : i + BATCH]
        cur.execute(f"""
            INSERT INTO {_KPI}
                (Id, RunDate, PipelineName, PipelineStatus, DurationSeconds,
                 AvgDurationSeconds, RowsRead, RowsWritten, ErrorMessage,
                 KPIName, KPIValue, PreviousDayValue, DayOverDayChangePct,
                 ExpectedMin, ExpectedMax, AggregationType)
            VALUES {', '.join(batch)}
        """)

    cur.execute(f"SELECT COUNT(*) FROM {_KPI}")
    count = cur.fetchone()[0]
    cur.close()
    print(f"🌱  Seeded {count} clean rows into {_KPI}")


# ─────────────────────────────────────────────────────────────────────────────
# Anomaly injection / reset
# ─────────────────────────────────────────────────────────────────────────────

def inject_anomalies() -> int:
    """Inject 5 anomalies. Returns total rows affected."""
    conn = get_connection()
    cur = conn.cursor()
    total = 0

    anomalies = [
        # 1  Today: PL_Returns failed + NULL KPI
        f"""UPDATE {_KPI}
            SET PipelineStatus = 'Failed',
                KPIValue = NULL, RowsRead = 0, RowsWritten = 0,
                ErrorMessage = 'Connection timeout after 300 s - source API unreachable'
            WHERE RunDate = date_sub(current_date(), 0)
                  AND PipelineName = 'PL_Returns_Daily'""",
        # 2  Day-3: Revenue & Orders zero rows
        f"""UPDATE {_KPI}
            SET RowsRead = 0, RowsWritten = 0, KPIValue = 0
            WHERE RunDate = date_sub(current_date(), 3)
                  AND PipelineName IN ('PL_Revenue_Daily', 'PL_Orders_Daily')
                  AND AggregationType = 'Daily'""",
        # 3  Day-7: Revenue_YTD dropped -50k
        f"""UPDATE {_KPI}
            SET KPIValue = PreviousDayValue - 50000,
                DayOverDayChangePct = -2.50
            WHERE RunDate = date_sub(current_date(), 7)
                  AND KPIName = 'Revenue_YTD'""",
        # 4  Day-14: Duration spike 900s
        f"""UPDATE {_KPI}
            SET DurationSeconds = 900
            WHERE RunDate = date_sub(current_date(), 14)
                  AND PipelineName = 'PL_Revenue_Daily'
                  AND AggregationType = 'Daily'""",
        # 5  Day-30: AOV range breach $250
        f"""UPDATE {_KPI}
            SET KPIValue = 250.00, DayOverDayChangePct = 138.10
            WHERE RunDate = date_sub(current_date(), 30)
                  AND KPIName = 'AOV'""",
    ]

    for sql in anomalies:
        cur.execute(sql)
    cur.close()

    # Count dirty rows to report
    cur2 = conn.cursor()
    cur2.execute(f"""
        SELECT COUNT(*) FROM {_KPI}
        WHERE PipelineStatus = 'Failed'
           OR (KPIValue = 0 AND ExpectedMin > 0)
           OR (AggregationType = 'YTD' AND KPIValue < COALESCE(PreviousDayValue, 0))
           OR (AvgDurationSeconds > 0 AND DurationSeconds > AvgDurationSeconds * 3)
           OR (ExpectedMax IS NOT NULL AND KPIValue > ExpectedMax * 2)
           OR KPIValue IS NULL
    """)
    total = cur2.fetchone()[0]
    cur2.close()
    return total


def reset_data() -> None:
    """Truncate both tables and re-seed clean data."""
    conn = get_connection()
    cur = conn.cursor()
    cur.execute(f"TRUNCATE TABLE {_KPI}")
    cur.execute(f"TRUNCATE TABLE {_FINDINGS}")
    cur.close()
    _seed_clean_data()
    print("🔄  Data reset to clean state")


def teardown() -> None:
    """Drop tables (and schema) and close connection (end of demo)."""
    if _conn is not None:
        cur = _conn.cursor()
        cur.execute(f"DROP TABLE IF EXISTS {_KPI}")
        cur.execute(f"DROP TABLE IF EXISTS {_FINDINGS}")
        cur.execute(
            f"DROP DATABASE IF EXISTS {settings.catalog}.{settings.schema} CASCADE"
        )
        cur.close()
        print(f"🧹  Dropped {_KPI}, {_FINDINGS} and schema {settings.schema}")
    close_connection()


# ─────────────────────────────────────────────────────────────────────────────
# Dashboard helpers
# ─────────────────────────────────────────────────────────────────────────────

def count_kpi_rows() -> int:
    conn = get_connection()
    cur = conn.cursor()
    cur.execute(f"SELECT COUNT(*) FROM {_KPI}")
    n = cur.fetchone()[0]
    cur.close()
    return n


def count_dirty_rows() -> int:
    conn = get_connection()
    cur = conn.cursor()
    cur.execute(f"""
        SELECT COUNT(*) FROM {_KPI}
        WHERE PipelineStatus = 'Failed'
           OR (KPIValue = 0 AND ExpectedMin > 0)
           OR (AggregationType = 'YTD' AND KPIValue < COALESCE(PreviousDayValue, 0))
           OR (AvgDurationSeconds > 0 AND DurationSeconds > AvgDurationSeconds * 3)
           OR (ExpectedMax IS NOT NULL AND KPIValue > ExpectedMax * 2)
           OR KPIValue IS NULL
    """)
    n = cur.fetchone()[0]
    cur.close()
    return n


def count_findings() -> int:
    conn = get_connection()
    cur = conn.cursor()
    cur.execute(f"SELECT COUNT(*) FROM {_FINDINGS}")
    n = cur.fetchone()[0]
    cur.close()
    return n


def get_all_findings() -> list[dict]:
    conn = get_connection()
    cur = conn.cursor()
    cur.execute(f"""
        SELECT Id, SourceRowId, RunDate, PipelineName,
               KPIName, AggregationType,
               AgentName, AnomalyType, Severity,
               Description, Hypothesis,
               NotifiedTeam, NotifiedUsers, NotificationMsg,
               DetectedAt
        FROM {_FINDINGS}
        ORDER BY
            CASE Severity
                WHEN 'CRITICAL' THEN 1
                WHEN 'HIGH' THEN 2
                WHEN 'WARNING' THEN 3
                WHEN 'INFO' THEN 4
                ELSE 5
            END,
            RunDate DESC
    """)
    if cur.description is None:
        cur.close()
        return []
    cols = [c[0] for c in cur.description]
    rows = cur.fetchall()
    cur.close()
    result = []
    from datetime import datetime, date as _date
    for row in rows:
        d = {}
        for col, val in zip(cols, row):
            if isinstance(val, (datetime, _date)):
                d[col] = val.isoformat()
            else:
                d[col] = val
        result.append(d)
    return result


def clear_findings() -> None:
    conn = get_connection()
    cur = conn.cursor()
    cur.execute(f"DELETE FROM {_FINDINGS}")
    cur.close()
