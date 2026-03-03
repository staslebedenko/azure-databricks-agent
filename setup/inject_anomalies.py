"""
Inject 5 anomalies into the clean KPI data in Databricks.

Run after seed_data.py to create the "dirty" state for the demo:

    python -m setup.inject_anomalies

Each anomaly targets a different detection capability.
"""

from __future__ import annotations

import os
from azure.identity import DefaultAzureCredential
from databricks import sql as dbsql
from dotenv import load_dotenv

load_dotenv()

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


def _connect() -> dbsql.Connection:
    tok = DefaultAzureCredential().get_token(TOKEN_SCOPE)
    return dbsql.connect(
        server_hostname=DATABRICKS_HOST,
        http_path=DATABRICKS_HTTP_PATH,
        access_token=tok.token,
    )


ANOMALIES = [
    # ── 1  Today: PL_Returns failed, NULL KPI value ─────────────
    {
        "label": "Today – PL_Returns pipeline FAILED (NULL value)",
        "sql": f"""
            UPDATE {KPI_TABLE}
            SET    PipelineStatus = 'Failed',
                   KPIValue       = NULL,
                   RowsRead       = 0,
                   RowsWritten    = 0,
                   ErrorMessage   = 'Connection timeout after 300 s – source API unreachable'
            WHERE  RunDate = date_sub(current_date(), 0)
                   AND PipelineName = 'PL_Returns_Daily'
        """,
    },
    # ── 2  Day-3: Revenue & Orders – zero rows written ──────────
    {
        "label": "Day-3 – Revenue & Orders zero rows (silent load failure)",
        "sql": f"""
            UPDATE {KPI_TABLE}
            SET    RowsRead    = 0,
                   RowsWritten = 0,
                   KPIValue    = 0
            WHERE  RunDate = date_sub(current_date(), 3)
                   AND PipelineName IN ('PL_Revenue_Daily', 'PL_Orders_Daily')
                   AND AggregationType = 'Daily'
        """,
    },
    # ── 3  Day-7: Revenue_YTD decreased (logic violation) ───────
    {
        "label": "Day-7 – Revenue_YTD dropped -50 000 (impossible for YTD)",
        "sql": f"""
            UPDATE {KPI_TABLE}
            SET    KPIValue         = PreviousDayValue - 50000,
                   DayOverDayChangePct = -2.50
            WHERE  RunDate = date_sub(current_date(), 7)
                   AND KPIName = 'Revenue_YTD'
        """,
    },
    # ── 4  Day-14: PL_Revenue_Daily ran 5× longer than average ──
    {
        "label": "Day-14 – Revenue pipeline duration spike 900 s vs avg 180 s",
        "sql": f"""
            UPDATE {KPI_TABLE}
            SET    DurationSeconds = 900
            WHERE  RunDate = date_sub(current_date(), 14)
                   AND PipelineName = 'PL_Revenue_Daily'
                   AND AggregationType = 'Daily'
        """,
    },
    # ── 5  Day-30: AOV massive range breach ($250 vs max $115) ──
    {
        "label": "Day-30 – AOV = $250 (range breach, max is $115)",
        "sql": f"""
            UPDATE {KPI_TABLE}
            SET    KPIValue         = 250.00,
                   DayOverDayChangePct = 138.10
            WHERE  RunDate = date_sub(current_date(), 30)
                   AND KPIName = 'AOV'
        """,
    },
]


def main() -> None:
    print(f"🔌  Connecting to {DATABRICKS_HOST}…")
    conn = _connect()
    cur = conn.cursor()

    for i, anomaly in enumerate(ANOMALIES, 1):
        print(f"  💉  [{i}/{len(ANOMALIES)}] {anomaly['label']}")
        cur.execute(anomaly["sql"])

    print()
    print("✅  5 anomalies injected. Agents should now detect them.")
    cur.close()
    conn.close()


if __name__ == "__main__":
    main()
