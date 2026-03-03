"""
Configuration – loaded from environment variables / .env file.
"""

import os
from dataclasses import dataclass, field
from dotenv import load_dotenv

load_dotenv()


@dataclass(frozen=True)
class Settings:
    # ── Azure AI Foundry ──────────────────────────────────────────────
    ai_agents_endpoint: str = field(
        default_factory=lambda: os.environ["AZURE_AI_AGENTS_ENDPOINT"]
    )
    ai_agents_key: str = field(
        default_factory=lambda: os.environ.get("AZURE_AI_AGENTS_KEY", "")
    )
    model_deployment: str = field(
        default_factory=lambda: os.environ.get("MODEL_DEPLOYMENT_NAME", "gpt-4o")
    )

    # ── Databricks connection ─────────────────────────────────────────
    #    Works with EITHER a SQL Warehouse (set DATABRICKS_HTTP_PATH)
    #    or an all-purpose cluster (set DATABRICKS_CLUSTER_ID + _ORG_ID
    #    and the HTTP path is built automatically).
    databricks_host: str = field(
        default_factory=lambda: os.environ["DATABRICKS_HOST"]
    )
    databricks_http_path: str = field(
        default_factory=lambda: (
            os.environ["DATABRICKS_HTTP_PATH"]
            if os.environ.get("DATABRICKS_HTTP_PATH")
            else f"/sql/protocolv1/o/{os.environ['DATABRICKS_ORG_ID']}/{os.environ['DATABRICKS_CLUSTER_ID']}"
        )
    )

    # ── Catalog / schema ──────────────────────────────────────────────
    #    Default: hive_metastore.default (works without Unity Catalog).
    catalog: str = field(
        default_factory=lambda: os.environ.get("DATABRICKS_CATALOG", "hive_metastore")
    )
    schema: str = field(
        default_factory=lambda: os.environ.get("DATABRICKS_SCHEMA", "agent_demo")
    )

    # ── Workspace path for Delta storage ──────────────────────────────
    #    Bypasses DBFS-root restrictions on newer workspaces.
    workspace_path: str = field(
        default_factory=lambda: os.environ["DATABRICKS_WORKSPACE_PATH"]
    )

    # ── Notification defaults ─────────────────────────────────────────
    teams_webhook_url: str = field(
        default_factory=lambda: os.environ.get("TEAMS_WEBHOOK_URL", "")
    )

    # ── Agent tunables ────────────────────────────────────────────────
    lookback_days: int = field(
        default_factory=lambda: int(os.environ.get("LOOKBACK_DAYS", "7"))
    )

    @property
    def fq_kpi_table(self) -> str:
        return f"{self.catalog}.{self.schema}.daily_kpi_log"

    @property
    def fq_findings_table(self) -> str:
        return f"{self.catalog}.{self.schema}.agent_findings"


settings = Settings()
