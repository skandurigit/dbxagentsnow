"""
database.py — PostgreSQL persistence for every failure and its LLM analysis.

Connection: set DB_CONNECTION_STRING env var:
  postgresql://user:password@host:5432/dbname
  postgresql://user:password@host:5432/dbname?sslmode=require   (cloud DBs)

Examples:
  AWS RDS:    postgresql://agent:pw@mydb.us-east-1.rds.amazonaws.com:5432/agentdb
  Azure PG:   postgresql://agent@myserver:pw@myserver.postgres.database.azure.com:5432/agentdb?sslmode=require
  Supabase:   postgresql://postgres:pw@db.xxxx.supabase.co:5432/postgres
  Local:      postgresql://postgres:postgres@localhost:5432/agentdb

Schema: failure_events
──────────────────────────────────────────────────────────────────────────────
  id                    SERIAL PK
  detected_at           TIMESTAMPTZ
  failure_type          TEXT          'job' | 'pipeline'
  name                  TEXT          job/pipeline name
  job_id                TEXT
  pipeline_id           TEXT
  run_id                TEXT          run_id or update_id
  failure_key           TEXT          unique dedup key
  run_url               TEXT
  error_code            TEXT          DBX category code e.g. DBX-SCHEMA-002
  spark_error_code      TEXT          Spark standard code e.g. TABLE_OR_VIEW_NOT_FOUND
  sqlstate              TEXT          SQLSTATE e.g. 42P01
  priority              TEXT          HIGH | MEDIUM | LOW
  recommended_action    TEXT          retry | repair | escalate | ignore
  root_cause            TEXT
  reasoning             TEXT          full LLM reasoning (multi-sentence)
  config_changes        TEXT          concrete fix suggestion
  confidence            TEXT          high | medium | low
  action_taken          TEXT          what agent actually did
  resolved_at           TIMESTAMPTZ
  error_preview         TEXT          first 500 chars of raw error
  model_used            TEXT          openai model name
  servicenow_sys_id     TEXT          ServiceNow incident sys_id
  servicenow_number     TEXT          ServiceNow incident number e.g. INC0001234

Dashboard queries:
──────────────────────────────────────────────────────────────────────────────
  -- Failure frequency by pipeline/job
  SELECT name, failure_type, COUNT(*) AS failures,
         SUM(CASE WHEN priority='HIGH' THEN 1 ELSE 0 END) AS high_priority
  FROM failure_events GROUP BY name, failure_type ORDER BY failures DESC;

  -- Top Spark error codes
  SELECT spark_error_code, COUNT(*) AS count
  FROM failure_events GROUP BY spark_error_code ORDER BY count DESC;

  -- Manual intervention rate
  SELECT
    ROUND(100.0 * SUM(CASE WHEN recommended_action='escalate' THEN 1 ELSE 0 END) / COUNT(*), 1) AS escalation_pct,
    ROUND(100.0 * SUM(CASE WHEN recommended_action IN ('retry','repair') THEN 1 ELSE 0 END) / COUNT(*), 1) AS auto_fix_pct
  FROM failure_events;

  -- Daily failure trend
  SELECT DATE(detected_at) AS day, priority, COUNT(*) AS failures
  FROM failure_events GROUP BY day, priority ORDER BY day DESC;

  -- Open ServiceNow incidents
  SELECT name, servicenow_number, root_cause, detected_at
  FROM failure_events WHERE servicenow_sys_id IS NOT NULL
    AND action_taken = 'escalate' ORDER BY detected_at DESC;
"""
from __future__ import annotations

import logging
from contextlib import contextmanager
from datetime import datetime, timezone
from typing import Any, Dict, Generator, List, Optional

logger = logging.getLogger(__name__)

try:
    import psycopg2
    import psycopg2.extras
    _PG_AVAILABLE = True
except ImportError:
    _PG_AVAILABLE = False
    logger.warning("psycopg2 not installed — database persistence disabled")


_CREATE_TABLE = """
CREATE TABLE IF NOT EXISTS failure_events (
    id                  SERIAL PRIMARY KEY,
    detected_at         TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    failure_type        TEXT        NOT NULL,
    name                TEXT        NOT NULL,
    job_id              TEXT,
    pipeline_id         TEXT,
    run_id              TEXT,
    failure_key         TEXT        NOT NULL,
    run_url             TEXT,
    error_code          TEXT,
    spark_error_code    TEXT,
    sqlstate            TEXT,
    priority            TEXT,
    recommended_action  TEXT,
    root_cause          TEXT,
    reasoning           TEXT,
    config_changes      TEXT,
    confidence          TEXT,
    action_taken        TEXT        DEFAULT 'pending',
    resolved_at         TIMESTAMPTZ,
    error_preview       TEXT,
    model_used          TEXT,
    servicenow_sys_id   TEXT,
    servicenow_number   TEXT
);

CREATE INDEX IF NOT EXISTS idx_fe_failure_key  ON failure_events (failure_key);
CREATE INDEX IF NOT EXISTS idx_fe_detected_at  ON failure_events (detected_at DESC);
CREATE INDEX IF NOT EXISTS idx_fe_priority     ON failure_events (priority);
CREATE INDEX IF NOT EXISTS idx_fe_error_code   ON failure_events (error_code);
CREATE INDEX IF NOT EXISTS idx_fe_spark_code   ON failure_events (spark_error_code);
CREATE INDEX IF NOT EXISTS idx_fe_name         ON failure_events (name);
CREATE INDEX IF NOT EXISTS idx_fe_snow_number  ON failure_events (servicenow_number);
"""


class Database:
    """PostgreSQL-backed persistence for failure events."""

    def __init__(self, connection_string: str) -> None:
        if not _PG_AVAILABLE:
            raise RuntimeError(
                "psycopg2 is not installed. Add psycopg2-binary to requirements.txt"
            )
        self._dsn = connection_string
        self._init_schema()

    def _init_schema(self) -> None:
        with self._conn() as conn, conn.cursor() as cur:
            cur.execute(_CREATE_TABLE)
        logger.info("PostgreSQL schema ready")

    @contextmanager
    def _conn(self) -> Generator[Any, None, None]:
        conn = psycopg2.connect(self._dsn)
        try:
            yield conn
            conn.commit()
        except Exception:
            conn.rollback()
            raise
        finally:
            conn.close()

    # ── Write ──────────────────────────────────────────────────────────────

    def save_failure(
        self,
        failure: Dict,
        analysis: "Analysis",       # type: ignore[name-defined]
        model_used: str = "gpt-4o",
    ) -> int:
        """
        Insert a failure + analysis row.
        Returns the auto-generated id for later updates.
        """
        error_preview = (
            (failure.get("error") or failure.get("error_trace") or "")[:500]
        )
        with self._conn() as conn, conn.cursor() as cur:
            cur.execute(
                """
                INSERT INTO failure_events (
                    detected_at, failure_type, name,
                    job_id, pipeline_id, run_id, failure_key, run_url,
                    error_code, spark_error_code, sqlstate,
                    priority, recommended_action,
                    root_cause, reasoning, config_changes, confidence,
                    action_taken, error_preview, model_used
                ) VALUES (
                    NOW(), %s, %s,
                    %s, %s, %s, %s, %s,
                    %s, %s, %s,
                    %s, %s,
                    %s, %s, %s, %s,
                    'pending', %s, %s
                )
                RETURNING id
                """,
                (
                    failure.get("type", "unknown"),
                    failure.get("name", "unknown"),
                    str(failure.get("job_id") or ""),
                    str(failure.get("pipeline_id") or ""),
                    str(failure.get("run_id") or failure.get("update_id") or ""),
                    failure.get("failure_key", ""),
                    failure.get("run_url", ""),
                    analysis.error_code,
                    analysis.spark_error_code,
                    analysis.sqlstate,
                    analysis.priority,
                    analysis.recommended_action,
                    analysis.root_cause,
                    analysis.reasoning,       # full TEXT — no truncation
                    analysis.config_changes,
                    analysis.confidence,
                    error_preview,
                    model_used,
                ),
            )
            row_id: int = cur.fetchone()[0]

        logger.info(
            "DB saved | id=%d [%s/%s/%s] %s → %s",
            row_id,
            analysis.error_code,
            analysis.spark_error_code or "-",
            analysis.priority,
            failure.get("failure_key", "")[-24:],
            analysis.recommended_action,
        )
        return row_id

    def update_action(self, row_id: int, action_taken: str) -> None:
        """Mark the row resolved with what action was taken."""
        with self._conn() as conn, conn.cursor() as cur:
            cur.execute(
                """
                UPDATE failure_events
                SET action_taken = %s, resolved_at = NOW()
                WHERE id = %s
                """,
                (action_taken, row_id),
            )
        logger.debug("DB updated | id=%d action=%s", row_id, action_taken)

    def update_servicenow(
        self, row_id: int, sys_id: str, incident_number: str
    ) -> None:
        """Store the ServiceNow incident reference against the failure row."""
        with self._conn() as conn, conn.cursor() as cur:
            cur.execute(
                """
                UPDATE failure_events
                SET servicenow_sys_id = %s, servicenow_number = %s
                WHERE id = %s
                """,
                (sys_id, incident_number, row_id),
            )
        logger.info(
            "DB updated | id=%d snow=%s (%s)", row_id, incident_number, sys_id
        )

    # ── Read ───────────────────────────────────────────────────────────────

    def recent_failures(self, limit: int = 50) -> List[Dict]:
        with self._conn() as conn:
            with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
                cur.execute(
                    "SELECT * FROM failure_events ORDER BY detected_at DESC LIMIT %s",
                    (limit,),
                )
                return [dict(r) for r in cur.fetchall()]

    def stats(self) -> Dict:
        with self._conn() as conn, conn.cursor() as cur:
            cur.execute("SELECT COUNT(*) FROM failure_events")
            total = cur.fetchone()[0]

            cur.execute(
                "SELECT recommended_action, COUNT(*) FROM failure_events GROUP BY 1"
            )
            by_action = dict(cur.fetchall())

            cur.execute(
                "SELECT priority, COUNT(*) FROM failure_events GROUP BY 1"
            )
            by_priority = dict(cur.fetchall())

            cur.execute(
                """SELECT spark_error_code, COUNT(*) FROM failure_events
                   WHERE spark_error_code IS NOT NULL
                   GROUP BY 1 ORDER BY 2 DESC LIMIT 10"""
            )
            top_spark = dict(cur.fetchall())

        return {
            "total": total,
            "by_action": by_action,
            "by_priority": by_priority,
            "top_spark_error_codes": top_spark,
        }
