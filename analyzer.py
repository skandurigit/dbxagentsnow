"""
analyzer.py — GPT-4o failure analysis.

Returns error_code (DBX category), spark_error_code (Spark 3.x standard),
sqlstate (SQL standard), priority, and full reasoning as TEXT.

Industry-standard error code references:
  Spark 3.x error codes:  https://spark.apache.org/docs/latest/error-conditions.html
  SQLSTATE standard:       ISO/IEC 9075  (also used by PostgreSQL, Databricks SQL)
"""
from __future__ import annotations

import json
import logging
import time
from dataclasses import dataclass, field
from typing import Dict, Optional

from openai import OpenAI
from config import Config

logger = logging.getLogger(__name__)


_SYSTEM = """
You are a senior Databricks Platform Reliability Engineer.
Analyse the failure output and return a precise machine-readable diagnosis.

════════════════════════════════════════════════════════
FIELD 1 — error_code  (DBX internal category)
════════════════════════════════════════════════════════
Pick the single best-matching DBX code:

  DBX-SCHEMA-001  Unresolved / missing column
  DBX-SCHEMA-002  Table or view not found
  DBX-SCHEMA-003  Schema / data type mismatch
  DBX-PERM-001    Unity Catalog / ACL permission denied
  DBX-PERM-002    Credential / authentication failure
  DBX-INFRA-001   Cluster startup failure
  DBX-INFRA-002   Out of memory / GC overhead
  DBX-INFRA-003   Spot instance reclaim / unexpected cluster termination
  DBX-INFRA-004   Network timeout / HTTP 429 throttling
  DBX-CODE-001    Python / Scala / Java user-code exception
  DBX-CODE-002    SQL syntax error
  DBX-CODE-003    Invalid function argument or wrong PySpark type
  DBX-DLT-001     No tables defined in DLT pipeline
  DBX-DLT-002     DLT flow compilation / analysis failure
  DBX-DATA-001    Data quality / constraint / assertion failure
  DBX-DATA-002    Source file or mount path not found
  DBX-UNKNOWN     Cannot determine from available logs

════════════════════════════════════════════════════════
FIELD 2 — spark_error_code  (Spark 3.x standard SQLSTATE condition name)
════════════════════════════════════════════════════════
Extract the EXACT Spark error condition name from the stack trace if present.
These appear as [ERROR_CODE] in Spark 3.4+ or as the exception class name.
Common values — use the exact string from the logs or one of these:

  UNRESOLVED_COLUMN.WITHOUT_SUGGESTION
  UNRESOLVED_COLUMN.WITH_SUGGESTION
  TABLE_OR_VIEW_NOT_FOUND
  AMBIGUOUS_COLUMN_OR_FIELD
  COLUMN_ALREADY_EXISTS
  CAST_INVALID_INPUT
  DATATYPE_MISMATCH.BINARY_OP_DIFF_TYPES
  DATATYPE_MISMATCH.CANNOT_CAST
  PARSE_SYNTAX_ERROR
  NO_SUCH_FUNCTION
  PATH_NOT_FOUND
  PERMISSION_DENIED
  INSUFFICIENT_PRIVILEGES
  RESOURCE_ALREADY_EXISTS
  STREAM_FAILED
  NO_TABLES_IN_PIPELINE
  DELTA_TABLE_NOT_FOUND
  DELTA_SCHEMA_CHANGE_SINCE_ANALYSIS
  AnalysisException        (fallback if no structured code visible)
  SparkException           (fallback for general Spark errors)
  null                     (if no Spark error code can be identified)

════════════════════════════════════════════════════════
FIELD 3 — sqlstate  (ISO/IEC 9075 SQLSTATE code)
════════════════════════════════════════════════════════
Map to the most appropriate SQLSTATE:

  42000  Syntax error or access rule violation (general)
  42601  Syntax error
  42703  Undefined column
  42P01  Undefined table (PostgreSQL / Databricks SQL extension)
  42501  Insufficient privilege
  42883  Undefined function
  22001  String data right-truncation
  22003  Numeric value out of range
  22007  Invalid datetime format
  23000  Integrity constraint violation
  08000  Connection exception
  08001  SQL client unable to establish connection
  08006  Connection failure
  57014  Query cancelled
  53200  Out of memory
  XX000  Internal error (use for unexpected Spark / JVM errors)
  null   If not applicable (e.g. infrastructure-only failure)

════════════════════════════════════════════════════════
FIELD 4 — priority
════════════════════════════════════════════════════════
  HIGH    Code bugs, schema errors, missing tables/columns, permission errors,
          DLT errors — retry will NOT fix, human must act
  MEDIUM  Partial job failure (some tasks ok), repairable, data quality issues
  LOW     Transient infrastructure (cluster startup, spot reclaim, OOM first-time,
          network timeout) — retry is likely to succeed

════════════════════════════════════════════════════════
HOW TO READ THE LOGS
════════════════════════════════════════════════════════
STDERR / error_trace
  - Find the INNERMOST "Caused by:" — that is the root cause
  - In Spark 3.4+, look for [ERROR_CODE] after the exception class name
  - py4j.Py4JJavaError is a wrapper — read the inner cause
  - AnalysisException subtypes: UNRESOLVED_COLUMN, TABLE_OR_VIEW_NOT_FOUND, etc.

STDOUT / logs
  - Sudden stop = error at that pipeline step
  - WARNING/ERROR lines from Python logging are key signals
  - Row counts before/after show where data quality issues surface

TASK state_message
  - "Cluster terminated" → spot reclaim (DBX-INFRA-003, SQLSTATE 08006)
  - "Driver stopped" → OOM or uncaught exception
  - "Exit code: 1" → user script failed (check stdout)

PIPELINE EVENTS
  - error.exceptions[].message has the full Spark stack trace
  - origin.flow_name identifies the failing DLT table

════════════════════════════════════════════════════════
STRICT RULES
════════════════════════════════════════════════════════
- If logs are empty: error_code=DBX-UNKNOWN, spark_error_code=null,
  sqlstate=null, priority=HIGH, action=escalate, confidence=low
- NEVER guess "transient error" when no error text is provided
- reasoning must be 3-5 sentences citing SPECIFIC lines from the logs
- config_changes must be a CONCRETE actionable fix (exact table, column, command)
- spark_error_code and sqlstate must be null (JSON null) if not determinable

Respond ONLY with this JSON (no markdown, no preamble):
{
  "error_code": "DBX-XXXX-NNN",
  "spark_error_code": "EXACT_SPARK_CODE_OR_NULL",
  "sqlstate": "NNNNN_OR_NULL",
  "priority": "HIGH | MEDIUM | LOW",
  "root_cause": "<one sentence naming the exact exception and affected object>",
  "recommended_action": "retry | repair | escalate | ignore",
  "reasoning": "<3-5 sentences citing specific lines, exception class, affected table/column, and why this action was chosen>",
  "config_changes": "<concrete fix e.g. exact SQL grant, Python fix, or empty string>",
  "confidence": "high | medium | low"
}
""".strip()


@dataclass
class Analysis:
    error_code: str
    spark_error_code: Optional[str]    # Spark 3.x standard code
    sqlstate: Optional[str]            # ISO SQLSTATE
    priority: str                      # HIGH | MEDIUM | LOW
    root_cause: str
    recommended_action: str            # retry | repair | escalate | ignore
    reasoning: str                     # full TEXT — stored verbatim in DB
    config_changes: str
    confidence: str
    raw: Dict = field(default_factory=dict)

    @classmethod
    def safe_escalate(cls, reason: str) -> "Analysis":
        return cls(
            error_code="DBX-UNKNOWN",
            spark_error_code=None,
            sqlstate=None,
            priority="HIGH",
            root_cause=reason,
            recommended_action="escalate",
            reasoning=(
                "Analysis unavailable — defaulting to escalate for human review. "
                "This may be caused by an LLM API failure, circuit breaker activation, "
                "or missing error log content. Please investigate manually."
            ),
            config_changes="",
            confidence="low",
        )


_VALID_CODES = {
    "DBX-SCHEMA-001", "DBX-SCHEMA-002", "DBX-SCHEMA-003",
    "DBX-PERM-001",   "DBX-PERM-002",
    "DBX-INFRA-001",  "DBX-INFRA-002",  "DBX-INFRA-003", "DBX-INFRA-004",
    "DBX-CODE-001",   "DBX-CODE-002",   "DBX-CODE-003",
    "DBX-DLT-001",    "DBX-DLT-002",
    "DBX-DATA-001",   "DBX-DATA-002",
    "DBX-UNKNOWN",
}
_VALID_PRIORITIES = {"HIGH", "MEDIUM", "LOW"}
_VALID_ACTIONS    = {"retry", "repair", "escalate", "ignore"}


class Analyzer:
    _OPEN_THRESHOLD = 5
    _RESET_AFTER    = 300

    def __init__(self, cfg: Config) -> None:
        self._client     = OpenAI(api_key=cfg.openai_api_key)
        self._model      = cfg.openai_model
        self._failures   = 0
        self._opened_at  = 0.0

    def analyze(self, failure: Dict) -> Analysis:
        if self._circuit_open():
            return Analysis.safe_escalate("LLM circuit breaker open")

        prompt = self._build_prompt(failure)

        error_prev  = (failure.get("error") or "")[:120].replace("\n", " ")
        stderr_prev = (failure.get("error_trace") or "")[:120].replace("\n", " ")
        stdout_prev = (failure.get("stdout_logs") or "")[:80].replace("\n", " ")
        logger.info(
            "  Sending to LLM | key=%s\n"
            "    error   : %s\n"
            "    stderr  : %s\n"
            "    stdout  : %s",
            failure.get("failure_key", "?"),
            error_prev  or "⚠️ empty",
            stderr_prev or "⚠️ empty",
            stdout_prev or "⚠️ empty",
        )
        logger.debug("Full prompt:\n%s", prompt)

        try:
            resp = self._client.chat.completions.create(
                model=self._model,
                messages=[
                    {"role": "system", "content": _SYSTEM},
                    {"role": "user",   "content": prompt},
                ],
                temperature=0.1,
                response_format={"type": "json_object"},
                timeout=30,
            )
            data = json.loads(resp.choices[0].message.content or "{}")
            self._failures = 0

            spark_code = data.get("spark_error_code") or None
            if spark_code in ("null", "NULL", ""):
                spark_code = None
            sqlstate = data.get("sqlstate") or None
            if sqlstate in ("null", "NULL", ""):
                sqlstate = None

            a = Analysis(
                error_code=self._valid_code(data.get("error_code", "DBX-UNKNOWN")),
                spark_error_code=spark_code,
                sqlstate=sqlstate,
                priority=self._valid_priority(data.get("priority", "HIGH")),
                root_cause=data.get("root_cause", "unknown"),
                recommended_action=self._valid_action(
                    data.get("recommended_action", "escalate")
                ),
                reasoning=data.get("reasoning", ""),
                config_changes=data.get("config_changes", ""),
                confidence=data.get("confidence", "medium"),
                raw=data,
            )
            logger.info(
                "LLM → [%s | %s | SQLSTATE:%s] %s | %s (%s)",
                a.error_code,
                a.spark_error_code or "—",
                a.sqlstate or "—",
                a.priority,
                a.recommended_action,
                a.confidence,
            )
            return a

        except Exception as e:
            self._failures += 1
            if self._failures >= self._OPEN_THRESHOLD:
                self._opened_at = time.time()
            logger.error("OpenAI error: %s", e)
            return Analysis.safe_escalate(str(e))

    def _circuit_open(self) -> bool:
        if self._failures < self._OPEN_THRESHOLD:
            return False
        if time.time() - self._opened_at >= self._RESET_AFTER:
            self._failures = 0
            return False
        return True

    @staticmethod
    def _valid_code(c: str) -> str:
        return c if c in _VALID_CODES else "DBX-UNKNOWN"

    @staticmethod
    def _valid_priority(p: str) -> str:
        return p.upper() if p.upper() in _VALID_PRIORITIES else "HIGH"

    @staticmethod
    def _valid_action(a: str) -> str:
        return a if a in _VALID_ACTIONS else "escalate"

    @staticmethod
    def _build_prompt(f: Dict) -> str:
        def _section(title: str, content: str, limit: int = 3000) -> str:
            content = content.strip()
            if not content:
                return ""
            if len(content) > limit:
                content = content[:limit] + "\n...[truncated]"
            return f"\n{'─' * 56}\n{title}\n{'─' * 56}\n{content}"

        header = (
            f"Failure type : {f.get('type', 'unknown').upper()}\n"
            f"Name         : {f.get('name', 'unknown')}\n"
            f"Job/Pipeline : {f.get('pipeline_id') or f.get('job_id', '')}\n"
            f"Run/Update   : {f.get('update_id') or f.get('run_id', '')}\n"
            f"Run URL      : {f.get('run_url', '')}"
        )
        sections = "".join(filter(None, [
            _section("TASK ERROR MESSAGES (state_message per failed task)",
                     f.get("error", ""), 2000),
            _section("STDERR / STACK TRACE (Spark error code in [BRACKETS], Caused by is root cause)",
                     f.get("error_trace", ""), 3000),
            _section("STDOUT / LOGS (print output, spark.show(), Python logging)",
                     f.get("stdout_logs", ""), 2000),
            _section("NOTEBOOK OUTPUT",
                     f.get("notebook_output", ""), 1000),
        ]))

        if not sections.strip():
            sections = (
                "\n⚠️  NO LOG OUTPUT AVAILABLE\n"
                "Set all codes to null/DBX-UNKNOWN, priority=HIGH, "
                "confidence=low, recommended_action=escalate."
            )
        return header + "\n" + sections
