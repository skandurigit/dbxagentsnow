"""
servicenow.py — ServiceNow Incident management via Table REST API.

Credentials:  SERVICENOW_INSTANCE, SERVICENOW_USER, SERVICENOW_PASSWORD
              passed as basic auth — no OAuth needed for standard instances.

API docs:  https://developer.servicenow.com/dev.do#!/reference/api/tokyo/rest/c_TableAPI

CRUD operations:
  create_incident()  → POST  /api/now/table/incident
  get_incident()     → GET   /api/now/table/incident/{sys_id}
  update_incident()  → PATCH /api/now/table/incident/{sys_id}
  resolve_incident() → PATCH with state=6 (Resolved)
  close_incident()   → PATCH with state=7 (Closed)
  add_work_note()    → PATCH with work_notes field

ServiceNow incident states:
  1 = New, 2 = In Progress, 3 = On Hold,
  6 = Resolved, 7 = Closed, 8 = Cancelled

Priority mapping (urgency × impact):
  HIGH   → urgency=1 (High),   impact=1 (High)   → P1
  MEDIUM → urgency=2 (Medium), impact=2 (Medium)  → P3
  LOW    → urgency=3 (Low),    impact=3 (Low)     → P5
"""
from __future__ import annotations

import logging
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Dict, Optional

import requests
from requests.adapters import HTTPAdapter, Retry

from config import Config

logger = logging.getLogger(__name__)

# Priority → (urgency, impact) mapping
_PRIORITY_MAP = {
    "HIGH":   (1, 1),
    "MEDIUM": (2, 2),
    "LOW":    (3, 3),
}


@dataclass
class SnowIncident:
    sys_id: str
    number: str            # e.g. INC0001234
    state: str
    url: str               # direct link to incident in ServiceNow UI


class ServiceNow:

    _RETRY = Retry(
        total=3,
        backoff_factor=1.0,
        status_forcelist=[429, 500, 502, 503, 504],
        allowed_methods=["GET", "POST", "PATCH"],
    )

    def __init__(self, cfg: Config) -> None:
        self._base   = cfg.servicenow_instance
        self._user   = cfg.servicenow_user
        self._passwd = cfg.servicenow_password
        self._cfg    = cfg

        self._session = requests.Session()
        self._session.auth    = (self._user, self._passwd)
        self._session.headers.update({
            "Content-Type": "application/json",
            "Accept":       "application/json",
        })
        adapter = HTTPAdapter(max_retries=self._RETRY)
        self._session.mount("https://", adapter)
        self._session.mount("http://", adapter)

    # ── Public CRUD ───────────────────────────────────────────────────────────

    def create_incident(
        self,
        failure: Dict,
        analysis: "Analysis",       # type: ignore[name-defined]
        row_id: Optional[int] = None,
    ) -> SnowIncident:
        """
        Create a new incident for an escalated failure.

        Maps:
          priority=HIGH   → urgency=1, impact=1  (P1 - Critical)
          priority=MEDIUM → urgency=2, impact=2  (P3 - Moderate)
          priority=LOW    → urgency=3, impact=3  (P5 - Planning)
        """
        urgency, impact = _PRIORITY_MAP.get(analysis.priority, (2, 2))
        name     = failure.get("name", "unknown")
        ftype    = failure.get("type", "").upper()
        run_url  = failure.get("run_url", "")
        now_str  = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC")

        short_description = (
            f"[{analysis.error_code}] Databricks {ftype} Failure: {name}"
        )

        description = (
            f"Databricks {ftype} failure detected by Reliability Agent.\n\n"
            f"{'─' * 60}\n"
            f"FAILURE DETAILS\n"
            f"{'─' * 60}\n"
            f"Name             : {name}\n"
            f"Type             : {ftype}\n"
            f"Error Code       : {analysis.error_code}\n"
            f"Spark Error Code : {analysis.spark_error_code or 'N/A'}\n"
            f"SQLSTATE         : {analysis.sqlstate or 'N/A'}\n"
            f"Priority         : {analysis.priority}\n"
            f"Confidence       : {analysis.confidence}\n"
            f"Detected At      : {now_str}\n"
            f"Run URL          : {run_url}\n"
            f"DB Row ID        : {row_id or 'N/A'}\n\n"
            f"{'─' * 60}\n"
            f"LLM ANALYSIS\n"
            f"{'─' * 60}\n"
            f"Root Cause  : {analysis.root_cause}\n\n"
            f"Reasoning   :\n{analysis.reasoning}\n\n"
            f"Recommended Fix :\n{analysis.config_changes or 'See reasoning above'}\n"
        )

        payload: Dict = {
            "short_description": short_description,
            "description":       description,
            "urgency":           str(urgency),
            "impact":            str(impact),
            "category":          self._cfg.servicenow_category,
            "subcategory":       self._cfg.servicenow_subcategory,
        }

        # Optional fields — only set if configured
        if self._cfg.servicenow_assignment_group:
            payload["assignment_group"] = self._cfg.servicenow_assignment_group
        if self._cfg.servicenow_caller_id:
            payload["caller_id"]        = self._cfg.servicenow_caller_id
        if self._cfg.servicenow_cmdb_ci:
            payload["cmdb_ci"]          = self._cfg.servicenow_cmdb_ci

        resp = self._post("/api/now/table/incident", payload)
        result = resp.get("result", {})

        incident = SnowIncident(
            sys_id=result.get("sys_id", ""),
            number=result.get("number", ""),
            state=result.get("state", "1"),
            url=f"{self._base}/nav_to.do?uri=incident.do?sys_id={result.get('sys_id', '')}",
        )
        logger.info(
            "ServiceNow incident created | %s sys_id=%s priority=%s",
            incident.number, incident.sys_id, analysis.priority,
        )
        return incident

    def get_incident(self, sys_id: str) -> Dict:
        """GET /api/now/table/incident/{sys_id} — fetch full incident record."""
        return self._get(f"/api/now/table/incident/{sys_id}")

    def update_incident(self, sys_id: str, fields: Dict) -> Dict:
        """
        PATCH /api/now/table/incident/{sys_id}

        Update any fields on an existing incident.
        Example: update_incident(sys_id, {"state": "2", "assigned_to": "john.doe"})
        """
        return self._patch(f"/api/now/table/incident/{sys_id}", fields)

    def add_work_note(self, sys_id: str, note: str) -> None:
        """Append a work note to an incident (visible to agents, not customers)."""
        self._patch(
            f"/api/now/table/incident/{sys_id}",
            {"work_notes": note},
        )
        logger.info("Work note added to %s", sys_id)

    def resolve_incident(
        self, sys_id: str, resolution_notes: str, resolution_code: str = "Solved (Permanently)"
    ) -> None:
        """
        Set incident state to Resolved (state=6).
        Called when the agent successfully applies a fix.
        """
        self._patch(
            f"/api/now/table/incident/{sys_id}",
            {
                "state":             "6",
                "close_code":        resolution_code,
                "close_notes":       resolution_notes,
                "resolved_at":       datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S"),
            },
        )
        logger.info("ServiceNow incident resolved | sys_id=%s", sys_id)

    def close_incident(self, sys_id: str, notes: str = "Auto-closed by Reliability Agent") -> None:
        """Set incident state to Closed (state=7)."""
        self._patch(
            f"/api/now/table/incident/{sys_id}",
            {"state": "7", "close_notes": notes},
        )
        logger.info("ServiceNow incident closed | sys_id=%s", sys_id)

    # ── HTTP helpers ──────────────────────────────────────────────────────────

    def _url(self, path: str) -> str:
        return f"{self._base}{path}"

    def _post(self, path: str, body: Dict) -> Dict:
        r = self._session.post(self._url(path), json=body, timeout=30)
        self._raise(r, "POST", path)
        return r.json()

    def _get(self, path: str) -> Dict:
        r = self._session.get(self._url(path), timeout=30)
        self._raise(r, "GET", path)
        return r.json()

    def _patch(self, path: str, body: Dict) -> Dict:
        r = self._session.patch(self._url(path), json=body, timeout=30)
        self._raise(r, "PATCH", path)
        return r.json()

    @staticmethod
    def _raise(resp: requests.Response, method: str, path: str) -> None:
        if not resp.ok:
            logger.error(
                "ServiceNow API error | %s %s → HTTP %d: %s",
                method, path, resp.status_code, resp.text[:300],
            )
            resp.raise_for_status()
