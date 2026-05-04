"""
notifier.py — SMTP email notifications with priority-based colours.

Email header colours by priority:
  HIGH   → Red     #dc2626  (schema errors, code bugs, missing tables)
  MEDIUM → Orange  #ea580c  (partial failures, repairable)
  LOW    → Amber   #d97706  (transient infra, likely resolves on retry)
"""
from __future__ import annotations

import logging
import smtplib
from datetime import datetime, timezone
from email.mime.multipart import MIMEMultipart
from email.mime.text import MIMEText
from typing import TYPE_CHECKING, Dict, Optional

from config import Config

if TYPE_CHECKING:
    from analyzer import Analysis
    from stale_monitor import StaleAlert

logger = logging.getLogger(__name__)

# ── Priority → colour mapping ─────────────────────────────────────────────────
_PRIORITY_COLOUR = {
    "HIGH":   "#dc2626",   # Red
    "MEDIUM": "#ea580c",   # Orange
    "LOW":    "#d97706",   # Amber
}
_PRIORITY_BADGE = {
    "HIGH":   ("🔴", "#fef2f2", "#dc2626"),   # icon, bg, text
    "MEDIUM": ("🟠", "#fff7ed", "#ea580c"),
    "LOW":    ("🟡", "#fffbeb", "#d97706"),
}

# ── HTML template ─────────────────────────────────────────────────────────────
_EMAIL = """\
<!DOCTYPE html>
<html>
<head><meta charset="utf-8">
<style>
  body  {{ font-family: -apple-system, BlinkMacSystemFont, 'Segoe UI', sans-serif;
           background: #f5f7fa; margin: 0; padding: 20px; }}
  .wrap {{ max-width: 660px; margin: 0 auto; background: #fff;
           border-radius: 10px; overflow: hidden;
           box-shadow: 0 2px 12px rgba(0,0,0,.08); }}
  .hdr  {{ background: {hdr_color}; color: #fff; padding: 22px 28px; }}
  .hdr h1 {{ margin: 0; font-size: 1.15rem; }}
  .hdr p  {{ margin: 5px 0 0; opacity: .88; font-size: .875rem; }}
  .badge-row {{ padding: 12px 28px; background: {badge_bg};
                border-bottom: 1px solid #e5e7eb; display: flex;
                align-items: center; gap: 10px; }}
  .badge {{ background: {badge_color}; color: #fff; font-weight: 700;
            font-size: .8rem; padding: 3px 12px; border-radius: 20px;
            letter-spacing: .05em; }}
  .code  {{ background: #1e293b; color: #e2e8f0; font-family: monospace;
            font-size: .8rem; padding: 3px 10px; border-radius: 4px; }}
  .body {{ padding: 20px 28px; }}
  table {{ width: 100%; border-collapse: collapse; margin-bottom: 14px; }}
  td    {{ padding: 9px 10px; border-bottom: 1px solid #e2e8f0;
           font-size: .875rem; vertical-align: top; }}
  td:first-child {{ font-weight: 600; width: 34%; color: #4a5568; white-space: nowrap; }}
  .ftr  {{ background: #f7fafc; padding: 13px 28px;
           font-size: .75rem; color: #a0aec0; text-align: center; }}
</style>
</head>
<body>
<div class="wrap">
  <div class="hdr"><h1>{title}</h1><p>{subtitle}</p></div>
  <div class="badge-row">
    <span class="badge">{priority_icon} {priority}</span>
    <span class="code">{error_code}</span>
    <span style="font-size:.8rem;color:{badge_color};font-weight:600;">{action_label}</span>
  </div>
  <div class="body"><table>{rows}</table></div>
  <div class="ftr">Databricks Reliability Agent &nbsp;·&nbsp; {timestamp}</div>
</div>
</body>
</html>
"""


def _row(label: str, value: str) -> str:
    return f"<tr><td>{label}</td><td>{value or '—'}</td></tr>"

def _now() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC")

def _fmt(dt: Optional[datetime]) -> str:
    return dt.strftime("%Y-%m-%d %H:%M UTC") if dt else "—"

def _action_label(action: str) -> str:
    return {
        "escalate": "⚠️ Needs Manual Action",
        "retry":    "🔄 Auto-Retry Queued",
        "repair":   "🔧 Auto-Repair Queued",
        "ignore":   "⏭️ Ignored",
    }.get(action, action.upper())


class Notifier:

    def __init__(self, cfg: Config) -> None:
        self._cfg = cfg

    # ── Public API ────────────────────────────────────────────────────────────

    def send_failure_alert(self, failure: Dict, analysis: "Analysis") -> None:
        name     = failure.get("name", "unknown")
        ftype    = failure.get("type", "").upper()
        priority = analysis.priority  # HIGH | MEDIUM | LOW
        icon, badge_bg, badge_color = _PRIORITY_BADGE.get(priority, ("🔴", "#fef2f2", "#dc2626"))

        rows = "".join([
            _row("Type",              ftype),
            _row("Name",              name),
            _row("Error Code",        analysis.error_code),
            _row("Priority",          f"{icon} {priority}"),
            _row("Root Cause",        analysis.root_cause),
            _row("LLM Recommends",    analysis.recommended_action.upper()),
            _row("Confidence",        analysis.confidence),
            _row("Reasoning",         analysis.reasoning),
            _row("Fix Suggestion",    analysis.config_changes),
            _row("Run URL",           failure.get("run_url", "")),
        ])

        self._send(
            subject=f"[{analysis.error_code}] {icon} {priority} — {ftype} Failure: {name}",
            hdr_color=_PRIORITY_COLOUR.get(priority, "#dc2626"),
            title=f"{ftype} Failure — {name}",
            subtitle=f"Error code: {analysis.error_code}  |  LLM: {analysis.recommended_action.upper()}",
            badge_bg=badge_bg,
            badge_color=badge_color,
            priority=priority,
            priority_icon=icon,
            error_code=analysis.error_code,
            action_label=_action_label(analysis.recommended_action),
            rows=rows,
        )

    def send_fix_applied(self, failure: Dict, analysis: "Analysis", action_taken: str) -> None:
        name     = failure.get("name", "unknown")
        priority = analysis.priority
        icon, badge_bg, badge_color = _PRIORITY_BADGE.get(priority, ("🔴", "#fef2f2", "#dc2626"))

        rows = "".join([
            _row("Name",       name),
            _row("Error Code", analysis.error_code),
            _row("Priority",   f"{icon} {priority}"),
            _row("Action",     action_taken),
            _row("Root Cause", analysis.root_cause),
            _row("Applied at", _now()),
        ])
        self._send(
            subject=f"✅ Fix Applied [{analysis.error_code}]: {name}",
            hdr_color="#16a34a",
            title=f"✅ Fix Applied — {name}",
            subtitle=f"Action: {action_taken}",
            badge_bg=badge_bg,
            badge_color=badge_color,
            priority=priority,
            priority_icon=icon,
            error_code=analysis.error_code,
            action_label=f"✅ {action_taken}",
            rows=rows,
        )

    def send_escalation(self, failure: Dict, analysis: "Analysis") -> None:
        name     = failure.get("name", "unknown")
        ftype    = failure.get("type", "").upper()
        priority = analysis.priority
        icon, badge_bg, badge_color = _PRIORITY_BADGE.get(priority, ("🔴", "#fef2f2", "#dc2626"))

        rows = "".join([
            _row("Type",           ftype),
            _row("Name",           name),
            _row("Error Code",     analysis.error_code),
            _row("Priority",       f"{icon} {priority}"),
            _row("Root Cause",     analysis.root_cause),
            _row("Reasoning",      analysis.reasoning),
            _row("Fix Suggestion", analysis.config_changes),
            _row("Run URL",        failure.get("run_url", "")),
        ])
        self._send(
            subject=f"[{analysis.error_code}] ⚠️ {priority} — Escalation: {name}",
            hdr_color=_PRIORITY_COLOUR.get(priority, "#dc2626"),
            title=f"⚠️ Escalation Required — {name}",
            subtitle="This failure needs manual investigation.",
            badge_bg=badge_bg,
            badge_color=badge_color,
            priority=priority,
            priority_icon=icon,
            error_code=analysis.error_code,
            action_label="⚠️ Needs Manual Action",
            rows=rows,
        )


    def send_stale_alert(self, alert: "StaleAlert") -> None:
        """Email for long-running, hung, abandoned, or zombie jobs/pipelines."""
        # severity → colour
        if alert.severity == "critical":
            hdr_color, badge_bg, badge_color, icon = "#dc2626", "#fef2f2", "#dc2626", "🔴"
            priority = "CRITICAL"
        else:
            hdr_color, badge_bg, badge_color, icon = "#d97706", "#fffbeb", "#d97706", "🟡"
            priority = "WARNING"

        type_label = alert.alert_type.replace("_", " ").upper()

        rows = "".join([
            _row("Type",         type_label),
            _row("Name",         alert.name),
            _row("Severity",     f"{icon} {priority}"),
            _row("State",        alert.state),
            _row("Running for",  f"{alert.elapsed_min:.0f} minutes"),
            _row("Task",         alert.task_key or "—"),
            _row("Details",      alert.details),
            _row("Run URL",      alert.run_url),
        ])

        self._send(
            subject=f"[STALE] {icon} {priority} — {type_label}: {alert.name}",
            hdr_color=hdr_color,
            title=f"⏱️ {type_label} — {alert.name}",
            subtitle=f"Running for {alert.elapsed_min:.0f} minutes  |  State: {alert.state}",
            badge_bg=badge_bg,
            badge_color=badge_color,
            priority=priority,
            priority_icon=icon,
            error_code="DBX-STALE",
            action_label=f"⚠️ Manual review needed",
            rows=rows,
        )

    # ── SMTP transport ────────────────────────────────────────────────────────

    def _send(
        self,
        subject: str,
        hdr_color: str,
        title: str,
        subtitle: str,
        badge_bg: str,
        badge_color: str,
        priority: str,
        priority_icon: str,
        error_code: str,
        action_label: str,
        rows: str,
    ) -> None:
        cfg = self._cfg
        if not cfg.smtp_host or not cfg.email_to:
            return

        html = _EMAIL.format(
            hdr_color=hdr_color,
            title=title,
            subtitle=subtitle,
            badge_bg=badge_bg,
            badge_color=badge_color,
            priority=priority,
            priority_icon=priority_icon,
            error_code=error_code,
            action_label=action_label,
            rows=rows,
            timestamp=_now(),
        )

        try:
            msg = MIMEMultipart("alternative")
            msg["Subject"] = subject
            msg["From"]    = cfg.smtp_from or cfg.smtp_user
            msg["To"]      = ", ".join(cfg.email_to)
            msg.attach(MIMEText(html, "html", "utf-8"))

            with smtplib.SMTP(cfg.smtp_host, cfg.smtp_port, timeout=15) as server:
                if cfg.smtp_tls:
                    server.starttls()
                if cfg.smtp_user:
                    server.login(cfg.smtp_user, cfg.smtp_password)
                server.sendmail(msg["From"], cfg.email_to, msg.as_string())

            logger.info("Email sent: %s → %s", subject, cfg.email_to)

        except smtplib.SMTPAuthenticationError:
            logger.error("Email auth failed — check SMTP_USER / SMTP_PASSWORD")
        except smtplib.SMTPConnectError:
            logger.error("Cannot connect to %s:%d", cfg.smtp_host, cfg.smtp_port)
        except Exception as e:
            logger.error("Email error: %s", e)
