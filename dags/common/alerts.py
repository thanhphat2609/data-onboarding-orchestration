"""Tells people that a task failed, on Slack, Microsoft Teams and by email.

Both DAG factories set ``notify_failure`` as the failure callback of every task. A channel is on when its environment
variables are set (infrastructure/README.md, "Failure alerts"); with none set, nothing is sent. One channel that
fails doesn't stop the others, and never changes the result of the run.

Send a test message to every channel that is on:

    docker compose exec airflow-scheduler python -m common.alerts
"""

from __future__ import annotations

import logging
import os
import smtplib
import ssl
from collections.abc import Callable
from dataclasses import dataclass
from email.message import EmailMessage
from typing import Any

import requests

log = logging.getLogger(__name__)

TIMEOUT_SECONDS = 10
MAX_ERROR_CHARS = 300


@dataclass(frozen=True)
class Alert:
    """One message: a title, facts as (name, value) and an optional link."""

    title: str
    facts: list[tuple[str, str]]
    url: str = ""


def _env(name: str) -> str:
    return os.environ.get(name, "").strip()


def _post(url: str, payload: dict[str, Any]) -> None:
    """Posts to a webhook. The address is a secret, so errors never carry it (those of ``requests`` do)."""
    try:
        status = requests.post(url, json=payload, timeout=TIMEOUT_SECONDS).status_code
    except requests.RequestException as error:
        raise RuntimeError(type(error).__name__) from None
    if status >= 300:
        raise RuntimeError(f"HTTP {status}")


def _send_slack(alert: Alert) -> None:
    def escape(text: str) -> str:
        return text.replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;")

    lines = [f"*{escape(alert.title)}*", *(f"{name}: {escape(value)}" for name, value in alert.facts)]
    if alert.url:
        lines.append(f"<{alert.url}|Open the log>")
    _post(_env("ALERT_SLACK_WEBHOOK_URL"), {"text": "\n".join(lines)})


def _send_teams(alert: Alert) -> None:
    """An Adaptive Card, the format of the Teams workflow "Send webhook alerts to a channel"."""
    card: dict[str, Any] = {
        "$schema": "http://adaptivecards.io/schemas/adaptive-card.json",
        "type": "AdaptiveCard",
        "version": "1.4",
        "body": [
            {"type": "TextBlock", "text": alert.title, "weight": "Bolder", "color": "Attention", "wrap": True},
            {"type": "FactSet", "facts": [{"title": name, "value": value} for name, value in alert.facts]},
        ],
    }
    if alert.url:
        card["actions"] = [{"type": "Action.OpenUrl", "title": "Open the log", "url": alert.url}]
    attachment = {"contentType": "application/vnd.microsoft.card.adaptive", "contentUrl": None, "content": card}
    _post(_env("ALERT_TEAMS_WEBHOOK_URL"), {"type": "message", "attachments": [attachment]})


def _send_email(alert: Alert) -> None:
    """Over TLS from the start on port 465, with STARTTLS on any other port; never unencrypted."""
    host, port, user = _env("SMTP_HOST"), int(_env("SMTP_PORT") or 587), _env("SMTP_USER")
    message = EmailMessage()
    message["Subject"] = alert.title
    message["From"] = _env("ALERT_EMAIL_FROM") or user
    message["To"] = _env("ALERT_EMAIL_TO")
    lines = [f"{name}: {value}" for name, value in alert.facts]
    message.set_content("\n".join([*lines, "", alert.url]).strip() + "\n")

    tls = ssl.create_default_context()
    if port == 465:
        server: smtplib.SMTP = smtplib.SMTP_SSL(host, port, timeout=TIMEOUT_SECONDS, context=tls)
    else:
        server = smtplib.SMTP(host, port, timeout=TIMEOUT_SECONDS)
    with server:
        if port != 465:
            server.starttls(context=tls)
        if user:
            server.login(user, os.environ.get("SMTP_PASSWORD", ""))
        server.send_message(message)


# Channel -> (variables that switch it on, sender).
CHANNELS: dict[str, tuple[tuple[str, ...], Callable[[Alert], None]]] = {
    "Slack": (("ALERT_SLACK_WEBHOOK_URL",), _send_slack),
    "Teams": (("ALERT_TEAMS_WEBHOOK_URL",), _send_teams),
    "email": (("ALERT_EMAIL_TO", "SMTP_HOST"), _send_email),
}


def send(alert: Alert) -> dict[str, bool]:
    """Sends to every channel that is on; returns channel -> sent."""
    results = {}
    for channel, (variables, sender) in CHANNELS.items():
        if not all(_env(name) for name in variables):
            continue
        try:
            sender(alert)
            results[channel] = True
            log.info("Alert sent to %s", channel)
        except Exception as error:  # an alert must never break a run
            results[channel] = False
            # Only what the webhook senders made safe is logged; a mail server's error may repeat addresses.
            reason = str(error) if channel != "email" else type(error).__name__
            log.warning("Alert not sent to %s: %s", channel, reason)
    return results


def notify_failure(context: Any) -> None:
    """Airflow's failure callback of a task: runs once, after its last retry."""
    ti = context["ti"]
    error = str(context.get("exception") or "").strip().splitlines()
    facts = [("Task", ti.task_id), ("Run", ti.run_id)]
    if error:
        facts.append(("Error", error[0][:MAX_ERROR_CHARS]))
    send(Alert(f"{ti.dag_id} failed", facts, getattr(ti, "log_url", "") or ""))


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(message)s")
    outcome = send(Alert("Test alert", [("From", "data-onboarding-orchestration")]))
    if not outcome:
        print("No channel is on: see infrastructure/README.md, Failure alerts")
    raise SystemExit(0 if outcome and all(outcome.values()) else 1)
