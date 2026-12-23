"""Failure alerts: which channels get a message, what it says, and what must never be logged."""

from __future__ import annotations

import importlib
import types
from typing import Any

import pytest
import requests

SLACK = "https://hooks.slack.com/services/T0/B0/s3cret"
TEAMS = "https://example.logic.azure.com/workflows/s3cret"


@pytest.fixture
def alerts(factory: Any, monkeypatch: pytest.MonkeyPatch) -> Any:
    module = importlib.import_module("common.alerts")
    for name in ("ALERT_SLACK_WEBHOOK_URL", "ALERT_TEAMS_WEBHOOK_URL", "ALERT_EMAIL_TO", "ALERT_EMAIL_FROM"):
        monkeypatch.delenv(name, raising=False)
    for name in ("SMTP_HOST", "SMTP_PORT", "SMTP_USER", "SMTP_PASSWORD"):
        monkeypatch.delenv(name, raising=False)
    return module


@pytest.fixture
def posts(monkeypatch: pytest.MonkeyPatch) -> dict[str, Any]:
    sent: dict[str, Any] = {}

    def post(url: str, json: Any, timeout: int) -> Any:
        sent[url] = json
        return types.SimpleNamespace(status_code=200)

    monkeypatch.setattr(requests, "post", post)
    return sent


def failure(error: str = "wrote 9 rows\nTraceback") -> dict[str, Any]:
    ti = types.SimpleNamespace(dag_id="ingest__a", task_id="verify", run_id="manual__1", log_url="http://af/log")
    return {"ti": ti, "exception": RuntimeError(error)}


def test_every_task_of_every_dag_alerts(factory: Any, transformation_factory: Any, alerts: Any) -> None:
    for module in (factory, transformation_factory):
        dags = [dag for name, dag in vars(module).items() if name.startswith(("ingest__", "transform__"))]
        assert dags
        assert all(dag.kwargs["default_args"]["on_failure_callback"] is alerts.notify_failure for dag in dags)


def test_nothing_is_sent_without_settings(alerts: Any, posts: dict[str, Any]) -> None:
    alerts.notify_failure(failure())
    assert posts == {}


def test_slack_and_teams_messages(alerts: Any, posts: dict[str, Any], monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("ALERT_SLACK_WEBHOOK_URL", SLACK)
    monkeypatch.setenv("ALERT_TEAMS_WEBHOOK_URL", TEAMS)
    alerts.notify_failure(failure("rows <1> & more\nsecond line"))

    text = posts[SLACK]["text"]
    assert text.splitlines() == [
        "*ingest__a failed*",
        "Task: verify",
        "Run: manual__1",
        "Error: rows &lt;1&gt; &amp; more",
        "<http://af/log|Open the log>",
    ]
    card = posts[TEAMS]["attachments"][0]["content"]
    assert card["body"][0]["text"] == "ingest__a failed"
    assert {"title": "Error", "value": "rows <1> & more"} in card["body"][1]["facts"]
    assert card["actions"][0]["url"] == "http://af/log"


def test_a_broken_channel_keeps_its_address_out_of_the_log(
    alerts: Any, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    monkeypatch.setenv("ALERT_SLACK_WEBHOOK_URL", SLACK)
    monkeypatch.setenv("ALERT_TEAMS_WEBHOOK_URL", TEAMS)

    def post(url: str, json: Any, timeout: int) -> Any:
        if url == SLACK:
            raise requests.ConnectionError(f"cannot reach {url}")
        return types.SimpleNamespace(status_code=202)

    monkeypatch.setattr(requests, "post", post)
    assert alerts.send(alerts.Alert("t", [])) == {"Slack": False, "Teams": True}
    assert "not sent to Slack: ConnectionError" in caplog.text
    assert "s3cret" not in caplog.text


@pytest.mark.parametrize(("port", "starttls"), [("", True), ("465", False)])
def test_email_is_always_encrypted(alerts: Any, monkeypatch: pytest.MonkeyPatch, port: str, starttls: bool) -> None:
    calls: list[Any] = []

    class Server:
        def __init__(self, host: str, port: int, **kwargs: Any) -> None:
            calls.append((type(self).__name__, host, port))

        def __enter__(self) -> Server:
            return self

        def __exit__(self, *_: object) -> None: ...

        def starttls(self, context: Any) -> None:
            calls.append("starttls")

        def login(self, user: str, password: str) -> None:
            calls.append(("login", user, password))

        def send_message(self, message: Any) -> None:
            calls.append(message)

    class ServerSsl(Server): ...

    monkeypatch.setattr(alerts.smtplib, "SMTP", Server)
    monkeypatch.setattr(alerts.smtplib, "SMTP_SSL", ServerSsl)
    settings = {"ALERT_EMAIL_TO": "a@example.com, b@example.com", "SMTP_HOST": "mail", "SMTP_USER": "me@example.com"}
    for name, value in {**settings, "SMTP_PASSWORD": "pw", "SMTP_PORT": port}.items():
        monkeypatch.setenv(name, value)
    alerts.notify_failure(failure())

    first = ("Server", "mail", 587) if starttls else ("ServerSsl", "mail", 465)
    assert calls[:-1] == [first, *(["starttls"] if starttls else []), ("login", "me@example.com", "pw")]
    message = calls[-1]
    assert message["Subject"] == "ingest__a failed"
    assert message["From"] == "me@example.com"
    assert message["To"] == "a@example.com, b@example.com"
    assert "Error: wrote 9 rows" in message.get_content()
    assert "http://af/log" in message.get_content()
