"""Алерты: при падении задачи, пустом результате и высокой доле карантина.

Всегда: JSON-лог уровня ERROR/WARNING + запись в <reports>/alerts.jsonl.
Опционально (если заданы переменные окружения): webhook (Slack/Mattermost и т.п.)
и Telegram-бот."""
import json
import os
import urllib.request
from datetime import datetime, timezone

from pipeline.config import get_paths
from pipeline.observability import EmptyResultError, log_event


def _post_json(url: str, payload: dict):
    req = urllib.request.Request(
        url,
        data=json.dumps(payload).encode("utf-8"),
        headers={"Content-Type": "application/json"},
    )
    urllib.request.urlopen(req, timeout=5).read()


def _notify_external(text: str):
    try:
        if os.getenv("ALERT_WEBHOOK_URL"):
            _post_json(os.environ["ALERT_WEBHOOK_URL"], {"text": text})
        token, chat = os.getenv("TELEGRAM_BOT_TOKEN"), os.getenv("TELEGRAM_CHAT_ID")
        if token and chat:
            _post_json(f"https://api.telegram.org/bot{token}/sendMessage", {"chat_id": chat, "text": text})
    except Exception as exc:  # алерт не должен ронять пайплайн
        log_event("alert_delivery_failed", level="WARNING", error=repr(exc))


def send_alert(kind: str, message: str, task=None, run_date=None, level="ERROR", cfg=None, **fields):
    record = {
        "ts": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "level": level,
        "kind": kind,
        "task": task,
        "run_date": run_date,
        "message": message,
        **fields,
    }
    log_event("alert", **{k: v for k, v in record.items() if k not in ("ts", "level")}, level=level)
    paths = get_paths(cfg)
    with open(paths.reports / "alerts.jsonl", "a", encoding="utf-8") as f:
        f.write(json.dumps(record, ensure_ascii=False, default=str) + "\n")
    _notify_external(f"[recsys-pipeline] {level} {kind} | task={task} | {run_date} | {message}")
    return record


def on_failure_callback(context):
    """Airflow вызывает после исчерпания всех ретраев. Различает пустой результат и прочие падения."""
    ti, exc = context.get("task_instance"), context.get("exception")
    task, run_date = getattr(ti, "task_id", None), context.get("ds")
    kind = "empty_result" if isinstance(exc, EmptyResultError) else "task_failed"
    send_alert(kind, f"{type(exc).__name__}: {exc}", task=task, run_date=run_date)
    try:  # отчёт строится и для упавшего прогона
        from pipeline.report import build_report

        build_report(run_date)
    except Exception as err:
        log_event("report_failed", level="WARNING", error=repr(err))


def on_retry_callback(context):
    ti, exc = context.get("task_instance"), context.get("exception")
    log_event(
        "task_retry",
        level="WARNING",
        task=getattr(ti, "task_id", None),
        run_date=context.get("ds"),
        try_number=getattr(ti, "try_number", None),
        error=f"{type(exc).__name__}: {exc}",
    )
