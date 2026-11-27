"""Отчёт (HTML-дашборд) по прогону: статусы задач, rows_in/out, длительность,
карантин, метрики моделей, алерты."""
import html
import json
from datetime import datetime, timezone

from pipeline.config import get_paths
from pipeline.observability import latest_by_task, read_stats

TASK_ORDER = ["collect_data", "validate_and_quarantine", "enrich_data", "train_models", "load_to_db"]

CSS = """
body{font-family:system-ui,Segoe UI,Arial,sans-serif;margin:2rem auto;max-width:980px;color:#1f2933;padding:0 1rem}
h1{margin-bottom:.2rem} h2{margin-top:2rem;border-bottom:1px solid #d9dee3;padding-bottom:.3rem}
.sub{color:#6b7785} .banner{padding:.8rem 1rem;border-radius:8px;font-weight:600;margin:1rem 0}
.ok{background:#e3f6e8;color:#14632b} .bad{background:#fde7e7;color:#a31515} .warn{background:#fff4d6;color:#7a5200}
table{border-collapse:collapse;width:100%;margin:.5rem 0} th,td{padding:.45rem .6rem;border-bottom:1px solid #e5e9ee;text-align:left}
th{background:#f4f6f8} td.n{text-align:right;font-variant-numeric:tabular-nums}
.bar{background:#dbe7fb;height:10px;border-radius:5px;min-width:2px} .best{font-weight:700;background:#e3f6e8}
.pill{padding:.1rem .5rem;border-radius:10px;font-size:.85em} .pill.success{background:#e3f6e8;color:#14632b}
.pill.failed{background:#fde7e7;color:#a31515} .pill.none{background:#eceff3;color:#6b7785}
code{background:#f4f6f8;padding:.1rem .3rem;border-radius:4px}
"""


def _e(x):
    return html.escape(str(x))


def _num(v):
    return "—" if v is None else f"{v:,}".replace(",", " ")


def _read_alerts(reports_dir, run_date):
    f = reports_dir / "alerts.jsonl"
    if not f.exists():
        return []
    items = [json.loads(line) for line in f.read_text(encoding="utf-8").splitlines() if line.strip()]
    return [a for a in items if a.get("run_date") == run_date]


def _metrics_tables(metrics: dict) -> str:
    if not metrics:
        return "<p class='sub'>Метрики моделей ещё не посчитаны для этого запуска.</p>"
    models = list(metrics)
    out = []
    for metric in ("precision", "recall", "ndcg"):
        ks = list(next(iter(metrics.values()))[metric])
        best = {k: max(metrics[m][metric][k] for m in models) for k in ks}
        head = "".join(f"<th>{metric}@{_e(k)}</th>" for k in ks)
        rows = ""
        for m in models:
            cells = "".join(
                f"<td class='n{' best' if metrics[m][metric][k] == best[k] and best[k] > 0 else ''}'>"
                f"{metrics[m][metric][k]:.4f}</td>"
                for k in ks
            )
            rows += f"<tr><td><b>{_e(m)}</b></td>{cells}</tr>"
        out.append(f"<table><tr><th>модель</th>{head}</tr>{rows}</table>")
    return "".join(out)


def build_report(run_date: str, cfg=None):
    paths = get_paths(cfg)
    stats = latest_by_task(read_stats(run_date, cfg))
    alerts = _read_alerts(paths.reports, run_date)
    metrics_file = paths.metrics / f"{run_date}.json"
    metrics = json.loads(metrics_file.read_text(encoding="utf-8")) if metrics_file.exists() else {}

    statuses = [stats[t]["status"] for t in TASK_ORDER if t in stats]
    if "failed" in statuses:
        banner, cls = "Прогон завершился с ошибкой", "bad"
    elif len(statuses) == len(TASK_ORDER):
        banner, cls = "Прогон выполнен успешно", "ok"
    else:
        banner, cls = "Прогон не завершён", "warn"

    max_dur = max([stats[t]["duration_sec"] for t in stats if stats[t].get("duration_sec")] or [1])
    rows = ""
    for t in TASK_ORDER:
        r = stats.get(t)
        if not r:
            rows += f"<tr><td>{t}</td><td><span class='pill none'>не выполнялась</span></td>" + "<td></td>" * 4 + "</tr>"
            continue
        width = max(2, int(100 * (r.get("duration_sec") or 0) / max_dur))
        err = f"<br><code>{_e(r['error'])}</code>" if r.get("error") else ""
        rows += (
            f"<tr><td>{t}</td><td><span class='pill {r['status']}'>{_e(r['status'])}</span>{err}</td>"
            f"<td class='n'>{_num(r.get('rows_in'))}</td><td class='n'>{_num(r.get('rows_out'))}</td>"
            f"<td class='n'>{r.get('duration_sec', 0):.2f} с</td>"
            f"<td><div class='bar' style='width:{width}%'></div></td></tr>"
        )

    val = stats.get("validate_and_quarantine", {})
    enr = stats.get("enrich_data", {})
    load = stats.get("load_to_db", {})
    facts = [
        ("Строк в карантине", _num(val.get("quarantined"))),
        ("Не найдено фильмов в каталоге (обогащение)", _num(enr.get("unmatched_items"))),
        ("Строк в таблице model_metrics (всего)", _num(load.get("table_total"))),
    ]
    facts_html = "".join(f"<tr><td>{_e(k)}</td><td class='n'>{_e(v)}</td></tr>" for k, v in facts)

    if alerts:
        alerts_html = "<table><tr><th>время</th><th>уровень</th><th>тип</th><th>задача</th><th>сообщение</th></tr>" + "".join(
            f"<tr><td>{_e(a['ts'])}</td><td>{_e(a['level'])}</td><td>{_e(a['kind'])}</td>"
            f"<td>{_e(a.get('task'))}</td><td>{_e(a['message'])}</td></tr>"
            for a in alerts
        ) + "</table>"
    else:
        alerts_html = "<p class='sub'>Алертов по этому запуску нет.</p>"

    page = f"""<!doctype html><html lang="ru"><head><meta charset="utf-8">
<title>Отчёт recsys {_e(run_date)}</title><style>{CSS}</style></head><body>
<h1>Отчёт по пайплайну recsys_daily_pipeline</h1>
<div class="sub">Дата запуска: <b>{_e(run_date)}</b> · сформирован {datetime.now(timezone.utc):%Y-%m-%d %H:%M:%S} UTC</div>
<div class="banner {cls}">{banner}</div>
<h2>Задачи: rows_in / rows_out / длительность</h2>
<table><tr><th>задача</th><th>статус</th><th>rows_in</th><th>rows_out</th><th>длительность</th><th></th></tr>{rows}</table>
<h2>Качество данных</h2><table>{facts_html}</table>
<h2>Метрики моделей</h2>{_metrics_tables(metrics)}
<h2>Алерты</h2>{alerts_html}
<p><a href="index.html">Все отчёты</a></p></body></html>"""

    paths.reports.mkdir(parents=True, exist_ok=True)
    out = paths.reports / f"report_{run_date}.html"
    out.write_text(page, encoding="utf-8")
    (paths.reports / "latest.html").write_text(page, encoding="utf-8")
    _write_index(paths.reports)
    return out


def _write_index(reports_dir):
    files = sorted(reports_dir.glob("report_*.html"), reverse=True)
    items = "".join(f"<li><a href='{f.name}'>{f.stem.replace('report_', '')}</a></li>" for f in files)
    (reports_dir / "index.html").write_text(
        f"<!doctype html><meta charset='utf-8'><title>Отчёты recsys</title><style>{CSS}</style>"
        f"<h1>Отчёты пайплайна</h1><p><a href='latest.html'>Последний отчёт</a></p><ul>{items}</ul>",
        encoding="utf-8",
    )
