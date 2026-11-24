# Практика 9: End-to-End пайплайн рекомендательной системы

Сквозной пайплайн (сбор данных → валидация → обучение → загрузка метрик в БД) в Docker Compose под управлением Apache Airflow. Бизнес-логика — рекомендательная система (SVD, ALS, Content-based).

## Структура
```
practice9/
├── dags/daily.py        # DAG: только порядок задач
├── pipeline/            # бизнес-логика
│   ├── config.py        # чтение config.yaml
│   ├── data.py          # синтетические данные, инъекция сбоев, split
│   ├── schemas.py       # контракт pandera + карантин
│   ├── models.py        # SVD, ALS, Content-based (numpy)
│   ├── evaluate.py      # Precision@k, Recall@k, NDCG@k
│   └── load.py          # UPSERT метрик в PostgreSQL
├── tests/               # юнит-тесты
├── db/init.sql          # создание БД airflow и recsys
├── docs/                # скриншоты проверок (делаются по инструкции ниже)
├── config.yaml  .env.example  .gitignore
├── Dockerfile  docker-compose.yml  requirements.txt
└── recsys.py            # CLI запуска ML-части
```

## DAG `recsys_daily_pipeline` (ежедневно в 3:00)
`collect_data → validate_and_quarantine → train_models → load_to_db`

1. **collect_data** — генерирует 10 пользователей × 20 фильмов (`ratings.csv`, `items.csv`).
2. **validate_and_quarantine** — проверка схемы pandera. Строки вне диапазона (рейтинг не из 1..5) уходят в `/tmp/quarantine`, остальные идут дальше. Неверный тип колонки или пустой датафрейм — задача падает.
3. **train_models** — `recsys.py` через `BashOperator`: обучение, метрики Precision/Recall/NDCG при k = 3, 5, 10 → JSON.
4. **load_to_db** — UPSERT в таблицу `model_metrics` (PK: `run_date, model, metric, k`). За один прогон — 27 строк (3 модели × 3 метрики × 3 значения k).

## Запуск
```bash
cp .env.example .env
docker compose up -d --build
```
Airflow: http://localhost:8080 (admin / admin). Включите DAG `recsys_daily_pipeline` и нажмите Trigger DAG.

Локально (без Docker) ML-часть и тесты:
```bash
pip install -r requirements.txt
pytest
python -c "from pipeline.data import collect; from pipeline.config import load_config; collect(load_config())"
python recsys.py --ratings /tmp/recsys/raw/ratings.csv --items /tmp/recsys/raw/items.csv --out /tmp/recsys/metrics.json
```

## Проверка надёжности (сценарии для скриншотов в `docs/`)
Сбои включаются переменными в `.env`; после правки выполните `docker compose up -d` и перезапустите DAG.

| Скриншот | Что сделать | Ожидаемый результат |
|---|---|---|
| `1_success.jpg` | `FAULT=none` | все 4 задачи зелёные |
| `2_validation_error.jpg` | `FAULT=bad_types` | падает `validate_and_quarantine` (строки вместо чисел) |
| `3_network_fail.jpg` | `METRICS_DB_HOST=wrong-host` | `load_to_db` → `up_for_retry` |
| `3_retries.jpg` | `EXECUTION_TIMEOUT_SEC=1` | принудительная остановка и 3 ретрая |
| `4_db_before_after.jpg` | запустить DAG дважды, выполнить `docker compose exec postgres psql -U airflow -d recsys -c "SELECT count(*) FROM model_metrics;"` до и после | число строк не меняется (27 для одной `run_date`) |
| `5_empty_data.jpg` | `FAULT=empty` | пайплайн падает на валидации |
| (бонус) карантин | `FAULT=bad_range` | пайплайн зелёный, битые строки в `/tmp/quarantine` |

## Надёжность и идемпотентность
- **UPSERT**: `ON CONFLICT (run_date, model, metric, k) DO UPDATE` — повторный запуск перезаписывает значения, дубликатов нет.
- **Ретраи**: `retries=3`, т.е. после первой неудачи Airflow делает ещё 3 попытки с паузой 30 с.
- **Карантин**: невалидные строки изолируются, пайплайн не роняется целиком.
- **Транзакция** при загрузке: частично записанных метрик не бывает.

## Ограничения
1. Данные синтетические (в реальном проекте — S3/API/FTP).
2. Модели написаны на numpy вместо `scikit-surprise`/`implicit`, чтобы сборка образа была быстрой и стабильной; на 10×20 метрики шумные, выводы о качестве моделей делать нельзя.
3. Алерты (Telegram/email) не настроены, мониторинг — через веб-интерфейс Airflow.
4. `LocalExecutor`; для больших объёмов нужен `CeleryExecutor` + Redis.
