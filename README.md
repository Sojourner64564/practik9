# Практика 9: End-to-End пайплайн рекомендательной системы

Сквозной (end-to-end) пайплайн обработки данных и машинного обучения, упакованный в Docker Compose и оркестрируемый Apache Airflow. В качестве бизнес-логики используется рекомендательная система из Практик 7–8 (SVD, ALS, Content-based). Пайплайн симулирует ежедневный цикл: **сбор данных → очистка и валидация → обогащение → обучение моделей → загрузка в PostgreSQL → отчёт**, при этом он наблюдаем (структурированные логи, метрики задач), устойчив к сбоям (ретраи, карантин, алерты) и идемпотентен (повторный запуск не плодит дубликатов).

## Содержание

1. [Что делает проект](#что-делает-проект)
2. [Архитектура](#архитектура)
3. [Структура репозитория](#структура-репозитория)
4. [Быстрый старт](#быстрый-старт)
5. [Конфигурация](#конфигурация)
6. [Данные и контракты](#данные-и-контракты)
7. [Задачи DAG](#задачи-dag)
8. [Модели и оценка качества](#модели-и-оценка-качества)
9. [Наблюдаемость: логи, метрики, алерты, отчёт](#наблюдаемость-логи-метрики-алерты-отчёт)
10. [База данных](#база-данных)
11. [Проверка надёжности (сценарии сбоев и скриншоты)](#проверка-надёжности-сценарии-сбоев-и-скриншоты)
12. [Надёжность и идемпотентность](#надёжность-и-идемпотентность)
13. [Тесты](#тесты)
14. [Локальный запуск без Docker](#локальный-запуск-без-docker)
15. [Устранение неполадок](#устранение-неполадок)
16. [Ограничения и возможные улучшения](#ограничения-и-возможные-улучшения)
17. [Соответствие требованиям задания](#соответствие-требованиям-задания)

---

#Дополнение: Файл .env не включен в репозиторий. Включен только .env.example

## Что делает проект

DAG `recsys_daily_pipeline` запускается каждый день в 03:00 (или вручную из интерфейса Airflow) и проходит 6 задач с жёсткими зависимостями. На выходе:

- метрики трёх моделей (Precision@k, Recall@k, NDCG@k при k = 3, 5, 10) в таблице `model_metrics`;
- метрики самого пайплайна (статус, `rows_in`, `rows_out`, длительность каждой задачи) в таблице `pipeline_runs`;
- HTML-отчёт по запуску (`reports/latest.html`) и журнал алертов (`reports/alerts.jsonl`);
- JSON-логи каждой задачи в интерфейсе Airflow.

## Архитектура

```mermaid
flowchart LR
    A[collect_data<br/>сбор] --> B[validate_and_quarantine<br/>очистка + карантин]
    B --> C[enrich_data<br/>обогащение]
    C --> D[train_models<br/>обучение + метрики]
    D --> E[load_to_db<br/>UPSERT в PostgreSQL]
    E --> F[build_report<br/>HTML-отчёт]
    B -. битые строки .-> Q[(/tmp/quarantine)]
    E --> DB[(PostgreSQL<br/>БД recsys)]
    A & B & C & D & E -. алерты при падении .-> AL[reports/alerts.jsonl]
```

Стек: Python 3.11, Apache Airflow 2.9.3 (`LocalExecutor`), PostgreSQL 15, pandas 2.1.4, numpy 1.26.4, pandera 0.20.4, PyYAML, pytest. Все версии зафиксированы в `requirements.txt` и `Dockerfile`.

Принцип разделения ответственности: **DAG описывает только порядок задач**, расписание и ретраи (`dags/daily.py`); вся логика находится в пакете `pipeline/` и тестируется отдельно от Airflow.

## Структура репозитория

```
practice9/
├── dags/
│   └── daily.py              # DAG: порядок задач, расписание, ретраи, колбэки алертов
├── pipeline/                 # бизнес-логика
│   ├── config.py             # чтение config.yaml, пути к каталогам
│   ├── data.py               # синтетические данные, имитация сбоев, split train/test
│   ├── schemas.py            # контракт данных (pandera) и карантин
│   ├── enrich.py             # обогащение: жанры и агрегаты
│   ├── models.py             # SVD, ALS, Content-based (на numpy)
│   ├── evaluate.py           # Precision@k, Recall@k, NDCG@k
│   ├── observability.py      # JSON-логи, rows_in/rows_out/длительность, EmptyResultError
│   ├── alerts.py             # алерты (лог, файл, webhook, Telegram) и колбэки Airflow
│   ├── report.py             # HTML-отчёт и индекс отчётов
│   ├── load.py               # идемпотентная загрузка в PostgreSQL
│   └── tasks.py              # функции задач DAG (с замером метрик)
├── tests/                    # юнит- и сквозные тесты
├── sql/dashboard.sql         # готовые SQL-запросы для дашборда
├── reports/                  # результаты: latest.html, index.html, report_<дата>.html, alerts.jsonl
├── db/init.sql               # создание БД recsys при первой инициализации Postgres
├── docs/                     # скриншоты проверок (см. раздел «Проверка надёжности»)
├── config.yaml               # конфигурация пайплайна
├── .env.example              # шаблон переменных окружения
├── .gitignore
├── docker-compose.yml        # Postgres + Airflow (init, webserver, scheduler)
├── Dockerfile                # образ Airflow с зависимостями проекта
├── requirements.txt          # зафиксированные версии библиотек
├── pytest.ini
├── recsys.py                 # CLI обучения (вызывается задачей train_models)
└── README.md
```

## Быстрый старт

### Требования

Docker и Docker Compose (Docker Desktop на Windows/macOS либо Docker Engine на Linux). Для Linux-команд ниже при необходимости добавляйте `sudo`.

### Шаги

```bash
# 1. Клонирование
git clone https://github.com/vika-krykova/Laboratory-Work.git
cd Laboratory-Work/practice9

# 2. Переменные окружения
cp .env.example .env

# 3. Каталог для отчётов (чтобы контейнер мог писать на хост)
mkdir -p reports && chmod 777 reports

# 4. Сборка и запуск (первая сборка занимает несколько минут)
docker compose up -d --build

# 5. Убедитесь, что всё поднялось
docker compose ps
```

В `docker compose ps` `postgres` должен быть `healthy`, а `airflow-init` завершиться со статусом `exited (0)` (это нормально: он только выполняет миграции и создаёт пользователя).

6. Откройте http://localhost:8080 и войдите: логин `admin`, пароль `admin`.
7. Найдите DAG `recsys_daily_pipeline`, включите переключатель слева и нажмите **Trigger DAG** (кнопка ▶).
8. Дождитесь, пока все 6 задач станут зелёными (вкладка Graph).
9. Посмотрите результаты:

```bash
# метрики моделей в БД (ожидается 27 строк на один запуск)
docker compose exec postgres psql -U airflow -d recsys -c "SELECT count(*) FROM model_metrics;"

# метрики самих задач
docker compose exec postgres psql -U airflow -d recsys -c "SELECT * FROM pipeline_runs ORDER BY run_date, task;"
```

И откройте в браузере `reports/latest.html`.

### Остановка

```bash
docker compose down        # остановить, данные БД сохраняются
docker compose down -v     # остановить и удалить данные (БД и логи Airflow)
```

## Конфигурация

### `config.yaml`

| Параметр | По умолчанию | Назначение |
|---|---|---|
| `data.n_users`, `data.n_items` | 10, 20 | размер синтетического набора |
| `data.density` | 0.6 | доля заполненных оценок в матрице |
| `data.seed` | 42 | seed генератора (данные воспроизводимы) |
| `data.data_dir` | `/tmp/recsys` | рабочие файлы пайплайна (`raw/`, `clean/`, `enriched/`, `metrics/`, `stats/`) |
| `data.quarantine_dir` | `/tmp/quarantine` | куда попадают битые строки |
| `models.svd.n_factors` | 4 | число латентных факторов SVD |
| `models.als.*` | 4 / 15 / 0.1 / 10.0 | `n_factors`, `iterations`, `reg`, `alpha` |
| `evaluation.ks` | `[3, 5, 10]` | значения k для метрик |
| `evaluation.test_frac` | 0.25 | доля оценок пользователя в тесте |
| `evaluation.relevant_threshold` | 4.0 | рейтинг, начиная с которого фильм считается релевантным |
| `reports.dir` | `reports` | каталог отчётов (в Docker переопределяется `REPORTS_DIR`) |
| `alerts.min_rows` | 1 | меньше строк на выходе этапа = «пустой результат» → падение и алерт |
| `alerts.max_quarantine_share` | 0.02 | доля карантина выше порога → предупреждение `high_quarantine_rate` |

Путь к другому конфигу можно задать переменной `RECSYS_CONFIG`.

### `.env`

| Переменная | По умолчанию | Назначение |
|---|---|---|
| `POSTGRES_USER`, `POSTGRES_PASSWORD` | `airflow` | учётные данные Postgres (и для БД Airflow, и для БД `recsys`) |
| `FAULT` | `none` | имитация сбоя источника: `none`, `bad_range`, `bad_types`, `missing_column`, `empty` |
| `METRICS_DB_HOST` | `postgres` | хост БД метрик; неверное значение имитирует сбой сети |
| `EXECUTION_TIMEOUT_SEC` | `600` | таймаут каждой задачи; значение `1` имитирует таймаут |
| `RETRY_DELAY_SEC` | `30` | пауза между ретраями |
| `ALERT_WEBHOOK_URL` | пусто | необязательно: webhook Slack/Mattermost для алертов |
| `TELEGRAM_BOT_TOKEN`, `TELEGRAM_CHAT_ID` | пусто | необязательно: отправка алертов в Telegram |
| `AIRFLOW_SECRET_KEY` | задан в compose | единый secret key (нужен, чтобы логи задач открывались в интерфейсе) |

Файл `.env` содержит пароли и не должен попадать в репозиторий (он указан в `.gitignore`). После любого изменения `.env` выполните `docker compose up -d`, чтобы контейнеры подхватили новые значения.

## Данные и контракты

Данные синтетические: на этапе сбора генерируются оценки со скрытой структурой (предпочтения пользователей по жанрам), чтобы моделям было что выучить. При параметрах по умолчанию получается 119 оценок.

**`ratings.csv`**: оценки

| Колонка | Тип | Ограничение (pandera) |
|---|---|---|
| `user_id` | int | ≥ 0 |
| `item_id` | int | ≥ 0 |
| `rating` | float | от 1.0 до 5.0 |
| `timestamp` | int | > 0 |

**`items.csv`**: каталог фильмов: `item_id`, `genres` (жанры через `|`, например `drama|comedy`; жанры: action, comedy, drama, scifi, romance, thriller).

**Обогащённые данные** (`enriched/ratings.csv`) содержат исходные колонки и дополнительно: `genres`, `primary_genre`, `n_genres`, `user_avg_rating`, `user_n_ratings`, `item_avg_rating`, `item_n_ratings`, `is_positive` (рейтинг ≥ 4), `rated_at` (время в ISO-формате).

### Как контракт обрабатывает ошибки

| Проблема в данных | Поведение |
|---|---|
| значения вне диапазона (например, рейтинг 7.5) | строки уходят в карантин `/tmp/quarantine/ratings_bad_<время>.csv`, пайплайн продолжает работу с чистыми строками |
| неверный тип колонки (строка вместо числа) | задача `validate_and_quarantine` падает с `SchemaErrors` |
| отсутствует колонка (например, `rating`) | задача падает с `SchemaErrors` |
| пустой датафрейм | `EmptyResultError` → падение и алерт `empty_result` |
| после карантина не осталось строк | `EmptyResultError` |

## Задачи DAG

Расписание `0 3 * * *`, `catchup=False`, `retries=3` с паузой 30 с, таймаут задачи 600 с (настраивается).

| # | Задача | Что делает | rows_in → rows_out |
|---|---|---|---|
| 1 | `collect_data` | генерирует `ratings.csv` и `items.csv` в `data_dir/raw`; в начале сбрасывает метрики предыдущего запуска той же даты; применяет сбой из `FAULT` | — → число оценок |
| 2 | `validate_and_quarantine` | проверяет схему, отправляет битые строки в карантин, сохраняет чистые в `clean/ratings.csv`; при высокой доле карантина шлёт предупреждение | сырые → чистые |
| 3 | `enrich_data` | присоединяет жанры, считает агрегаты по пользователям и фильмам; контролирует, что число строк не изменилось | чистые → обогащённые |
| 4 | `train_models` | `BashOperator`, запускает `recsys.py`: обучает SVD, ALS, Content-based и считает метрики, результат в `metrics/<дата>.json` | обогащённые → 27 строк метрик |
| 5 | `load_to_db` | идемпотентный UPSERT метрик моделей и метрик предыдущих задач в PostgreSQL одной транзакцией | метрики → загружено |
| 6 | `build_report` | формирует HTML-отчёт и обновляет `index.html` | статистика → 1 отчёт |

Зависимости: `collect_data >> validate_and_quarantine >> enrich_data >> train_models >> load_to_db >> build_report`.

Где лежат файлы внутри контейнера: `/tmp/recsys/{raw,clean,enriched,metrics,stats}`, карантин `/tmp/quarantine`, отчёты `/opt/airflow/reports` (смонтирован в `./reports` на хосте).

## Модели и оценка качества

Модели реализованы на чистом numpy (без компиляции `scikit-surprise` и `implicit`), поэтому образ собирается быстро и стабильно.

| Модель | Идея |
|---|---|
| **SVD** | усечённое SVD матрицы «пользователь × фильм», центрированной по среднему рейтингу пользователя; к восстановленной матрице возвращается среднее |
| **ALS** (implicit) | чередующиеся наименьшие квадраты по схеме Hu–Koren–Volinsky: предпочтение = рейтинг ≥ 4, уверенность = 1 + alpha · рейтинг |
| **Content-based** | профиль пользователя = сумма жанровых векторов фильмов с весами (рейтинг − средний рейтинг пользователя); оценка = косинусная близость профиля и фильма |

Все модели не рекомендуют уже просмотренные фильмы; для неизвестного пользователя (cold start) возвращаются популярные.

**Протокол оценки.** Для каждого пользователя примерно 25% оценок (минимум одна, при этом хотя бы одна остаётся в обучении) уходит в тест. Релевантными считаются тестовые фильмы с рейтингом ≥ 4. Метрики усредняются по пользователям, у которых есть релевантные фильмы:

- **Precision@k**: доля релевантных среди первых k рекомендаций;
- **Recall@k**: доля найденных релевантных от всех релевантных;
- **NDCG@k**: качество ранжирования с учётом позиции.

Итог: 3 модели × 3 метрики × 3 значения k = **27 строк** на один запуск. На 10 пользователях и 20 фильмах тестовая выборка крошечная, поэтому метрики шумные и не говорят о реальном качестве моделей (например, у ALS на таких данных нередки нули): цель проекта — демонстрация пайплайна, а не подбор модели.

## Наблюдаемость: логи, метрики, алерты, отчёт

### Структурированные логи

Каждая задача пишет события в stdout в формате JSON, по одной строке; они видны в Airflow (задача → **Logs**). Пример:

```json
{"ts": "2026-11-27T05:35:33.271+00:00", "level": "INFO", "event": "task_end", "run_date": "2026-11-27", "task": "validate_and_quarantine", "status": "success", "rows_in": 119, "rows_out": 116, "duration_sec": 0.004, "error": null, "quarantined": 3}
```

| Событие | Когда |
|---|---|
| `task_start`, `task_end` | начало и конец задачи (в `task_end` есть статус, `rows_in`, `rows_out`, `duration_sec`, текст ошибки) |
| `task_retry` | задача упала и уходит на повтор (WARNING) |
| `alert` | сработал алерт |
| `model_evaluated`, `metrics_saved` | обучение и сохранение метрик |
| `db_loaded`, `report_built` | загрузка в БД и построение отчёта |

### Метрики задач

Для каждой задачи фиксируются `status`, `rows_in`, `rows_out`, `duration_sec`, `error`, а также специфичные поля (`quarantined`, `unmatched_items`, `table_total`). Они пишутся в `task_end`, в файл `data_dir/stats/<дата>.jsonl` (оттуда их берут отчёт и загрузка в БД) и в таблицу `pipeline_runs`.

### Алерты

| Тип (`kind`) | Уровень | Когда срабатывает |
|---|---|---|
| `task_failed` | ERROR | задача упала после исчерпания всех ретраев (включая таймаут и недоступность БД) |
| `empty_result` | ERROR | этап вернул пустой результат (`EmptyResultError`) |
| `high_quarantine_rate` | WARNING | доля карантина выше `alerts.max_quarantine_share`; пайплайн при этом не падает |

Каждый алерт: пишется в JSON-лог, добавляется в `reports/alerts.jsonl` и (если заданы переменные) отправляется в webhook и/или Telegram. Сбой доставки внешнего алерта не роняет пайплайн. Алерт о падении приходит **после** всех ретраев: при 3 повторах с паузой 30 с это около 2 минут (для демонстраций можно поставить `RETRY_DELAY_SEC=5`).

### Отчёт (дашборд)

После каждого запуска создаются `reports/report_<дата>.html`, `reports/latest.html` и `reports/index.html` (список всех отчётов). Отчёт содержит статус прогона (успешно / с ошибкой / не завершён), таблицу задач с `rows_in`, `rows_out` и длительностью, число строк в карантине, метрики моделей (лучшее значение в колонке выделено) и алерты запуска. Отчёт строится и для упавшего прогона: его формирует колбэк алерта.

Для SQL-дашборда есть готовые запросы в `sql/dashboard.sql` (последние прогоны, лучшая модель по дням, динамика метрик, проверка числа строк).

## База данных

Две базы в одном контейнере Postgres: `airflow` (служебная, метаданные Airflow) и `recsys` (создаётся скриптом `db/init.sql` при **первой** инициализации тома). Таблицы в `recsys` создаются автоматически при первой загрузке:

```sql
model_metrics (run_date DATE, model TEXT, metric TEXT, k INT, value DOUBLE PRECISION,
               loaded_at TIMESTAMP, PRIMARY KEY (run_date, model, metric, k))

pipeline_runs (run_date DATE, task TEXT, status TEXT, rows_in INT, rows_out INT,
               duration_sec DOUBLE PRECISION, error TEXT, loaded_at TIMESTAMP,
               PRIMARY KEY (run_date, task))
```

Метрики самих задач `load_to_db` и `build_report` в `pipeline_runs` не попадают (они завершаются позже записи), но видны в логах Airflow и в отчёте.

Подключение к БД с хоста:

```bash
docker compose exec postgres psql -U airflow -d recsys
```

## Проверка надёжности (сценарии сбоев и скриншоты)

> Скриншоты не входят в архив проекта. Сделайте их по инструкциям ниже и сохраните в папку `docs/` под указанными именами.

### Общий порядок

Для каждого сценария меняйте **одну** переменную в `.env`, примените изменение и запустите DAG:

```bash
sed -i 's/^FAULT=.*/FAULT=missing_column/' .env
docker compose up -d
```

Затем в Airflow нажмите Trigger. После снимка верните значения по умолчанию:

```bash
sed -i 's/^FAULT=.*/FAULT=none/; s/^METRICS_DB_HOST=.*/METRICS_DB_HOST=postgres/; s/^EXECUTION_TIMEOUT_SEC=.*/EXECUTION_TIMEOUT_SEC=600/' .env
docker compose up -d
```

### Сценарии

| Файл | Сценарий | Настройка | Ожидаемый результат |
|---|---|---|---|
| `1_success.jpg` | Успешный прогон | `FAULT=none` | 6 зелёных задач в Graph; `latest.html` со статусом «Прогон выполнен успешно» |
| `2_validation_error.jpg` | Ошибка схемы | `FAULT=missing_column` (или `bad_types`) | падает `validate_and_quarantine` (в логе `SchemaErrors`), следующие задачи `upstream_failed`, алерт `task_failed` |
| `3_network_fail.jpg` | Недоступная БД | `METRICS_DB_HOST=wrong-host` | `load_to_db` уходит в `up_for_retry` (жёлтая), после ретраев алерт `task_failed` с `OperationalError` |
| `3_retries.jpg` | Таймаут и ретраи | `EXECUTION_TIMEOUT_SEC=1` | `train_models` останавливается по таймауту и уходит в ретраи (жёлтая); в логе `AirflowTaskTimeout`; итог: 4 попытки и красная задача |
| `4_db_before_after.jpg` | Идемпотентность | см. ниже | число строк в `model_metrics` до и после повторного запуска одинаково (27) |
| `5_empty_data.jpg` | Пустой вход | `FAULT=empty` | падает `validate_and_quarantine` с `EmptyResultError`, алерт `empty_result`, данные в БД не затронуты |
| `6_quarantine.jpg` | Карантин (бонус) | `FAULT=bad_range` | пайплайн зелёный, 3 строки в карантине, в отчёте «Строк в карантине: 3», предупреждение `high_quarantine_rate` |
| `7_report.jpg` | Отчёт | открыть `reports/latest.html` | таблица задач, метрики моделей, алерты |

Для сценария с таймаутом удобно оставить `RETRY_DELAY_SEC=30`, чтобы жёлтый статус держался дольше и успели сделать снимок; для остальных можно `RETRY_DELAY_SEC=5`.

### Идемпотентность (`4_db_before_after.jpg`)

```bash
# 1. очистить таблицы
docker compose exec postgres psql -U airflow -d recsys -c "TRUNCATE model_metrics, pipeline_runs;"

# 2. запустить DAG (Trigger), дождаться 6 зелёных задач, затем «до»:
docker compose exec postgres psql -U airflow -d recsys -c "SELECT count(*) FROM model_metrics;"      # 27

# 3. запустить DAG ещё раз (в тот же день), дождаться зелёных задач, затем «после»:
docker compose exec postgres psql -U airflow -d recsys -c "SELECT count(*) FROM model_metrics;"      # снова 27
```

Оба вывода должны быть на одном снимке терминала. Если «после» получилось 54, значит второй запуск пришёл с другой датой (например, через полночь по UTC); проверьте `SELECT run_date, count(*) FROM model_metrics GROUP BY run_date;`: разные даты хранятся отдельно, это не ошибка.

### Как посмотреть результат сбоев

```bash
tail -n 5 reports/alerts.jsonl                                       # алерты
docker compose exec airflow-scheduler ls /tmp/quarantine             # файлы карантина
```

Подробности по задаче: Airflow → задача → **Logs**.

### Особенности работы отчёта и алертов

- Алерты в отчёте выбираются **по дате запуска**, поэтому несколько ручных запусков за один день накапливают алерты в одном отчёте. Чтобы получить «чистый» отчёт для скриншота, очистите журнал перед запуском: `: > reports/alerts.jsonl`.
- Сообщение об ошибке схемы (`SchemaErrors`) от pandera многострочное и попадает в алерт целиком.

## Надёжность и идемпотентность

1. **Идемпотентность (UPSERT).** В `pipeline/load.py` используется `INSERT ... ON CONFLICT DO UPDATE` по первичным ключам обеих таблиц: повторный запуск за ту же дату перезаписывает значения, число строк не растёт.
2. **Транзакция.** Метрики моделей и метрики задач пишутся одной транзакцией: частично записанных данных не бывает.
3. **Ретраи.** `retries=3`: после первой неудачи Airflow делает ещё 3 попытки с паузой 30 с (переживает временные сбои сети и БД).
4. **Таймаут.** `execution_timeout` не даёт зависшей задаче блокировать пайплайн.
5. **Карантин.** Некорректные строки не роняют пайплайн: они изолируются в отдельную папку для анализа.
6. **Пустота — это ошибка.** Пустой вход или результат этапа приводит к падению и алерту, а не к «успешной» обработке пустоты.
7. **Чистый старт прогона.** `collect_data` сбрасывает метрики прошлого запуска этой даты, поэтому отчёт не показывает устаревшие данные.

## Тесты

```bash
pip install -r requirements.txt
pytest
```

26 тестов (проверка без Airflow и без БД):

| Файл | Что проверяет |
|---|---|
| `test_metrics.py` | Precision/Recall/NDCG на ручных примерах |
| `test_pipeline.py` | генерацию данных, split, все три модели, полный прогон обучения, карантин, пустой вход, неверные типы, разворачивание метрик для БД |
| `test_enrich.py` | сохранение числа строк, новые признаки, неизвестные фильмы |
| `test_observability.py` | JSON-логи, замер задач (успех и ошибка), проверка на пустоту |
| `test_alerts.py` | запись алертов, различение `empty_result` и `task_failed`, построение отчёта при падении |
| `test_e2e.py` | сквозной прогон сбор → очистка → обогащение → обучение → отчёт, согласованность `rows_in`/`rows_out` между задачами, сценарии `bad_range`, `empty`, `bad_types`, `missing_column` |

## Локальный запуск без Docker

Нужен Python 3.10+. Airflow и БД не используются: запускается ML-часть и подготовка данных.

```bash
python -m venv .venv
source .venv/bin/activate          # Windows: .venv\Scripts\activate
pip install -r requirements.txt

# сгенерировать данные
python -c "from pipeline.data import collect; from pipeline.config import load_config; print(collect(load_config()))"

# обучить модели и сохранить метрики
python recsys.py --ratings /tmp/recsys/raw/ratings.csv --items /tmp/recsys/raw/items.csv --out metrics.json
```

На Windows путь `/tmp/recsys` превращается в `<диск>:\tmp\recsys`. Чтобы файлы создавались внутри проекта, укажите в `config.yaml` относительные пути (`data_dir: ./tmp/recsys`, `quarantine_dir: ./tmp/quarantine`) и используйте их же в командах. Для Docker оставьте значения по умолчанию.

## Устранение неполадок

| Симптом | Причина и решение |
|---|---|
| `postgres` не стартует, ошибка при `docker compose up` | нет файла `.env` (файлы с точкой в начале часто не копируются): `cp .env.example .env`, затем `docker compose down -v && docker compose up -d --build` |
| `database "recsys" does not exist` | скрипт `db/init.sql` выполняется только на пустом томе. Создайте базу вручную: `docker compose exec postgres psql -U airflow -d postgres -c "CREATE DATABASE recsys;"` либо выполните `docker compose down -v` и поднимите заново |
| `relation "model_metrics" does not exist` | таблица создаётся при первой успешной загрузке: DAG ещё не доходил до `load_to_db` или упал раньше, проверьте граф и логи |
| в логах задач `403 FORBIDDEN` и «Could not read served logs» | у компонентов Airflow разные secret key: в `docker-compose.yml` должны быть `AIRFLOW__WEBSERVER__SECRET_KEY` и общий том `airflow-logs`; затем `docker compose up -d` |
| отчёта нет в `reports/` на хосте | каталог недоступен для записи из контейнера, и отчёт пишется в запасное место `/tmp/recsys/reports` внутри контейнера. Исправление: `chmod 777 reports`, перезапустить DAG. Забрать уже созданный отчёт: `docker compose cp airflow-scheduler:/tmp/recsys/reports/. ./reports/` |
| DAG не виден в интерфейсе | подождите 30–60 с; ошибки импорта: `docker compose exec airflow-scheduler airflow dags list-import-errors` |
| порт 8080 занят | в `docker-compose.yml` замените `"8080:8080"` на `"8081:8080"` |
| после изменения `.env` ничего не изменилось | выполните `docker compose up -d`: контейнеры читают переменные только при создании; затем запустите DAG заново (старый зелёный запуск в графе не обновляется) |
| сбой не воспроизводится (например, `FAULT=missing_column`) | проверьте значение внутри контейнера: `docker compose exec airflow-scheduler printenv FAULT` |

## Ограничения и возможные улучшения

1. **Синтетические данные.** На этапе `collect_data` генерируется 10 пользователей × 20 фильмов, чтобы показать работу пайплайна без загрузки тяжёлых датасетов. В реальном проекте здесь был бы источник (S3, API, FTP), а `rows_in` сбора отражал бы объём в источнике.
2. **Простые модели на numpy.** Вместо `scikit-surprise` и `implicit` (проще сборка); на таких объёмах метрики шумные.
3. **Внешние алерты опциональны.** Webhook и Telegram работают только при заданных переменных окружения; по умолчанию алерты видны в логах, `reports/alerts.jsonl` и отчёте.
4. **Параметр `models.content.min_rating_weight`** присутствует в `config.yaml`, но в текущем коде не используется (зарезервирован).
5. **`LocalExecutor`.** Для больших объёмов потребовался бы `CeleryExecutor` с Redis и отдельными воркерами.
6. **Отчёты и стейт задач** хранятся в файлах; для продакшена стоило бы вынести их в объектное хранилище, а метрики задач `load_to_db` и `build_report` записывать в БД отдельным шагом.
7. **Мониторинг** не заменяет полноценный стек (Prometheus + Grafana): отчёт и SQL-запросы покрывают потребности учебного проекта.

## Соответствие требованиям задания

| Требование | Где реализовано |
|---|---|
| Пайплайн из минимум 4 задач: сбор → очистка → обогащение → загрузка → отчёт | DAG из 6 задач, `dags/daily.py`, `pipeline/tasks.py` |
| Расписание | `schedule="0 3 * * *"` |
| Retries | `retries=3`, `retry_delay` настраивается |
| Структурированные логи | JSON-события, `pipeline/observability.py` |
| Метрики `rows_in`/`rows_out` и длительность | `track_task` в каждой задаче, таблица `pipeline_runs`, отчёт |
| Алерт при падении или пустом результате | `pipeline/alerts.py`: `task_failed`, `empty_result`, `high_quarantine_rate` |
| Дашборд или отчёт | `reports/latest.html`, `reports/index.html`, `sql/dashboard.sql` |
| Идемпотентность | UPSERT (`ON CONFLICT DO UPDATE`) в `pipeline/load.py` |
| Контракты данных и карантин | `pipeline/schemas.py` (pandera) |
| Воспроизводимость | Docker Compose, зафиксированные версии, `.env.example`, тесты |