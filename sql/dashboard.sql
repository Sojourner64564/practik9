-- Запросы для «дашборда» поверх PostgreSQL (БД recsys)

-- 1. Последние прогоны: статус, rows_in/rows_out, длительность по задачам
SELECT run_date, task, status, rows_in, rows_out, duration_sec
FROM pipeline_runs
ORDER BY run_date DESC, task;

-- 2. Лучшая модель по NDCG@10 за каждый день
SELECT DISTINCT ON (run_date) run_date, model, value AS ndcg_10
FROM model_metrics
WHERE metric = 'ndcg' AND k = 10
ORDER BY run_date, value DESC;

-- 3. Динамика метрик моделей
SELECT run_date, model, metric, k, round(value::numeric, 4) AS value
FROM model_metrics
WHERE k = 5
ORDER BY run_date, model, metric;

-- 4. Идемпотентность: строк на каждую дату (должно быть 27)
SELECT run_date, count(*) FROM model_metrics GROUP BY run_date ORDER BY run_date;
