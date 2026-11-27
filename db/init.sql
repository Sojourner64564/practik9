-- База airflow Postgres создаёт сам (имя совпадает с POSTGRES_USER).
-- recsys создаём только если её ещё нет. CREATE DATABASE нельзя вызывать
-- внутри DO-блока/функции, поэтому используется \gexec (команда psql).
SELECT 'CREATE DATABASE recsys'
WHERE NOT EXISTS (SELECT FROM pg_database WHERE datname = 'recsys')\gexec
