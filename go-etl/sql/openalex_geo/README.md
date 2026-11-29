# openalex_geo: DDL, права и запуск

Целевая база — отдельная `openalex_geo` 

Полный выпуск Works и Topics
записывается в пустую `openalex_geo`.

## Переменные окружения

Пароли в репозитории не хранятся. На хосте VPS задать:

```bash
export CLICKHOUSE_ETL_WRITER_GEO_PASSWORD='...'
export CLICKHOUSE_GO_WRITER_GEO_PASSWORD='...'
export CLICKHOUSE_PYTHON_WRITER_GEO_PASSWORD='...'
export CLICKHOUSE_REPORT_READER_GEO_PASSWORD='...'
```

## Применение DDL и грантов

```bash
bash go-etl/sql/openalex_geo/apply-openalex-geo.sh
```

Скрипт подставляет пароли из окружения в `openalex_geo.sql.tmpl`, создаёт базу,
таблицы, пользователей, профиль `pipeline_geo_single_session` и гранты. Все
ссылки на объекты в шаблоне указывают на `openalex_geo`.

Проверить `clickhouse-client` можно через `CLICKHOUSE_CLIENT=/path/to/client`.

## Пользователи

| Пользователь | Назначение | Права |
|---|---|---|
| `etl_writer_geo` | Go-запись корпуса | `SELECT(work_id)`, `INSERT`, `ALTER DELETE` на `works`; `INSERT` в `dim_topics`; `SELECT/INSERT` в `etl_checkpoints` |
| `pipeline_writer_geo` + Go-пароль | управление загрузкой | `SELECT/INSERT` в `pipeline_state`; `TRUNCATE works`, `dim_topics`, `etl_checkpoints` |
| `pipeline_writer_geo` + Python-пароль | аналитика | `SELECT works`, `dim_topics`, `pipeline_state`; `SELECT/INSERT/TRUNCATE` кэшей, включая `cache_geography` |
| `report_reader_geo` | чтение отчёта | `SELECT` на `pipeline_state` и таблицы кэша |

Оба способа входа `pipeline_writer_geo` используют один профиль
`pipeline_geo_single_session` с `max_sessions_for_user=1`, поэтому Go и Python
делят один управляющий слот.

## Проверка после применения

```bash
clickhouse-client --query "SHOW TABLES FROM openalex_geo"
clickhouse-client --query "SHOW CREATE USER pipeline_writer_geo"
clickhouse-client --query "SELECT * FROM openalex_geo.pipeline_state ORDER BY state_revision DESC LIMIT 1"
```

Ожидается начальная строка `idle`, `load_phase=none`, `data_version=0`.
Проверить, что Python-пароль читает `works`/`dim_topics`/`cache_geography`, а
Go-пароль не читает `works`/`dim_topics`, но читает `pipeline_state`.

## Запуск полного импорта

После согласования даты снимка и подтверждения базы:

```bash
cd go-etl
export CLICKHOUSE_ETL_WRITER_GEO_PASSWORD='...'
export CLICKHOUSE_GO_WRITER_GEO_PASSWORD='...'
export CLICKHOUSE_PYTHON_WRITER_GEO_PASSWORD='...'

go run ./cmd/etl ingest \
  --config config/app.vps.geo.toml \
  --source s3 \
  --workers 4 \
  --batch-size 10000
```

Без `--max-files`, `--max-records`, `--from-date` и без отдельного шарда.
Один снимок Works+Topics, полный выпуск, публикация в `openalex_geo.pipeline_state`.
После завершения проверить состояние, `data_version`, число CS-работ и тем,
`geography_processed`, работы со странами/организациями и
`mismatched_arrays=0`:

```bash
clickhouse-client --multiquery --queries-file go-etl/sql/openalex_geo/acceptance.sql
```

## Python

Скопировать `py-analysis/config/app.geo.toml` в рабочий
`py-analysis/config/app.toml` и задать те же четыре переменные окружения.
Конфиг указывает `database = "openalex_geo"`, порт `9440`, `secure = true`.
Python-разработчик пересчитывает задачи 4–6 и проверяет HTML после получения
даты снимка, `data_version` и подтверждения `idle`.
