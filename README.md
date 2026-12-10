# ДЗ2 — Airflow, инкрементальная загрузка и SCD2

Пайплайн хранит актуальный каталог товаров и историю изменений. ДЗ1 есть, но не завершено, поэтому для ДЗ2 сделан самостоятельный небольшой пайплайн, как разрешено условием.

Источник — синтетические JSON-пакеты в [sample_data](sample_data): создание товаров, изменение цены, событие с опозданием и удаление. Все цены в RUB; внешние API и персональные данные не используются.

## Запуск

Нужны Docker с Linux containers, Compose v2, Python ≥ 3.10 и 4–8 ГБ RAM для Docker. Выполнить из `de2`:

```sh
python scripts/setup_env.py
docker compose build
docker compose up -d
python scripts/demo.py --output evidence/local/my-run
```

Airflow: **http://localhost:8082**. Логин и пароль — `AIRFLOW_ADMIN_USER` и `AIRFLOW_ADMIN_PASSWORD` в созданном `.env`. Подключения передаются через environment; `.env`, кэши и Docker volumes не входят в Git. Образец настроек: [.env.example](.env.example).

`demo.py` через scheduler выполняет `batch_001 → batch_002 → batch_002 → batch_bad`, ждёт завершения и сохраняет логи и снимки. Для следующего прогона укажите новую папку `--output`. Последний запуск должен завершиться с `failed`.

Параметр DAG — `batch_id`, имя файла без `.json` (по умолчанию `batch_001`). Отдельный запуск:

```sh
docker compose exec -T airflow-scheduler python /opt/airflow/de2/scripts/trigger.py batch_001
```

Остановка с сохранением данных: `docker compose down`. Для воспроизведения начальных counts нужна пустая БД: `docker compose down --volumes` **удаляет данные проекта**. Повтор на заполненной БД безопасен, но первый пакет уже не уменьшит число накопленных событий.

Версии: Airflow 2.11.0 / Python 3.11, PostgreSQL 16.6, dbt-core 1.9.10, dbt-postgres 1.9.1. Зависимости закреплены в `requirements.lock`, dbt установлен в отдельном venv.

## DAG и слои

[DAG](dags/product_pipeline.py): `de2_product_pipeline`, ручной запуск, `catchup=False`, один активный запуск. Технические ошибки: 2 повтора через 10 секунд; ошибка качества сразу завершает задачу с `failed`.

```mermaid
flowchart LR
    init_storage --> ingest_raw --> validate_raw --> dbt_build --> update_scd2 --> validate_warehouse --> mark_processed
```

Движение данных: **JSON → raw.product_events → dbt → ods.product_events → ods.products_history → ods.products_current**. Raw сохраняет исходные значения; ODS — очищенные и типизированные данные. Витрин нет.

| Объект | Поля и типы | Ключ / гранулярность | Обновление |
|---|---|---|---|
| `raw.product_events` | `batch_id text`, `row_number integer`, `payload jsonb`, `ingested_at timestamptz` | PK `(batch_id,row_number)`; строка исходного пакета | Добавление новых пакетов |
| `ods.product_events` | `event_id text`, `product_id bigint`, `event_at timestamptz`, `operation/name/category/batch_id text`, `price numeric(12,2)` | PK `event_id`, UNIQUE `(product_id,event_at)`; одно событие | Только новые `event_id` |
| `ods.products_history` | `product_id bigint`, `valid_from/valid_to timestamptz`, `is_current/is_deleted boolean`, `name/category/source_event_id text`, `price numeric(12,2)` | PK `(product_id,valid_from)`; версия товара | Пересчёт затронутых товаров |
| `ods.products_current` | `product_id bigint`, `name/category/source_event_id text`, `price numeric(12,2)`, `valid_from timestamptz` | `product_id`; действующий товар | View текущих неудалённых версий |
| `meta.batches` | `batch_id/status text`, `sha256 char(64)`, `row_count integer`, `received_at/processed_at timestamptz` | PK `batch_id`; пакет | `raw → processed` после всех проверок |

Полный DDL и внешние ключи: [001_schema.sql](sql/001_schema.sql). `meta` — технический журнал прогресса.

## Инкремент, dbt и история

- Граница отбора — конкретный `batch_id`. SHA-256 фиксирует байты входного файла; изменение принятого пакета отклоняется. Повтор не добавляет строки raw. LF закреплён в `.gitattributes`.
- dbt: `source('raw','product_events') → ref('stg_product_events') → product_events`. Staging — `ephemeral`: очистка пробелов, приведение категории к нижнему регистру, типизация. ODS — `incremental`, `unique_key='event_id'`, стратегия `delete+insert`; anti-join исключает уже принятые события. `dbt build` и тесты выполняются задачей DAG.
- Прогресс — `meta.batches.status/processed_at`; принятые события определяются по `ods.product_events.event_id`. Изменение товара приходит новым событием. Изменение содержимого существующего `event_id` и неоднозначное время двух событий товара отклоняются.
- SCD2: бизнес-ключ `product_id`, время истории — `event_at` в UTC, интервалы `[valid_from,valid_to)`. Текущая версия: `valid_to=NULL`, `is_current=true`. [SQL](sql/002_scd2.sql) транзакционно пересчитывает только затронутые товары, объединяя подряд одинаковые состояния.
- Ограничения по времени поступления нет: опоздавшее событие вставляется в историю по бизнес-времени. `delete` закрывает прежнюю версию и создаёт текущую с `is_deleted=true`; товар исключается из `products_current`. События источника неизменяемы, коррекции их содержимого не поддерживаются.

После второго пакета у товара **101** получены версии цены:

| Цена | valid_from UTC | valid_to UTC | is_current |
|---|---|---|---|
| 5000.00 | 2026-01-01 09:00 | 2026-01-02 10:00 | false |
| 4700.00 | 2026-01-02 10:00 | 2026-01-03 10:00 | false |
| 4500.00 | 2026-01-03 10:00 | NULL | true |

Событие от 2 января доставлено после события от 3 января. Товар **102** удалён с `2026-01-03 11:00 UTC`. Повтор пакета сохраняет историю без новых версий.

## Качество и результаты

При каждом запуске проверяются уникальность ключей, обязательные поля, положительный `product_id`, цена от 0 до 9 999 999 999.99 с точностью до копейки, дата с timezone, категории `electronics/home/stationery` и операции `upsert/delete`. Все атрибуты обязательны, включая события удаления.

В DAG выполняются Python-проверки, 10 dbt tests и [8 SQL-проверок](sql/003_quality.sql), в том числе ровно одна текущая версия и отсутствие пересечений интервалов SCD2.

`batch_bad` содержит дубль ключа, пустое имя, отрицательную цену и неверную категорию. `validate_raw` получает `failed`, зависимые задачи — `upstream_failed`. Две плохие строки остаются в raw со статусом пакета `raw`; в ODS — **0** строк этого пакета. Отдельного карантина нет.

Результаты реальных запусков на пустой БД:

| Вход (`batch_id`) | Статус | raw | ODS events / уникальные ключи | SCD2 | Действующие товары |
|---|---|---:|---:|---:|---:|
| `batch_001` | success | 3 | 3 / 3 | 3 | 3 |
| `batch_002` | success | 7 | 7 / 7 | 7 | 3 |
| `batch_002`, повтор | success | 7 | 7 / 7 | 7 | 3 |
| `batch_bad` | failed, ожидаемо | 9 | 7 / 7 | 7 | 3 |

`demo.py` проверяет полное совпадение строк и контрольных сумм до/после повтора, отсутствие изменений ODS от плохого пакета, версии цены и удаление товара.

Подтверждения в [evidence/demo](evidence/demo): [сводка с run_id](evidence/demo/summary.json), [граф DAG из Airflow](evidence/demo/dag_graph.mmd), [dbt и успешные тесты](evidence/demo/02_increment_dbt_build_try1.log), снимки [до](evidence/demo/02_increment_snapshot.json) / [после повтора](evidence/demo/03_replay_snapshot.json), [ошибка качества](evidence/demo/04_bad_validate_raw_try1.log). В [verification.json](evidence/verification.json) — 7 unit tests, проверка импорта DAG и сборки.

## Чтение данных и проверки

Открыть SQL-консоль:

```sh
docker compose exec warehouse psql -U warehouse -d warehouse
```

```sql
SELECT * FROM raw.product_events ORDER BY batch_id, row_number;
SELECT * FROM ods.product_events ORDER BY event_id;
SELECT * FROM ods.products_history ORDER BY product_id, valid_from;
SELECT * FROM ods.products_current ORDER BY product_id;
SELECT batch_id, sha256, row_count, status FROM meta.batches ORDER BY batch_id;
SELECT count(*) AS rows, count(DISTINCT event_id) AS unique_keys FROM ods.product_events;
```

Выход из SQL-консоли: `\q`. Полный снимок с проверками и отдельные тесты:

```sh
docker compose exec -T airflow-scheduler python -m src.inspect
docker compose exec -T airflow-scheduler python -m unittest discover -s /opt/airflow/de2/tests -v
```

Для сдачи: публичный GitHub-репозиторий с содержимым `de2` и тег **`hw2-v3`** в peer-reviewer.pro.
