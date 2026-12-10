# ДЗ2 — хранилище и оркестрация в Apache Airflow

Работающий ELT-пайплайн каталога товаров: **Airflow → raw → dbt → ODS → SCD2**.
Реализованы инкрементальная загрузка, повтор без дублей, автоматические проверки
качества, бизнес-история SCD2 и запуск dbt из DAG. Витрин и агрегатов нет.

## Задача и связь с ДЗ1

Это самостоятельный небольшой пайплайн по разрешённому в условии варианту:
исходное решение ДЗ1 и его ссылка не предоставлены. Связь с чужим или
несуществующим репозиторием не заявляется. Источник — собственная синтетическая
выборка событий товарного каталога в `sample_data/`, без персональных данных,
токенов и сетевой зависимости. Файлы входят в Git и фиксируют вход демонстрации.

Бизнес-задача — получать актуальные атрибуты товара и историю изменения цены,
включая события, доставленные с опозданием, и удаление товара из каталога.
Все цены в RUB; валюта одинакова для всего источника.

## Быстрый запуск

Требуются Docker с Linux containers, Docker Compose v2, Python ≥ 3.10 на хосте
(только стандартная библиотека для вспомогательных скриптов), свободный порт
8082 и примерно 4–8 ГБ RAM для Docker. Команды выполняются из **`de2`** и
одинаковы в PowerShell и Bash:

```sh
python scripts/setup_env.py
docker compose build
docker compose up -d
docker compose ps -a
python scripts/demo.py --output evidence/local/my-run
```

`setup_env.py` создаёт локальный `.env` со случайными паролями и Fernet key.
При повторе добавляет только отсутствующие параметры, сохраняя существующие.
Безопасный перечень настроек — [`.env.example`](.env.example).
Не копируйте placeholders из примера как рабочие пароли.

Интерфейс: **http://localhost:8082**. Логин — `AIRFLOW_ADMIN_USER`, пароль —
`AIRFLOW_ADMIN_PASSWORD` из локального `.env`. Пароли не выводятся в evidence.
Если порт занят, измените `AIRFLOW_PORT` в `.env` и выполните `docker compose up -d`.

`airflow-init` мигрирует metadata DB и создаёт пользователя, затем завершается
с кодом 0; это нормальное состояние. Scheduler и webserver стартуют после него.
`demo.py` ждёт появления DAG в REST API, запускает **реальные DagRun через scheduler**,
ожидает завершения, получает состояния задач и их логи, читает PostgreSQL и
проверяет результаты assert-ами. Это не имитация выполнения Python-функций.
Один из четырёх запусков намеренно имеет статус `failed`.

```sh
# Остановить сервисы, сохранив данные и логи в Docker volumes
docker compose down
# Повторно запустить сохранённое окружение
docker compose up -d
```

Для воспроизведения именно начального состояния нужна пустая БД проекта.
При повторе демонстрации на уже заполненной БД начальный пакет не удаляет
события второго пакета, поэтому промежуточные начальные counts будут другими.
Скрипт ничего не очищает автоматически. `docker compose down --volumes` удалит
**данные этого Compose-проекта**; используйте эту команду только если они больше
не нужны. Сохранённые в репозитории evidence при этом остаются.

## Архитектура и DAG

```mermaid
flowchart LR
    F["sample_data / JSON batches"] --> R["raw.product_events / JSONB"]
    R --> V["validate_raw"]
    V --> S["dbt: stg_product_events / ephemeral"]
    S --> E["dbt: ods.product_events / incremental"]
    E --> H["ods.products_history / SCD2"]
    H --> C["ods.products_current / view"]
    H --> Q["validate_warehouse"]
    Q --> M["meta.batches: processed"]
```

```mermaid
flowchart LR
    init_storage --> ingest_raw --> validate_raw --> dbt_build --> update_scd2 --> validate_warehouse --> mark_processed
```

DAG: [`dags/product_pipeline.py`](dags/product_pipeline.py), ID
`de2_product_pipeline`. Семь отдельных TaskFlow-задач с зависимостями;
XCom содержит только `batch_id`, сами данные хранятся в PostgreSQL.

| Задача | Результат |
|---|---|
| `init_storage` | Идемпотентное создание схем, таблиц и ограничений |
| `ingest_raw` | Извлечение JSON-файла в raw и регистрация SHA-256 |
| `validate_raw` | Проверки контракта, ключей и конфликтов с ODS |
| `dbt_build` | Очистка, типизация, инкрементальная модель и dbt tests |
| `update_scd2` | Пересчёт истории затронутых товаров в одной транзакции |
| `validate_warehouse` | Проверки ODS, текущих версий и интервалов |
| `mark_processed` | Фиксация успешной обработки пакета |

`schedule=None`: пакеты запускаются вручную; `catchup=False`.
`max_active_runs=1` исключает гонки двух загрузок. Технические ошибки имеют
две повторные попытки с задержкой 10 секунд; timeout задачи — 5 минут.
Детерминированные ошибки качества вызывают `AirflowFailException` сразу,
повторы для них бессмысленны. SQL-запись raw и SCD2 выполняется транзакционно.
Операции защищены advisory lock; запускать изменяющие хранилище скрипты
параллельно DAG не следует.

## Слои, поля и гранулярность

Полный DDL: [`sql/001_schema.sql`](sql/001_schema.sql).
`raw` сохраняет исходные поля без очистки, `ods` содержит типизированные
детальные события, историю сущности и её актуальное операционное состояние.
`meta` — технический журнал прогресса, не отдельный бизнес-слой.

| Объект | Поля и типы | Ключ и гранулярность | Обновление |
|---|---|---|---|
| `raw.product_events` | `batch_id text`, `row_number integer`, `payload jsonb`, `ingested_at timestamptz` | PK `(batch_id,row_number)`, одна исходная строка пакета; FK на `meta.batches` | Только новые неизменяемые пакеты; повтор существующего не вставляет строки |
| `ods.product_events` | `event_id text`, `product_id bigint`, `event_at timestamptz`, `operation text`, `name text`, `category text`, `price numeric(12,2)`, `batch_id text` | PK `event_id`, UNIQUE `(product_id,event_at)`; одно бизнес-событие; FK `batch_id` | Инкремент по новым `event_id` текущего пакета |
| `ods.products_history` | `product_id bigint`, `valid_from timestamptz`, `valid_to timestamptz NULL`, `is_current boolean`, `is_deleted boolean`, `name text`, `category text`, `price numeric(12,2)`, `source_event_id text` | PK `(product_id,valid_from)`; одна версия состояния товара; FK `source_event_id` | В одной транзакции заменяется история только затронутых `product_id` |
| `ods.products_current` | `product_id bigint`, `name text`, `category text`, `price numeric(12,2)`, `valid_from timestamptz`, `source_event_id text` | Одна строка на действующий товар; ключ `product_id` обеспечен индексом истории | View `is_current AND NOT is_deleted`; без агрегаций |
| `meta.batches` | `batch_id text`, `sha256 char(64)`, `row_count integer`, `status text`, `received_at timestamptz`, `processed_at timestamptz NULL` | PK `batch_id`, одна доставка | Сначала `raw`, после всех проверок `processed`; первая дата обработки сохраняется |

Входной JSON — массив объектов с полями `event_id`, `product_id` (целое),
`event_at` (ISO 8601 с timezone), `operation` (`upsert` / `delete`), `name`,
`category`, `price` (decimal в строке). Все поля обязательны, в том числе
атрибуты последнего состояния для `delete`. Категории: `electronics`, `home`,
`stationery`. Цена: от 0 до 9 999 999 999.99, не больше двух значащих знаков
после запятой. dbt убирает пробелы по краям строк, приводит категорию к нижнему
регистру и явно преобразует числа и даты. Времена приводятся PostgreSQL к UTC.

JSONB сохраняет значения исходных полей, но не байтовое форматирование файла.
Оригинальные файлы находятся в `sample_data/`; SHA-256 вычисляется по их байтам.
`.gitattributes` фиксирует LF, чтобы checkout в Windows не менял эти SHA-256.
Поэтому даже изменение форматирования уже принятого файла считается изменением
пакета и отклоняется. Для новой доставки нужен новый `batch_id`.

## Где реализован инкремент

1. Граница извлечения — конкретный `batch_id` из параметра DAG. Читается один
   файл, а не весь каталог; порядок доставки не ограничен `max(event_at)`.
2. В raw ключ `(batch_id,row_number)` и SHA-256 обеспечивают повтор без копий.
3. В dbt-модели [`product_events.sql`](dbt/models/ods/product_events.sql)
   `is_incremental()` и anti-join по `event_id` выбирают только ещё не принятые
   события. `unique_key='event_id'`, стратегия `delete+insert`; существующие
   события не попадают в её набор изменений. Полная перезагрузка отключена.
4. Прогресс хранится в `meta.batches.status/processed_at`, а набор принятых
   событий — в PK `ods.product_events.event_id`. Статус фиксируется последним.
   Повтор заново проверяет данные, но не добавляет принятые события; это также
   позволяет безопасно повторить пакет после сбоя между задачами.
5. SCD2 пересчитывает только `product_id` текущего пакета по их накопленным
   событиям. Истории остальных товаров остаются без изменений. Это локальный
   пересчёт затронутых ключей, а не полная перезапись ODS.

Источник — неизменяемый журнал событий, но **сама сущность изменяется**.
Изменение атрибута приходит с новым `event_id` и `event_at`. Повтор одного
события в новом пакете допустим, если типизированное содержимое совпадает:
ODS оставит первоначальный `batch_id`. Конфликт содержимого для существующего
`event_id` отклоняется. Два разных события одного товара с одинаковым временем
также отклоняются, поскольку источник не задаёт порядок между ними.

Опоздавшее событие не отбрасывается: ограничения по watermark времени нет.
Это позволяет принимать произвольное опоздание ценой чтения всей истории
**затронутого товара**. Коррекции прошлых событий и двухвременная история
не поддерживаются; для учебного источника действует контракт неизменяемости.

## SCD2 и удаления

Бизнес-ключ — `product_id`; границы истории задаёт **время события `event_at`**,
а не момент обработки Airflow. Интервалы полуоткрытые: `[valid_from,valid_to)`.
У текущей версии `valid_to=NULL` и `is_current=true`; уникальный частичный
индекс допускает не больше одной текущей версии на товар.

[`sql/002_scd2.sql`](sql/002_scd2.sql) сортирует события по бизнес-времени,
сравнивает `(name,category,price,operation)` через `lag`, исключает подряд
идущие одинаковые состояния и задаёт конец интервала через `lead`.
Повтор не создаёт новые версии; событие без изменения атрибутов тоже не
создаёт лишнюю версию. Опоздавшая запись может разделить прошлый интервал.

`delete` закрывает предыдущую версию и создаёт текущую tombstone-версию
с `is_deleted=true`. История и события остаются, а `products_current` исключает
товар. Позднейший `upsert` может вернуть товар в каталог.

Во втором пакете для товара **101** сначала доставлено событие от 3 января,
а затем опоздавшее от 2 января. Итоговая история:

| Цена | valid_from UTC | valid_to UTC | is_current |
|---|---|---|---|
| 5000.00 | 2026-01-01 09:00 | 2026-01-02 10:00 | false |
| 4700.00 | 2026-01-02 10:00 | 2026-01-03 10:00 | false |
| 4500.00 | 2026-01-03 10:00 | NULL | true |

Товар 102 получает tombstone от `2026-01-03 11:00 UTC` и исчезает из текущего
каталога. После повтора `batch_002` все эти строки должны совпадать полностью.

## dbt

`source('raw','product_events') → ref('stg_product_events') → product_events`.
Staging-модель имеет материализацию `ephemeral`: это CTE для текущего пакета,
без лишней постоянной таблицы. Конечная модель — `incremental` в схеме `ods`.
`dbt build` запускается отдельной задачей Airflow через `subprocess` с проверкой
кода возврата; вывод и статусы `run_results.json` попадают в лог задачи.
SCD2 выполняется отдельным SQL-шагом после dbt.

Зафиксированы Airflow 2.11.0 / Python 3.11, PostgreSQL 16.6,
dbt-core 1.9.10 и dbt-postgres 1.9.1. dbt установлен в отдельном venv внутри
образа, чтобы его зависимости не изменяли окружение Airflow.
Образ Airflow дополнительно закреплён по digest, полный набор проверенных
зависимостей dbt — в `requirements.lock` (используется при сборке).

Документация использованных интерфейсов:
[Airflow Docker](https://airflow.apache.org/docs/apache-airflow/2.11.0/howto/docker-compose/index.html),
[dbt incremental models](https://docs.getdbt.com/docs/build/incremental-models).

## Параметры запуска и чтение результата

В Airflow выберите `de2_product_pipeline` → Trigger DAG и задайте
`{"batch_id":"batch_001"}`, затем `batch_002`, ещё раз `batch_002`, затем
`batch_bad`. Единственный параметр — имя файла без `.json`; default `batch_001`.
Даты запуска DAG не фильтруют бизнес-события: вход зафиксирован через `batch_id`
и SHA-256. Произвольные пути и SQL-фрагменты в `batch_id` отклоняются.

Для единичного запуска из терминала (одинаково для PowerShell/Bash):

```sh
docker compose exec -T airflow-scheduler python /opt/airflow/de2/scripts/trigger.py batch_001
docker compose exec -T airflow-scheduler python /opt/airflow/de2/scripts/trigger.py batch_002
```

Дождитесь `success` между командами, если снимаете промежуточные результаты.
Для автоматического ожидания и всех четырёх запусков используйте `demo.py`.

Команды чтения **каждого слоя**:

```sh
# Исходные записи
docker compose exec -T warehouse psql -U warehouse -d warehouse -c "SELECT batch_id, row_number, payload FROM raw.product_events ORDER BY batch_id, row_number;"
# Очищенные, типизированные события
docker compose exec -T warehouse psql -U warehouse -d warehouse -c "SELECT * FROM ods.product_events ORDER BY event_id;"
# История и текущее состояние
docker compose exec -T warehouse psql -U warehouse -d warehouse -c "SELECT * FROM ods.products_history ORDER BY product_id, valid_from;"
docker compose exec -T warehouse psql -U warehouse -d warehouse -c "SELECT * FROM ods.products_current ORDER BY product_id;"
# Прогресс загрузки
docker compose exec -T warehouse psql -U warehouse -d warehouse -c "SELECT batch_id, sha256, row_count, status, processed_at FROM meta.batches ORDER BY batch_id;"
# Проверка числа строк и уникальности
docker compose exec -T warehouse psql -U warehouse -d warehouse -c "SELECT count(*) AS rows, count(DISTINCT event_id) AS unique_keys FROM ods.product_events;"
# Полный JSON-снимок и восемь SQL-проверок качества
docker compose exec -T airflow-scheduler python -m src.inspect
```

Эти же запросы собраны в [`sql/inspect.sql`](sql/inspect.sql).
PostgreSQL не публикует порт на хост; команды выполняются внутри Compose.

## Проверки качества и намеренное нарушение

До преобразования `validate_raw` проверяет данные, а не только наличие файла:

- Уникальность `event_id` внутри пакета и неизменяемость ранее принятого события.
- Уникальность пары `(product_id,event_at)`, в том числе среди принятых событий.
- Обязательность имени, ключей, категории, цены и timezone в дате.
- Положительный целый `product_id`, конечную неотрицательную цену, её точность
  и допустимые значения `category` / `operation`.

В `dbt_build` выполняются десять dbt tests: `unique`, `not_null`,
`accepted_values`, SQL-проверка цены. Дополнительные восемь проверок из
[`sql/003_quality.sql`](sql/003_quality.sql) контролируют поля ODS, ключи,
ровно одну текущую версию на сущность, отсутствие пересечений интервалов,
правильность границ и совпадение текущего состояния с последним событием.
Нарушение приводит к исключению и статусу **failed**, а не только записи в лог.

`sample_data/batch_bad.json` содержит дублирующийся `event_id`, отсутствующее
имя, отрицательную цену и неизвестную категорию. DAG сохраняет исходные строки,
после чего `validate_raw` падает; зависимые задачи становятся `upstream_failed`.
Отдельного карантина нет: все строки плохого пакета остаются в raw,
`meta.batches.status='raw'`, в ODS не попадает ни одна из них.

```sh
docker compose exec -T warehouse psql -U warehouse -d warehouse -c "SELECT count(*) AS rejected_raw_rows FROM raw.product_events WHERE batch_id = 'batch_bad';"
docker compose exec -T warehouse psql -U warehouse -d warehouse -c "SELECT count(*) AS bad_ods_rows FROM ods.product_events WHERE batch_id = 'batch_bad';"
```

После демонстрации ответы: **2** и **0** соответственно. Исправленный пакет
нужно сохранить под новым `batch_id`: перезаписывать ранее принятую доставку
нельзя. Нарушения контракта проверяются также отдельными граничными тестами:

```sh
docker compose exec -T airflow-scheduler python -m unittest discover -s /opt/airflow/de2/tests -v
docker compose exec -T airflow-scheduler airflow dags list-import-errors -o json
```

## Подтверждение запусков

Сохранённые результаты реальных запусков находятся в [`evidence/demo`](evidence/demo).
[`summary.json`](evidence/demo/summary.json) содержит run_id, batch_id,
статусы, counts и результаты SQL-проверок. Состояния отдельных задач —
`*_tasks.json`, параметры запуска — `*_run.json`, полные данные —
`*_snapshot.json`, журналы задач — `*_try1.log`.
Семь граничных unit tests, отсутствие ошибок импорта DAG и проверка Compose
зафиксированы в [`evidence/verification.json`](evidence/verification.json).
[`dag_tasks.json`](evidence/demo/dag_tasks.json) и
[`dag_graph.mmd`](evidence/demo/dag_graph.mmd) выгружены из Airflow REST API;
они подтверждают фактический граф DAG, показанный выше.

| Запуск | Фиксированный вход | Статус | raw | ODS events | UNIQUE event_id | SCD2 | Текущие неудалённые |
|---|---|---|---:|---:|---:|---:|---:|
| `01_initial` | `batch_001.json` | success | 3 | 3 | 3 | 3 | 3 |
| `02_increment` | `batch_002.json` | success | 7 | 7 | 7 | 7 | 3 |
| `03_replay` | тот же `batch_002.json` | success | 7 | 7 | 7 | 7 | 3 |
| `04_bad` | `batch_bad.json` | failed, ожидаемо | 9 | 7 | 7 | 7 | 3 |

`demo.py` сравнивает **все упорядоченные строки** и SHA-256 снимков между вторым
и третьим запуском, включая историю и технический ledger без runtime timestamps.
Таким образом, проверяются не только counts, но и сохранность значений. Также
проверяется, что неуспешная загрузка не изменила ODS, у товара 101 ровно три
версии с ценами 5000 → 4700 → 4500, а у товара 102 текущая версия помечена удалённой.

Полезные файлы для проверки:

- Успешный dbt и тесты: [`02_increment_dbt_build_try1.log`](evidence/demo/02_increment_dbt_build_try1.log).
- Данные до повтора: [`02_increment_snapshot.json`](evidence/demo/02_increment_snapshot.json).
- Данные после повтора: [`03_replay_snapshot.json`](evidence/demo/03_replay_snapshot.json).
- Ошибки качества: [`04_bad_validate_raw_try1.log`](evidence/demo/04_bad_validate_raw_try1.log).
- SCD2 и общая проверка: [`03_replay_validate_warehouse_try1.log`](evidence/demo/03_replay_validate_warehouse_try1.log).

## Структура и сдача

```text
de2/
  README.md, Dockerfile, docker-compose.yml, requirements.txt, requirements.lock
  .env.example, .gitignore, .dockerignore
  dags/              DAG TaskFlow
  src/               загрузка, проверки, вызов dbt, JSON-снимок
  sql/               DDL, SCD2, качество, запросы чтения
  dbt/               source/ref, ephemeral/incremental модели, tests
  sample_data/       два неизменяемых пакета и намеренно плохой пакет
  scripts/           настройки, init Airflow, запуск и демонстрация
  tests/             граничные проверки контракта источника
  evidence/demo/     сохранённые реальные запуски
```

`.env`, кэши, локальные резервные копии и дополнительные диагностические
прогоны исключены из Git; Docker volumes находятся вне репозитория.
Настройки подключения передаются через environment, dbt читает их через
`env_var`. Приложение доступно только на loopback-интерфейсе компьютера.

Для сдачи опубликуйте **содержимое `de2`** в публичном GitHub-репозитории либо
добавьте папку `de2` в существующий репозиторий. В peer-reviewer.pro укажите
URL репозитория и конкретный commit/tag. Этот локальный проект сам по себе
не создаёт публичную ссылку и не выполняет отправку в peer-reviewer.pro.
Локальная точка сдачи — Git tag `hw2-v1`; соответствующий commit можно узнать
командой `git rev-parse hw2-v1^{commit}`.

| Критерий | Реализация и подтверждение |
|---|---|
| DAG и декомпозиция | 7 TaskFlow-задач, граф и реальные статусы |
| Проектирование слоёв | raw/ods, DDL, поля, типы, ключи и схема выше |
| Перенос между слоями | JSON → raw → dbt ODS → SCD2, snapshots |
| Инкремент | два разных пакета, ledger, новые event_id, повтор |
| Повтор | полный снимок до/после без изменений |
| Воспроизводимость | Compose, версии, безопасный env, demo script |
| Качество | Python + dbt + SQL; успешные и намеренно failed запуски |
| SCD2 | бизнес-время, версии, интервалы, tombstone, повтор |
| dbt | source/ref, ephemeral/incremental, build и тесты внутри DAG |
