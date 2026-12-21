## MODIFIED Requirements

### Requirement: Таблицы анализаторов

Система SHALL создавать таблицы для RTI и TRC анализаторов: `rti_sessions`, `rti_calls`, `rti_params`, `rti_checkpoints`, `rti_blog_blocks`, `rti_blog_tables`, `rti_client_events`, `trc_sessions`, `trc_events`, `ds_return_codes`.

Таблицы сессий — `trc_sessions`, `trc_events`, `rti_sessions`, `rti_calls`, `rti_params`, `rti_checkpoints`, `rti_blog_blocks`, `rti_blog_tables`, `rti_client_events` — SHALL создаваться UNLOGGED. На таблицах событий и вызовов (`trc_events`, `rti_calls`, `rti_params`, `rti_checkpoints`, `rti_blog_blocks`, `rti_blog_tables`, `rti_client_events`) SHALL быть заданы пороги хранения, при которых insert-triggered VACUUM и авто-ANALYZE не срабатывают при загрузке до 10 000 000 строк: `autovacuum_vacuum_insert_threshold = 10000000`, `autovacuum_vacuum_insert_scale_factor = 1.0`, `autovacuum_analyze_threshold = 10000000`, `autovacuum_analyze_scale_factor = 1.0` (на таблицах большего размера — не чаще одного раза на удвоение числа строк); пороги автоваккуума по мёртвым строкам остаются серверскими по умолчанию. `ds_return_codes` остаётся обычной (logged) таблицей.

Колонки `trc_events.columns` и `trc_events.params` SHALL иметь тип TEXT (JSON-текст). Внешний ключ `trc_events.session_id → trc_sessions` SHALL отсутствовать; остальные внешние ключи между таблицами одной сессии (включая `ON DELETE CASCADE` и `ON DELETE SET NULL`) SHALL сохраняться — все они связывают UNLOGGED-таблицы между собой.

Таблицы сессий `trc_sessions` и `rti_sessions` SHALL иметь колонку `deleting_since TIMESTAMPTZ NULL`: `NULL` — сессия не находится в процессе удаления, непустое значение — момент начала удаления, которое было прервано или ещё выполняется. Колонка входит в схему `codebase_schema_v16`.

#### Scenario: Создание таблиц RTI

- **GIVEN** пустая БД
- **WHEN** выполняется `InitSchema`
- **THEN** таблицы `rti_sessions`, `rti_calls`, `rti_params`, `rti_checkpoints`, `rti_blog_blocks`, `rti_blog_tables`, `rti_client_events` созданы
- **AND** все семь имеют `relpersistence = 'u'` (UNLOGGED)

#### Scenario: Создание таблиц TRC

- **GIVEN** пустая БД
- **WHEN** выполняется `InitSchema`
- **THEN** `trc_sessions` и `trc_events` созданы UNLOGGED
- **AND** `trc_events.columns` и `trc_events.params` имеют тип `text`
- **AND** ограничение `trc_events_session_id_fkey` отсутствует

#### Scenario: Колонка deleting_since в таблицах сессий

- **GIVEN** пустая БД
- **WHEN** выполняется `InitSchema`
- **THEN** `trc_sessions.deleting_since` и `rti_sessions.deleting_since` существуют с типом `timestamp with time zone`
- **AND** допускают `NULL`
- **AND** значение по умолчанию отсутствует

#### Scenario: Пороги хранения таблиц-приёмников

- **GIVEN** инициализированная схема
- **WHEN** читаются `reloptions` таблицы `trc_events`
- **THEN** содержат `autovacuum_vacuum_insert_threshold=10000000`, `autovacuum_vacuum_insert_scale_factor=1.0`, `autovacuum_analyze_threshold=10000000`, `autovacuum_analyze_scale_factor=1.0`
- **AND** параметры `autovacuum_vacuum_scale_factor`/`autovacuum_vacuum_threshold` не переопределены

#### Scenario: Внешние ключи внутри RTI-сессии сохраняются

- **GIVEN** инициализированная схема
- **WHEN** читается каталог ограничений
- **THEN** `rti_params.call_id → rti_calls`, `rti_checkpoints.call_id → rti_calls`, `rti_client_events.server_call_id → rti_calls` (SET NULL) и FK дочерних таблиц на `rti_sessions` присутствуют
- **AND** все они связывают UNLOGGED-таблицы с UNLOGGED-таблицами

## ADDED Requirements

### Requirement: Миграция deleting_since в таблицах сессий

Система SHALL при инициализации схемы идемпотентно добавлять колонку `deleting_since TIMESTAMPTZ NULL` в существующие таблицы `trc_sessions` и `rti_sessions` (если колонка отсутствует), повышая `CurrentSchemaVersion` до `codebase_schema_v16`. Повторный прогон на уже мигрированной схеме MUST быть no-op. До выполнения `init`/`update` read-only команды SHALL сообщать `ErrSchemaUpdateRequired` при обращении к таблицам сессий (readonly-schema-policy).

#### Scenario: Миграция существующей БД

- **GIVEN** БД на схеме `codebase_schema_v15` с сохранёнными TRC- и RTI-сессиями
- **WHEN** выполняется инициализация схемы новой версией CodeBase
- **THEN** колонки `trc_sessions.deleting_since` и `rti_sessions.deleting_since` добавлены со значением `NULL` у существующих строк
- **AND** данные существующих сессий не изменены
- **AND** записан маркер `codebase_schema_v16`

#### Scenario: Повторная инициализация — no-op

- **GIVEN** БД, уже мигрированная до `codebase_schema_v16`
- **WHEN** выполняется повторная инициализация схемы
- **THEN** DDL не выполняется, данные и значения `deleting_since` не изменяются

#### Scenario: Read-only команда до обновления схемы

- **GIVEN** БД на схеме `codebase_schema_v15` и новая версия CodeBase
- **WHEN** выполняется read-only команда, обращающаяся к сессиям (например, `codebase trc list`)
- **THEN** команда завершается ошибкой с требованием выполнить `init`/`update`
