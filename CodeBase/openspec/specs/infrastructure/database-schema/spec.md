# Database Schema

## Purpose

Схема БД PostgreSQL: создание всех таблиц и индексов через `InitSchema` (идемпотентная), CRUD для файлов, batch insert для всех типов сущностей, lookup-запросы, статистика, управление scan runs.

## Requirements

### Requirement: Идемпотентная инициализация схемы

Система SHALL создавать все таблицы и индексы БД при первом запуске `codebase init` через `InitSchemaCtx(ctx)`, идемпотентно (CREATE TABLE IF NOT EXISTS, CREATE INDEX IF NOT EXISTS). При наличии в таблице учёта миграций актуального маркера версии схемы `InitSchemaCtx(ctx)` SHALL завершаться по fast-path — без выполнения DDL-выражений и без взятия межпроцессной блокировки. Перед выполнением DDL Система MUST сериализовать полный проход между конкурентными процессами, подключёнными к одной БД, и удерживать межпроцессную блокировку на выделенной PostgreSQL-сессии до завершения прохода; после взятия блокировки маркер версии SHALL проверяться повторно (double-check), и при актуальном маркере транзакция SHALL завершаться без выполнения DDL. Изменение состава DDL-выражений SHALL сопровождаться новым маркером версии схемы, чтобы изменения применялись на существующих БД. Ожидание блокировки и все DDL-выражения SHALL выполняться с переданным `context.Context`, что позволяет отменить ожидание или длительную инициализацию. `InitSchema()` без контекста сохранён как deprecated-обёртка поверх `InitSchemaCtx(context.Background())` для обратной совместимости.

#### Scenario: Первый запуск

- **GIVEN** пустая БД PostgreSQL
- **WHEN** выполняется `codebase init`
- **THEN** все таблицы и индексы созданы без ошибок через `InitSchemaCtx(ctx)`
- **AND** после успешного прохода записан текущий маркер версии схемы

#### Scenario: Повторный запуск

- **GIVEN** БД с уже созданной схемой и актуальным маркером версии
- **WHEN** выполняется `codebase init` повторно
- **THEN** инициализация завершается по fast-path без выполнения DDL-выражений и без взятия межпроцессной блокировки
- **AND** существующие таблицы, индексы и данные сохраняются, текущий маркер версии присутствует

#### Scenario: Конкурентная инициализация из нескольких процессов

- **GIVEN** несколько процессов подключены к одной БД PostgreSQL
- **WHEN** процессы одновременно вызывают `InitSchemaCtx` на неактуальной схеме
- **THEN** один процесс выполняет DDL, а остальные ожидают освобождения общей блокировки
- **AND** после получения блокировки каждый ожидавший вызов обнаруживает актуальный маркер (double-check) и завершается без повторного DDL
- **AND** ни один процесс не получает конфликт системного каталога PostgreSQL

#### Scenario: Отмена длительной инициализации

- **GIVEN** запущенный `codebase init` на крупном проекте
- **WHEN** пользователь нажимает Ctrl+C во время `InitSchemaCtx`
- **THEN** контекст отменён, ожидание блокировки или выполнение DDL прекращается без зависания
- **AND** удерживаемая процессом межпроцессная блокировка освобождается при завершении транзакции на выделенной сессии

#### Scenario: Актуальная схема не блокируется активным чтением

- **GIVEN** БД с актуальным маркером версии и открытая транзакция, удерживающая AccessShare-блокировку на таблице `files` (обычный выполняющийся SELECT)
- **WHEN** другой процесс вызывает `InitSchemaCtx` на той же БД
- **THEN** вызов завершается немедленно, не ожидая завершения читающей транзакции
- **AND** конфликтов блокировок AccessShare ↔ AccessExclusive не возникает

### Requirement: Read-only проверка совместимости схемы

Система SHALL предоставлять read-only проверку совместимости схемы с текущей версией CodeBase. Проверка MUST подтверждать наличие таблицы учёта миграций и текущего маркера версии, не создавая, не изменяя и не удаляя объекты или данные БД. Отсутствующая схема, отсутствующий текущий маркер или ошибка чтения MUST возвращаться как различимая ошибка готовности с указанием необходимости выполнить предусмотренную CLI-команду инициализации или обновления.

#### Scenario: Совместимая схема

- **GIVEN** БД содержит таблицу учёта миграций и текущий маркер версии схемы
- **WHEN** выполняется read-only проверка совместимости
- **THEN** проверка успешно завершается
- **AND** состояние БД не изменяется

#### Scenario: Схема ещё не создана

- **GIVEN** целевая БД существует, но таблицы CodeBase отсутствуют
- **WHEN** выполняется read-only проверка совместимости
- **THEN** возвращается ошибка отсутствующей схемы
- **AND** диагностика указывает выполнить CLI-команду инициализации или обновления
- **AND** таблицы и индексы автоматически не создаются

#### Scenario: Требуется обновление схемы

- **GIVEN** таблица учёта миграций существует, но текущий маркер версии отсутствует
- **WHEN** выполняется read-only проверка совместимости
- **THEN** возвращается ошибка несовместимой версии схемы
- **AND** диагностика указывает выполнить CLI-команду обновления
- **AND** схема автоматически не изменяется

### Requirement: Read-only команды не выполняют DDL

Все команды, кроме `init` и `update`, SHALL проверять совместимость схемы read-only проверкой версии и SHALL NOT создавать или изменять объекты схемы БД. Если таблица учёта миграций или актуальный маркер версии отсутствуют, команда SHALL завершаться различимой ошибкой готовности схемы (схема не создана / требуется обновление схемы) с диагностикой, указывающей выполнить `codebase init` или `codebase update`; молчаливая попытка миграции в read-only командах SHALL быть исключена. На актуальной схеме параллельные read-only команды SHALL NOT конкурировать за DDL-блокировки схемы.

#### Scenario: Запрос на актуальной схеме

- **GIVEN** БД с актуальным маркером версии схемы
- **WHEN** выполняется `codebase query procedure --name <имя>`
- **THEN** запрос выполнен без выполнения DDL-выражений
- **AND** DDL-блокировки схемы (ACCESS EXCLUSIVE) не запрашивались

#### Scenario: Пустая БД

- **GIVEN** целевая БД существует, но таблицы CodeBase отсутствуют
- **WHEN** выполняется read-only команда (например, `query` или `stats`)
- **THEN** возвращена различимая ошибка «схема не создана»
- **AND** диагностика указывает выполнить `codebase init`
- **AND** таблицы и индексы автоматически не создаются

#### Scenario: Устаревшая схема

- **GIVEN** таблица учёта миграций существует, но актуальный маркер версии отсутствует
- **WHEN** выполняется read-only команда (например, `query` или `health`)
- **THEN** возвращена различимая ошибка «требуется обновление схемы»
- **AND** диагностика указывает выполнить `codebase update`
- **AND** схема автоматически не изменяется

#### Scenario: Параллельные read-only команды

- **GIVEN** БД с актуальным маркером версии схемы
- **WHEN** две read-only команды выполняются одновременно (например, `query procedure` и `query callers`)
- **THEN** обе команды завершаются успешно
- **AND** взаимных блокировок AccessShare ↔ AccessExclusive и ошибок `deadlock detected` не возникает

#### Scenario: Команды анализаторов на пустой БД

- **GIVEN** целевая БД существует, но схема CodeBase не создана
- **WHEN** выполняется команда `rti`, `trc` или `dsinfo`
- **THEN** возвращена та же различимая ошибка готовности схемы с диагностикой
- **AND** низкоуровневая ошибка вида «relation does not exist» не поднимается наружу

### Requirement: Таблицы сущностей

Система SHALL создавать таблицы для всех типов сущностей: `files`, `scan_runs`, `ds_products`, `sql_procedures`, `sql_tables`, `sql_columns`, `sql_column_definitions`, `sql_index_definitions`, `sql_index_definition_fields`, `reg_table_name` (регистрация таблицы в реестре продукта `__REG_TABLE_NAME__`: file_id с ON DELETE CASCADE, table_name, line_number), `pas_units`, `pas_classes`, `pas_methods`, `pas_fields`, `js_functions`, `js_constants`, `smf_instruments`, `dfm_forms`, `dfm_components`, `report_forms`, `report_fields`, `report_params`, `vb_functions`, `h_files_defines`, `api_business_objects`, `api_contracts`, `api_contract_params`, `api_contract_tables`, `api_contract_table_fields`, `api_business_object_params`, `api_business_object_tables`, `api_business_object_table_fields`, `api_business_object_table_indexes`, `api_business_object_table_index_fields`, `api_contract_return_values`, `api_contract_contexts`, `api_macro_invocations`, `symbols`, `relations`, `query_fragments`, `include_directives`, `memory_tables` (признак «объявлена как таблица в памяти» из `ModuleTableInMemory.lst`: file_id с ON DELETE CASCADE, нормализованный product_name, module_name, table_name, line_number), а также таблицы спек: `spec_configs`, `spec_capabilities`, `spec_requirements`, `spec_scenarios`, `spec_usecases`, `spec_usecase_steps`, `spec_changes`, `spec_change_delta`, `spec_code_mentions`, `spec_vocab`, `spec_embeddings`.

#### Scenario: Создание таблицы процедур

- **GIVEN** пустая БД
- **WHEN** выполняется `InitSchema`
- **THEN** таблица `sql_procedures` создана с колонками: id, file_id, procedure_name, body, start_line, end_line, ...

#### Scenario: Каталог продуктов и JS-константы

- **GIVEN** пустая БД
- **WHEN** выполняется `InitSchema`
- **THEN** созданы таблицы `ds_products` (каталог продуктов Diasoft для review `foreign*`) и `js_constants` (константы из JS, попадающие в `symbols` как `constant`)

#### Scenario: Создание таблиц спек

- **GIVEN** пустая БД
- **WHEN** выполняется `InitSchema`
- **THEN** созданы таблицы `spec_configs`, `spec_capabilities` (parent_id, title, purpose, notes, related_code, метрики покрытия), `spec_requirements`, `spec_scenarios` (given/when/then), `spec_usecases` (+ source_dir, usecase_kind, page_id), `spec_usecase_steps`, `spec_changes`, `spec_change_delta`, staging `spec_code_mentions`, а также `spec_vocab` и `spec_embeddings` полнотекстового слоя

#### Scenario: Таблица признака таблиц в памяти

- **GIVEN** пустая БД
- **WHEN** выполняется `InitSchema`
- **THEN** создана таблица `memory_tables` с колонками id, file_id (FK на files с ON DELETE CASCADE), product_name, module_name, table_name, line_number
- **AND** удаление файла `ModuleTableInMemory.lst` из индекса каскадно удаляет его записи признака

#### Scenario: Таблица реестра таблиц продукта

- **GIVEN** пустая БД
- **WHEN** выполняется `InitSchema`
- **THEN** создана таблица `reg_table_name` с колонками id, file_id (FK на files с ON DELETE CASCADE), table_name, line_number
- **AND** созданы индексы `LOWER(table_name)` и `file_id`
- **AND** удаление файла `ProductTable.sql` из индекса каскадно удаляет его регистрации

### Requirement: Таблицы анализаторов

Система SHALL создавать таблицы для RTI и TRC анализаторов: `rti_sessions`, `rti_calls`, `rti_params`, `rti_checkpoints`, `rti_blog_blocks`, `rti_blog_tables`, `rti_client_events`, `trc_sessions`, `trc_events`, `ds_return_codes`.

Таблицы сессий — `trc_sessions`, `trc_events`, `rti_sessions`, `rti_calls`, `rti_params`, `rti_checkpoints`, `rti_blog_blocks`, `rti_blog_tables`, `rti_client_events` — SHALL создаваться UNLOGGED. На таблицах событий и вызовов (`trc_events`, `rti_calls`, `rti_params`, `rti_checkpoints`, `rti_blog_blocks`, `rti_blog_tables`, `rti_client_events`) SHALL быть заданы пороги хранения, при которых insert-triggered VACUUM и авто-ANALYZE не срабатывают при загрузке до 10 000 000 строк: `autovacuum_vacuum_insert_threshold = 10000000`, `autovacuum_vacuum_insert_scale_factor = 1.0`, `autovacuum_analyze_threshold = 10000000`, `autovacuum_analyze_scale_factor = 1.0` (на таблицах большего размера — не чаще одного раза на удвоение числа строк); пороги автовааккуума по мёртвым строкам остаются серверскими по умолчанию. `ds_return_codes` остаётся обычной (logged) таблицей.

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

### Requirement: Миграция таблиц сессий в UNLOGGED и TEXT

Система SHALL при инициализации схемы идемпотентно приводить существующие таблицы сессий к текущему состоянию, обрабатывая каждую таблицу отдельной транзакцией с собственным маркером в `schema_migrations`: отмена на границе таблиц сохраняет уже переведённые таблицы, повторный запуск продолжает с первой непереведённой. Для таблицы SHALL выполняться один `ALTER TABLE`, объединяющий изменения, требующие переписывания: перевод в UNLOGGED (если `relpersistence = 'p'`), смена типа `trc_events.columns`/`trc_events.params` с `jsonb` на `text` с преобразованием содержимого в JSON-текст (только если колонка существует и имеет тип `jsonb`), снятие ограничения `trc_events.session_id → trc_sessions` (по каталогу — `conrelid`/`confrelid`, независимо от имени), установка порогов хранения. Порядок обработки — от дочерних таблиц к родительским, чтобы ни на одном шаге FK не ссылался с UNLOGGED-таблицы на logged-таблицу; для TRC FK снимается до перевода родителя.

Миграция SHALL выполняться с переданным `context.Context`, под межпроцессной блокировкой инициализации схемы и до записи общего маркера версии схемы. До начала SHALL проверяться свободное место на диске данных: при переписывании старый relfilenode освобождается только после commit таблицы, поэтому требуется запас не меньше объёма крупнейшей таблицы сессий; при нехватке инициализация SHALL завершаться ошибкой с указанием требуемого места, не изменяя данные. Если каталог данных недоступен процессу для локального измерения (закрыт правами), свободное место SHALL измеряться на ближайшем доступном каталоге-предке; если недоступен и корень — проверка SHALL пропускаться с записью в журнал команды (best-effort, не условие корректности). Каждая таблица SHALL сопровождаться строкой в журнале команды с длительностью и кратким перечнем выполненных работ; информационные строки миграции и загрузки сессий SHALL NOT выводиться на консоль, чтобы строка прогресса оставалась читаемой. Повторный прогон на уже мигрированной схеме MUST быть no-op.

#### Scenario: Миграция существующей БД

- **GIVEN** БД, созданная до изменения: таблицы сессий logged, `trc_events.columns`/`params` типа `jsonb`, FK `trc_events_session_id_fkey` существует, в `trc_events` сохранена сессия с 100 000 событий
- **WHEN** выполняется инициализация схемы новой версией CodeBase
- **THEN** все таблицы сессий имеют `relpersistence = 'u'`
- **AND** `trc_events.columns` и `trc_events.params` имеют тип `text`, содержимое прежних строк — валидный JSON-текст
- **AND** ограничение `trc_events_session_id_fkey` отсутствует, прочие FK сессий на месте
- **AND** события сохранённой сессии доступны запросами без изменений
- **AND** для каждой таблицы записан маркер миграции и строка лога с длительностью, общий маркер версии схемы записан последним

#### Scenario: Повторная инициализация — no-op

- **GIVEN** БД, уже мигрированная этим требованием
- **WHEN** выполняется повторная инициализация схемы
- **THEN** переписывания таблиц не происходит (время инициализации сопоставимо с fast-path)
- **AND** данные и определения таблиц не изменяются

#### Scenario: Отмена миграции на границе таблицы

- **GIVEN** БД с девятью таблицами сессий, из которых три уже переведены (маркеры записаны)
- **WHEN** пользователь нажимает Ctrl+C во время обработки четвёртой таблицы
- **THEN** первые три остаются UNLOGGED со своими маркерами, четвёртая — в исходном состоянии (единый `ALTER TABLE` атомарен)
- **AND** межпроцессная блокировка освобождена, общий маркер версии схемы не записан
- **AND** повторный запуск продолжает с четвёртой таблицы

#### Scenario: Заготовка таблицы без колонок снимков

- **GIVEN** БД, где `trc_events` создана вручную без колонок `columns` и `params` (как в тесте добавления недостающих колонок)
- **WHEN** выполняется инициализация схемы
- **THEN** миграция не падает: смена типа пропущена, недостающие колонки добавляются текущим DDL с типом `text`

#### Scenario: Недостаточно места для переписывания

- **GIVEN** БД, на диске данных которой свободно меньше объёма крупнейшей таблицы сессий
- **WHEN** выполняется инициализация схемы
- **THEN** инициализация завершается ошибкой с указанием требуемого свободного места
- **AND** ни одна таблица не изменена, маркеры миграции не записаны

#### Scenario: Каталог данных недоступен для локальной проверки

- **GIVEN** PostgreSQL развёрнут на той же машине под другой учётной записью, каталог данных (`data_directory`) закрыт для пользователя, запустившего CLI (случай рабочего ПК)
- **WHEN** выполняется инициализация схемы с миграцией таблиц сессий
- **THEN** проверка свободного места не падает и не блокирует миграцию: объём измерен на ближайшем доступном каталоге-предке (тот же том), миграция выполняется
- **AND** в журнале команды — запись о том, что каталог данных недоступен и измерение выполнено по каталогу-предку

#### Scenario: Строки диагностики не попадают на консоль

- **GIVEN** БД, требующая миграции таблиц сессий
- **WHEN** выполняется `update`/`init` в обычном (не machine-readable) режиме
- **THEN** на консоли — только строка прогресса и отчёт прогона; строки «schema: session table … migrated in …» отсутствуют и в stdout, и в stderr
- **AND** в журнале команды за текущий день — по строке на таблицу с длительностью и кратким перечнем работ (`UNLOGGED`, `columns->text`, `FK dropped x1`, `reloptions`), без полного текста подкоманд `ALTER`

### Requirement: FK rti_client_events.server_call_id с ON DELETE SET NULL

Система SHALL объявлять внешний ключ `rti_client_events.server_call_id → rti_calls(id)` с правилом `ON DELETE SET NULL`. На существующих БД, где ограничение создано без правила удаления, схема MUST идемпотентно пересоздавать его с `ON DELETE SET NULL` при очередном прогоне инициализации схемы, не требуя действий от пользователя; повторные прогоны на уже мигрированной схеме MUST быть no-op.

#### Scenario: Свежая БД

- **GIVEN** пустая БД
- **WHEN** выполняется инициализация схемы
- **THEN** FK `rti_client_events_server_call_id_fkey` создан с правилом `ON DELETE SET NULL`

#### Scenario: Миграция существующей БД

- **GIVEN** БД, где FK `rti_client_events.server_call_id` существует без правила удаления (`NO ACTION`)
- **WHEN** выполняется инициализация схемы
- **THEN** ограничение пересоздано с правилом `ON DELETE SET NULL`
- **AND** повторная инициализация схемы не пересоздаёт ограничение (no-op)

#### Scenario: Удаление вызова обнуляет ссылку события

- **GIVEN** клиентское событие с непустым `server_call_id`, ссылающимся на вызов
- **WHEN** вызов удаляется из `rti_calls`
- **THEN** строка клиентского события сохранена, `server_call_id` установлен в NULL

### Requirement: Batch insert

Система SHALL использовать batch insert (COPY IN через `pq.CopyIn`) для эффективной массовой загрузки сущностей в БД с настраиваемым размером batch (`batch_insert_size`, по умолчанию 50000).

#### Scenario: Batch insert процедур

- **GIVEN** 1000 SQL-процедур для загрузки
- **WHEN** выполняется `BatchInsertSQLProcedures`
- **THEN** процедуры загружены через COPY IN за один batch

### Requirement: Sanitization NUL в текстовых значениях

Система SHALL перед batch-вставкой гарантировать отсутствие байта `0x00` в текстовых значениях, попадающих в PostgreSQL (query_fragments, описания процедур/контрактов, symbols и прочие текстовые поля): PostgreSQL отвергает строки с NUL (`неверная последовательность байт для кодировки "UTF8": 0x00`), что роняет вставку всего файла. Найденные NUL-байты удаляются из значения; поведение — safety-net: NUL не должен доходить до драйвера БД даже при пропуске декодером экзотической кодировки. Проверка SHALL выполняться без выделения памяти для значений без NUL (быстрый предикат, замена — только при обнаружении).

#### Scenario: Значение с NUL вставляется без ошибки

- **GIVEN** распарсенный SQL-фрагмент, текст которого содержит байты `0x00` (например, недекодированный UTF-16 файл)
- **WHEN** выполняется batch-вставка
- **THEN** значение сохранено в PostgreSQL без NUL-байтов
- **AND** вставка и файл не падают с ошибкой кодировки

#### Scenario: Значение без NUL обрабатывается без накладных расходов

- **GIVEN** обычный текст без NUL-байтов
- **WHEN** выполняется batch-вставка
- **THEN** предикат NUL не вызывает копирования строки, содержимое сохраняется как есть

#### Scenario: Вставка множества строк с NUL в разных местах

- **GIVEN** batch из сотен строк, где NUL встречается в разных текстовых полях разных строк
- **WHEN** выполняется batch-вставка
- **THEN** все строки вставлены, ни одна не содержит NUL в БД

### Requirement: Управление файлами

Система SHALL предоставлять CRUD для файлов: сохранение новых, обновление существующих, удаление по пути (`DeleteFilesByPath`), проверка существования.

#### Scenario: Удаление файлов по пути

- **GIVEN** проиндексированный проект с файлом `path/to/OldFile.sql`
- **WHEN** файл удалён и выполняется `codebase update`
- **THEN** `DeleteFilesByPath` удаляет запись файла и все связанные сущности

### Requirement: Управление scan runs

Система SHALL отслеживать запуски сканирования через таблицу `scan_runs` с метаданными: start_time, end_time, status, total_files, processed_files, а также исход прогона по файлам: `files_added` (новые пути в индексе), `files_updated` (переиндексированные изменённые файлы), `files_deleted` (пути, отсутствующие в источнике и удалённые из индекса; в режиме `--files` всегда ноль). Колонка `root_path` записи SHALL равняться `root_path` конфигурации (identity-корню) во всех режимах прогона — включая скоупированные (`update -p <каталог>`, `update --files <список>`): каталог обхода или список файлов не подменяют `root_path` записи. Скоуп прогона отражается в выводе команды (баннер и сводка), а не в `scan_runs`. Новые колонки добавляются в существующую БД идемпотентным `ALTER TABLE … ADD COLUMN IF NOT EXISTS` с bump версии схемы; записи предыдущих прогонов сохраняют нулевые значения.

Колонка `spec_mentions_pending BOOLEAN NOT NULL DEFAULT TRUE` SHALL отмечать прогоны, чей пересчёт `references_code` не подтверждён: новая запись прогона создаётся с `TRUE`; после успешного завершения пост-обработки упоминаний (включая пустое множество затронутых источников и пропуск по совпадению) колонка снимается в `FALSE` у **всех** записей. Прогон, отменённый до какого-либо изменения БД (ни один файл не сохранён, переиндексирован или удалён; привязки, default-ветка и граф связей не менялись), SHALL снимать признак только своей записи — полный резолв следующему прогону не нужен; признаки прочих записей при этом не меняются. Наличие любой записи предыдущего прогона с `TRUE` SHALL приводить текущий прогон к полному резолву — независимо от того, какие файлы менял незавершённый прогон. При обновлении схемы записи предыдущих прогонов получают `TRUE` (значение по умолчанию), поэтому первый прогон после апгрейда выполняет полный резолв. Discovery, обнаруживший смену default-ветки продукта, SHALL помечать `TRUE` все записи прогонов — текущий прогон выполняет полный резолв.

#### Scenario: Завершённый scan run

- **GIVEN** запущенный `codebase init`
- **WHEN** инициализация завершена
- **THEN** в `scan_runs` создана запись со status `completed` и метаданными

#### Scenario: Скоупированный прогон записывает корень конфигурации

- **GIVEN** `root_path` конфигурации `D:/GITHUB/GolandProjects/FA`
- **WHEN** выполняется `codebase update -p D:/GITHUB/GolandProjects/FA/fa-contracts` (или `codebase update --files list.txt`)
- **THEN** запись `scan_runs` прогона имеет `root_path = D:/GITHUB/GolandProjects/FA`
- **AND** скоуп прогона виден в выводе команды (баннер/сводка), но не в `root_path` записи

#### Scenario: Инкрементальный прогон фиксирует исход по файлам

- **GIVEN** проиндексированный проект
- **WHEN** выполняется `codebase update`, в котором добавлены новые файлы, переиндексированы изменённые и удалены отсутствующие в источнике
- **THEN** запись `scan_runs` прогона содержит ненулевые `files_added`, `files_updated`, `files_deleted`, согласующиеся со сводкой прогона в выводе команды

#### Scenario: Существующая БД получает колонки исхода

- **GIVEN** БД предыдущей версии схемы с историей `scan_runs`
- **WHEN** выполняется первый `codebase update` после апгрейда
- **THEN** в `scan_runs` присутствуют колонки `files_added`, `files_updated`, `files_deleted`
- **AND** записи предыдущих прогонов сохранились с нулевыми значениями новых колонок

#### Scenario: Признак снимается по завершении стадии

- **GIVEN** прогон с изменёнными spec-файлами
- **WHEN** пост-обработка упоминаний завершилась успешно
- **THEN** запись прогона имеет `spec_mentions_pending = FALSE`
- **AND** при ошибке стадии признак остаётся `TRUE` до следующего успешного пересчёта

#### Scenario: Отмена без изменений снимает признак только своего прогона

- **GIVEN** записи предыдущих прогонов со снятым признаком и одна «застрявшая» запись с `TRUE`
- **WHEN** новый прогон отменён до сохранения первого файла
- **THEN** запись отменённого прогона имеет `spec_mentions_pending = FALSE`
- **AND** «застрявшая» запись остаётся `TRUE`

#### Scenario: No-op прогон не накапливает незавершённых записей

- **GIVEN** завершённые прогоны, у которых признак уже снят
- **WHEN** выполняется `codebase update` без изменённых файлов
- **THEN** запись прогона после успешной пост-обработки имеет `spec_mentions_pending = FALSE`
- **AND** повторные no-op прогоны не оставляют ни одной записи с `TRUE`

#### Scenario: Незавершённая запись предыдущего прогона вызывает полный резолв

- **GIVEN** запись предыдущего прогона с `spec_mentions_pending = TRUE` (прогон прерван после смены поколений кода-файлов)
- **WHEN** выполняется следующий `codebase update`
- **THEN** пост-обработка выполняет полный резолв всех источников
- **AND** после успешного завершения все записи имеют `FALSE`

#### Scenario: Первый прогон после апгрейда помечен полным

- **GIVEN** БД предыдущей версии схемы с историей `scan_runs`
- **WHEN** применяется миграция схемы
- **THEN** колонка `spec_mentions_pending` существует, все записи предыдущих прогонов имеют `TRUE`
- **AND** после первого прогона с успешной пост-обработкой все записи имеют `FALSE`

### Requirement: Индексы для производительности

Система SHALL создавать индексы для оптимизации запросов: GIN-индекс `pg_trgm` для `query_fragments.query_text`, составные индексы для часто используемых запросов, индексы на `session_id` для RTI/TRC таблиц, составной индекс `idx_symbols_entity_type_entity_id` на `symbols(entity_type, entity_id)` для JOIN-запросов, резолвящих сущности из `relations.target_id` через unified-индекс.

Для TRC-событий система SHALL создавать составной индекс `idx_trc_events_session_spid_id` на `trc_events(session_id, spid, id)`, поддерживающий keyset-пагинацию и фильтрацию событий по одному или нескольким SPID. `InitSchema` SHALL удалять устаревший индекс `idx_trc_events_session_spid (session_id, spid)` как префикс нового индекса по существующему паттерну legacy-drop.

Для графа связей система SHALL создавать два индекса на `relations`: `idx_relations_relation_type_id` на `(relation_type, id DESC)` для запросов с фильтром только по типу связи и `idx_relations_source_type_relation_id` на `(source_type, relation_type, id DESC)` для комбинированного фильтра `source_type + relation_type` с сортировкой `ORDER BY id DESC`. Существующие составные индексы `(source_type, source_id)`, `(target_type, target_id)`, `(source_type, relation_type, source_id)`, `(target_type, relation_type, target_id)` SHALL сохраняться. `InitSchema` SHALL сохранять легаси-`DROP INDEX IF EXISTS idx_relations_relation_type` как идемпотентную чистку старых БД; имя нового индекса отличается и этой чисткой не затрагивается.

Для таблицы `files` система SHALL создавать индекс `idx_files_path` на
`files(path)` с opclass `text_pattern_ops` (колонка объявлена `TEXT`);
предикаты pre-walk запросов инкрементального update (загрузка предыдущего
состояния, поиск дубликатов поколений, backfill привязок источников) MUST быть
sargable (экранированный LIKE-префикс, единый хелпер экранирования).
Узкопрефиксные запросы с план-константным (параметризованным) LIKE-паттерном —
`update --path <подпуть>` (загрузка предыдущего состояния и поиск дубликатов
поколений по подпути) — MUST использовать индекс вместо полного
последовательного скана таблицы. Полнокорневая загрузка предыдущего состояния
(LIKE-префикс покрывает все строки корня) и bulk-backfill привязок источников
(один UPDATE с VALUES-джойном: LIKE-паттерн вычисляется из колонки джойна и
не даёт индексного диапазона; префиксы источников покрывают всё дерево)
допускают Seq Scan. Добавление индекса SHALL сопровождаться bump версии схемы:
существующие БД получают индекс штатной миграцией при следующем `InitSchema`
(update); до первого `update` после замены бинарника read-only команды
возвращают ошибку необходимости обновления схемы.

Для lookup'a контрактных таблиц по имени (мультикарта `api_table` → контракты-владельцы) система SHALL создавать функциональный индекс `idx_api_contract_tables_lower_table_name` на `api_contract_tables(LOWER(table_name))`: предикат `LOWER(table_name) = ANY($1)` MUST использовать индекс, а не последовательный скан; владельцы и признак каноничности SHALL вычисляться за один проход по таблице, без повторного чтения того же множества строк. Добавление индекса сопровождается тем же bump версии схемы.

#### Scenario: GIN-индекс для полнотекстового поиска

- **GIVEN** пустая БД
- **WHEN** выполняется `InitSchema`
- **THEN** создан GIN-индекс `pg_trgm` на `query_fragments.query_text`

#### Scenario: Индекс на symbols для JOIN по entity_id

- **GIVEN** пустая БД
- **WHEN** выполняется `InitSchema`
- **THEN** создан составной индекс `idx_symbols_entity_type_entity_id` на `symbols(entity_type, entity_id)`
- **AND** JOIN вида `symbols s ON s.entity_id = r.target_id AND s.entity_type = $1` использует этот индекс

#### Scenario: Составной индекс SPID-пагинации TRC

- **GIVEN** пустая БД
- **WHEN** выполняется `InitSchema`
- **THEN** создан индекс `idx_trc_events_session_spid_id` на `trc_events(session_id, spid, id)`
- **AND** устаревший индекс `idx_trc_events_session_spid` удалён

#### Scenario: Пагинация по SPID использует новый индекс

- **GIVEN** БД с сохранённой TRC-сессией
- **WHEN** выполняется постраничный запрос событий одного или нескольких SPID с курсором по `id`
- **THEN** план запроса использует `idx_trc_events_session_spid_id`

#### Scenario: Индексы графа связей по типу связи

- **GIVEN** пустая БД
- **WHEN** выполняется `InitSchema`
- **THEN** созданы индексы `idx_relations_relation_type_id` на `relations(relation_type, id DESC)` и `idx_relations_source_type_relation_id` на `relations(source_type, relation_type, id DESC)`
- **AND** легаси-индекс `idx_relations_relation_type` отсутствует

#### Scenario: Индекс на files(path) создаётся InitSchema

- **GIVEN** пустая БД
- **WHEN** выполняется `InitSchema`
- **THEN** создан индекс `idx_files_path` на `files(path)` с opclass `text_pattern_ops`

#### Scenario: Миграция индекса на существующей БД

- **GIVEN** БД предыдущей версии схемы с заполненной таблицей `files`
- **WHEN** выполняется `codebase update`
- **THEN** индекс `idx_files_path` создан миграцией версии схемы
- **AND** узкопрефиксный параметризованный запрос `SELECT ... FROM files WHERE path LIKE '<подпуть update --path>/%'` использует индексный скан по `idx_files_path` (структурная проверка плана при отключённом seq scan)
- **AND** до выполнения этого `update` read-only команды возвращают ошибку необходимости обновления схемы

#### Scenario: Bulk-backfill привязок источников допускает Seq Scan

- **GIVEN** БД со схемой текущей версии и заполненной таблицей `files` под несколькими источниками
- **WHEN** выполняется bulk-backfill привязок (один UPDATE с VALUES-джойном по префиксам источников)
- **THEN** привязываются все строки под префиксы источников с границей разделителя (предикат sargable-вида)
- **AND** план запроса не обязан использовать `idx_files_path`: паттерн LIKE вычисляется из колонки джойна и не даёт индексного диапазона (фактическое поведение зафиксировано канарейка-тестом плана)

#### Scenario: Lookup контрактных таблиц использует индекс

- **GIVEN** БД со схемой текущей версии и заполненной `api_contract_tables`
- **WHEN** выполняется lookup владельцев по списку имён таблиц `LOWER(table_name) = ANY($1)`
- **THEN** план запроса содержит индексный скан по `idx_api_contract_tables_lower_table_name` (проверка плана при отключённом seq scan)
- **AND** результат (владельцы и фильтр каноничности) совпадает с прежним двухпроходным lookup'ом

### Requirement: Функциональные индексы путей в files

Для пакетного резолва include-директив система SHALL создавать btree-индексы
`idx_files_lower_path` на `files(LOWER(path))` и `idx_files_lower_rel_path` на
`files(LOWER(rel_path))`. Пакетные предикаты сопоставления путей
(`LOWER(path) = ANY(...)` и `LOWER(rel_path) = ANY(...)`, в production-форме —
отдельные ветки запроса) SHALL обеспечиваться индексным планом; проверка
выполняется при отключённом последовательном скане. Добавление индексов SHALL
сопровождаться bump версии схемы: существующие БД получают индексы штатной
миграцией при следующем `InitSchema` (`update`); до первого `update` после
замены бинарника read-only команды возвращают ошибку необходимости обновления
схемы.

#### Scenario: Индексы создаются InitSchema

- **GIVEN** пустая БД
- **WHEN** выполняется `InitSchema`
- **THEN** созданы индексы `idx_files_lower_path` на `files(LOWER(path))` и
  `idx_files_lower_rel_path` на `files(LOWER(rel_path))`

#### Scenario: Миграция на существующей БД

- **GIVEN** БД предыдущей версии схемы с заполненной таблицей `files`
- **WHEN** выполняется `codebase update`
- **THEN** оба индекса созданы миграцией версии схемы
- **AND** до выполнения этого `update` read-only команды возвращают ошибку
  необходимости обновления схемы

#### Scenario: Пакетный резолв использует индексы

- **GIVEN** БД с индексами и заполненной таблицей `files`
- **WHEN** выполняются пакетные предикаты сопоставления путей в production-форме
  (ветка по `LOWER(path)` и ветка по `LOWER(rel_path)`) при отключённом
  последовательном скане
- **THEN** ветка по `LOWER(path)` использует `idx_files_lower_path`, ветка по
  `LOWER(rel_path)` — `idx_files_lower_rel_path`

### Requirement: Nullable helpers

Система SHALL предоставлять nullable-хелперы (`NullableString`, `NullableInt`, `NullableInt64`) для корректной работы с NULL-значениями в PostgreSQL.

#### Scenario: Nullable string

- **GIVEN** значение, которое может быть NULL
- **WHEN** выполняется вставка через `NullableString`
- **THEN** в БД сохранён NULL, а не пустая строка

### Requirement: Context propagation во всех методах store

Система SHALL принимать `context.Context` первым аргументом во всех методах слоя store: `InitSchemaCtx`, `WithBatchTxCtx`, lookup-методы (`FindLatest*`, `Find*ByFile` в `db_lookup_*.go`), batch insert (`db_insert_*.go`), CRUD для файлов и scan runs. Все SQL-вызовы выполняются через `ExecContext`/`QueryContext`/`QueryRowContext` (а не через `Exec`/`Query` без контекста). Это позволяет проксировать ctx таймаутов tool-ов (см. `mcp-transport-tools`), отмену CLI-pipeline и shutdown-сигналы вплоть до SQL-запросов. `InitSchema()` без ctx сохранён только как deprecated-обёртка.

#### Scenario: Контекст доходит до SQL

- **GIVEN** вызывается `WithBatchTxCtx(ctx, fn)` для batch insert
- **WHEN** ctx отменяется во время выполнения `fn`
- **THEN** SQL-операции внутри `fn` прерываются (`ExecContext` возвращает `ctx.Err()`)
- **AND** транзакция откатывается

#### Scenario: Lookup с контекстом

- **GIVEN** вызывается `FindLatestSQLProcedureIDsByNames(ctx, names)` во время постобработки
- **WHEN** ctx отменён пользователем (Ctrl+C)
- **THEN** SQL-запрос прерывается, возвращается `ctx.Err()`, горутины постобработки завершаются

### Requirement: DSN-экранирование значений

Система SHALL строить libpq keyword/value DSN из конфигурации через `FormatDSN(cfg)` с экранированием каждого значения через `quoteDSNValue`. Значения с пробелами, одинарной кавычкой или backslash оборачиваются в одинарные кавычки, внутри которых `'` и `\` экранируются backslash-ом (`\'`, `\\`). Удвоение кавычки (как в SQL-литералах) НЕ используется, т.к. парсер `lib/pq` `parseOpts` трактует любую неэкранированную `'` как конец значения, а одиночный `\` съедает как escape. Это критично для паролей, содержащих спецсимволы (доработка «review-dsn-race-fix»).

#### Scenario: Пароль с пробелом

- **GIVEN** конфигурация с `password = "my secret"`
- **WHEN** `NewDB` вызывает `FormatDSN(cfg)`
- **THEN** DSN содержит `password='my secret'` (значение в кавычках)

#### Scenario: Пароль с одинарной кавычкой

- **GIVEN** конфигурация с `password = "p'ass"`
- **WHEN** `FormatDSN(cfg)` строит DSN
- **THEN** DSN содержит `password='p\'ass'` (кавычка экранирована backslash-ом)
- **AND** `lib/pq` корректно парсит DSN, подключение устанавливается

#### Scenario: Простое значение без экранирования

- **GIVEN** конфигурация с `user = "codebase"` (без спецсимволов)
- **WHEN** `FormatDSN(cfg)` строит DSN
- **THEN** DSN содержит `user=codebase` (без кавычек)

### Requirement: HasCompletedInit — признак завершённой инициализации

Система SHALL предоставлять метод `HasCompletedInit(ctx)`, проверяющий, была ли уже завершена первичная инициализация индекса (наличие записи `scan_runs` со статусом `completed`). Используется в `systemsvc.ExecuteHealth` для определения `index readiness` без необходимости отдельных запросов по сущностям.

#### Scenario: Проект не инициализирован

- **GIVEN** пустая БД (только схема)
- **WHEN** `systemsvc` вызывает `HasCompletedInit(ctx)`
- **THEN** возвращено `false, nil`

#### Scenario: Проект инициализирован

- **GIVEN** БД с завершённой записью `scan_runs.status = completed`
- **WHEN** `systemsvc.ExecuteHealth` вызывает `HasCompletedInit(ctx)`
- **THEN** возвращено `true, nil`, и `index readiness` отмечен как готов

### Requirement: Сущности спек с привязкой к продукту

Система SHALL создавать таблицы спек по общей модели сущностей: каждая с FK `file_id` REFERENCES files ON DELETE CASCADE (повторная индексация файла каскадно пересоздаёт его сущности спек); `spec_configs` и `spec_capabilities` дополнительно несут `ds_product_id`. `spec_capabilities.parent_id` ссылается на `spec_capabilities` (ON DELETE SET NULL) для иерархии вложенных директорий; `spec_requirements.capability_id`, `spec_scenarios.requirement_id`, `spec_usecase_steps.usecase_id`, `spec_change_delta.change_id` — обязательные FK с CASCADE. Связи между сущностями спек и с кодом хранятся ТОЛЬКО в существующей полиморфной `relations` (новые relation_type: `depends_on_capability`, `usecase_involves`, `references_code`, `change_modifies`); иерархия, выражаемая FK, в relations НЕ дублируется.

#### Scenario: Каскадное обновление spec.md

- **GIVEN** ранее проиндексированный `spec.md` с capability, требованиями и сценариями
- **WHEN** файл переиндексируется (новый file_id)
- **THEN** старые записи spec_capabilities/spec_requirements/spec_scenarios удалены каскадно по file_id, новые вставлены

#### Scenario: Иерархия через parent_id

- **GIVEN** capability `FORMS/0409120/usage` внутри контейнера `FORMS/0409120`
- **WHEN** выполняется запрос иерархии
- **THEN** связь ребёнок→родитель читается из `parent_id` без обращения к relations

### Requirement: Полнотекстовые индексы спек

Система SHALL создавать для полнотекстового слоя спек: GIN-индексы на `search_vector` (tsvector, конфигурация 'russian') таблиц `spec_capabilities`, `spec_requirements`, `spec_scenarios`, `spec_usecases`; GIN-индекс pg_trgm на текстовых полях спек для поиска технических идентификаторов; btree-индексы на `spec_capabilities (LOWER(capability_name))`, `(spec_config_id)`, `(parent_id)`, `spec_requirements (capability_id)`, `spec_scenarios (requirement_id)`, `spec_usecases (spec_config_id)`, `spec_usecase_steps (usecase_id, flow_kind, step_order)`, `spec_code_mentions (LOWER(mention_name))`, `(source_type, source_id)`, `(file_id)`, `spec_scenarios (file_id)`, `spec_usecases (file_id)`, `spec_change_delta (change_id)`, `spec_vocab (term)` (уникальный), `spec_embeddings (spec_id, embed_level)`. Индекс `idx_spec_code_mentions_file_id` на `spec_code_mentions(file_id)` SHALL обслуживать загрузку упоминаний по списку spec-файлов инкрементальной пост-обработки и каскадное удаление упоминаний при удалении строк `files` (FK `ON DELETE CASCADE`); до его появления обе операции выполнялись последовательным сканом. Индексы `idx_spec_scenarios_file_id` и `idx_spec_usecases_file_id` SHALL обслуживать выборку источников-сущностей инкрементальной пост-обработки по `file_id` и каскадное удаление сценариев и usecase'ов при удалении строк `files`; до их появления выборка сценариев по файлу при разборе spec-файла и каскадные удаления выполнялись последовательным сканом. Новые relation_type (`depends_on_capability`, `usecase_involves`, `references_code`, `change_modifies`) не требуют отдельных индексов спек — доступ к графу связей обеспечивается индексами таблицы `relations` (см. требование «Индексы для производительности»).

#### Scenario: GIN-индексы полнотекста

- **GIVEN** пустая БД
- **WHEN** выполняется `InitSchema`
- **THEN** созданы GIN-индексы search_vector на четырёх таблицах спек и pg_trgm-индекс для технических идентификаторов

#### Scenario: Уникальность словаря

- **GIVEN** повторная вставка термина `CON_STP_MassAccrual` в `spec_vocab`
- **WHEN** выполняется batch insert словаря
- **THEN** дубликат не создаётся (уникальный индекс по term)

#### Scenario: Индекс file_id упоминаний

- **GIVEN** пустая БД
- **WHEN** выполняется `InitSchema`
- **THEN** созданы индексы `idx_spec_code_mentions_file_id` на `spec_code_mentions(file_id)`, `idx_spec_scenarios_file_id` на `spec_scenarios(file_id)`, `idx_spec_usecases_file_id` на `spec_usecases(file_id)`
- **AND** на БД предыдущей версии схемы индексы создаются миграцией при первом `update`

### Requirement: Batch insert для сущностей спек

Система SHALL загружать сущности спек batch insert (COPY IN, `pq.CopyIn`) по образцу существующих сущностей: `BatchInsertSpecCapabilities`, `BatchInsertSpecRequirements`, `BatchInsertSpecScenarios`, `BatchInsertSpecUsecases` (+steps), `BatchInsertSpecChanges` (+delta), `BatchInsertSpecCodeMentions`, `BatchInsertSpecVocab`, `BatchInsertSpecEmbeddings`. Размер batch — общий `batch_insert_size`. Batch insert MUST NOT заполнять tsvector-колонки `search_vector` при вставке: векторы spec-сущностей SHALL заполняться одним идемпотентным проходом после завершения фазы обхода прогона (`WHERE search_vector IS NULL`) — тем же проходом, что и векторы процедур/контрактов (см. требование «FTS-индексация описаний процедур и контрактов»).

#### Scenario: Массовая загрузка требований

- **GIVEN** 60 000 распарсенных требований
- **WHEN** выполняется `BatchInsertSpecRequirements`, затем проход векторов после фазы обхода
- **THEN** требования загружены через COPY IN батчами
- **AND** `search_vector` заполнен для каждой записи по завершении прогона

### Requirement: Снапшот статистики индекса

Система SHALL хранить снапшот агрегированной статистики индекса в таблице `stats_snapshot` (одна актуальная строка), создаваемой в `InitSchema`. Снапшот SHALL содержать значения счётчиков статистики, поколение LSA (`lsa_generation`), для которого он посчитан, и момент записи, и SHALL перезаписываться целиком по завершении полной (`init`) и инкрементальной (`update`) индексации.

#### Scenario: Создание таблицы снапшота

- **GIVEN** пустая БД
- **WHEN** выполняется `InitSchema`
- **THEN** создана таблица `stats_snapshot` для хранения актуального снапшота статистики

#### Scenario: Снапшот перезаписывается

- **GIVEN** в `stats_snapshot` есть снапшот от предыдущей индексации
- **WHEN** завершается `update`
- **THEN** актуальная строка `stats_snapshot` заменена новыми значениями счётчиков
- **AND** в таблице остаётся одна актуальная строка

### Requirement: Признак is_generated в схеме файлов

Таблица `files` SHALL содержать колонку `is_generated BOOLEAN NOT NULL DEFAULT FALSE`. Миграция добавления колонки MUST быть идемпотентной (`ADD COLUMN IF NOT EXISTS`). Backfill существующих записей, соответствующих конвенциям генерируемых копий (сегмент пути `UPLOAD` без учёта регистра, расширение `t01`), SHALL выполняться однократно как именованная миграция с маркером в таблице учёта миграций: после применения маркера повторные прогоны инициализации схемы SHALL NOT выполнять backfill-обновление и сканирование таблицы `files`. Новые записи SHALL получать признак от индексатора при вставке.

#### Scenario: Новая инициализация

- **GIVEN** пустая база данных
- **WHEN** выполняется `codebase init` и создание схемы
- **THEN** таблица `files` создана с колонкой `is_generated`, новые записи получают признак от индексатора

#### Scenario: Существующая база после update без переиндексации

- **GIVEN** база данных с ранее проиндексированными копиями `*/UPLOAD/*.sql` и `*.t01`, у которых `is_generated` ещё не заполнен
- **WHEN** выполняется первый прогон инициализации схемы с именованной backfill-миграцией (в том числе при `codebase update`)
- **THEN** записи копий помечены `is_generated = true`, записи канонических исходников остались `false`
- **AND** применение миграции зафиксировано маркером в таблице учёта миграций

#### Scenario: Повторные прогоны инициализации без переиндексации

- **GIVEN** база данных с применённым маркером backfill-миграции
- **WHEN** выполняется повторная инициализация схемы (в том числе после bump версии по другим причинам)
- **THEN** backfill-обновление не выполняется, таблица `files` не сканируется
- **AND** результат пометки копий не меняется

### Requirement: Колонка owner_name в symbols и backfill-миграция

Таблица `symbols` SHALL содержать колонку `owner_name TEXT NOT NULL
DEFAULT ''`, добавляемую на существующих БД идемпотентно (`ALTER TABLE
... ADD COLUMN IF NOT EXISTS` после `CREATE TABLE`, по образцу
`files.is_generated`) и присутствующую в DDL свежих БД; изменение состава
DDL сопровождается bump маркера версии схемы (readonly-schema-policy).
Заполнение `owner_name` существующих строк SHALL выполняться однократной
именованной миграцией `symbols_owner_name_backfill_v1` с маркером в
таблице учёта миграций: UPDATE SHALL быть сужен на строки типов
`method`/`component` (для остальных типов DEFAULT `''` уже семантически
равен значению прежнего runtime-выражения), выполняться set-based
(`UPDATE ... FROM` к `pas_methods`/`pas_classes` и
`dfm_components`/`dfm_forms`, без per-row коррелированных подзапросов) и
давать для строк с резолвнутыми классом/формой значение, семантически
равное прежнему runtime-выражению ключа владельца, а для нерезолвнутых —
пустую строку (имя класса-ссылки не сохранено в индексе и backfill не
восстанавливает его). После применения маркера повторные прогоны
инициализации схемы SHALL NOT выполнять backfill. Новые записи
SHALL получать значение от индексатора при вставке.

#### Scenario: Существующая БД получает колонку и backfill

- **GIVEN** БД предыдущей версии схемы с символами `method`/`component`, чьи классы и формы резолвнуты
- **WHEN** выполняется первый `codebase update` после апгрейда
- **THEN** колонка `symbols.owner_name` добавлена и заполнена для method-строк именами резолвнутых классов, для component-строк — классами форм
- **AND** применение миграции зафиксировано маркером `symbols_owner_name_backfill_v1`

#### Scenario: Повторные прогоны — no-op

- **GIVEN** БД с применённым маркером backfill-миграции
- **WHEN** выполняется повторная инициализация схемы (в том числе после bump версии по другим причинам)
- **THEN** backfill-обновление не выполняется: вручную изменённый `owner_name` строки не возвращается миграцией к вычисленному значению

#### Scenario: Свежая БД — колонка без backfill

- **GIVEN** пустая БД
- **WHEN** выполняется `codebase init`
- **THEN** таблица `symbols` создана с колонкой `owner_name`
- **AND** backfill-миграция зафиксирована маркером без обновления строк (легаси-данных нет)

#### Scenario: Строки прочих типов не переписываются

- **GIVEN** БД предыдущей версии схемы с большим числом символов типов `procedure`, `table`, `class` и прочих, кроме `method`/`component`
- **WHEN** применяется миграция `symbols_owner_name_backfill_v1`
- **THEN** у символов прочих типов `owner_name` остаётся пустой строкой (значение DEFAULT)
- **AND** UPDATE затрагивает только строки типов `method`/`component`

#### Scenario: Легаси-методы с нерезолвнутым классом получают пустого владельца

- **GIVEN** БД предыдущей версии схемы с method-строками, чьи классы не резолвнуты (`class_id = 0` или класс отсутствует в `pas_classes`)
- **WHEN** применяется миграция `symbols_owner_name_backfill_v1`
- **THEN** у таких строк `owner_name` остаётся пустой строкой
- **AND** строки дедуплицируются по пустому ключу владельца до переиндексации их файлов

### Requirement: Пакетный name-based lookup с приоритетом канона

Пакетные lookup-функции store, сопоставляющие имена сущностям по всему индексу (процедуры, таблицы, формы, SMF-инструменты, PAS-методы, API-контракты, отчётные формы, а также карты продукт/параметры процедур), SHALL выбирать кандидата по приоритету: не-генерируемый источник (`is_generated = false`) → источник того же продукта, что и контекст запроса → стабильный детерминированный tie-break для остаточных дублей. Регистр имён не значим. Нулевой (не заданный) продуктовый контекст допустим: в этом случае продукт-предпочтение не применяется, но приоритет не-копий сохраняется. Мультикарта контрактных таблиц (`api_table` → контракты-владельцы) SHALL возвращать только контракты-не-копии, если среди владельцев есть хотя бы один не-копия, и всех владельцев — иначе.

#### Scenario: Копия с большим id проигрывает источнику

- **GIVEN** в индексе процедура `P` из канонического источника `SERVER/.../P.sql` (`is_generated = false`) и одноимённая копия `.../UPLOAD/P.sql` (`is_generated = true`), id копии больше
- **WHEN** выполняется пакетный lookup процедуры по имени `P` с продуктовым контекстом
- **THEN** возвращён id канонического источника, а не копии

#### Scenario: Кросс-продуктовый кандидат проигрывает продукту контекста

- **GIVEN** в индексе процедура `P` существует в продукте A (не-копия) и в продукте B (не-копия), контекст запроса — продукт B
- **WHEN** выполняется пакетный lookup по имени `P`
- **THEN** возвращён кандидат продукта B

#### Scenario: Продуктовый контекст не задан — копии по-прежнему проигрывают

- **GIVEN** в индексе процедура `P` из канонического источника и из копии `UPLOAD`, продуктовый контекст не задан
- **WHEN** выполняется пакетный lookup по имени `P`
- **THEN** возвращён id канонического источника

#### Scenario: Карта продуктов процедур не берёт продукт от копии

- **GIVEN** процедура `P` существует в каноническом источнике продукта A и в копии `UPLOAD` продукта B (id копии больше), запрошена карта «имя → продукт»
- **WHEN** выполняется пакетный lookup продуктов по имени `P`
- **THEN** для `P` возвращён продукт A

#### Scenario: Контрактные таблицы фильтруют копии при наличии не-копий

- **GIVEN** контрактная таблица `T` декларирована в контракте-копии (`is_generated = true`) и в каноническом контракте (`is_generated = false`)
- **WHEN** выполняется lookup контрактов-владельцев по имени таблицы `T`
- **THEN** возвращён только канонический контракт

### Requirement: Сброс таблиц кодовой базы (ResetCodebaseTables)

Store SHALL предоставлять метод `ResetCodebaseTables(ctx)`, очищающий одним statement `TRUNCATE TABLE ... CASCADE` все таблицы, заполняемые парсерами кодовой базы: файлы и символы (`files`, `symbols`, `ds_products`, `stats_snapshot`); SQL (`sql_procedures`, `sql_tables`, `sql_columns`, `sql_column_definitions`, `sql_index_definitions`, `sql_index_definition_fields`, `reg_table_name`); PAS/H/JS/SMF/DFM (`pas_units`, `pas_classes`, `pas_methods`, `pas_fields`, `h_files_defines`, `js_functions`, `js_constants`, `smf_instruments`, `dfm_forms`, `dfm_components`); отчёты (`report_forms`, `report_fields`, `report_params`, `vb_functions`); фрагменты/include (`query_fragments`, `include_directives`); API XML (`api_business_objects`, `api_contracts`, `api_contract_params`, `api_contract_tables`, `api_contract_table_fields`, `api_business_object_params`, `api_business_object_tables`, `api_business_object_table_fields`, `api_business_object_table_indexes`, `api_business_object_table_index_fields`, `api_contract_return_values`, `api_contract_contexts`, `api_macro_invocations`); связи и retcode (`relations`, `ds_return_codes`); признак таблиц в памяти (`memory_tables`); LSA корпуса описаний (`desc_vocab`, `desc_embeddings`); спеки (`spec_configs`, `spec_capabilities`, `spec_requirements`, `spec_scenarios`, `spec_usecases`, `spec_usecase_steps`, `spec_changes`, `spec_change_delta`, `spec_code_mentions`, `spec_vocab`, `spec_embeddings`). Метод SHALL сохранять таблицы анализаторов и служебные: `rti_sessions`, `rti_calls`, `rti_params`, `rti_checkpoints`, `rti_blog_blocks`, `rti_blog_tables`, `rti_client_events`, `trc_sessions`, `trc_events`, `schema_migrations`, `scan_runs`. Полный список усекаемых таблиц фиксируется тестом; если у сохраняемых таблиц появятся FK на усекаемые, тест SHALL это обнаружить. Метод идемпотентен и безопасен для пустых таблиц.

#### Scenario: После сброса таблицы кодовой базы пусты, анализаторы не тронуты

- **GIVEN** БД с заполненным индексом и сохранёнными RTI/TRC-сессиями
- **WHEN** выполняется `ResetCodebaseTables`
- **THEN** все таблицы кодовой базы из списка усечения пусты
- **AND** строки `rti_sessions`, `rti_calls`, `rti_client_events`, `trc_sessions`, `trc_events` остались на месте
- **AND** `schema_migrations` не изменилась

#### Scenario: История scan_runs сохраняется

- **GIVEN** БД с несколькими завершёнными прогонами в `scan_runs` и связанными записями в `files`
- **WHEN** выполняется `ResetCodebaseTables`
- **THEN** записи `files` удалены
- **AND** строки истории `scan_runs` остались на месте

#### Scenario: Идемпотентность на пустой БД

- **GIVEN** БД после `InitSchema` без данных
- **WHEN** выполняется `ResetCodebaseTables`
- **THEN** метод завершается без ошибок
- **AND** повторный вызов также завершается без ошибок

#### Scenario: Записи признака таблиц в памяти усекаются вместе с индексом

- **GIVEN** БД с заполненными `memory_tables`
- **WHEN** выполняется `ResetCodebaseTables`
- **THEN** `memory_tables` пуста — таблица входит в список усечения, а не в сохраняемые

#### Scenario: Записи реестра таблиц усекаются вместе с индексом

- **GIVEN** БД с заполненным `reg_table_name` (backfill или индексация)
- **WHEN** выполняется `ResetCodebaseTables`
- **THEN** `reg_table_name` пуста — таблица входит в список усечения, а не в сохраняемые

### Requirement: FTS-индексация описаний процедур и контрактов

Схема SHALL хранить описание SQL-процедуры в колонке `sql_procedures.description`
типа `TEXT`, добавляемой идемпотентной миграцией (`ADD COLUMN IF NOT EXISTS`).
Схема SHALL поддерживать полнотекстовые векторы:
`sql_procedures.search_vector` (имя процедуры — вес A, описание — вес B,
конфигурация `'russian'`) и `api_contracts.search_vector` (имя контракта — вес A,
краткое и полное описание — вес B). На оба вектора SHALL существовать GIN-индексы;
на `sql_procedures.description` SHALL существовать trgm-GIN-индекс для частичных
совпадений. Бэкфилл векторов SHALL выполняться одним идемпотентным SQL-обновлением
(`WHERE search_vector IS NULL`) после завершения фазы обхода прогона — в обоих
режимах `init` и `update`, без переиндексации файлов; обновления векторов в
файловых транзакциях фазы обхода SHALL NOT выполняться. По завершении прогона
векторы MUST быть заполнены с теми же весами, что и при per-file заполнении.

#### Scenario: Миграция на существующей БД

- **GIVEN** проиндексированная БД предыдущей версии схемы
- **WHEN** выполняется `InitSchema`
- **THEN** колонка `sql_procedures.description` и FTS-индексы созданы,
  существующие данные не повреждены

#### Scenario: Бэкфилл вектора контрактов без переиндексации

- **GIVEN** проиндексированная БД с заполненными `api_contracts.full_description`
- **WHEN** выполняется бэкфилл `search_vector`
- **THEN** векторы контрактов заполнены и поиск по описаниям контрактов работает
  без переиндексации файлов

#### Scenario: Описание появляется после перепарсинга

- **GIVEN** БД после миграции, где `sql_procedures.description` пуст
- **WHEN** файл с процедурой перепарсивается (полная пересборка или инкрементальный
  update изменённого файла)
- **THEN** колонка `description` заполнена, а вектор процедуры заполнен проходом
  бэкфилла по завершении прогона

#### Scenario: Per-file обновления векторов отсутствуют

- **GIVEN** фаза обхода прогона вставляет процедуры и контракты
- **WHEN** выполняются файловые транзакции фазы
- **THEN** в файловых транзакциях не выполняется `UPDATE … search_vector`
- **AND** по завершении прогона все вставленные векторы заполнены

#### Scenario: Идемпотентный повтор прохода

- **GIVEN** завершённый прогон с заполненными векторами
- **WHEN** проход бэкфилла выполняется повторно
- **THEN** обновления строк не происходит

### Requirement: Хранение LSA-публикаций корпуса описаний

Схема SHALL хранить публикации LSA-поколений корпуса описаний в таблицах
`desc_vocab` (generation, term, doc_freq, idf) и `desc_embeddings` (generation,
entity_type, entity_id, embed_text, embedding, embed_method, embed_dim),
ключённых по generation, — по образцу `spec_vocab`/`spec_embeddings`.
Публикация нового поколения SHALL быть транзакционной (удаление поколения +
вставка атомарно); при смене поколения SHALL сохраняться текущее и предыдущее
поколение, остальные удаляться.

#### Scenario: Публикация поколения desc-модели

- **GIVEN** обученная desc-LSA-модель с набором терминов и эмбеддингов
- **WHEN** выполняется публикация поколения
- **THEN** `desc_vocab` и `desc_embeddings` содержат строки нового generation,
  записи атомарно заменены

#### Scenario: Удержание предыдущего поколения

- **GIVEN** опубликованы поколения G1, G2, G3 последовательно
- **WHEN** публикуется G4
- **THEN** остаются только G3 (текущее) и G2 (предыдущее), G1 удалена

### Requirement: Прямая привязка PAS-сущностей к файлу

Таблицы `pas_classes`, `pas_methods`, `pas_fields` SHALL содержать колонку `file_id BIGINT NOT NULL` с внешним ключом `REFERENCES files(id) ON DELETE CASCADE` — по единой модели остальных таблиц сущностей (sql_procedures, dfm_forms и т.д.). На колонке `file_id` каждой из трёх таблиц SHALL существовать btree-индекс (`idx_pas_classes_file_id`, `idx_pas_methods_file_id`, `idx_pas_fields_file_id`): без него каждое каскадное удаление файла выполняет seq scan по таблице. Batch insert (COPY IN) этих таблиц SHALL заполнять `file_id` из контекста индексируемого файла тем же значением, что и `pas_units`.

Миграция схемы на существующей БД MUST быть идемпотентной и НЕ требовать переиндексации: добавление колонки (`ADD COLUMN IF NOT EXISTS`), удаление строк с разрушенной цепочкой привязки (классы/методы с несуществующим `unit_id`, поля с несуществующим или NULL `class_id`), backfill `file_id` из цепочки `pas_units` (классы и методы — через `unit_id`; поля — через `class_id → unit_id`), затем `SET NOT NULL` и FK-констрейнт. Повторный запуск миграции на уже мигрированной БД MUST быть no-op.

#### Scenario: Свежая инициализация схемы

- **GIVEN** пустая БД PostgreSQL
- **WHEN** выполняется `InitSchema`
- **THEN** таблицы `pas_classes`, `pas_methods`, `pas_fields` созданы с колонкой `file_id NOT NULL`, FK на `files(id)` с `ON DELETE CASCADE` и индексами `idx_pas_*_file_id`

#### Scenario: Миграция существующей БД без переиндексации

- **GIVEN** проиндексированная БД предыдущей версии схемы (902k методов, 58k классов, 295k полей без `file_id`)
- **WHEN** выполняется `InitSchema` (в т.ч. при `codebase update`)
- **THEN** колонка `file_id` добавлена и заполнена backfill-ом из `pas_units` для всех строк
- **AND** существующие данные не переиндексируются и не повреждаются
- **AND** повторный запуск `InitSchema` не меняет результат

#### Scenario: Сироты удаляются при миграции

- **GIVEN** БД содержит строки `pas_methods` с несуществующим `unit_id` (накопленные инкрементальными update до миграции)
- **WHEN** выполняется миграция схемы
- **THEN** такие строки удалены до backfill
- **AND** после миграции запрос «методы без валидного юнита» возвращает 0 строк

#### Scenario: Каскадное удаление .pas-файла

- **GIVEN** проиндексированный `.pas`-файл с юнитом, классами, методами и полями
- **WHEN** файл исчезает из дерева и выполняется `codebase update` (удаление строки `files`)
- **THEN** связанные `pas_units`, `pas_classes`, `pas_methods`, `pas_fields` удалены каскадно
- **AND** строк-сирот в этих таблицах не остаётся

#### Scenario: Batch insert заполняет file_id

- **GIVEN** распарсенный `.pas`-файл с классами, методами и полями в per-file транзакции
- **WHEN** выполняется batch insert PAS-сущностей
- **THEN** каждая новая строка трёх таблиц содержит `file_id` вставляемого файла
- **AND** повторная индексация того же файла не оставляет строк со старым `file_id`

### Requirement: ANALYZE после индексации

После успешного завершения прогона `init` или `update` система SHALL выполнять
`ANALYZE` таблиц кодовой базы, изменяемых индексацией (включая `symbols`,
`query_fragments`, `sql_tables`, `sql_procedures`, `files`), чтобы
статистика планировщика соответствовала данным после массовых вставок и
удалений. Сразу после ANALYZE система SHALL выполнять `VACUUM (ANALYZE)`
churn-таблицы `relations`: глобально пересобираемые на каждом прогоне семейства
рёбер (`references_code`, `depends_on_capability`, `usecase_involves`,
`change_modifies`, `subscribes_to_event`) оставляют в ней мёртвые кортежи,
очистка возвращает занятое ими место, а `ANALYZE` в составе VACUUM строится
по очищенной таблице — без мёртвых кортежей перевставки. `relations` исключается из
списка ANALYZE, чтобы не анализироваться дважды. VACUUM выполняется вне
транзакций прогона; ошибка VACUUM MUST NOT проваливать результат прогона —
фиксируется предупреждение в лог, данные индекса остаются зафиксированными.
Команды, не изменяющие данные (query, stats, health, review, mcp), MUST NOT
выполнять ANALYZE или VACUUM.

#### Scenario: Update обновляет статистику планировщика

- **GIVEN** БД с устаревшей статистикой после массового инкрементального update
- **WHEN** выполняется `codebase update` с изменёнными файлами
- **THEN** прогон завершается успешно, статистика таблиц кодовой базы обновлена (pg_stat_user_tables.last_analyze заполнен свежей датой)
- **AND** для `relations` заполнены свежие `last_vacuum` и `last_analyze`

#### Scenario: VACUUM очищает churn-таблицу после прогона

- **GIVEN** БД, где в `relations` после предыдущего прогона накоплены мёртвые кортежи (`n_dead_tup > 0`)
- **WHEN** выполняется `codebase update`
- **THEN** по завершении прогона `pg_stat_user_tables.n_dead_tup` для `relations` равен нулю либо не превышает доли версий, удерживаемых открытыми на момент VACUUM транзакциями (ANALYZE в составе VACUUM даёт выборочную оценку; допуск в тестах — до 0.5 % живых строк)
- **AND** `last_vacuum` для `relations` обновлено временем завершения прогона
- **AND** `pg_class.reltuples` для `relations` соответствует числу живых строк с точностью типа `real` (при ~20 млн строк шаг представления равен 2)

#### Scenario: Ошибка ANALYZE не проваливает прогон

- **GIVEN** завершившийся индексационный прогон и ANALYZE, завершающийся ошибкой (например, отмена по контексту)
- **WHEN** фиксируется результат прогона
- **THEN** прогон считается успешным, данные индекса зафиксированы
- **AND** в лог записано предупреждение об ошибке ANALYZE

#### Scenario: Ошибка VACUUM не проваливает прогон

- **GIVEN** завершившийся индексационный прогон и VACUUM, завершающийся ошибкой (например, отмена по контексту или отсутствие права на обслуживание таблицы)
- **WHEN** фиксируется результат прогона
- **THEN** прогон считается успешным, данные индекса зафиксированы
- **AND** в лог записано предупреждение об ошибке VACUUM

#### Scenario: Read-only команда не выполняет ANALYZE

- **GIVEN** БД с проиндексированным проектом
- **WHEN** выполняется `codebase query symbol --name MyProc`
- **THEN** статистика и состояние таблиц не обновляются (`last_analyze` и `last_vacuum` не меняются)

### Requirement: Backfill-миграции источников существования таблиц

Введение таблицы `reg_table_name` и исправление извлечения имён таблиц
сопровождается bump маркера версии схемы (readonly-schema-policy).
Заполнение новых и исправление унаследованных данных на существующих БД
SHALL выполняться однократными именованными SQL-миграциями с маркерами в
таблице учёта миграций, без реиндексации исходников:

- `reg_table_name_backfill_v1` — вставка регистраций из `query_fragments`
  (регулярное извлечение `__REG_TABLE_NAME__(<имя>)` из `query_text`
  фрагментов, содержащих маркер, в том числе имён в квадратных скобках;
  полные `--`-строки вырезаются до извлечения, как их пропускает парсер;
  line_number — стартовая строка фрагмента);
- `sql_table_creators_backfill_v1` — вставка создателей таблиц
  (контекст `create` в `sql_tables` и соответствующие строки `symbols`) из
  `query_fragments` для операторов `CREATE [модификаторы] TABLE` с
  schema/db-префиксом имени или модификатором (`dbo.<t>`, `MIDDLE..<t>`,
  `UNLOGGED`): именем считается последний непустой сегмент dotted-имени;
- `sql_tables_prefix_garbage_cleanup_v1` — удаление унаследованного мусора
  префиксной экстракции: строки `sql_tables`, `sql_column_definitions` и
  `sql_columns` с `table_name` `dbo`/`MIDDLE`, строки
  `sql_index_definitions` с `table_name` `dbo`/`MIDDLE`, строка
  `sql_procedures` с `proc_name = 'dbo'` вместе с её входящими рёбрами
  `calls_procedure`, строки `symbols` типов `table`/`procedure` с именем
  `dbo`/`MIDDLE`, рёбра `relations`,
  указывающие на удаляемые строки `sql_tables`, и записи
  `sql_column_definitions` с `definition_kind = 'alter_add'`, чьё определение
  начинается с ключевого слова constraint-семьи (`CONSTRAINT`, `PRIMARY`,
  `FOREIGN`, `UNIQUE`, `CHECK`, `DEFAULT`, `COLUMN`).

После применения маркеров повторные прогоны инициализации схемы SHALL NOT
повторять вставки и удаления. Свежая БД получает маркеры без легаси-данных.
Новые записи во всех прогонах SHALL поставляться индексатором при вставке
(переиндексация файла обновляет его строки обычным каскадом).

#### Scenario: Существующая БД получает реестр и создателей

- **GIVEN** БД предыдущей версии схемы с проиндексированным FA (фрагменты `create table dbo.tReplTables` и `__REG_TABLE_NAME__(tKey)` в `query_fragments`)
- **WHEN** выполняется первый `codebase update` после апгрейда
- **THEN** в `sql_tables` есть создатель `tReplTables` с context=`create`, в `symbols` — соответствующий символ
- **AND** в `reg_table_name` есть регистрация `tKey` с file_id файла `ProductTable.sql`
- **AND** применение миграций зафиксировано маркерами в `schema_migrations`

#### Scenario: Мусор префиксной экстракции удалён

- **GIVEN** БД предыдущей версии схемы с мусорными строками: `sql_tables`, `sql_column_definitions` и `sql_columns` с `table_name` `dbo`/`MIDDLE`, `sql_index_definitions` с `table_name = 'MIDDLE'`, `sql_procedures` с `proc_name = 'dbo'` и его входящим ребром `calls_procedure`, `symbols` типов `table`/`procedure` с именем `dbo`/`MIDDLE`, `relations` на эти строки `sql_tables`
- **WHEN** выполняется миграция очистки
- **THEN** мусорных строк нет ни в одной из перечисленных таблиц, символов `dbo`/`MIDDLE` типов `table`/`procedure` нет, рёбер на удалённые строки нет
- **AND** легитимные сущности с именем `MIDDLE` других типов (например, define) остаются

#### Scenario: Закомментированная регистрация не вставляется

- **GIVEN** БД с фрагментом, содержащим строку `-- __REG_TABLE_NAME__(tOld)` (полный `--`-комментарий)
- **WHEN** применяется миграция `reg_table_name_backfill_v1`
- **THEN** регистрация `tOld` не вставляется

#### Scenario: Кривые alter_add-CONSTRAINT удалены

- **GIVEN** БД предыдущей версии схемы с записями `sql_column_definitions` вида `definition_kind = 'alter_add'`, `column_name = 'CONSTRAINT'`
- **WHEN** выполняется миграция очистки
- **THEN** такие записи отсутствуют

#### Scenario: Повторные прогоны — no-op

- **GIVEN** БД с применёнными маркерами backfill-миграций
- **WHEN** выполняется повторная инициализация схемы (в том числе после bump версии по другим причинам)
- **THEN** вставки и удаления миграций не выполняются: количество строк `reg_table_name`, создателей и мусора не меняется

#### Scenario: Свежая БД — маркеры без данных

- **GIVEN** пустая БД
- **WHEN** выполняется `codebase init`
- **THEN** таблица `reg_table_name` создана, маркеры backfill-миграций зафиксированы
- **AND** строки не вставлялись (легаси-данных нет)

### Requirement: Индекс pas_classes(unit_id)

Система SHALL создавать в `InitSchema` индекс `idx_pas_classes_unit_id` на
`pas_classes(unit_id)`, поддерживающий выборку классов юнита в per-file
PAS-пайплайне. Добавление индекса SHALL сопровождаться bump версии схемы:
существующие БД получают индекс штатной миграцией при следующем
`InitSchema` (init/update); до первого `update` после замены бинарника
read-only команды возвращают ошибку необходимости обновления схемы.

#### Scenario: Индекс создаётся InitSchema

- **GIVEN** пустая БД
- **WHEN** выполняется `InitSchema`
- **THEN** создан индекс `idx_pas_classes_unit_id` на `pas_classes(unit_id)`

#### Scenario: Миграция индекса на существующей БД

- **GIVEN** БД предыдущей версии схемы с заполненной таблицей `pas_classes`
- **WHEN** выполняется `codebase update`
- **THEN** индекс `idx_pas_classes_unit_id` создан миграцией версии схемы
- **AND** выборка классов юнита использует индексный скан (структурная проверка плана при отключённом seq scan)
- **AND** до выполнения этого `update` read-only команды возвращают ошибку необходимости обновления схемы

### Requirement: Таблица фоновых задач переобучения LSA

Схема БД SHALL содержать таблицу фоновых задач переобучения LSA
`lsa_retrain_jobs` с полями: идентификатор, модель (`spec` / `desc`), статус
(в работе / завершена / с ошибкой / отменена), PID процесса, время старта,
heartbeat, fingerprint корпуса, опубликованное поколение, текст ошибки, время
завершения. Таблица SHALL иметь частичный уникальный индекс, допускающий не
более одной активной задачи (статус «в работе») на модель. Добавление таблицы
в DDL-список SHALL сопровождаться bump `CurrentSchemaVersion` (v11 → v12),
чтобы `InitSchemaCtx` применил её на существующих БД; read-only команды
по-прежнему не выполняют DDL.

#### Scenario: Создание таблицы при обновлении схемы

- **GIVEN** БД предыдущей версии схемы без таблицы фоновых задач переобучения
- **WHEN** выполняется `codebase init` или `codebase update`
- **THEN** `InitSchemaCtx` создаёт таблицу `lsa_retrain_jobs` с частичным уникальным индексом и обновляет маркер версии схемы

#### Scenario: Повторный запуск идемпотентен

- **GIVEN** БД с актуальным маркером версии схемы и таблицей `lsa_retrain_jobs`
- **WHEN** повторно выполняется `codebase init`
- **THEN** инициализация завершается по fast-path без выполнения DDL, таблица и данные сохраняются

#### Scenario: Уникальность активной задачи

- **GIVEN** в таблице есть активная задача для desc-модели
- **WHEN** выполняется попытка вставить вторую активную задачу для desc-модели
- **THEN** частичный уникальный индекс отклоняет вставку

## Related code

- `internal/store/db.go` — `NewDB`, `FormatDSN`, `quoteDSNValue`, `dsnValueEscaper`, подключение к БД
- `internal/store/db_schema.go` — `InitSchemaCtx`, `InitSchema` (deprecated-обёртка), все CREATE TABLE/INDEX и именованные SQL-миграции backfill через `ExecContext`
- `internal/store/db_schema_version.go` — `CheckSchemaVersion`, `ErrSchemaNotInitialized`, `ErrSchemaUpdateRequired` (read-only проверка готовности схемы с подсказками init/update)
- `internal/store/db_reset.go` — `ResetCodebaseTables` (усечение таблиц кодовой базы, `codebaseResetTables`)
- `internal/store/db_tx.go` — `WithBatchTxCtx`, `WithBatchTx` (deprecated), `ExecContext`, `QueryContext`
- `internal/store/db_files.go` — CRUD для files, `DeleteFilesByPath`, `DeleteFilesByPaths`, `DeleteFilesByPathsExcept` (все с ctx)
- `internal/store/db_insert_*.go` — batch insert (COPY IN) для всех типов сущностей (все с ctx)
- `internal/store/db_lookup_*.go` — lookup-запросы `Find*`/`FindLatest*` (все с ctx)
- `internal/store/db_scan_runs.go` — `CreateScanRun`, `UpdateScanRun`, `HasCompletedInit`
- `internal/store/db_stats.go` — агрегированная статистика
- `internal/store/db_nullable.go` — nullable helpers
- `internal/store/db_products.go` — каталог продуктов Diasoft
- `internal/store/api_store.go` — persistence для API/DSArchitect сущностей

## Notes

- `InitSchemaCtx` идемпотентна — безопасна для повторного запуска; `InitSchema()` без ctx — deprecated-обёртка для обратной совместимости
- Batch insert использует `pq.CopyIn` для максимальной производительности
- GIN-индекс `pg_trgm` требует расширения `pg_trgm` в PostgreSQL
- Удалены избыточные индексы в рамках оптимизации (оставлены только используемые)
- При `codebase update` удалённые файлы обрабатываются через `DeleteFilesByPath`/`DeleteFilesByPaths`
- Context propagation — сквозная доработка («context-propagation-db-layer»): все SQL-операции принимают ctx, что позволяет проксировать таймауты/отмену от CLI/MCP до SQL-запросов
- DSN-экранирование (`quoteDSNValue`/`FormatDSN`) — отдельная доработка «review-dsn-race-fix»: критично для паролей со спецсимволами, удвоение кавычки НЕ работает с `lib/pq`
- `HasCompletedInit` используется только в `systemsvc.ExecuteHealth` для cheap-проверки readiness
- Read-only политика команд и fast-path `InitSchemaCtx` — доработка «readonly-schema-policy» (устранение дедлоков DDL↔SELECT при параллельных запусках, `Bug-reports/BUG-query-deadlock-init-schema-ddl-20261026.md`)
