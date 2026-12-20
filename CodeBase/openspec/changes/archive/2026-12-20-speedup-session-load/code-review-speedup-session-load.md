# Код-ревью реализации `speedup-session-load`

Дата: 20.12.2026
Предмет: реализация change `speedup-session-load` (build 1778 → 1882, схема v14 → v15), отчёт `implementation-report-speedup-session-load.md`.

## 1. Объём ревью

- Diff по git: `internal/store/db_schema.go`, `db_schema_session_tables.go` (новый), `diskfree_{windows,other}.go` (новые), `internal/trc/store.go`, `parse_to_db.go`, `enrich_parallel.go`, `load_pipeline.go` (новый), `internal/rti/store.go`, `internal/trcsvc/runtime.go`, `runtime_integration_test.go`, `cmd/root.go`, `README.md`, `AGENTS.md`, `openspec/specs/trc-analysis/{trc-storage,trc-parsing}/spec.md` (+ пересобранный `CodeBase.exe`). Новые тесты: `internal/store/db_schema_v15_migration_integration_test.go`, `internal/trc/{load_pipeline_test.go,load_pipeline_integration_test.go,analyze_integration_test.go,columns_roundtrip_test.go,columns_text_integration_test.go,delete_invariant_integration_test.go}`, `internal/rti/analyze_integration_test.go`.
- Артефакты: обновлённые `proposal.md`, `design.md`, `tasks.md` (23/23 `[x]`), 4 дельты, `implementation-report-speedup-session-load.md`.
- Проверки: `go build ./...`, `go vet ./...`, `go test ./internal/trc/ ./internal/store/ ./internal/rti/ ./internal/trcsvc/` — зелёные; `openspec validate speedup-session-load --strict` — valid; независимый прогон `go test -tags integration ./internal/store/ -run "TestInitSchema_SessionTablesV15|TestInitSchema_AddsMissingColumns|TestResetCodebaseTables_GuardSchemaCoverage"` — все pass (migration 100k, cancel на 4-й таблице, disk space, stub без колонок, reset-сторож). Сверены E2E-отчёт и `Tests\Temp\codebase_20261220.log` (длительности `97.151 с`/`80.919 с` совпадают).

## 2. Соответствие запланированному change

| Пункт | Реализация | Статус |
|---|---|---|
| D1: 9 таблиц сессий UNLOGGED | `CREATE UNLOGGED TABLE` для всех девяти, `ds_return_codes`/индекс не затронуты (`db_schema.go:632-811`) | ✔ |
| D2: reloptions + best-effort `ANALYZE` | Пороги на 7 таблицах-приёмниках; `analyzeAfterLoad` в `trc.ParseFileToDB`/`SaveSession` (1 таблица) и `rti.SaveSession` (7 таблиц), ошибка — лог-предупреждение; `TestExecuteParse_AnalyzeFailureKeepsReuse_TRC` подтверждает reuse после ошибки шага | ✔ |
| D3: `columns`/`params` TEXT | DDL TEXT + `ADD COLUMN IF NOT EXISTS`; путь записи/чтения не менялся (`sql.NullString`), снимки байт-в-байт; round-trip NUL-тест | ✔ |
| D4: снятие FK `trc_events → trc_sessions` | FK убран из DDL и миграции, RTI-FK сохранены; инвариант удаления и `TRUNCATE` закреплены тестами | ✔ |
| D5: инструментирование + producer/consumer обязательны | `loadPipeline` (канал 2, копия батча на emit, `tracker.Flush` только при успехе разбора, `totalEvents` после `run`), `loadPhases` (decode без callback'ов); эквивалентность с последовательным путём — тест 300k событий | ✔ (см. S1) |
| D6: поблочная миграция | `migrateSessionTables`: catalog-guard (persistence, существование/тип колонок, FK по `conrelid`/`confrelid`), один `ALTER` на таблицу, своя tx + маркер `session_tables_v15_<table>`, порядок «дочерние → родительские», проверка места (крупнейшая таблица +25 %), лог длительности, общий маркер v15 — последним; отмена на границе таблицы продолжается с непереведённой. Подтверждено независимым прогоном тестов | ✔ (см. B1, S2) |
| Приёмка (группа 7) | E2E T3 97.15 с / T4 80.92 с (≤ 100 с), WAL 0.07/0.32 МБ (< 1 %), автоваккум +0, ожидания 9.8 % (≤ 15 %), crash-тест на изолированном кластере, README/Notes/bug-report/версия 0.9.7 build 1882 | ✔ (см. B2) |
| Прочее | Отчёт честно фиксирует находки (28–39 с = SHA-256 до разбора — подтверждается `client-phase-2026-12-20.md`; `flushPendingCompleted` не влияет на копии батча — как и до change, кандидат в bug-report); новых зависимостей нет (`golang.org/x/sys` уже в проекте) | ✔ |

## 3. Регресс-анализ

- **Схема/миграция:** fresh-schema и legacy-миграция проверены; `TestInitSchema_AddsMissingColumns` (stub без `columns`/`params`) зелёный — guard не падает, колонки добавляются TEXT; `TestResetCodebaseTables_GuardSchemaCoverage` зелёный — список сохраняемых таблиц не изменился. Старые `applyMigrationTx`-маркеры и fast-path не затронуты; общий маркер v15 пишется только после поблочной миграции.
- **Запись/чтение TRC:** `scanEventRow` читает `params`/`columns` в `sql.NullString`, SQL-операторов над ними нет → TEXT совместим; `insertTRCEvents`/`serializeParallel` не менялись; `SaveSession` и `ParseFileToDB` используют общий `analyzeAfterLoad` (best-effort не блокирует `SetSessionHash`). Сервисный путь `rti.SaveSession` — ANALYZE 7 таблиц после всех вставок.
- **Конвейер:** порядок событий/батчей, `EventIndex` (трекер), `parent_id`/`depth`, остаток батча при ошибке разбора и уже записанные батчи эквивалентны прежнему последовательному пути; горутина продюсера завершается до возврата `run` (outcome-канал + close(batches)); данные гонок нет — поля фаз пишутся разными горутинами и читаются после `run`.
- **Тесты и документация:** unit-тесты всех затронутых пакетов, `go vet` (включая integration-теги по отчёту) чистые; компиляция и точечные integration-тесты воспроизведены. Основные спеки `Notes` обновлены, README описывает UNLOGGED/ANALYZE/TEXT/FK, ссылка в bug-репорте присутствует.

## 4. Замечания

### Блокирующее

**B1. В CLI миграция схемы не отменяется по Ctrl+C: вызывается `InitSchema()` вместо `InitSchemaCtx(ctx)`.**

`cmd/init.go:172` и `cmd/update.go:95` вызывают deprecated-обёртку `db.InitSchema()` → `InitSchemaCtx(context.Background())` (`db_schema.go:1544-1545`), хотя root уже создаёт signal-контекст `signal.NotifyContext` (`cmd/root.go:77-79`) и `ctx` доступен в обеих командах (используется ниже — `HasCompletedInit(ctx)`, `InitCtxStartedAt(...)`). На реальной БД миграция `trc_events` заняла 44.6 с (на больших — минуты); в это время Ctrl+C лишь отменяет неиспользуемый ctx, `ALTER TABLE` продолжается до конца, что противоречит требованию «Миграция SHALL выполняться с переданным `context.Context`» и сценарию «Отмена миграции на границе таблицы» (дельта `database-schema`). Тест 1.4 зелёный, потому что вызывает `InitSchemaCtx(ctx)` напрямую и не покрывает CLI-путь.

*Исправление:* передавать `cmd.Context()` в `InitSchemaCtx` в `cmd/init.go` и `cmd/update.go` (при отмене — понятная ошибка, `preparing | failed`); добавить проверку отмены именно через CLI-путь/обёртку.

**B2. Тайминги фаз, строки миграции и ANALYZE не попадают в журнал команды `codebase_YYYYMMDD.log`.**

В пакетах используется стандартный `log.Printf` (`parse_to_db.go`, `trc/store.go`, `rti/store.go`, `db_schema_session_tables.go`), который пишет в `stderr`; журнал команды пишет отдельный `commandLogger` (`cmd/root.go:149,171`, только `started_at…/duration…`) и `log.SetOutput` нигде не вызывается. Фактически `Tests\Temp\codebase_20261220.log` содержит только 5 строк команд — строк `trc: load phases …`, `schema: session table … migrated in …` и `ANALYZE … after load` в нём нет (в отчёте и `trc-parse-perf-2026-12-20.md` они названы «строка журнала»). Это нарушает сценарий спеки «Тайминги фаз в логе команды» («открывается лог команды за текущий день → присутствует разбивка фаз»), задачи 5.1/1.2/7.2 и D6 («`log.Printf` идёт в `codebase_YYYYMMDD.log`»).

*Исправление:* связать стандартный logger с файлом команды (например, в `initCommandLogger` — `log.SetOutput(io.MultiWriter(os.Stderr, file))` с восстановлением в `closeCommandLogger`, либо пакетный logger-хук) и перепроверить наличие строк фаз/миграции/ANALYZE в `codebase_YYYYMMDD.log` на E2E.

### Существенные

**S1. Останов продюсера конвейера при ошибке записи не детерминирован; потребитель продолжает вызывать `write` после ошибки.**

- `loadPipeline.callback` не проверяет отмену контекста; `emit` (`load_pipeline.go:148-160`) выбирает между отправкой в канал и `<-p.ctx.Done()` — после `p.cancel()` оба случая могут быть готовы (потребитель быстро дренирует канал), и отправка может выигрывать случайно: продюсер способен продолжить разбор лишних батчей/событий. Тест `TestLoadPipeline_WriteErrorStopsProducer` проходит вероятностно (1–2 лишних батча), а не по контракту.
- Потребитель после первой ошибки не прекращает вызывать `write(b)` для оставшихся дренируемых батчей (`load_pipeline.go:180-185`); в production `insertTRCEventsTimed` сначала выполняет CPU-сериализацию батча и только затем упирается в отменённый ctx.

*Исправление:* проверять `ctx.Err()` в начале `callback`/`emit` (до `select`) и в цикле потребителя: при `writeErr != nil` — дренировать канал без вызова `write`; усилить unit-тест детерминированной проверкой «продюсер остановлен на ближайшем callback/emit».

**S2. `max_open_conns = 1` приводит к зависанию `InitSchemaCtx` на поблочной миграции.**

`InitSchemaCtx` держит соединение `conn` с открытой транзакцией и advisory-xact-lock'ом (`db_schema.go:1331-1374`), а `migrateSessionTables` выполняет запросы и транзакции через пул `db` — уже первый `db.QueryRowContext` (`SELECT to_regclass('schema_migrations')`) требует второго соединения. Конфиг допускает `max_open_conns = 1` (`internal/config/config.go:349-350` подставляет 25 только при `<= 0`); при таком значении `InitSchemaCtx` (и `InitSchema` с background-ctx) зависнет навсегда.

*Исправление:* либо выполнять поблочную миграцию на том же соединении под session-level advisory lock (`pg_advisory_lock`/`pg_advisory_unlock` на `conn`, без открытого внешнего tx — тогда же решается и B1 через ctx), либо явно требовать/валидировать `MaxOpenConns >= 2` перед миграцией; добавить тест с `SetMaxOpenConns(1)`.

### Мелкие и ниты

- **N1. Отмена контекста до шага ANALYZE.** `analyzeAfterLoad` при `ctx.Err() != nil` молча возвращается (`trc/store.go:39-41`, `rti/store.go:34-36`), без предупреждения; спека `trc-storage`/`rti-storage` гласит «ошибка или отмена этого шага … в лог выводится предупреждение». Либо логировать пропуск, либо уточнить формулировку («при ошибке шага — предупреждение»).
- **N2. Тайминги XEL/XML.** В `parseWithCallback` для XEL `phases.beginParse` вызывается после `io.ReadAll(f)` и `parseXELHeader` — чтение всего файла попадает в фазу `header`; для XML разбор заголовка внутри `parseXMLReaderCB` — в `first_event`/`decode`. Для бинарного `.trc` (основной сценарий) раскладка корректна; стоит либо перенести `beginParse` до форматоспецифичного чтения, либо оговорить в комментарии.
- **N3. Экспортированные test-seam'ы** (`store.SessionTablesMigrationHook`, `store.DiskFreeBytes`, `store.SchemaMigrationsDDL`, `trc.AnalyzeEventsTableForTest`, `rti.AnalyzeSessionTablesForTest`) — мутабельные глобалы без синхронизации; в отчёте как отклонение зафиксированы, тесты не параллельные. Приемлемо, но стоит пометить в комментариях «только для тестов, не параллелить».
- **N4. `TestSessionTablesAutovacuumPolicy`** меняет кластерный `ALTER SYSTEM SET autovacuum_naptime = '1s'` (+reload) на время теста: на общем dev-кластере это влияет на другие сессии/параллельные интеграционные пакеты (cleanup сбрасывает). Приемлемо для integration, но стоит учитывать при запуске на общем сервере.

## 5. Итог

Реализация по существу полностью соответствует change: D1–D6 выполнены, миграция корректна и проверена (включая отмену, нехватку места и stub-заготовку), TEXT-путь и снятие FK регресса не дают, конвейер эквивалентен прежнему пути, E2E-критерии на домашнем ПК достигнуты (224 с → 81–97 с, WAL → 0, автоваккум → 0). Независимо подтверждены build/vet/unit, точечные integration-тесты схемы и `openspec validate --strict`.

**Вердикт: одобрено после исправления B1–B2 и S1–S2** (B1 и B2 — нарушения сценариев спек/задач; исправления локальные, архитектура не меняется). N1–N4 — необязательные улучшения.

---

## Разбор замечаний исполнителем (20.12.2026, build 1882 → 1883)

Приняты все замечания, отклонённых нет. После правок: `go build/vet` (включая integration-теги) — чисто; unit и полный integration-прогон — зелёные; E2E T5 на build 1883 — 80.26 с, критерии 7.2 выполнены, строки фаз/ANALYZE теперь в файле журнала команды. Детали — `implementation-report-speedup-session-load.md`, раздел 7.

| Пункт | Решение | Что сделано |
|---|---|---|
| **B1** | Принято | `cmd/init.go`, `cmd/update.go`: `db.InitSchemaCtx(ctx)` вместо deprecated `InitSchema()`; при отмене — `schema initialization cancelled: context canceled`. CLI-путь закрыт сторожем `cmd/schema_ctx_guard_test.go` (исходники команд не содержат `InitSchema()`, содержат `InitSchemaCtx(ctx)` и ветку `context.Canceled`); сама отмена миграции на границе таблицы — store-тест `…MigrationCancel`. |
| **B2** | Принято | `cmd/root.go`: `initCommandLogger` направляет стандартный `log` в `io.MultiWriter(os.Stderr, файл журнала)`, `closeCommandLogger` восстанавливает stderr. Проверено E2E: `Tests\Temp\codebase_20261220.log` (build 1883) содержит `trc: load phases …` и `trc: ANALYZE trc_events after load …` рядом с записью команды. Формулировка design D6 («log.Printf идёт в журнал») была неверной — исправлена. |
| **S1** | Принято | `loadPipeline.callback` и `emit` проверяют `ctx.Err()` до работы и до `select`; потребитель после первой ошибки дренирует канал без вызова `write` (никакой сериализации/COPY после ошибки). Тест усилен до детерминированной границы: `write` ровно 1 раз, продюсер ≤ 5 батчей (3 в полёте + текущий + окно select); 200 прогонов стабильны. |
| **S2** | Принято (первый вариант ревью) | `InitSchemaCtx` переведён на session-level `pg_advisory_lock` на выделенном соединении (unlock в defer с `context.Background`, при неудаче — `driver.ErrBadConn` через `conn.Raw`, чтобы сессию с локом не вернули в пул); double-check, поблочная миграция (`schemaConn`-интерфейс вместо `*DB`) и DDL-транзакция выполняются на том же соединении — второе соединение из пула не нужно. Новый `TestInitSchema_SessionTablesV15MigrationSingleConnection` (`SetMaxOpenConns(1)`, миграция + повторный проход); все прежние concurrency-тесты (`ConcurrentIndependentHandles`, `ConcurrentOnStaleSchema`, `ContextCancellationWhileWaitingForLock`, `FastPathNotBlockedByReader`, `RepeatRunSkipsDDL`) — зелёные. Спека «Идемпотентная инициализация схемы» («блокировка на выделенной сессии до завершения прохода») с session-lock совпадает буквально. |
| **N1** | Принято | `analyzeAfterLoad` (TRC/RTI): пропуск по отмене пишется предупреждением в лог (спека: ошибка или отмена шага — предупреждение). |
| **N2** | Принято | XEL: `beginParse` перенесён до `io.ReadAll` (чтение файла — фаза разбора, `first_event`); для XML — комментарий: разбор заголовка внутри reader'а попадает в `first_event`/`decode`. |
| **N3** | Принято | Комментарии всех seam'ов (`SessionTablesMigrationHook`, `DiskFreeBytes`, `SchemaMigrationsDDL`, `AnalyzeEventsTableForTest`, `AnalyzeSessionTablesForTest`): «только для тестов, мутабельный глобал без синхронизации — тесты не параллелить». |
| **N4** | Принято (комментарий) | `TestSessionTablesAutovacuumPolicy`: предупреждение в комментарии — `ALTER SYSTEM autovacuum_naptime` меняет кластерную настройку на время теста, на общем dev-сервере влияет на другие сессии; без прав superuser счётная часть пропускается. |

---

## Повторная проверка по запуску на рабочем ПК (20.12.2026, build 1883 → 1884)

Первый запуск build 1883 на рабочем ПК выявил три дефекта, все в объёме этого change (не замечания ревью, а находки пользователя): (1) информационные строки миграции и загрузки (`schema: session table … migrated …`, `trc: load phases …`) попадали на консоль и рвали строку прогресса — следствие B2: стандартный `log` теперь дублируется в stderr, а диагностика писалась именно в него; (2) строка миграции содержала полный текст подкоманд `ALTER`; (3) проверка свободного места по `data_directory` падала с «Access is denied» (каталог данных PostgreSQL закрыт для пользователя CLI) и проверка молча отключалась. Исправления: `util.Diag` — отдельный диагностический логгер только в журнал команды (стандартный `log` не тронут — `indexer`/`systemsvc` пишут в него ошибки, которые обязаны быть на консоли); краткий перечень работ в строке миграции (ASCII); `diskFreeBytesNearestAccessible` — измерение на ближайшем доступном предке `data_directory`, при недоступном корне — пропуск с записью в журнал. Покрытие: unit-тесты `diskFreeBytesNearestAccessible` (3 сценария), integration-прогон `store` (V15/SessionTables/Schema) зелёный, E2E-стенд `Tests/Temp/diagcheck-probe` (откат свежей v15 к форме v14 → `update --files` → `trc parse`): консоль чистая, журнал содержит строки миграции/фаз. Дельта-спека `infrastructure/database-schema` дополнена сценариями «Каталог данных недоступен для локальной проверки» и «Строки диагностики не попадают на консоль»; design D6 и B2-формулировка согласованы. Детали — `implementation-report-speedup-session-load.md`, раздел 8.
