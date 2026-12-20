# Отчёт о реализации change `speedup-session-load`

**Дата:** 20.12.2026. **Бинарь:** `CodeBase 0.9.7 build 1882` — первоначальная реализация (E2E-сборка `Tests\Temp\CodeBase-1882-e2e.exe`); **`0.9.7 build 1883` — после правок по код-ревью (раздел 7), финальный `CodeBase.exe` в корне проекта**. **Схема БД:** v14 → v15 (миграция реальной домашней БД выполнена штатным `update`).
**Прогресс:** 23/23 задач. `openspec validate speedup-session-load --strict` — valid.

## 1. Что сделано

| Группа | Содержание | Файлы |
|---|---|---|
| 1. Схема и миграция | 9 таблиц сессий → UNLOGGED; reloptions 7 таблиц-приёмников; `trc_events.columns/params` → TEXT (+ `ADD COLUMN IF NOT EXISTS`); FK `trc_events → trc_sessions` снят; `CurrentSchemaVersion` v15. Поблочная миграция `migrateSessionTables` (Go-этап в `InitSchemaCtx` после double-check и до DDL-транзакции с маркером версии): catalog-guard, один `ALTER` на таблицу, транзакция + маркер `session_tables_v15_<table>`, порядок «дочерние → родительские», проверка свободного места (`SHOW data_directory` + объём крупнейшей таблицы + 25 %), лог длительности на таблицу. | `internal/store/db_schema.go`, `db_schema_session_tables.go`, `diskfree_windows.go`, `diskfree_other.go` |
| 2. Автовааккум и ANALYZE | Пороги «не срабатывают до 10 млн строк» (reloptions). Best-effort `ANALYZE` после загрузки (TRC: `trc_events`; RTI: 7 таблиц) — ошибка шага пишется предупреждением и не отменяет загрузку (хеш сессии проставляется сервисным слоем после store). | `internal/trc/store.go`, `parse_to_db.go`, `internal/rti/store.go` |
| 3. TEXT-снимки | Путь записи/чтения без изменений (строка → `unmarshalColumns`); обновлены устаревшие комментарии (JSONB/FK/CASCADE) в 5 файлах. | `internal/trc/store.go`, `parse_to_db.go`, `enrich_parallel.go`, `internal/trcsvc/runtime.go`, `internal/rti/store.go` |
| 4. FK | Инвариант «события удаляются до сессии» закреплён тестами (DeleteSession/Prune/TRUNCATE, сессия-обрывок). | `internal/trc/delete_invariant_integration_test.go` |
| 5. Инструментирование | `loadPhases` — тайминги фаз в журнале команды (`header`, `first_event`, `decode` без времени callback'ов, `serialize`, `copy`, `batches`, `events`, `pipeline`); сэмплер расширен на `CodeBase*.exe` (CPU, МБ/с, IOPS). Диагноз «28–39 с старта» — см. п. 4. | `internal/trc/load_pipeline.go`, `Tests/Work_PC/trc-parse-perf-2026-12-20/pg-cpu-disk-sampler.ps1` |
| 6. Конвейер TRC | `loadPipeline`: продюсер (разбор + трекер родителя + накопление батча) → канал глубины 2 → потребитель (`insertTRCEventsTimed`); отмена контекста в обе стороны, ошибка COPY останавливает продюсер, `run` не возвращается до завершения горутины. Порядок операций (Process → копия → позже flushPendingCompleted) прежний. | `internal/trc/load_pipeline.go`, `parse_to_db.go`, `store.go` |
| 7. Приёмка | build/vet/unit/integration; E2E на домашнем ПК по runbook; crash-тест на изолированном кластере; README, Notes основных спек, ссылка в bug-репорте. | `README.md`, `openspec/specs/trc-analysis/{trc-storage,trc-parsing}/spec.md`, `Bug-reports/BUG-trc-delete-partial-session-mcp-timeout-20261220.md` |
| 8. Версия | `version 0.9.6 → 0.9.7`, `buildNumber 1778 → 1882`; строка в `AGENTS.md`. | `cmd/root.go`, `AGENTS.md` |

## 2. Тесты

- **Новые integration:** `TestInitSchema_SessionTablesV15FreshSchema`, `…Migration` (legacy 100 тыс. строк: UNLOGGED/text/FK/маркеры/relfilenode/idempotency), `…MigrationCancel` (отмена на 4-й таблице через seam: 3 переведены, 4-я в исходном, общий маркер не записан, повторный запуск продолжает), `…MigrationDiskSpace` (недостаток места → ошибка, ничего не изменено), `…StubWithoutSnapshotColumns`; `TestAnalyzeAfterLoad_BestEffort` (TRC/RTI: принудительная ошибка шага не отменяет загрузку; last_analyze/reltuples), `TestExecuteParse_AnalyzeFailureKeepsReuse_TRC` (reuse `use_count = 2` после ошибки шага), `TestSessionTablesAutovacuumPolicy` (reloptions + окно `autovacuum_naptime = 1s` с контрольной таблицей; 3 прогона стабильны), `TestSaveAndLoadEvents_TypedColumnsAndParamsFromText`, `TestDeleteSession_InterruptedStubLeavesNoEvents`, `TestPruneSessions_TruncateAllWithoutFK`, `TestParseFileToDB_PipelineEquivalentToSequential` (300 тыс. событий, вложенное дерево: id, parent_id/depth, атрибуты, снимки).
- **Новые unit:** round-trip снимков с NUL; `loadPhases` (decode исключает callback'и; формат); `loadPipeline` (порядок/размеры батчей; ошибка записи останавливает продюсер; ошибка разбора не передаёт остаток) — 20 прогонов.
- **Прогоны:** `go build ./...`, `go vet ./...`, `go vet -tags integration ./...` — чисто; `go test ./...` — все пакеты ok (46 с); `go test -tags integration ./internal/store/... ./internal/trc/... ./internal/rti/... ./internal/trcsvc/... ./internal/rtisvc/...` — ok (585/236/89/120/111 с). Сторож `TestResetCodebaseTables_*` зелёный.
- **Один rewrite на таблицу** (задача 1.3): зонд `Tests/Temp/single-rewrite-probe` (DEBUG-журнал через notice-handler): три раздельных ALTER → три записи `rewriting table`, 6.9 с; объединённый → одна запись, 0.6 с (`Tests/Temp/single-rewrite-probe-result.txt`).

## 3. E2E на домашнем ПК (`Tests/Work_PC/trc-parse-perf-2026-12-20/trc-parse-perf-2026-12-20.md`)

| | T1 до | T2 до (av off) | **T3 после, холодный файл** | **T4 после, файл в кэше** |
|---|---|---|---|---|
| `trc parse big.trc` (1 325 655 событий) | 223.95 с | 168.88 с | **97.15 с** | **80.92 с** |
| фаза COPY | 169.8 с | 127.9 с | 68.6 с | 64.9 с |
| WAL за команду | 2.73 ГБ | 2.73 ГБ | 0.07 МБ | 0.32 МБ (COPY 0.00) |
| автовааккум за загрузку | 7 | 0 | 0 | 0 |
| ожидания COPY: WAL / DataFileExtend / running | 38 % / 5 % / 54 % | 23 % / 8 % / 67 % | — | **0 % / 9.8 % / 90.2 %** |

Конвейер: `pipeline ≈ copy + serialize` (72.3 и 69.2 с) — декодирование 18–23 с перекрыто полностью. Критерии 7.2 выполнены: ≤ 100 с ✓, WAL < 1 % ✓, автовааккум +0 ✓, ожидания ≤ 15 % ✓, типизированные колонки ✓. Миграция реальной БД: `trc_events` 2.46 ГБ → 44.6 с, RTI-таблицы 23–137 мс, `Errors: 0`. Crash-тест (7.3) на изолированном `initdb`-кластере: после `-m immediate` оба списка пусты, повторный parse — новые сессии `use_count = 1`.

## 4. Находки по ходу

1. **«28–39 с старта» — это SHA-256 файла до разбора** (`util.FileHash` в `trcsvc.ExecuteParse`, отдельный полный проход по 1.39 ГБ на HDD; в `ParseFileToDB` разрыва нет: `header ≤ 263 мс`, `first_event ≤ 2 мс`). В T1/T2 её не видели приборы (DO-блок — только COPY, старый сэмплер — только C:/postgres). После доработки это крупнейшая клиентская фаза: ≈ 20 с холодный / ≈ 7 с из кэша. Кандидат-последователь: хеш при разборе (один проход) — `client-phase-2026-12-20.md`.
2. **ParentID/Depth completed-only SPID в streaming-пути**: `flushPendingCompleted` мутирует исходные события после того, как их копии ушли в батч — в БД попадают `-1/0` (так же было и до конвейера; эквивалентность подтверждена тестом). Кандидат на отдельный bug-report.
3. `update --files` с пустым списком отклоняется (`file list is empty`) — для прогона только миграции схемы использовался список с одним неизменённым файлом.

## 5. Отклонения/решения при реализации

- Seam'ы для тестов объявлены экспортированными переменными/функциями: `store.SessionTablesMigrationHook`, `store.DiskFreeBytes`, `store.SchemaMigrationsDDL()`, `trc.AnalyzeEventsTableForTest`, `rti.AnalyzeSessionTablesForTest` (в production — поведение по умолчанию).
- `schema_migrations` при отсутствии создаётся поблочной миграцией (тем же DDL, вынесенным в константу) — иначе заготовки БД без учётной таблицы не мигрировали.
- `pq.Array` для `ANY($1)` (lib/pq не принимает `[]string`).
- PG не даёт отключить insert-VACUUM ключом: пороги `10 000 000 / 1.0` — «не срабатывают до 10 млн строк, дальше — раз на удвоение»; формулировки в спеках/дизайне уточнены по ревью (S3).

## 6. Открытое

- Таймауты write-инструментов MCP (вариант A bug-репорта) — отдельное предложение `Modifications/mcp-session-write-tools-timeout-b74d09.md`; состояние «удаляется» (вариант C) — не реализовано.
- Итерация 2 (по измерению на рабочем/слабом ПК по runbook): хеш за один проход, `rti_client_events.payload`, диета индексов, секционирование по сессии, компактный формат снимка.
- Запущенные MCP-серверы opencode (build 1778) после миграции до v15 получают `ErrSchemaUpdateRequired` на read-only командах до перезапуска новым `CodeBase.exe`.
- Побочная находка оформлена: `Bug-reports/BUG-trc-completed-only-parentids-not-stored-20261220.md` (ParentID/Depth completed-only SPID в streaming-пути; воспроизведена зондом `Tests/Temp/completed-only-probe`).

## 7. Отработка код-ревью (20.12.2026, build 1882 → 1883)

Приняты все замечания (B1, B2, S1, S2, N1–N4), отклонённых нет. Разбор — в `code-review-speedup-session-load.md`, раздел «Разбор замечаний исполнителем».

| Пункт | Правка | Проверка |
|---|---|---|
| **B1** ctx в CLI | `cmd/init.go`, `cmd/update.go`: `db.InitSchemaCtx(ctx)` вместо deprecated `InitSchema()`; при отмене — «schema initialization cancelled: context canceled» | сторож `cmd/schema_ctx_guard_test.go` (исходники команд: нет `InitSchema()`, есть `InitSchemaCtx(ctx)` и ветка `context.Canceled`); отмена миграции — store-тест `…MigrationCancel` |
| **B2** журнал команды | `cmd/root.go`: `initCommandLogger` — `log.SetOutput(io.MultiWriter(os.Stderr, file))`, восстановление в `closeCommandLogger` | E2E T5: в `codebase_20261220.log` появились `trc: load phases …`, `trc: ANALYZE trc_events after load …` рядом с записью команды |
| **S1** конвейер | `loadPipeline.callback`/`emit`: проверка `ctx.Err()` до работы/`select`; потребитель после ошибки дренирует канал без вызова `write` | `TestLoadPipeline_WriteErrorStopsProducer`: `write` ровно 1 раз, продюсер ≤ 5 батчей (детерминированная граница); 200 прогонов |
| **S2** одно соединение | `InitSchemaCtx`: session-level `pg_advisory_lock` на выделенном соединении (unlock в defer с `context.Background`, при неудаче — `driver.ErrBadConn` через `conn.Raw`), double-check, поблочная миграция (`schemaConn`-интерфейс) и DDL-транзакция — на нём же | новый `TestInitSchema_SessionTablesV15MigrationSingleConnection` (`SetMaxOpenConns(1)`, миграция + повторный проход); все прежние concurrency-тесты (`ConcurrentIndependentHandles`, `ConcurrentOnStaleSchema`, `ContextCancellationWhileWaitingForLock`, `FastPathNotBlockedByReader`, `RepeatRunSkipsDDL`) зелёные |
| **N1** | `analyzeAfterLoad` (TRC/RTI): пропуск по отмене пишется предупреждением в лог | — |
| **N2** | XEL: `beginParse` до `io.ReadAll` (чтение файла — фаза разбора); XML — комментарий о попадании заголовка в `first_event` | — |
| **N3** | Комментарии seam'ов: «только для тестов, не параллелить» | — |
| **N4** | Комментарий к `TestSessionTablesAutovacuumPolicy` о `ALTER SYSTEM` на общем кластере | — |

После правок: `go build ./...`, `go vet ./...`, `go vet -tags integration ./...` — чисто; unit (`cmd`, `trc`, `rti`, `store`) и полный integration-прогон (`store` 439 с, `trc` 160 с, `rti` 62 с, `trcsvc` 87 с, `rtisvc` 70 с) — зелёные; `openspec validate --strict` — valid. E2E T5 на build 1883: **80.26 с**, COPY 57.7 с, WAL-ожиданий 0, `running` 86 % / `DataFileExtend` 14 %, WAL за команду ≈ 0.3 МБ, автовааккум +0.

## 8. Проверка на рабочем ПК (20.12.2026, build 1883 → 1884)

Первый запуск build 1883 на рабочем ПК (PostgreSQL там развёрнут под другой учётной записью) выявил три дефекта консольного вывода и проверки диска — все в коде этого change, исправлены:

| № | Симптом с рабочего ПК | Причина | Правка |
|---|---|---|---|
| 1 | на консоли между строками прогресса появлялись `schema: session table trc_events migrated in 40ms (SET UNLOGGED, ALTER COLUMN …, …)` и `trc: load phases …` | после B2 стандартный `log` дублируется в stderr, а миграция/загрузка писали информационные строки именно в него → строка `preparing \| …` разрывалась | новый `util.Diag` (`internal/util/diag.go`) для информационной диагностики; `initCommandLogger` направляет его только в файл журнала команды, `closeCommandLogger` восстанавливает stderr. Стандартный `log` не тронут — им пользуются `indexer`/`systemsvc` для редких ошибок, которые обязаны оставаться на консоли |
| 2 | строка миграции содержала полный текст всех подкоманд `ALTER` | журнал писался «сырым» `strings.Join(subcmds)` | краткий перечень работ по таблице: `trc_events migrated in 26ms (UNLOGGED, columns->text, params->text, FK dropped x1, reloptions)` (ASCII — журнал читают разными просмотрщиками); полный текст остаётся только в ошибке `ALTER` |
| 3 | в журнале `schema: disk free space unavailable for C:/Program Files/PostgreSQL/…/data (Access is denied) — session tables migration check skipped` — проверка молча отключалась именно там, где нужна | `GetDiskFreeSpaceEx`/`statfs` по `data_directory` требует права обхода каталога, а он закрыт для пользователя CLI | `diskFreeBytesNearestAccessible`: при недоступности каталога данных измерение на ближайшем доступном каталоге-предке (тот же том, пока не точка монтирования); недоступен и корень — пропуск с записью в журнал; при fallback — отдельная строка в журнале о том, где измеряли |

Проверка: unit-тесты `internal/store/db_schema_session_tables_test.go` (доступен / недоступен → предок / недоступен корень → ошибка исходного пути); integration `store` (V15/SessionTables/Schema) — зелёные; E2E-стенд `Tests/Temp/diagcheck-probe` (временная БД: свежая v15 → откат к форме v14 → `update --files` → `trc parse`): в stdout/stderr команд — только прогресс и отчёт, в `codebase_20261220.log` — 9 строк миграции с кратким перечнем, `trc: load phases …`, `trc: ANALYZE …`; после миграции `trc parse` на этой БД работает. Спека/дизайн дополнены (D6, сценарии «Каталог данных недоступен для локальной проверки», «Строки диагностики не попадают на консоль»).

## 9. A/B на рабочем ПК (build 1778 → 1883, до правок раздела 8)

Пользователь прогнал `big.trc` (1 325 655 событий) на рабочем ПК со старым бинарем (0.9.6 build 1778, схема v14) и новым (0.9.7 build 1883, схема v15), со сбросом `pg_stat_statements` перед каждым прогоном; сырой прогон — `Tests/Work_PC/trc-parse-perf-2026-12-20/compare-trc-parse-1778-vs-1883.md`, разбор — в `trc-parse-perf-2026-12-20.md` того же каталога.

| | 1778 (v14) | 1883 (v15) | |
|---|---|---|---|
| `trc parse`, с | 103.40 | **54.52** | 1.90× |
| COPY, серверное время, с | 83.42 | **45.92** | 1.82× |
| COPY на строку, мкс | 62.9 | 34.6 | |
| фазы 1883 | — | pipeline 48.77 (copy 45.93 + serialize 2.33; decode 15.2 перекрыт), ANALYZE 2.00, прочее (подключение + SHA-256) 3.7 | |

Прирост меньше домашнего (2.3–2.8×), потому что на рабочем ПК WAL не был узким местом (дома — 38 % ожиданий COPY); выигрыш здесь — уход серверной конвертации jsonb и построчной SPI-проверки FK. Оставшиеся ~46 с COPY — обслуживание 6 btree-индексов `trc_events` (14.5 прикосновений к буферам на строку) → кандидат итерации 2 «индексы после COPY». На этом прогоне и выявлены дефекты раздела 8: строки `trc: load phases …`/`ANALYZE` попали на консоль.
