## Why

MCP-инструменты удаления/очистки сохранённых TRC/RTI-сессий (`codebase_trc_delete`, `codebase_trc_prune`, `codebase_rti_delete`, `codebase_rti_prune`) попадают в default-ветку `timeoutForTool` и получают `query_timeout_sec` (30 с), рассчитанный на read-only запросы. Удаление большой сессии стоит сопоставимо с её парсингом (сессия `big.trc`, 1 325 655 событий: ~283 с против 169–224 с у `parse`), поэтому вызов через MCP гарантированно обрывается на 30 с.

Batch-удаление выполняется autocommit-батчами без какого-либо состояния: после обрыва контекста (таймаут MCP, Ctrl+C, обрыв клиента, shutdown) часть событий уже удалена и закоммичена, строка сессии на месте с прежним `total_events` и `file_hash`. Такая сессия внешне неотличима от целой, `list` показывает исходный `total_events`, а повторный `parse` того же файла переиспользует её по хешу и возвращает усечённые данные. Для RTI рассогласование возможно ещё и между четырьмя дочерними таблицами. Дополнительно `ExecuteSummary` глотает ошибку `LoadEventCount`: при срабатывании таймаута на `count(*)` большой сессии (нет visibility map после bulk-загрузки) `summary` отдаёт `total_events = 0` рядом с устаревшим `session.total_events` как успешный ответ.

Нужно сделать write-инструменты работоспособными для больших сессий, при прерывании оставлять явное видимое и возобновляемое состояние вместо тихой порчи данных, а `summary` — не отдавать недостоверные числа.

Первоисточник: `Bug-reports/BUG-trc-delete-partial-session-mcp-timeout-20261220.md` (варианты A и C отчёта); таймаутная часть A уточнена в `Modifications/mcp-session-write-tools-timeout-b74d09.md`.

## What Changes

- **Таймауты MCP write-инструментов.** `codebase_trc_delete`/`codebase_rti_delete` и `codebase_trc_prune`/`codebase_rti_prune` получают бюджет `parse_timeout_sec` из `[trc]`/`[rti]` (default 300, `0` — без лимита, отрицательное — ошибка `Load`). Для множественных окончательных удалений (`delete` по id — N=1, `delete --name` и `prune` — по числу затрагиваемых сессий, включая помеченные) бюджет динамический: `parse_timeout_sec × N`; статическая обёртка для `prune` снята, динамический таймаут применяется в MCP-слое, CLI работает без лимита. `dsinfo_parse` остаётся под `query_timeout_sec` — по данным MCP-логов он укладывается в 30 с с большим запасом (медиана 61 мс, максимум 4.3 с на 8 вызовах, см. Modifications).
- **Явное состояние «удаляется».** В `trc_sessions` и `rti_sessions` добавляется `deleting_since TIMESTAMPTZ NULL`, `CurrentSchemaVersion` повышается (v15 → v16) с guarded-миграцией. Перед первым батчем удаление одной транзакцией ставит метку (идемпотентно) и обнуляет `file_hash`/`parser_version` — ключ reuse освобождается, чтобы повторный `parse` создал новую сессию. `AcquireSessionByHash` и conflict-ветка не возвращают помеченные сессии.
- **Видимость и возобновляемость.** `list`/`summary` показывают статус удаления; `total_events` помеченной сессии не выдаётся как достоверный. Ошибка отмены объясняет, что удаление прервано и сессия помечена. Повторный `delete`/`prune` идемпотентно добивает батчи и удаляет строку сессии; помеченная сессия при `delete` (с `--hard` и без) всегда завершает окончательное удаление независимо от `use_count` (без декремента). `prune` всегда включает в выборку помеченные сессии; при `keep_last N` помеченные не занимают слоты оставляемых N. Фонового GC нет: помеченные удаляются только явным `delete`/`prune`.
- **RTI симметрично.** Метка ставится до первого батча любой из четырёх дочерних таблиц; reuse, `list`/`summary` и возобновление работают так же, как для TRC (в `summary` помеченной сессии — признак удаления, агрегаты не достоверны).
- **`ExecuteSummary`/`LoadEventCount`.** Для успешно загруженной сессии (`file_hash` непустой) `summary.total_events` берётся из строки сессии (`trc_sessions.total_events`) без `count(*)`; для сессии без хеша (legacy или обрывок прерванного разбора) считается фактически, с пробросом ошибок. Ошибки `LoadEventCount` в `summary` и `events total_count` пробрасываются, а не подменяются нулём. Для помеченной сессии верхнеуровневый `total_events` не выдаётся. Ускорение/visibility map после bulk-загрузки — кандидат-последователь.
- **Документация, конфигурация, тесты.** Комментарии `parse_timeout_sec` в `config.go`/`codebase.toml`, таблица таймаутов и описание удаления в README, новые каталоги кейсов профилей анализаторов `Tests/TEST_CASES_TRC.md`/`TEST_CASES_RTI.md` (`TEST_CASES_MCP.md` — query-профиль, не затрагивается), CLI-вывод (`cmd/trc.go`, `cmd/rti.go`) для статуса удаления и `summary` помеченной сессии, unit/integration/E2E-тесты (включая отмену между батчами и повторный `parse` после прерывания).

## Capabilities

### New Capabilities

(нет)

### Modified Capabilities

- `mcp-server/mcp-transport-tools`: «Таймауты tool-вызовов» — write-инструменты хранилища сессий под `parse_timeout_sec`, динамический бюджет `× N` для множественного удаления/prune; сценарии отмены/повтора.
- `infrastructure/configuration`: «Настройки RTI и TRC» и «Настройки MCP» — `parse_timeout_sec` задаёт таймаут parse/delete/prune; перечень исключений из `query_timeout_sec`.
- `infrastructure/database-schema`: «Таблицы анализаторов» / миграция сессионных таблиц — колонка `deleting_since` в `trc_sessions`/`rti_sessions`, bump версии схемы.
- `trc-analysis/trc-storage`: Reuse (исключение помеченных), Удаление сессии (метка, отмена, идемпотентный повтор, обязательное завершение для помеченной независимо от `use_count`/`--hard`), Очистка старых сессий (prune добирает помеченные, `keep_last` считает только непомеченные), Batch-удаление (поведение при прерывании), Список сессий / новая «Сводка сессии» (статус, достоверность `total_events`, фактический подсчёт для сессий без хеша, проброс ошибок).
- `rti-analysis/rti-storage`: те же изменения для RTI-сессий и четырёх дочерних таблиц; новая «Сводка RTI-сессии» (признак удаления и недостоверность частичных агрегатов).

## Impact

- **Схема БД:** `internal/store/db_schema.go` — `deleting_since` для `trc_sessions`/`rti_sessions`, guarded-миграция, bump `CurrentSchemaVersion` до `codebase_schema_v16`; после обновления до первого `init`/`update` read-only команды сообщают `ErrSchemaUpdateRequired`.
- **Код:** `internal/mcp/server.go` (`timeoutForTool`), MCP handlers delete/prune (`internal/mcp/registry.go`), `internal/trc/store.go`, `internal/rti/store.go`, `internal/trcsvc/runtime.go`, `internal/trcsvc/types.go`, `internal/rtisvc/runtime.go`, `internal/rtisvc/types.go`, `internal/config/config.go`, CLI-вывод `cmd/trc.go`, `cmd/rti.go` (`summary` помеченной сессии и статус удаления в `list`), тесты `internal/trcsvc/runtime_test.go` (тип `SummaryResult.TotalEvents` → `*int`).
- **Поведение:** без ломающих изменений конфигурации; `parse_timeout_sec` начинает покрывать delete/prune. Прерванное удаление больше не оставляет «молча усечённую» сессию; `summary` здоровой сессии не зависит от `count(*)`.
- **Документация/тесты:** `README.md`, `codebase.toml`, новые `Tests/TEST_CASES_TRC.md`/`Tests/TEST_CASES_RTI.md` (каталоги кейсов профилей анализаторов; `TEST_CASES_MCP.md` — query-профиль, не затрагивается), unit-тесты `internal/mcp/server_test.go`, integration-тесты `internal/trc`, `internal/rti`, `internal/store`.
