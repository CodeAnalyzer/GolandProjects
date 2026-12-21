## Context

Мотивация и наблюдаемое поведение — в `proposal.md` и `specs/`; первоисточник — `Bug-reports/BUG-trc-delete-partial-session-mcp-timeout-20261220.md` (варианты A и C), уточнение A — `Modifications/mcp-session-write-tools-timeout-b74d09.md`. Текущее состояние, важное для подхода:

- `internal/mcp/server.go`: `registerSDKCoreTools` создаёт `context.WithTimeout` по `timeoutForTool` до вызова handler'а. `codebase_trc_delete`, `codebase_trc_prune`, `codebase_rti_delete`, `codebase_rti_prune` попадают в default-ветку `query_timeout_sec` (30 с). Динамический таймаут уже применяется в handler'е `codebase_review_sql_batch` (`reviewBatchTimeout`).
- `internal/trc/store.go`, `internal/rti/store.go`: `deleteSessionData` — цикл autocommit-батчей `DELETE … WHERE session_id = $1 AND id IN (SELECT … LIMIT 50000)`; в конце `DELETE FROM *_sessions WHERE id = $1`. Строка сессии не меняется до самого конца. RTI последовательно чистит 4 дочерние таблицы.
- Схема v15: `trc_sessions`/`rti_sessions` имеют `file_hash`, `parser_version`, `use_count`; partial unique index `(file_hash, parser_version) WHERE file_hash IS NOT NULL`; таблицы сессий UNLOGGED; `trc_events` без FK на `trc_sessions`.
- `internal/trcsvc/runtime.go`: `AcquireSessionByHash` → reuse; `ExecuteSummary` для `session_id` вызывает `LoadEventCount` и игнорирует ошибку (`totalEvents, _ :=`), подставляя `0`. `ExecuteEvents` ошибки подсчёта уже пробрасывает.
- `internal/rtisvc/runtime.go`: `ExecuteSummary` → `rti.LoadSummary` (SQL-агрегаты по `rti_calls`, ошибки пробрасываются).
- CLI-команды `trc/rti delete|prune` не имеют внешнего таймаута; MCP — тонкий слой над `trcsvc`/`rtisvc`.

## Goals / Non-Goals

**Goals:**

- Убрать гарантированный обрыв write-инструментов на 30 с и дать бюджет, пропорциональный объёму удаления.
- Сделать прерывание окончательного удаления явным, видимым и возобновляемым (TRC и RTI), не теряя прогресс батчей.
- Исключить переиспользование помеченной сессии и молчаливую выдачу устаревших счётчиков (`list`/`summary`).
- Убрать из `trc summary` медленный `count(*)` и игнорирование ошибок подсчёта.
- Идемпотентная миграция схемы v16 по действующей readonly-schema-policy.

**Non-Goals:**

- Фоновый сборщик «зависших» помеченных сессий (GC только явным `delete`/`prune`).
- Изменение стоимости/времени удаления (партиционирование, ускорение `DELETE`, `VACUUM` после загрузки — кандидаты-последователи).
- Изменение семантики `use_count`, `hard`, выбора `keep_last`/`keep_hours` для непомеченных сессий.
- `dsinfo_parse` и его таймаут (в баг-репорте вариант A перечислял его среди кандидатов; сознательно исключён: по MCP-логам 8 вызовов — медиана 61 мс, среднее 1.4 с, максимум 4.3 с, запас к 30 с семикратный; у dsinfo нет своей секции таймаута — см. `Modifications/mcp-session-write-tools-timeout-b74d09.md`, «Сознательно не входит»).
- Защита от гонки `parse` ↔ `hard delete` для уже выданного `session_id` (существующее свойство force-удаления).

## Decisions

### 1. Таймаут: статический для parse, динамический `parse_timeout_sec × N` в handler'ах delete/prune

- `timeoutForTool` для `codebase_trc_delete`/`_prune`/`codebase_rti_delete`/`_prune` возвращает `0` (статическая обёртка не создаётся), чтобы default-ветка `query_timeout_sec` не срабатывала. `parse`-инструменты продолжают получать `parse_timeout_sec` статически.
- Динамический бюджет вычисляется в MCP handler'е по тому же образцу, что `reviewBatchTimeout`: `budget = parse_timeout_sec × max(1, N)`, где `N` — число сессий, которые вызов окончательно удалит (для `delete` по `session_id` — 1; для `delete` по имени — только те совпадения, которые будут удалены, а не декрементированы; для `prune` — все выбранные цели, включая помеченные). `N = 0` трактуется как 1, чтобы не получить «без лимита» на пустом/декрементном вызове. При `parse_timeout_sec = 0` `context.WithTimeout` не создаётся; отрицательное значение уже отклоняется `config.Load`.
- Чтобы handler знал `N` до удаления, слой сервисов разделяет «выбор целей» и «выполнение»:
  - TRC/RTI store: экспортируемый выбор ID (`SelectPruneSessionIDs` / аналог для delete-по-имени либо переиспользование `FindSessionIDsByName` + `GetSession`) и выполнение по готовому списку ID (`DeleteSessionIDs`). `PruneSessions`/`PruneSessionsOlderThan` и `ExecuteDelete`/`ExecutePrune` для CLI сохраняют текущий контракт (выбор + удаление без таймаута).
  - MCP handler: разрешает цели через сервисный хелпер, считает `N`, оборачивает `ctx` бюджетом, вызывает выполнение с готовым планом. Гонка между планированием и выполнением допустима (бюджет — оценка; само удаление идемпотентно).
- План целей используется **только для расчёта бюджета N**; решение «декремент или окончательное удаление» принимается атомарно при исполнении (`ReleaseSession`/`DeleteSession` по актуальному состоянию строки), а не по снимку плана, — иначе возможен TOCTOU по `use_count` между планированием и удалением. Для помеченной сессии N = 1.
- Фаза планирования (резолв целей: `GetSession`, поиск ID по имени, `SelectPruneSessionIDs`) выполняется до создания бюджета и вне `context.WithTimeout`: это лёгкие запросы по метаданным таблиц, не требующие write-бюджета; `query_timeout_sec` на них не действует (статическая обёртка для delete/prune отключена). Write-бюджет ограничивает фазу исполнения (удаление). Если на практике фаза планирования окажется проблемной — отдельный короткий таймаут на план, вне scope.
- Альтернативы: оставить статический `parse_timeout_sec` на `prune` (отклонено — prune нескольких больших сессий снова обрывается); новый `storage_timeout_sec` в `[mcp]` (отклонено ранее — дублирующая ручка, смешение уровней); считать бюджет от `total_events` (отклонено — нет надёжной оценки времени на разных дисках, усложняет спеку).

### 2. Состояние удаления — колонка `deleting_since` в строке сессии

- Схема v16: `deleting_since TIMESTAMPTZ NULL` в `trc_sessions` и `rti_sessions` (в `CREATE TABLE` и `ALTER TABLE … ADD COLUMN IF NOT EXISTS`), bump `CurrentSchemaVersion` до `codebase_schema_v16`. Миграция лёгкая (ADD COLUMN без переписывания), идемпотентная; read-only команды до `init`/`update` получают `ErrSchemaUpdateRequired` штатным механизмом.
- Перед первым батчем `deleteSessionData` выполняет одну autocommit-транзакцию:
  `UPDATE <sessions> SET deleting_since = COALESCE(deleting_since, NOW()), file_hash = NULL, parser_version = NULL WHERE id = $1`.
  Для RTI — до цикла по `rti_client_events`. `COALESCE` сохраняет исходный момент при возобновлении; повторный вызов идемпотентен; отсутствие строки (гонка с параллельным удалением) не ошибка. Ошибка самой помечающей `UPDATE` возвращается как есть (без текста «сессия помечена» — метка не установлена и состояние неопределённо; повторный вызов идемпотентен). Сообщение о прерванном удалении с указанием пометки формируется только для ошибок/отмены **после** успешной установки метки.
- **Помеченная сессия всегда удаляется окончательно**: `ReleaseSession` (TRC и RTI) получает `AND deleting_since IS NULL`, поэтому для помеченной сессии декремент невозможен; `ExecuteDelete`/`deleteOrRelease` при `deleting_since IS NOT NULL` направляют сессию в `DeleteSession` независимо от `use_count` и `--hard`. Причина: прерванное `--hard` удаление могло оставить помеченной общую сессию (`use_count > 1`); повторный `delete` без `--hard` обязан её добить, а не декрементировать счётчик.
- **Обнуление `file_hash`/`parser_version` обязательно**: иначе partial unique index `(file_hash, parser_version)` не даст создать новую сессию при повторном `parse`, а conflict-ветка `SetSessionHash` не найдёт победителя (сессия помечена) и вернёт ошибку. После обнуления помеченная сессия ведёт себя как сессия без хеша (не переиспользуется, не мешает новой). Дополнительно `AcquireSessionByHash` и поиск победителя в conflict-ветке получают `AND deleting_since IS NULL` (защита от гонки до обнуления).
- Видимость: `TRCSession`/`RTISession` получают `DeletingSince *time.Time` и `Deleting bool` (вычисляется при сканировании), `ListSessions`/`GetSession` выбирают `deleting_since`. `list` (CLI и JSON, MCP) показывает статус; `summary` — `deleting`/`deleting_since`.
- Отмена: отдельная явная проверка `ctx.Err()` не выполняется — ошибка отмены ловится первым же `ExecContext` после отмены (database/sql отклоняет запрос по отменённому контексту до отправки в БД; повторный батч не стартует, цикл прерывается по ошибке). Ошибка оборачивается сообщением вида `trc delete session N interrupted, session is marked as deleting (retry trc delete or trc prune to finish)` (текст ошибки — английский, как у остальных ошибок проекта). Это же сообщение для ошибок БД в середине цикла (метка уже стоит).
- Возобновление: батч-циклы уже идемпотентны; повторный `DeleteSession`/`DeleteSessionIDs` ставит/сохраняет метку и продолжает с оставшихся строк. `PruneSessions*` в выборку целей:
  - `keep_last > 0`: подзапрос оставляемых последних N — `SELECT id FROM <sessions> WHERE deleting_since IS NULL ORDER BY parsed_at DESC LIMIT $1`; внешний предикат — `WHERE id NOT IN (<подзапрос>) OR deleting_since IS NOT NULL`. Помеченные не занимают слоты `keep_last` и удаляются дополнительно; дублей нет, т.к. помеченные в подзапрос не попадают.
  - `keep_hours`: `WHERE parsed_at < cutoff OR deleting_since IS NOT NULL`.
  - помеченные входят в `deleted_count`; `keep_last 0` по-прежнему `TRUNCATE`. После успешного удаления строки сессии метка исчезает вместе с ней.
- GC: фонового сборщика нет; помеченные видны в `list` и добираются явным `delete`/`prune`. После аварийного останова PostgreSQL UNLOGGED-таблицы и так пусты.
- Альтернативы: одна транзакция на всё удаление (вариант B) — атомарно, но держит xmin-горизонт сотни секунд (мешает autovacuum других таблиц, включая `relations`), теряет весь прогресс при отмене и требует повторного полного удаления; «удалить строку сессии первой» — оставляет невидимые осиротевшие события без владельца и ломает инвариант «события удаляются до сессии»; партиционирование по сессии (вариант D) — отдельный крупный change.

### 3. `ExecuteSummary`: доверять метаданным здоровой сессии, не глотать ошибки

- Для `trc summary` по `session_id` без `deleting_since`: при непустом `file_hash` (успешно завершённый parse — хеш ставится последним шагом) `TotalEvents` берётся из `session.TotalEvents` (O(1)), `LoadEventCount` не вызывается; при пустом `file_hash` (legacy или обрывок прерванного разбора, где метаданным доверять нельзя) `total_events` считается фактически через `LoadEventCount` с пробросом ошибки. Причина исходного дефекта: после bulk-загрузки выполняется только `ANALYZE`, visibility map не проставлен → `count(*)` идёт с heap-fetch по миллионам строк и может упереться в `query_timeout_sec`; ошибка игнорировалась и превращалась в `0`.
- Для помеченной сессии `SummaryResult` содержит `deleting = true`, `deleting_since`, а верхнеуровневое `total_events` не выдаётся (`*int` с `omitempty` → поле отсутствует/`null`); сохранённое в строке значение не подаётся как фактическое. `session.total_events` в блоке метаданных остаётся как есть (справочное) и сопровождается признаком `deleting`.
- Ошибки `LoadEventCount`/`LoadEventCountFiltered` нигде не подменяются нулём: `ExecuteSummary` перестаёт игнорировать ошибку (в новых ветках она не возникает для здоровых сессий с хешем), `ExecuteEvents` уже возвращает ошибку — покрывается тестом.
- RTI `summary` не меняет источник счётчиков (`LoadSummary` уже возвращает ошибки, счётчики считаются по `rti_calls`), но получает статус удаления в ответе (`deleting`, `deleting_since`); для помеченной сессии агрегаты `LoadSummary` сопровождаются признаком удаления и не подаются как достоверные (требование «Сводка RTI-сессии»).
- Ускорение `count(*)` для `trc events` и для сессий без хеша (VACUUM после загрузки/иной счётчик) — кандидат-последователь, вне scope.

### 4. Документация и конфигурация

- Комментарии `parse_timeout_sec` в `internal/config/config.go` и `codebase.toml` перечисляют parse/delete/prune; README — таблица таймаутов и раздел хранения сессий (статус удаления, возобновление, ручной GC); новые каталоги кейсов профилей анализаторов `Tests/TEST_CASES_TRC.md` и `Tests/TEST_CASES_RTI.md` (кейсы таймаутов и прерывания; `TEST_CASES_MCP.md` остаётся каталогом query-профиля и не затрагивается).
- Спеки: `mcp-transport-tools` (таймауты), `configuration` (RTI/TRC и MCP), `database-schema` (колонка и миграция v16), `trc-storage`, `rti-storage`.

## Risks / Trade-offs

- **Помеченные сессии копятся, если пользователь не повторит delete/prune** → видны в `list`/`summary` с `deleting`; `prune` добирает их независимо от окна; задокументировано в README и Notes спек. Автоматический GC сознательно не вводится (read-only команды не пишут).
- **`total_events` помеченной сессии в `list` остаётся устаревшим** → сопровождается `deleting=true`/`deleting_since`; `summary` не выдаёт его как фактическое.
- **Гонка `parse` ↔ `hard delete`**: `AcquireSessionByHash` может вернуть id за мгновение до пометки → существующее свойство force-удаления; guard `deleting_since IS NULL` сужает окно, но не устраняет; отдельного lock-протокола нет.
- **Долгий MCP-вызов** (минуты) держит соединение/клиентский таймаут → прецедент `parse` 612 с проходит; при обрыве клиента сессия помечена и возобновляема.
- **Бюджет `parse_timeout_sec × N` может быть очень большим** (много сессий) → `parse_timeout_sec = 0`/`>0` управляемо; клиентские лимиты вне контроля; прерывание безопасно.
- **`summary` доверяет метаданным только для сессий с хешем** → для успешно загруженных сессий (`file_hash` непустой, хеш ставится последним шагом) метаданные согласованы с событиями; для сессий без хеша (legacy или обрывок прерванного разбора, где `total_events` может быть завышен/занижен) `summary` считает фактически и пробрасывает ошибки; помеченные удалением не выдают верхнеуровневый `total_events`. Ручная порча БД вне этого механизма не детектируется.
- **Фаза планирования удаления вне write-бюджета** → `GetSession`/поиск ID по имени/`SelectPruneSessionIDs` выполняются до `context.WithTimeout` и не ограничены `query_timeout_sec`; запросы лёгкие (метаданные/id), на практике быстрые; при необходимости — отдельный короткий таймаут на план (вне scope).
- **Миграция v16**: `applyMigrationTx` добавляет маркер `codebase_schema_v16`, не удаляя `v15`; `CheckSchemaVersion` проверяет `EXISTS(version = CurrentSchemaVersion)`, поэтому старый бинарь v15 на схеме v16 пройдёт проверку, а лишняя nullable-колонка без default безопасна. Откат — вернуть предыдущую сборку без доп. действий; данные сессий не переписываются.
- **RTI**: метка ставится до первой дочерней таблицы, поэтому рассогласование между таблицами всегда сопровождается видимым статусом; `LoadSummary` для помеченной сессии может показать частичные агрегаты — статус предупреждает, агрегаты не подаются как достоверные.

## Migration Plan

1. Изменения схемы (`deleting_since` + bump `codebase_schema_v16`) применяются штатным `init`/`update` (идемпотентно, ADD COLUMN без rewrite).
2. До первого `init`/`update` после обновления бинаря read-only команды и MCP-сервер сообщают о необходимости обновить схему.
3. Откат: вернуть предыдущую сборку — совместима со схемой v16 (маркер v15 сохраняется в `schema_migrations`, лишняя nullable-колонка игнорируется); `init`/`update`/ручное вмешательство не требуются. Данные сессий не переписываются.

## Open Questions

Нет: все решения, влияющие на спеки и план, зафиксированы (A+C, один change, `parse_timeout_sec × N`, ручной GC, RTI в том же change, `ExecuteSummary` доверяет метаданным сессий с хешем, для сессий без хеша считает фактически, ошибки пробрасываются).
