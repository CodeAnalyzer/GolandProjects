# Bug Report: `codebase_trc_delete` / `codebase_trc_prune` — 30-с «query»-таймаут на операциях записи + неатомарное batch-удаление оставляют сессию частично удалённой; повторный parse переиспользует её по хешу

**Дата:** 2026-12-20
**Файл:** `internal/mcp/server.go` (`timeoutForTool`, строки 119–135; обёртка контекста — 100–105); `internal/trc/store.go` (`deleteSessionData`, строки 481–501; `PruneSessions`, 507–553; `AcquireSessionByHash`, 372); `internal/trcsvc/runtime.go` (`parseResultFromSession`, 180–189; `ExecuteSummary`, 204–215; `ExecuteDelete`, 653–738); RTI-аналог — `internal/rti/store.go`, строки 732–820. Спеки: `openspec/specs/mcp-server/mcp-transport-tools/spec.md:338–346, 405–409`, `openspec/specs/trc-analysis/trc-storage/spec.md:155, 216, 258`, `openspec/specs/rti-analysis/rti-storage/spec.md:155, 223, 272`.
**Версия CodeBase:** 0.9.6 (build 1778)
**Статус:** Реализован в рамках CodeBase\openspec\changes\archive\2026-12-21-fix-session-delete-atomicity-and-timeouts.
Связанные изменения: таймауты write-инструментов — предложение `Modifications/mcp-session-write-tools-timeout-b74d09.md` (вариант A, вне change); хранилище сессий (UNLOGGED, скорость загрузки/удаления не является предметом этого отчёта) — change [`speedup-session-load`](../openspec/changes/speedup-session-load/). Вариант C (состояние «удаляется», guard в reuse) не реализован.
**Обнаружено:** при исследовании производительности `trc parse` на домашнем ПК — попытка удалить сессию большого трейса (1 325 655 событий) через MCP.

## Summary

Удаление сохранённой TRC-сессии реализовано как последовательность autocommit-батчей `DELETE … LIMIT 50000` по `trc_events` с удалением строки `trc_sessions` в самом конце. Сам MCP-инструмент `codebase_trc_delete` (как и `codebase_trc_prune`, `codebase_rti_delete`, `codebase_rti_prune`, `dsinfo_parse`) получает таймаут «для всех остальных инструментов» — `query_timeout_sec` (30 с по умолчанию), рассчитанный на read-only запросы.

Для сессии, удаление которой не укладывается в 30 с (на домашнем ПК это уже ~150 тыс. событий), вызов **гарантированно** обрывается по таймауту, и сессия остаётся в состоянии «часть событий удалена и закоммичена, строка сессии на месте, `total_events` прежний» — без какой-либо пометки. Последствия:

- `codebase_trc_list` показывает сессию как целую (`total_events = 1 325 655`), тогда как событий в таблице меньше;
- `codebase_trc_summary` в одном ответе содержит два разных числа: `total_events` посчитанный по фактам и `session.total_events` устаревший;
- **повторный `trc parse` того же файла не чинит сессию**: `AcquireSessionByHash` находит её по `(file_hash, parser_version)` и возвращает `total_events` из строки сессии — пользователь продолжает работать с усечёнными данными, полагая, что сессия полная;
- для RTI то же рассогласование возможно между четырьмя дочерними таблицами (`rti_client_events`, `rti_calls`, `rti_blog_blocks`, `rti_blog_tables` удаляются последовательно).

Критичность: **HIGH** (тихая потеря целостности данных сессии; storage-команды через MCP неработоспособны для больших сессий — каждое повторное удаление снова обрывается и снова удаляет часть).

---

## Environment

- CodeBase 0.9.6 (build 1778), MCP `codebase-trc` + CLI, `codebase.toml` (проектный): `[mcp] query_timeout_sec = 30`
- PostgreSQL 18.1, Windows, данные на SATA SSD
- Сессия 6: `Tests\big.trc`, 1 457 435 367 байт, 1 325 655 событий (heap ~2.05 ГБ, 7 индексов)

---

## Reproduction Steps

1. Сохранить сессию, удаление которой занимает заметно больше 30 с (на медленном диске — от ~150 тыс. событий; для детерминированного воспроизведения на любом диске — временно `[mcp] query_timeout_sec = 1`).

   Синтетическая заготовка без файла (формат `columns` — как у парсера):

   ```sql
   INSERT INTO trc_sessions (file_path, session_name, file_size, total_events, source_format)
   VALUES ('repro.trc', 'repro.trc', 1, 400000, 'trc_binary')
   RETURNING id;   -- далее :sid

   INSERT INTO trc_events (session_id, event_class, event_name, text_data, spid, duration_ms, columns)
   SELECT :sid, 10, 'SP:Completed', repeat('x', 600), 1 + (g % 50), g,
          '{"1":{"type":"string","value":"x"}}'::jsonb
   FROM generate_series(1, 400000) g;
   ```

2. Вызвать через MCP `codebase_trc_delete` с `session_id = :sid`, `hard = true`.
3. Наблюдать ошибку через 30 с: `batch delete trc_events for session N: pq: canceling statement due to user request`.
4. Проверить состояние:

   ```sql
   SELECT total_events FROM trc_sessions WHERE id = :sid;          -- прежнее значение
   SELECT count(*) FROM trc_events WHERE session_id = :sid;         -- меньше на N × 50000
   ```

5. Вызвать `codebase_trc_list` — сессия присутствует с исходным `total_events`; `codebase_trc_summary` — `total_events` (фактический) ≠ `session.total_events`.
6. Выполнить `codebase_trc_parse` файла, из которого была создана сессия (или выставить ей `file_hash` вручную), — ответ `use_count = 2`, `total_events` из строки сессии, событий в таблице по-прежнему меньше.

### Фактический лог (домашний ПК, 2026-12-20)

```
profile=trc tool=codebase_trc_delete args=hard:true,session_id:6 duration=30.128s duration_ms=30127 status=error error="batch delete trc_events for session 6: pq: canceling statement due to user request"
profile=trc tool=codebase_trc_list args=limit:5 duration=128ms duration_ms=127 status=success error=""
   → {"id":6, "session_name":"big.trc", "total_events":1325655, "use_count":1}
started_at=2026-12-20 15:57:32 command="codebase trc delete --session 6 --hard --json" duration=4m12.906s duration_ms=252905 status=success
```

Побочный эффект на стороне клиента: сразу после ошибки MCP-клиент перезапустил процесс `codebase mcp --profile=trc` (новый pid в 15:55:51).

---

## Expected Result

- Либо сессия удалена полностью, либо — если удаление прервано — сессия находится в явном состоянии «удаляется»: видна как таковая в `trc list`/`summary`, не переиспользуется по хешу при повторном parse, и повторный `delete`/`prune` завершает начатое.
- Операции записи не ограничены таймаутом read-only запросов.

## Actual Result

Сессия частично удалена, внешне неотличима от целой, переиспользуется по хешу и отдаёт устаревший `total_events`. Через MCP удалить такую сессию до конца можно только многократными повторами (каждый по 30 с), не зная об этом.

---

## Root Cause Analysis

### 1. `timeoutForTool`: инструменты записи получают таймаут запросов

`internal/mcp/server.go:119–135`:

```go
func timeoutForTool(toolName string, cfg *config.Config) time.Duration {
	timeout := secOrDefault(cfg.MCP.QueryTimeoutSec, 30)   // ← ветка по умолчанию
	switch toolName {
	case "codebase_review_sql":
		timeout = secOrDefault(cfg.MCP.ReviewTimeoutSec, 120)
	case "codebase_review_sql_batch":
		// ... статическая обёртка отключена (default-ветка дала бы
		// query_timeout_sec = 30с и обрезала пакет).
		timeout = 0
	case "codebase_trc_parse":
		timeout = secOrDefault(cfg.TRC.ParseTimeoutSec, 300)
	case "codebase_rti_parse":
		timeout = secOrDefault(cfg.RTI.ParseTimeoutSec, 300)
	}
	return time.Duration(timeout) * time.Second
}
```

Исключения сделаны для parse и review, но не для `codebase_trc_delete`, `codebase_trc_prune`, `codebase_rti_delete`, `codebase_rti_prune`, `dsinfo_parse`. Комментарий к `review_sql_batch` прямо фиксирует этот класс проблем («обрезала пакет»). Спека (`mcp-transport-tools/spec.md:346`) закрепляет: «Все остальные инструменты — `query_timeout_sec`», т.е. поведение соответствует спеке — дефект в самой классификации.

### 2. Batch-удаление неатомарно и не имеет состояния

`internal/trc/store.go:481–501`:

```go
func deleteSessionData(ctx context.Context, db *store.DB, sessionID int64) error {
	// Пакетное удаление событий из trc_events
	for {
		res, err := db.ExecContext(ctx,
			`DELETE FROM trc_events WHERE session_id = $1 AND id IN (
				SELECT id FROM trc_events WHERE session_id = $1 LIMIT $2
			)`,
			sessionID, trcBatchSize,   // 50000
		)
		if err != nil {
			return fmt.Errorf("batch delete trc_events for session %d: %w", sessionID, err)
		}
		n, _ := res.RowsAffected()
		if n == 0 {
			break
		}
	}
	// Удаление сессии (CASCADE уже нечего удалять)
	_, err := db.ExecContext(ctx, `DELETE FROM trc_sessions WHERE id = $1`, sessionID)
	return err
}
```

Каждый батч — отдельный autocommit-оператор. Отмена контекста посреди цикла (таймаут tool-а, Ctrl+C в CLI, обрыв клиента, shutdown сервера) оставляет закоммиченные батчи и живую строку сессии; `file_hash` и `total_events` при этом не трогаются. `PruneSessions(keepLast > 0)` и `PruneSessionsOlderThan` используют тот же `deleteSessionIDs` — обрыв `codebase_trc_prune` даёт то же состояние для текущей сессии цикла, а завершающий `VACUUM ANALYZE` не выполняется.

Требование «Batch-удаление для больших объёмов» (`trc-storage/spec.md:258`) предписывает батчи, но ничего не говорит о поведении при прерывании — это пробел спеки, а не нарушение.

### 3. Reuse по хешу не различает усечённую сессию

`AcquireSessionByHash` (`internal/trc/store.go:372`) ищет по `(file_hash, parser_version)`; `parseResultFromSession` (`internal/trcsvc/runtime.go:180–189`) возвращает `TotalEvents: session.TotalEvents` из строки. Усечённая сессия для reuse выглядит как полноценная — «Принудительный перепарсинг выполняется через `trc delete --hard` + `trc parse`» (спека, `trc-storage/spec.md:48`) не срабатывает: delete через MCP не завершается.

### 4. Почему 30 с не хватает: стоимость удаления

Удаление сессии 6 (остаток после первой попытки, CLI, 252.9 с), профиль WMI/счётчиков диска:

```
CPU бэкенда                ~6% ядра            → ~95% времени — ожидания
диск C:  чтения  ~560/с, латентность  1.9 мс (пики 24 мс)   — случайные страницы heap + 7 индексов
         записи  ~70/с,  латентность 22 мс   (пики 190 мс)  — сбросы WAL
```

Удаление 1.33 млн событий стоит ≈ 1.5 × фазы COPY загрузки той же сессии (169.8 с) — цена определяется обслуживанием 7 индексов и случайными чтениями, батчинг её не снижает. Порог «не укладывается в 30 с» зависит от диска; на домашнем SSD это ~140 тыс. событий за 30 с.

### 5. RTI — та же конструкция, шире последствия

`internal/rti/store.go:732–820`: батчи последовательно по `rti_client_events` → `rti_calls` → `rti_blog_blocks` → `rti_blog_tables` → `rti_sessions`. Прерывание посреди оставляет сессию с удалённой частью дочерних таблиц и живым остальном — рассогласование между таблицами одной сессии.

---

## Impact

- **HIGH — целостность данных.** Усечённая сессия неотличима от полной: `list` и reuse-ответ отдают исходный `total_events`; анализ по такой сессии (summary, tree, spids, events) молча строится на неполных данных.
- **HIGH — работоспособность.** `codebase_trc_delete`/`codebase_trc_prune` (и RTI-аналоги) через MCP не могут завершить удаление большой сессии; `prune` с `keep_last > 0` на БД с большой старой сессией обрывается на ней каждый раз.
- Пользователь CLI может обойти (`trc delete` без таймаута), но только зная о проблеме; повторный parse естественным путём проблему маскирует.
- Предыдущая оценка «prune не атомарен, но это безопасно — повторный запуск добирает хвост» (`BUG-rti-prune-client-events-fk-20261015.md`, Impact) верна для межсессионного уровня и неверна для отдельной сессии.

---

## Suggested Fix

### Вариант A (минимальный): таймауты — по классу операции

В `timeoutForTool` для `codebase_trc_delete`, `codebase_trc_prune`, `codebase_rti_delete`, `codebase_rti_prune`, `dsinfo_parse` отключить статическую обёртку (`timeout = 0`, как у `review_sql_batch`) либо ввести отдельный параметр (например, `storage_timeout_sec` в `[mcp]`, по умолчанию 0). Синхронно поправить `mcp-transport-tools/spec.md:346` и сценарий 405–409 (сейчас он на `codebase_trc_summary`; добавить явный сценарий для write-инструментов).

Снимает гарантированный обрыв через MCP, но не защищает от отмены по иным причинам (Ctrl+C, обрыв клиента, shutdown) — поэтому только в паре с B или C.

### Вариант B (атомарность): одна транзакция

`BEGIN; DELETE FROM trc_events WHERE session_id = $1; DELETE FROM trc_sessions WHERE id = $1; COMMIT`. Либо всё, либо ничего. Требует пересмотра требования «Batch-удаление для больших объёмов» (`trc-storage/spec.md:258`, `rti-storage/spec.md:272`) и понимания, от чего батчи защищали («переполнение при удалении сессий с миллионами событий» — на практике стоимость определяется индексами, а не размером транзакции; одна транзакция на 250 с держит снимок, но не блокирует читателей по MVCC). При отмене вся работа теряется — возобновления нет.

### Вариант C (рекомендуется, вместе с A): явное состояние «удаляется»

1. Схема: `trc_sessions.deleting_since timestamptz NULL` (или `status`), аналогично `rti_sessions`; bump `CurrentSchemaVersion` (readonly-schema-policy).
2. `deleteSessionData` первой транзакцией ставит пометку, затем идёт батчами; удаление строки сессии снимает состояние само собой.
3. Reuse: `AcquireSessionByHash` не возвращает сессии с пометкой (parse создаёт новую сессию, как для сессий «с прерванным разбором» — `trc-storage/spec.md:46`), либо сначала завершает удаление.
4. `trc list` / `summary` / MCP-ответы показывают статус; `total_events` для помеченной сессии не выдаётся как достоверный.
5. Удаление возобновляемо: повторный `delete`/`prune` добивает начатое (батчи идемпотентны — уже так).
6. Спеки `trc-storage`/`rti-storage`: в «Удаление сессии» и «Reuse» — требование о состоянии при прерывании; сценарии «Удаление прервано по таймауту» (CLI и MCP).

Для RTI дополнительно: пометка ставится до первого батча любой из четырёх таблиц.

### Вариант D (кандидат-последователь, структурно)

Все 6 индексов `trc_events` начинаются с `session_id` — таблица естественно секционируется по сессии (partition per session): удаление становится `DROP`/`DETACH PARTITION` — O(1) и атомарно; заодно снимается стоимость удаления (253 с) и автовааккуум на растущей таблице-приёмнике (см. исследование производительности парсинга от 2026-12-20). Крупнее, требует отдельного proposal.

---

## Тесты

- Unit: `TestTimeoutForTool_WriteToolsNotQueryTimeout` — `codebase_trc_delete`/`_prune`/`codebase_rti_delete`/`_prune`/`dsinfo_parse` не получают `query_timeout_sec`.
- Integration (`internal/trc`, `-tags integration`): `TestDeleteSession_CancelledMidway_MarksDeleting` — отмена после первого батча → сессия помечена; `AcquireSessionByHash` её не возвращает; повторный `DeleteSession` завершает удаление; несоответствие `count(*)` и `total_events` не наблюдается в ответах list/summary.
- Integration (`internal/rti`): то же для четырёх дочерних таблиц (пометка до первого батча, возобновление).
- E2E MCP: синтетическая сессия + `query_timeout_sec = 1` → `codebase_trc_delete` возвращает понятную ошибку, `codebase_trc_list` показывает статус, повторный parse того же файла не переиспользует сессию.

---

## Связанные файлы

1. **`internal/mcp/server.go`** — `timeoutForTool` (119–135), обёртка контекста (100–105).
2. **`internal/trc/store.go`** — `deleteSessionData` (481–501), `DeleteSession`/`deleteSessionIDs` (466–479), `PruneSessions` (507–553), `PruneSessionsOlderThan` (556+), `AcquireSessionByHash` (372), `LoadEventCount` (963).
3. **`internal/trcsvc/runtime.go`** — `ExecuteDelete` (653–738), `deleteOrRelease` (743–752), `parseResultFromSession` (180–189), `ExecuteSummary` (204–215).
4. **`internal/rti/store.go`** — `DeleteSession`/`deleteSessionData` (732–820), `PruneSessions` (822+).
5. **`internal/store/db_schema.go`** — `trc_sessions`, `trc_events` (724–756), `rti_sessions`, `rti_client_events` (760+).
6. **Спеки:** `mcp-server/mcp-transport-tools` («Таймауты tool-вызовов», 338–409), `trc-analysis/trc-storage` («Удаление сессии» 155, «Очистка старых сессий» 216, «Batch-удаление» 258, «Reuse» 44–48), `rti-analysis/rti-storage` (155, 223, 272).
7. **Прецедент:** `Bug-reports/Checked/BUG-rti-prune-client-events-fk-20261015.md` (частичность prune на межсессионном уровне).

---

## Контекст измерений (для воспроизведения порога)

Домашний ПК: PostgreSQL 18.1, данные на SATA SSD (DRAM-less, заполнен на 93%), латентность чтения в простое 0.63 мс. Сессия 6 — 1 325 655 событий, heap ~2.05 ГБ, 7 индексов. Полное удаление такой сессии ≈ 283 с (30 с MCP + 252.9 с CLI); загрузка той же сессии — 169–224 с. На быстром диске порог «не уложиться в 30 с» выше, но конечен; для детерминированного теста достаточно уменьшить `query_timeout_sec`.
