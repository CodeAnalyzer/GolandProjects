# Bug Report: `trc parse` (потоковое сохранение) — для SPID без `*:Starting` событий `parent_id`/`depth` не попадают в БД; дерево по `--session` плоское, по файлу — правильное

**Дата:** 2026-12-20
**Файл:** `internal/trc/load_pipeline.go` (`loadPipeline.callback` — `tracker.Process(ev)` → копия `*ev` в батч), `internal/trc/parent_tracker.go` (`processWithSPID`: completed-only SPID → буфер `pendingCompleted`; `flushPendingCompleted` мутирует исходные события; `Flush` — в конце разбора), `internal/trc/parse_to_db.go` (`ParseFileToDB` — production-путь `trc parse`); для сравнения `internal/trc/tree.go:173` (`ComputeParentIDs` — путь команд с `file_path`) и `internal/trc/store.go:1134` (`LoadEventsForTree` — рекурсивный CTE по `parent_id`).
**Версия CodeBase:** 0.9.7 (build 1882); дефект существовал с момента появления потоковой загрузки `ParseFileToDB` (изменения `trc-parallel-pipeline`, `parse-session-reuse-by-file-hash`) — не регрессия change `speedup-session-load` (эквивалентность старому и нового пути подтверждена тестом `TestParseFileToDB_PipelineEquivalentToSequential`).
**Обнаружено:** при реализации change `speedup-session-load` — изучение трекера родителя перед построением конвейера; воспроизведено зондом `Tests/Temp/completed-only-probe/main.go` на синтетическом трейсе.
**Статус:** Исправлено в рамках CodeBase\openspec\changes\archive\2026-12-21-fix-trc-completed-only-parentids

## Summary

Родитель и глубина события вычисляются по-разному для двух режимов SPID. Если у SPID есть события `*:Starting` — трекер держит стек и присваивает родителя **сразу** при приходе события. Если у SPID только `*:Completed` события (completed-only) — трекер кладёт событие в буфер и присваивает родителя **позже** по интервалам времени (`flushPendingCompleted`: при накоплении 5000 событий, при первом `Starting` этого SPID или в конце разбора — `Flush`).

Потоковая загрузка копирует событие в батч для COPY **в момент прихода**, с заглушкой `ParentID = -1, Depth = 0`, и батч уходит в БД, не дожидаясь конца разбора. Досчёт родителя позже меняет исходный объект, а не копию в базе. Итог: в сохранённой сессии у всех событий completed-only SPID `parent_id = NULL`, `depth = 0`.

Команды, получающие **файл**, считают дерево по всему массиву в памяти (`ComputeParentIDs`) — там интервалы применяются правильно. Поэтому один и тот же трейс даёт разные деревья:

```
memory path (ParseFile -> ComputeParentIDs):     db path (ParseFileToDB, session 1):
  #0 SP:Completed        parent=-1 depth=0         #0 SP:Completed        parent=-1 depth=0
  #1 SP:StmtCompleted    parent=0  depth=1  ✓      #1 SP:StmtCompleted    parent=-1 depth=0  ✗
  #2 SP:Completed        parent=-1 depth=0         #2 SP:Completed        parent=-1 depth=0
```

Критичность: **MEDIUM** — тихая потеря структуры дерева в сохранённых сессиях для трейсов, снятых без `*:Starting` (типовой способ снизить overhead трассировки); `trc tree --session N` и MCP `codebase_trc_tree` с `session_id` показывают плоский список вместо иерархии, расхождение с file-mode незамечено пользователем. В трейсах со `Starting`-событиями (например `big.trc`: 99.2 % событий имеют родителя) дефект не проявляется.

---

## Environment

- CodeBase 0.9.7 build 1882, PostgreSQL 18.1 (схема v15; дефект не зависит от схемы — воспроизводился и на v14 с jsonb)
- CLI: `codebase trc parse <file>` + `codebase trc tree --session N` против `codebase trc tree <file>`; MCP: `codebase_trc_parse` + `codebase_trc_tree {session_id}`
- Трейс без `*:Starting` по SPID 55 (синтетический, на заголовке `Modifications/DIAPR-391.trc`)

---

## Reproduction Steps

1. Взять трейс, в котором некоторый SPID содержит только события `SP:Completed`/`SP:StmtCompleted` (без `SP:Starting`), с колонками StartTime(14)/EndTime(15), так что интервалы вложены (StmtCompleted внутри Completed).
2. `codebase trc parse trace.trc` → `session_id`; затем `codebase trc tree --session <id> --spid 55` — все события на уровне 0, без детей.
3. `codebase trc tree trace.trc --spid 55` — `SP:StmtCompleted` показан внутри `SP:Completed`.
4. SQL-проверка сохранённой сессии:

   ```sql
   SELECT id, event_name, parent_id, depth FROM trc_events WHERE session_id = <id> ORDER BY id;
   -- parent_id NULL / depth 0 у всех событий completed-only SPID
   ```

Автоматическое воспроизведение (создаёт и удаляет временную БД):

```
go run ./Tests/Temp/completed-only-probe/main.go
```

---

## Expected Result

Сохранённая сессия содержит те же `parent_id`/`depth`, что и file-mode: для completed-only SPID — по интервальному алгоритму (`computeParentIDsInterval` / `flushPendingCompleted`).

## Actual Result

В БД попадают копии событий с заглушками; досчитанный родитель остаётся только в объектах парсера и теряется. `LoadEventsForTree` (рекурсивный CTE `JOIN tree t ON c.parent_id = t.id`) не находит детей — дерево по сессии плоское.

---

## Root Cause Analysis

### 1. Трекер возвращает управление до вычисления родителя

`internal/trc/parent_tracker.go`, `processWithSPID`:

```go
	// Не Starting, Starting ещё не было — накапливаем в буфере.
	t.completedOnly[spid] = true
	t.pendingCompleted[spid] = append(t.pendingCompleted[spid], ev)   // ev.ParentID остаётся -1, Depth 0

	const pendingFlushThreshold = 5000
	if len(t.pendingCompleted[spid]) >= pendingFlushThreshold {
		t.flushPendingCompleted(spid)
	}
```

`flushPendingCompleted` (`:135–215`) сортирует буфер по StartTime и присваивает `e.ev.ParentID` / `e.ev.Depth` **указателям на исходные события**.

### 2. Callback копирует событие сразу — с заглушкой

`internal/trc/load_pipeline.go`, `loadPipeline.callback` (до change — `ParseFileToDB.cb`, порядок тот же):

```go
	p.phases.enterCallback(time.Now())
	p.tracker.Process(ev)            // completed-only: ev только помещён в pendingCompleted
	p.batch = append(p.batch, *ev)   // копия с ParentID=-1, Depth=0 — уходит в COPY
	...
```

К моменту `tracker.Flush()` (конец разбора) все батчи с копиями уже закоммичены; мутация `e.ev` ничего не меняет в БД. То же происходит и при пороге 5000: события буфера к этому моменту уже скопированы в предыдущие батчи.

### 3. Почему file-mode работает

`ParseFile` (`parser.go:185–187`) вызывает `ComputeParentIDs(events)` по **всему массиву после разбора** — интервальный fallback (`tree.go:206–209`) применяется к тем же объектам, которые потом читают команды.

### 4. Потребители

`LoadEventsForTree` (`store.go:1134`), `LoadEvents` (`:638`) и проекции событий возвращают `parent_id`/`depth` из БД как есть; `trc tree --session`, MCP `codebase_trc_tree {session_id}` и все saved-session ответы с `ParentID`/`Depth` (`trc events --session`) отдают заглушки.

---

## Impact

- **MEDIUM:** тихая потеря структуры дерева в сохранённых сессиях для трейсов без `*:Starting`; расхождение `--session` ↔ file-mode без признаков ошибки (parse завершается успешно, `total_events` верен).
- Затронуты CLI и MCP (`codebase_trc_tree`, `codebase_trc_events`, `codebase_trc_parse` + `session_id`); уже сохранённые сессии исправить нельзя без перепарсинга.
- Трейсы с `*:Starting` не затронуты — стек присваивает родителя синхронно.

---

## Suggested Fix

### Вариант A (рекомендуется): не копировать отложенные события до досчёта родителя

1. `IncrementalParentTracker.Process` возвращает признак «событие отложено» (буферизовано в `pendingCompleted`).
2. `loadPipeline.callback` для отложенного события **не** добавляет копию в батч; вместо этого событие (с уже присвоенным `EventIndex`) попадает в батч одним из концов: при `flushPendingCompleted(spid)` (порог/первый Starting) или в `Flush` (конец разбора). Явные id (`baseID + EventIndex`) сохраняют правильный порядок строк в БД независимо от порядка батчей; `totalEvents` увеличивается в момент прихода события, как сейчас.
3. `loadPipeline.run`: после `tracker.Flush()` досчёт должен успеть попасть в батчи **до** `emit()` остатка — Flush передаёт отложенные события в потребитель через тот же callback-механизм (например, трекер принимает sink-функцию).
4. Тест: `TestParseFileToDB_CompletedOnlySPIDParentsStored` — синтетический трейс (зонд) → `parent_id`/`depth` в БД совпадают с `ParseFile`/`ComputeParentIDs`; отдельный кейс с > 5000 событий (порог) и кейс «Starting появляется позже» (переход из completed-only в normal mode).

Порядок операций и результат для normal-mode SPID не меняются; для completed-only — становятся равными file-mode.

### Вариант B: досчёт на чтении

`LoadEventsForTree`/`LoadEvents`: для SPID без Starting в сессии применять интервальный алгоритм к прочитанным событиям (как `ComputeParentIDs`). Исправляет и уже сохранённые сессии, но платит на каждом чтении и не чинит экспорт `trc events --session` (`ParentID`/`Depth` в ответе) без дополнительной логики. Как минимум — как миграционная мера для старых сессий.

### Вариант C: дозапись после разбора

После `Flush` выполнять `UPDATE trc_events SET parent_id = …, depth = … WHERE id = ANY(…)` для событий из pendingCompleted. Просто, но требует дополнительных батчей UPDATE на 1 %–100 % событий в зависимости от трейса и держит объекты до конца разбора.

---

## Тесты

- `TestParseFileToDB_CompletedOnlySPIDParentsStored` (integration): события completed-only SPID с вложенными интервалами → в БД parent/depth совпадают с file-mode.
- `TestParseFileToDB_CompletedOnlyThresholdFlush`: > 5000 событий в буфере одного SPID → родители сохранены.
- `TestParseFileToDB_CompletedOnlyThenStarting`: completed-only SPID, затем первый `Starting` → события буфера сохранены с родителями; последующие — стеком.
- E2E CLI: `trc tree --session` == `trc tree <file>` для completed-only трейса.

---

## Связанные файлы

1. **`internal/trc/load_pipeline.go`** — `loadPipeline.callback` / `run` (копия события в момент callback'а; `tracker.Flush()` после разбора).
2. **`internal/trc/parent_tracker.go`** — `Process`/`processWithSPID` (буфер `pendingCompleted`), `flushPendingCompleted`, `Flush`.
3. **`internal/trc/parse_to_db.go`** — `ParseFileToDB` (production-путь `trc parse`).
4. **`internal/trc/tree.go`** — `ComputeParentIDs` (`:173`), `computeParentIDsInterval` (file-mode).
5. **`internal/trc/store.go`** — `LoadEventsForTree` (`:1134`, recursive CTE по `parent_id`), `LoadEvents` (`:638`).
6. **`Tests/Temp/completed-only-probe/main.go`** — зонд воспроизведения.
7. **Спеки:** `trc-analysis/trc-parsing` («Streaming-парсинг с callback и ParseFileToDB»), `trc-analysis/trc-aggregation-tree` (дерево вызовов по SPID), `trc-analysis/trc-storage` («Сохранение сессии в БД»).
