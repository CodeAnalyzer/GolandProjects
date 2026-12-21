## Why

Потоковая загрузка `trc parse` (`ParseFileToDB`) сохраняет события в БД раньше, чем `IncrementalParentTracker` досчитывает `ParentID`/`Depth` для SPID без `*:Starting` (completed-only). В результате в `trc_events` попадают заглушки `parent_id IS NULL`, `depth = 0`, и дерево сохранённой сессии (`trc tree --session`, MCP `codebase_trc_tree {session_id}`) плоское, хотя по файлу (`trc tree <file>`) оно корректное. Дефект тихий и существует с момента появления потоковой загрузки.

## What Changes

- Устранить расхождение между потоковой загрузкой в БД и file-mode (`ComputeParentIDs`): сохранённая сессия SHALL содержать те же `parent_id`/`depth`, что и file-mode, для completed-only SPID, включая порог > 5000 событий и смешанные SPID (Completed-события до первого `Starting`).
- Потоковая загрузка сохраняет оптимистичную запись: события SPID без `Starting` пишутся сразу с `-1/0`; для них удерживаются только минимальные метаданные (`EventIndex`, `StartTime`, `EndTime`, `Rank`) вместо полных `TRCEvent`. При первом `Starting` SPID метаданные освобождаются (в file-mode его префикс тоже плоский).
- В конце успешного разбора для SPID, оставшихся completed-only, выполняется интервальный досчёт по метаданным и батчевый `UPDATE trc_events` только для строк, где `parent_id`/`depth` изменились. Порог `pendingFlushThreshold = 5000` удаляется (он резал дерево на границе окна и ломал паритет).
- Интервальный алгоритм выносится в общую функцию, используемую и `ComputeParentIDs` (file-mode), и финализацией потоковой загрузки, чтобы реализации не разъезжались.
- **BREAKING** для кэша сессий: `ParserVersion` инкрементируется (1 → 2), чтобы повторный `trc parse` того же файла создавал новую сессию, а не возвращал старую плоскую.
- Новые тесты: интеграционные (completed-only, > 5000 событий, mixed SPID, отсутствие StartTime), сравнение с `ComputeParentIDs`, E2E `trc tree --session` == `trc tree <file>`, замер стоимости UPDATE на completed-only трейсе ~1.3M событий.

## Capabilities

### New Capabilities

(нет)

### Modified Capabilities

- `trc-analysis/trc-aggregation-tree`: вычисление `ParentID`/`Depth` потоковым трекером и fallback для completed-only SPID — строгий паритет с `ComputeParentIDs` (без окна 5000), финализация через fixup-UPDATE; уточнение требования маппинга `parent_id` (разрешён финальный UPDATE только для completed-only SPID).
- `trc-analysis/trc-parsing`: streaming-режим `ParseFileToDB` — bounded-память метаданных для completed-only SPID и финальная фаза коррекции `parent_id`/`depth` после разбора.

## Impact

- Код: `internal/trc/parent_tracker.go`, `internal/trc/tree.go`, `internal/trc/load_pipeline.go`, `internal/trc/parse_to_db.go`, `internal/trc/store.go`, `internal/trc/parser_version.go`; тесты `internal/trc/*_test.go` (в т.ч. `load_pipeline_integration_test.go`, `parent_tracker_test.go`).
- БД: дополнительная фаза `UPDATE` для completed-only SPID; схема не меняется.
- Поведение: сохранённые сессии для completed-only трейсов получают корректное дерево; старые сессии остаются плоскими до перепарсинга (reuse автоматически создаст новую сессию из-за `ParserVersion`).
- CLI/MCP: без изменения форматов ответов; `trc tree --session`, `trc events --session`, MCP `codebase_trc_tree`/`codebase_trc_events` начинают отдавать корректные `parent_id`/`depth`.
