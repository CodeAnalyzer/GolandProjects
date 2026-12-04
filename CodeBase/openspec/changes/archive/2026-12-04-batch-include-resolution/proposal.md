## Why

Пофайловое профилирование (`indexer-per-file-profiling`, архивирован) показало:
на прогоне fa-cards (13 677 файлов) 98.6% времени уходит в DB-wait, и 98% этого
времени — два точечных запроса резолва include-директив
(`FindLatestFileIDByPaths`: 18 637 вызовов × 699 мс и
`FindLatestHFileIDByNameLike`: 9 693 вызова × 161 мс). Причина — резолв
выполняется в per-file транзакции на каждую `{$I}`/include-директиву: `LOWER()`
по `path`/`rel_path` не имеет функционального индекса, а `ORDER BY id DESC
LIMIT 1` на промахе провоцирует backward-скан `files_pkey` — на локальной БД
один промах занимает ~10 секунд. При этом резолв принципиально неполон: цель,
обработанная позже источника, ещё не вставлена в `files`, поэтому 52% вызовов
уходят в fallback, а часть директив навсегда остаётся с `resolved_file_id =
NULL`.

## What Changes

- Include-директивы резолвятся **пакетно в постобработке** (после walk+save и
  удаления старых поколений), когда все файлы прогона уже в `files`: пакетный
  резолв точных кандидатов (по чанкам уникальных значений) + пакетный
  H-fallback (по чанкам basename) вместо 28 тыс. точечных запросов на прогон.
- `saveIncludeDirective` пишет строку `include_directives` с
  `resolved_file_id = NULL` и регистрирует ссылку в `pendingIncludeRefs`
  (по образцу `pendingSQLCalls`); два SELECT-резолва из per-file транзакции
  удаляются.
- Резолв становится **порядконезависимым**: цель, вставленная в `files` позже
  источника, всё равно получает `resolved_file_id`.
- Добавляются функциональные btree-индексы `files(LOWER(path))` и
  `files(LOWER(rel_path))` для batch-резолва; DDL сопровождается bump
  `CurrentSchemaVersion`.
- Прошлые `resolved_file_id IS NULL` (от прерванных/старых прогонов) **не**
  переразрешаются — вне скоупа (кандидат-последователь).
- H-fallback остаётся seq-сканом (один запрос на чанк уникальных basename;
  trgm-GIN не вводится — вне скоупа).

## Capabilities

### New Capabilities

- `indexing/include-resolution`: пакетный резолв include-директив после обхода
  корпуса — точный резолв по кандидатам путей и H-fallback по имени файла,
  порядконезависимость, корректность при откатах/отмене/ошибках, инкрементальная
  идемпотентность.

### Modified Capabilities

- `infrastructure/database-schema`: новое требование о функциональных индексах
  `files(LOWER(path))` / `files(LOWER(rel_path))` и их миграции с bump версии
  схемы.

## Impact

- `internal/indexer`: `indexer.go` (`saveIncludeDirective`, `indexerSharedState`
  + `pendingIncludeRefs`), новый `indexer_postprocess_include.go`, вызов в
  `runPostProcessingParallel` (`runner.go`).
- `internal/store`: batch-методы резолва (`FindLatestFileIDsByLowerPaths`,
  `FindLatestHFileIDsByLowerBaseNames`) и пакетного обновления
  `include_directives.resolved_file_id`; `db_schema.go` — индексы +
  `CurrentSchemaVersion`; удаление ставших мёртвыми `FindLatestFileIDByPaths`
  (`db_files.go`) и `FindLatestHFileIDByNameLike` (`db_lookup_h.go`).
- Данные: состав и структура сущностей индекса не меняются; меняется только
  заполненность `include_directives.resolved_file_id` (больше не-NULL, в том
  числе у директив, чья цель обработана позже источника); читателей таблицы в
  CLI/MCP нет.
- Публичные контракты CLI/MCP и JSON-вывод не меняются.
- Приёмка: сравнение `include_directives` до/после на живом корпусе по ключу
  `(source path, include_path, line_number)` с проверкой пути цели
  (`JOIN files ON files.id = resolved_file_id`) и классификацией расхождений;
  контроль отсутствия роста dangling-ссылок; исчезновение точечных запросов из
  pg_stat_statements, замер времени прогона.
