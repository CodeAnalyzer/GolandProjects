# Relations remap: set-based перенос целей

## Why

Инкрементальный `update` 2026-12-14 на рабочем ПК: этап согласования графа занял 461 с, из них **451 с — UPDATE переноса целей (remap)** (`pg_stat_statements`: 2 вызова одного выражения — sql_table- и sql_procedure-варианты, склеенные в одну запись (rows=81 734 = 78 957 + 2 777), max_exec_time=451 с у sql_table-варианта; read_mb=1.7, temp_mb=0.1 — не диск). Причина — коррелированный подзапрос `MAX(n.id)` в `RemapRelationTargetsByFileIDs`: он выполняется на каждую строку сущности старого поколения и каждый раз сканирует все строки таблиц этого файла. EXPLAIN на 67 LoanBureau-файлах: 33 158 циклов × ~1 417 строк ≈ 47 млн сравнений за 27 с только на них; в реальном прогоне `o` — строки таблиц старых поколений всех изменённых файлов, а скан покрывает оба поколения → стоимость ∝ Σ T² по файлам (Fill-скрипты дают T ≈ 2 000–2 600 строк). Замеры: `Tests/Work_PC/LoanBureau-analyze-update.md`.

## What Changes

- Remap-запрос для трёх межфайловых типов целей (`sql_table`, `sql_procedure`, `api_contract`) переписывается с построчного коррелированного подзапроса на **set-based join** (JOIN поколений файлов по `path` + таблиц сущностей по `file_id` и identity-ключу, `GROUP BY o.id`, `MAX(n.id)`): стоимость линейна числу строк сущностей изменённых файлов вместо квадратичной. Семантика переноса (identity-ключ, `MAX(id)` в пределах `files.path`, отсечение `new_id <> old_id`, crash-window) не меняется; счётчики `remapped`/`deleted_unresolved` не меняются.
- Строка лога этапа дополняется **таймингами под-шагов** (`purge_ms` / `remap_ms` / `unresolved_ms`) — до сих пор 461 с этапа были чёрным ящиком из трёх слагаемых.
- Интеграционные тесты эквивалентности remap (переименование, дубли имён, crash-window с двумя старыми поколениями) и лог-тест таймингов.

## Capabilities

### New Capabilities

- (нет)

### Modified Capabilities

- `indexing/relations-consistency`:
  - ADDED требование «Стоимость переноса целей» — линейная стоимость под-шага remap;
  - MODIFIED требование «Наблюдаемость согласования» — к счётчикам добавляются тайминги под-шагов.

## Impact

- Код: `internal/store/db_reconcile_relations.go` (`RemapRelationTargetsByFileIDs`), `internal/indexer/indexer_relations_reconcile.go` (тайминги под-шагов, строка лога; общий путь для reconcile и safety-net).
- Тесты: `internal/store/db_reconcile_relations_integration_test.go`, `internal/indexer/reconcile_relations_integration_test.go`.
- Документация: `README.md` (формат строки счётчиков/таймингов этапа), отчёт о реализации в каталоге change (`implementation-report-relations-remap-set-based.md`).
- Внешних интерфейсов не касается: CLI/MCP/схема БД и инварианты целостности — без изменений.
