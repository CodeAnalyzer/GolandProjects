# Proposal: indexer-memory-footprint

## Why

Пиковое потребление памяти процессом индексатора при полной пересборке растёт
линейно от корпуса и не измеряется: на текущем ПК — 2.26 GB на 195 тыс. из
209 тыс. файлов (машина 16 GB во время `update` заполнена до 15.5 GB), на
рабочем — более 6 GB на 700 тыс. из 884 тыс. файлов (32 GB, корпус растёт).
Оба пика приходятся на финиш фазы индексации — до пост-обработки. Причина
архитектурная: отложенный резолв копит все межфайловые ссылки (`pending*` в
`indexerSharedState`) в памяти процесса весь прогон, строки в них попадают
срезами строк/стейтментов исходного текста (одно имя удерживает строку или
весь стейтмент), а повторяющиеся имена таблиц/процедур и кандидаты include
хранятся по одному экземпляру на ссылку. Исправление B1 (change
`add-sql-cte-support`) устранило аллокационный churn парсера, но не удержание.
В отчёте прогона нет ни одного числа по памяти — есть только визуальные
впечатления, поэтому любую доработку памяти нечем принять.

## What Changes

- **Измерение (A).** В финальный отчёт `Stage timings` добавляется строка
  пикового потребления памяти прогона: пики `HeapAlloc` (живая куча) и `Sys`
  (память, заключённая runtime), отдельно — пик к концу фазы индексации (до
  пост-обработки) и общий пик с указанием фазы/под-стадии. Замер — фоновый
  сэмплер на таймере прогона; контракт `--json`/`--summary`/`--ndjson` не
  меняется.
- **Компактизация отложенных ссылок (C).** На границе регистрации в
  `pending*` (`addPending*`) идентификаторы копируются (`strings.Clone`), так
  чтобы ссылка удерживала только само имя, а не срез строки или стейтмента
  исходного файла; повторяющиеся имена таблиц/процедур/классов/методов и
  нормализованные кандидаты include хранятся одним экземпляром на прогон
  (интернинг); `PendingSQLCallFile` хранит только проекцию процедуры, нужную
  пост-обработке (имя, границы строк, id), а не полный `model.SQLProcedure` с
  описанием и параметрами. Результат пост-обработки (множество relations,
  резолв include) не меняется.
- **Вне рамки.** Лимит памяти / настройка GC (`GOMEMLIMIT`, GOGC) — отдельное
  решение после замеров; вынос pending в БД или порционный резолв; потребление
  памяти PostgreSQL при индексации; **память LSA-retrain** (desc-модель на
  рабочем корпусе: пик 10.2 GB heap / 14.3 GB sys, job 11 от 2026-12-29; spec- и
  desc-retrain запускаются параллельно после пересборки — ~16.4 GB суммарно) —
  кандидат на отдельное изменение; CPU-квадрат в `indexer_sql_pas.go:123`;
  изменение парсеров.

## Capabilities

### New Capabilities

(нет)

### Modified Capabilities

- `indexing/progress-reporting`: новое требование «Пиковое потребление памяти
  прогона в финальном отчёте» — строка памяти в `Stage timings` с пиками
  `HeapAlloc`/`Sys` к концу индексации и за прогон.
- `indexing/relations-postprocessing`: новое требование «Компактное хранение
  отложенных ссылок» — ссылки, накапливаемые до глобального резолва, удерживают
  только идентификаторы (копии, без срезов исходного текста) и хранят
  повторяющиеся имена один раз; результат резолва неизменен.
- `indexing/include-resolution`: новое требование «Компактное хранение
  кандидатов отложенного резолва include» — нормализованные кандидаты путей
  хранятся одним экземпляром на прогон, сырой include-путь — копией.

## Impact

- **Код:** `internal/indexer/indexer.go` (`addPending*`, `PendingSQLCallFile`,
  `indexerSharedState`, сигнатура `addPendingIncludeRef` и её вызов в
  `saveIncludeDirectives`), `indexer_relations.go` (граница
  `uniqueStrings`/`extractProcedureCallsFromQuery` → pending; чтение проекции в
  `buildSQLProcedureCallRelationsWithTargetIDs`), `indexer_postprocess_pas.go`
  (`addPendingClass`/`addPendingMethod`), `indexer_postprocess_sql_calls.go`
  (`collectUniqueSQLCallCalleeNames` на проекции), `indexer_sql_pas.go`
  (регистрация проекции в `addPendingSQLCalls`, отдельный искатель по проекции;
  `findProcedureForLine` остаётся для T01-ветки), `internal/indexer/runner.go`
  (запуск/остановка пробы в обоих пайплайнах, `MarkIndexingEnd` на границе фаз,
  заполнение полей в `finalizeRun`), `internal/model/model.go` (`ScanStats`),
  новый `internal/indexer/memory_probe.go`, вывод в `cmd/init.go`
  (`formatPipelineTimings`).
- **Тесты:** unit-тесты интернинга/копирования (идентичность данных строк,
  отсутствие удержания исходного текста), тесты сэмплера (метка, идемпотентный
  Stop, отсутствие утечки горутины) и строки отчёта
  (`cmd/pipeline_timings_test.go`); перевод на проекцию
  `indexer_postprocess_sql_calls_test.go`, `postprocess_scope_integration_test.go`,
  `indexer_helpers_test.go`, удаление `cloneInt64Map` с тестом в
  `indexer_relations_helpers_test.go`; правка вызова в
  `indexer_include_pending_test.go`; приёмка — полная пересборка FA до/после с
  фиксацией строки памяти и неизменности счётчиков/relations.
- **Не меняется:** схема БД, `codebase.toml`, флаги CLI, контракты MCP,
  `--json` envelope; версии `CurrentSchemaVersion` и build — по общему правилу
  (bump build number перед сборкой).
- **Зависимости:** нет новых; `runtime`/`strings` стандартной библиотеки.
