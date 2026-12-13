## Why

Отображение хода `init`/`update` не разделено по фазам прогона, и это закреплено текущей спекой
`indexing/progress-reporting` («строка счётчиков и строки стадий SHALL чередоваться»). В результате:

- строка счётчиков возвращается после каждой LSA-стадии (`defer setStage("")`), и в выводе
  появляются повторные строки `update | scanned=… indexed=0 post-processed=0 errors=0`;
- под видом строки walk идут этапы без имени и признака жизни: reconcile графа, удаление старых
  поколений, FTS-backfill, 7 параллельных постпроцессоров, профили продукта, фиксация scan run,
  ANALYZE — на корпусе FA это до трети времени прогона и выглядит как подвисание;
- `post-processed=` в строке счётчиков считает только резолвы вызовов процедур, а не файлы и не этапы;
- в no-op-прогоне `indexed=0` не объясняет, что все файлы пропущены без изменения;
- `Cleanup` в `Stage timings` всегда равен нулю, время ANALYZE не учтено нигде, сумма таймингов
  не сходится с длительностью прогона.

## What Changes

- Вводится явная фазовая модель прогресса: `preparing` → `indexing` → `post-processing` →
  `finalizing`. Строка прогресса фиксируется переводом строки только при смене фазы.
- Строка счётчиков фазы обхода получает имя `indexing` и формат
  `scanned= indexed= unchanged= errors=`; поле `post-processed=` из неё удаляется.
  `unchanged` объединяет файлы, пропущенные по отпечатку mtime+size, и файлы с совпавшим хешем.
- Фаза `post-processing` отображается агрегатором под-стадий в одной строке:
  `done k/N | running: <имена активных>`; под-стадии LSA показывают деталь (`svd`, размеры матрицы)
  и исход решения о переобучении. Отдельные строки `spec-lsa` / `desc-lsa` упраздняются.
- Вводится фаза `finalizing` (фиксация scan run, ANALYZE).
- Немые этапы после обхода получают имена и тайминги; `Stage timings` печатает под-стадии
  пост-обработки, `Finalizing`, `Total` и `Unaccounted` (невзятое в тайминги время).
- `CleanupMs` удаляется как всегда нулевой; подпись `Prep misc` больше не упоминает FTS-backfill.
- Репортер дожидается затирания строки до итогового отчёта (сейчас `stop()` не ждёт горутину —
  строка прогресса может остаться перед «completed» или затереть строку отчёта).
- В итоговом `Stats` update добавляется строка `Hash unchanged` (объясняет `unchanged` в прогрессе).

Формат человекочитаемого stdout `init`/`update` меняется; machine-readable контракты (`--json`
у query/stats/health/review/dsinfo, MCP) не затрагиваются.

## Capabilities

### New Capabilities

(нет)

### Modified Capabilities

- `indexing/progress-reporting`: требование «Строка прогресса с именованными стадиями» заменяется
  фазовой моделью (`indexing`-строка, агрегатор `post-processing`, `finalizing`); требование
  «Тайминги подготовительных фаз в финальном отчёте» дополняется таймингом нормализации путей и
  исправленной подписью; добавляются требования «Агрегатор под-стадий пост-обработки» и
  «Фаза финализации и полнота учёта времени прогона». Требование «Видимость подготовительных фаз
  до обхода файлов» не меняется.

## Impact

- `internal/indexer/indexer.go` — `statsCollector` (состояние фаз и под-стадий, тайминги),
  `startProgressReporter` (рендер четырёх фаз, агрегатор, ожидание затирания).
- `internal/model/model.go` — поля `ScanStats` (фаза, под-стадии, `HashUnchangedFiles`,
  `FinalizingMs`, `PrepPathsMs`, `TotalMs`, `UnaccountedMs`; удаление `CleanupMs`).
- `internal/indexer/runner.go` — фазы и под-стадии в `runInitPipeline`, `UpdateScopedStartedAt`,
  `runPostProcessingParallel`; тайминги.
- `internal/indexer/indexer_postprocess_spec_lsa.go`, `indexer_postprocess_desc_lsa.go` — стадии
  через под-стадии агрегатора, деталь с исходом решения о переобучении.
- `cmd/init.go`, `cmd/update.go` — `printPipelineTimings` (новый отчёт), строка `Hash unchanged`.
- Тесты: `internal/indexer/progress_reporter_test.go` (переписывается), новые тесты коллектора и
  интеграционные сценарии по спеке; `source_discovery_parallel_integration_test.go` не меняется
  (prep-строки `preparing: …` сохраняются).
- Схема БД, конфигурация, MCP и query-команды не затрагиваются.
