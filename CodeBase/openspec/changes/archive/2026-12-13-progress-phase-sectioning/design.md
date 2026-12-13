## Context

Мотивация — в proposal.md. Здесь — только устройство, которое меняется.

Прогресс-репортер (`internal/indexer/indexer.go`, `startProgressReporter`): горутина с
тикером `progressInterval` (250 мс по умолчанию, `indexer.progress_interval_ms`), читает
`collector.Snapshot()` — копию `model.ScanStats` по значению под `RWMutex`. Фаза строки
выводится из единственного строкового поля `ScanStats.Stage`: непустая строка → «фаза = префикс
до `: `», деталь = остаток; пустая → строка режима (`init`/`update`/`rebuild`) со счётчиками
`scanned= indexed= post-processed= errors=`. Смена фазы печатает `\n`, внутри фазы кадр
перезаписывается `\r`. `stop()` закрывает канал и возвращается, не дожидаясь горутины.

Участки, выставляющие `Stage`:

| Где | Строка | Примечание |
|---|---|---|
| `runner.go:234`, `source_registry.go:159/184/193`, `runner.go:302/316` | `preparing: …` | prep-строка, не меняется |
| `runner.go:103`, `runner.go:363` | `""` | переход к строке режима |
| `indexer_postprocess_spec_lsa.go:142-238`, `indexer_postprocess_desc_lsa.go:42-174` | `spec-lsa: …`, `desc-lsa: …` | собственная строка на каждую |
| те же файлы, `defer setStage("")` (`spec_lsa:140`, `desc_lsa:40`) | `""` | возвращает строку режима — источник повторной строки |

Этапы после обхода и их видимость сегодня:

```
update: processDone
  ├─ reconcileRelations                     тихо
  ├─ DeleteFilesByPathsExcept / …ByPaths    тихо
init/rebuild: walkSaveDone
  ├─ db.BackfillSearchVectors               тихо
  ├─ postProcessIncludeDirectives           тихо
  ├─ DeleteSubscribesToEventRelations       тихо
  ├─ 7 горутин (PAS, SQL-calls, callbacks, retcodes, fragments, mentions, deps)  тихо
  ├─ postProcessSpecProductProfiles         тихо
  ├─ postProcessSpecLSA                     «spec-lsa: …»
  ├─ postProcessDescLSA                     «desc-lsa: …»
  └─ cleanupStaleBranches                   тихо
postProcessDone
  ├─ UpdateScanRun                          тихо (под строкой режима)
  └─ analyzeAfterRun (ANALYZE)              тихо (под строкой режима)
```

Тайминги: `PrepMiscMs`, `DiscoveryMs`, `SafetyNetMs`, `StateLoadMs`, `WalkSaveMs`, `SaveMs`,
`ParseMs`, `ProcessMs`, `PostProcessMs`, `CleanupMs` присваиваются в runner; `CleanupMs` —
разность двух подряд идущих `time.Now()` (`runner.go:523-524`), всегда 0. Работа после
`postProcessDone` (scan run, ANALYZE) не измеряется. Окно канонизации `--files` и backfill
`rel_path` между discovery и safety-net не измеряется. `UpdateScanRun` в БД тайминги не пишет —
они существуют только в stdout прогона.

Счётчики строки режима: `FilesScanned` — в init инкрементируется воркером при взятии файла, в
update — feeder'ом; `PostProcessed` растёт только в `postProcessSQLProcedureCallRelations`
(число связей вызовов); ветка «хеш совпал» feeder'а (`runner.go:408-410`) счётчика не имеет.

Опорные цифры (корпус FA, полная пересборка, домашний ПК): всего 6665 с, из них walk+parse
4502 с, пост-обработка 2116 с (≈32%) — всё это время строка счётчиков визуально «застывшая».

Ограничения: консоль Windows — в строке прогресса допустим только ASCII (не-ASCII «Σ» в
редиректленном выводе уже превращается в `?`); stdout общий у репортера и итогового отчёта;
`codebase update` в no-op-прогоне завершается за ≈3 мин.

## Goals / Non-Goals

**Goals:**

- Четыре явные фазы; строка фиксируется только при смене фазы; немых этапов после `indexing` нет.
- Поведение prep-строки `preparing: …` — без изменений (интеграционные тесты discovery и
  `TestProgressReporterStageRendering` продолжают работать).
- Тайминги `Walk+save files`, `Save`, `Parse`, `Parallel efficiency`, `Parse+insert` — те же
  интервалы и подписи (сравнимость с сохранёнными прогонами).
- Сумма таймингов верхнего уровня + `Unaccounted` = `Total` по построению.
- Рендер строки — чистая функция от снапшота (тестируется без горутины и без захвата stdout).

**Non-Goals:**

- ETA, процент завершения, оценка общего числа файлов.
- Сохранение таймингов в `scan_runs` или ином хранилище.
- Многострочные живые блоки, ANSI-управление курсором, выравнивание имён фаз.
- Изменение интервала прогресса и конфигурации; включение `RefreshStats` в фазы (вызывается в
  cmd после отчёта).
- Разбивка LSA на шаги в `Stage timings` (только суммарный тайминг под-стадии и заметка).
- Machine-readable режимы и MCP.

## Decisions

### D1. Фаза — явное типизированное состояние, а не вывод из строки

В снапшоте появляется поле `Phase` (`""` | `"indexing"` | `"post-processing"` | `"finalizing"`).
Репортер выбирает строку так:

```
Phase == finalizing       → "finalizing <кадр> <деталь>"
Phase == post-processing  → агрегатор (D4)
иначе Stage != ""         → prep-строка, как сегодня ("preparing <кадр> <деталь>")
иначе                     → "indexing <кадр> scanned=… indexed=… unchanged= errors=…"
```

Деталь фазы `finalizing` переносит та же строковая переменная `Stage`, что и prep-детали
(prep-детали в этой фазе не выставляются) — новое поле не требуется.
Название строки обхода — всегда `indexing` независимо от режима; режим виден в баннере
(`Indexing started` / `Updating started` / `Full rebuild: reset …`). В `runInitPipeline` перед
стартом репортера выставляется `preparing: starting` (как в update), чтобы медленный `CreateScanRun`
не рисовал ложный кадр `indexing … scanned=0`.

Альтернатива — кодировать агрегатор в `Stage` строкой («post-processing: done=3/15 running=a,b») —
отклонена: параллельное состояние в строке требует парсинга и конвенций; prep-часть `Stage` при
этом остаётся нетронутой, поэтому строковый механизм сохраняется только для prep-деталей.

### D2. Под-стадии — состояние коллектора, снапшот copy-on-write

`statsCollector` получает методы (пакет-приватные):

```go
func (c *statsCollector) SetPhase(p model.RunPhase)
func (c *statsCollector) Substage(id model.SubstageID) func()      // begin; результат — end для defer
func (c *statsCollector) SubstageDetail(id model.SubstageID, s string)
func (c *statsCollector) SubstageNote(id model.SubstageID, s string) // исход решения — в отчёт
```

`Substage` фиксирует время старта, добавляет id в множество активных и пересобирает
опубликованный срез `PostRunning` в каноническом порядке; `end` снимает id, увеличивает
`PostDone`, записывает elapsed в таблицу таймингов коллектора (в снапшот не попадает — только в
финальный отчёт). `Snapshot()` остаётся копией структуры: срез `PostRunning` читателям доступен
только на чтение, каждое изменение публикует новый срез — гонки нет. Число begin/end за прогон —
не более 2×N (≤ 30), в горячем пути (счётчики файлов) ничего не меняется. Режим прогона
передаётся при создании коллектора (`newStatsCollector(isUpdate bool)`: `false` в
`runInitPipeline`, `true` в `UpdateScopedStartedAt`) — по нему выбирается канонический список
и вычисляется `PostTotal`.

Поля снапшота: `Phase`, `PostDone`, `PostTotal`, `PostRunning []string`, `PostDetail string`.
Деталь одна: LSA-подстадии идут последовательно и никогда не пересекаются, остальные под-стадии
детали не имеют.

Альтернатива — `map[SubstageID]bool` в `ScanStats` — отклонена: копия структуры разделяет map с
коллектором, и снапшот перестаёт быть изолированным.

### D3. Канонический набор под-стадий

Один срез констант с признаком «только update»; `PostTotal` = число под-стадий режима. Обёртка
`defer collector.Substage(id)()` ставится в `runner.go` вокруг вызова каждого этапа (в том числе
вокруг каждого вызова внутри `runPostProcessingParallel`), так что стадия всегда закрыта, в том
числе при панике и отмене контекста. Единственное исключение — `callback-events`: начало —
явным вызовом в вызывающей горутине перед `DeleteSubscribesToEventRelations`, конец — `defer`
внутри горутины резолвера (оба вызова принадлежат одной под-стадии). Интервал равен
«DELETE + собственный резолвер»: горутина завершается своим резолвером, а не ожиданием соседних,
поэтому чужое время в тайминг не попадает.

| id | Оборачиваемый вызов | update | init/rebuild |
|---|---|---|---|
| `reconcile` | `reconcileRelations` | ✓ | — |
| `stale-files` | `DeleteFilesByPathsExcept` + `DeleteFilesByPaths` | ✓ | — |
| `fts-backfill` | `db.BackfillSearchVectors` | ✓ | ✓ |
| `include-directives` | `postProcessIncludeDirectives` | ✓ | ✓ |
| `pas-references` | `postProcessPASPending` | ✓ | ✓ |
| `sql-calls` | `postProcessSQLProcedureCallRelations` | ✓ | ✓ |
| `callback-events` | `DeleteSubscribesToEventRelations` + `postProcessCallbackEventRelations` | ✓ | ✓ |
| `retcodes` | `postProcessRetCodeConstants` | ✓ | ✓ |
| `sql-fragments` | `postProcessAllFragmentRelations` | ✓ | ✓ |
| `spec-mentions` | `postProcessSpecCodeMentions` | ✓ | ✓ |
| `spec-deps` | `postProcessSpecDependencies` | ✓ | ✓ |
| `spec-profiles` | `postProcessSpecProductProfiles` | ✓ | ✓ |
| `spec-lsa` | `postProcessSpecLSA` | ✓ | ✓ |
| `desc-lsa` | `postProcessDescLSA` | ✓ | ✓ |
| `cleanup-branches` | `cleanupStaleBranches` | ✓ | ✓ |

N = 15 для update, 13 для init/rebuild. Стадии, не выполняющие работы (пустой pending, ранний
выход по конфигурации), закрываются мгновенно и увеличивают `k`.

### D4. Формат строк

```
preparing <кадр> <деталь>                                       без изменений
indexing <кадр> scanned=N indexed=N unchanged=N errors=N
post-processing <кадр> done k/N | running: a, b, c: <деталь> | errors=N
finalizing <кадр> <деталь>                                      scan run → analyze
```

Правила агрегатора:

- сегмент `running:` опускается, если активных нет;
- имя под-стадии с деталью — `spec-lsa: svd (may take 1-2 min)`;
- порядок имён — канонический, независимо от момента старта;
- бюджет 120 символов: при переполнении список `running` сокращается до влезающих имён с
  хвостом `+N`; затем деталь усекается (суффикс `...`) — только если строка всё ещё длиннее
  бюджета. Сегмент `errors=` не опускается никогда, в том числе нулевой: спека требует его
  безусловно (код-ревью L1; исходная формулировка «затем опускается нулевой errors=»
  расходилась со спекой);
- только ASCII.

Ожидаемый вид no-op-прогона update:

```
preparing | load state files
indexing \ scanned=206559 indexed=0 unchanged=206559 errors=0
post-processing / done 3/15 | running: fts-backfill | errors=0
post-processing - done 12/15 | running: spec-lsa: skipped (corpus unchanged) | errors=0
post-processing \ done 13/15 | running: desc-lsa: load corpus | errors=0
finalizing | analyze
Updating completed: 2026-12-13 16:34:33
```

Альтернатива — выравнивание имён фаз по ширине самого длинного — отклонена: prep-строку и
печатаемую cmd строку `preparing | schema check/migrations...` тогда пришлось бы менять тоже,
а prep-вывод по требованию остаётся прежним.

### D5. `unchanged` = pre-filter + совпавший хеш

В feeder добавляется счётчик `HashUnchangedFiles` (ветка `prev.HashSHA256 == file.Hash`,
сегодня `continue` без учёта). `unchanged = PreFilteredFiles + HashUnchangedFiles`. В `Stats`
update печатается `Hash unchanged:` после `Pre-filtered:`.

Альтернатива — включать хеш-пропуск в `PreFilteredFiles` — отклонена: меняет смысл существующего
счётчика «файл не читался с диска».

### D6. Тайминги и полнота учёта

Неперекрывающиеся интервалы:

```
t0 prepStartedAt (cmd, до баннера)
 │ PrepMisc       NewDB, InitSchema, [rebuild: reset таблиц, sidecar], CreateScanRun
t1 prepMiscDone
 │ Discovery      discoverGitSources
t2 discoveryDone
 │ PrepPaths      [update] канонизация --files + BackfillRelPaths(…)
t3 safetyNetStart
 │ SafetyNet      reconcileStaleFileGenerations
t4 safetyNetDone
 │ StateLoad      GetLatestFiles…, источник перечисления, fingerprint-карта
t5 walkStart
 │ WalkSave
t6 walkSaveDone
 │ Process        [update] пул разбора
t7 processDone    (init: = t6)
 │ PostProcess    под-стадии
t8 postProcessDone
 │ Finalizing     UpdateScanRun + ANALYZE
t9 finalizeDone
```

`Total = t9 − t0`; `Unaccounted = Total − Σ(PrepMisc, Discovery, PrepPaths, SafetyNet, StateLoad,
WalkSave, Process, PostProcess, Finalizing)`. Так как каждый интервал округляется вниз до мс и
интервалы не перекрываются, `Unaccounted ≥ 0` арифметически. Не покрытые интервалы (вызов между
t1 и началом discovery, построение walker'а в init) — микросекунды, попадают в `Unaccounted`.
Снимок статистики для отчёта берётся после финализации; при отмене контекста ANALYZE
пропускается как сегодня, `Total` фиксируется до выхода из пайплайна. `CleanupMs` удаляется.

Новые поля `ScanStats`: `PrepPathsMs`, `FinalizingMs`, `TotalMs`, `UnaccountedMs`,
`PostSubstageMs []SubstageTiming{ID, Ms, Note}` (порядок канонический). Тайминги под-стадий —
elapsed каждой под-стадии: семь резолверов идут параллельно, поэтому сумма строк с отступом может
превышать `Post-processing` (wall-clock); в балансе `Total`/`Unaccounted` участвует только
`Post-processing`.

Отчёт:

```
Stage timings:
  Prep misc:        4699 ms (db connect, schema check/migrations, scan run)
  Prep discovery:   1573 ms (git detection + registry + backfill)
  Prep rel-path:      12 ms (rel_path backfill; --files: list canonicalize) ← update, если > 0
  Prep safety-net:    90 ms
  Prep load state:  12000 ms
  Walk+save files: 4501565 ms (wall-clock, только фаза walk)
  Save (Σ workers): 1966506 ms
  Parse (Σ workers): 51186711 ms
  Parallel efficiency: 11.8x (Σ / wall-clock)
  Parse+insert:       0 ms (wall-clock, post-walk)                       ← update
  Post-processing: 2116450 ms
    reconcile:               0 ms
    stale-files:             0 ms
    fts-backfill:       123456 ms
    …
    spec-lsa:               0 ms (skipped: corpus unchanged)
    desc-lsa:          120000 ms
    cleanup-branches:       5 ms
  Finalizing:       38000 ms (scan run, ANALYZE)
  Total:            6665000 ms
  Unaccounted:         41 ms
```

Под-стадии печатаются все, всегда в одном порядке — отчёт построчно сравним между прогонами.
Заметка `Note` непуста только у LSA-подстадий (исход решения) — см. D7.

Альтернатива — считать `Unaccounted` от `completed − started`, напечатанных в cmd, — отклонена:
включает печать отчёта и `RefreshStats`, то есть зависит от скорости консоли.

### D7. LSA через под-стадии

В `postProcessSpecLSA` / `postProcessDescLSA` удаляются `setStage` и `defer setStage("")`.
Внутренние шаги (`load corpus`, `build vocab`, `tf-idf matrix`, `svd (…)`, `save model + vocab +
embeddings`) выставляются через `SubstageDetail`. Исход решения задаётся одним помощником
`finish(detail)`, который пишет ОДНУ и ту же строку в живую деталь (`SubstageDetail`) и в заметку
отчёта (`SubstageNote`): строка прогресса до закрытия под-стадии показывает исход, а не последний
шаг, отчёт его сохраняет. Исходы по веткам выхода:

| Ветка | Исход |
|---|---|
| обучение выключено в конфигурации (`cfg == nil` или флаг) | `skipped: disabled` — ставится до раннего `return` |
| пустой корпус (`nDocs == 0`) | `skipped: empty corpus` |
| корпус меньше минимума | `skipped: small corpus` |
| пустой словарь после фильтра DF | `skipped: empty vocab` |
| fingerprint совпал | `skipped: corpus unchanged` |
| накопительный порог не достигнут | `deferred: pending N%` |
| ошибка загрузки корпуса, SVD, сохранения или публикации модели | `failed: <шаг>` |
| модель сохранена и опубликована | `retrained` |

Строки `spec-lsa: …` / `desc-lsa: …` на отдельных строках упраздняются.

### D8. Остановка репортера

`stop()` после закрытия канала ждёт завершения горутины (`sync.WaitGroup`): затирание строки
гарантированно выполнено до первой строки итогового отчёта.

### D9. Тестируемость рендера

Строка кадра строится чистой функцией от (`кадр`, снапшот) — `(line, phaseKey)`. Горутина
только вызывает её по тику и печатает. Юнит-тесты проверяют текст без захвата stdout; тест с
захватом stdout (`TestProgressReporterStageRendering`) сохраняется для prep-строки и
фиксации строк при смене фаз.

## Risks / Trade-offs

- [Список активных короче реального при 7 параллельных под-стадиях] → хвост `+N`; полный состав и
  время — в `Stage timings`.
- [Смена формата stdout ломает внешние обработчики] → machine-readable режимы и `scan_runs` не
  меняются; известных потребителей текстового прогресса, кроме человека, нет.
- [Забытый интервал ломает Σ = Total] → остаток виден в `Unaccounted`; приёмка на корпусе —
  `Unaccounted < 1% Total`.
- [Тесты с тиками зависят от времени] → D9; в тестах репортера интервал 20 мс и проверки по
  подстрокам, как сейчас.
- [Ctrl+C внутри под-стадии] → закрытие через `defer`, финализация scan run — отдельным контекстом
  с таймаутом, как сегодня; `stop()` сработает по `defer` пайплайна.
- [Дублирование счётчиков `Pre-filtered` и `Hash unchanged`] → у них разный смысл («не читался»
  и «прочитан, содержимое то же»); сумма объясняет `unchanged` в строке прогресса.

## Migration Plan

Миграция данных и конфигурации не требуется. Откат — обычный revert; состояние БД не меняется.
