# Отчёт о реализации change `progress-phase-sectioning`

- Дата: 2026-12-13
- Сборка: CodeBase 0.9.6, build **1757** → **1758** после обработки код-ревью (раздел 9) (`cmd/root.go`, UTF-8 без BOM, `go build -o CodeBase.exe .`)
- Исполнитель: модель разработки (реализация по tasks.md); ревью кода — отдельная независимая сессия пользователя.
- Корпус приёмки: FA (`rootPath=D:\GITHUB\GolandProjects\FA`), 206 559 файлов, домашний ПК, `parallel=12`.

## 1. Итог

Все 18 задач (1.1–7.1) выполнены. Прогресс прогона разделён на четыре фазы
`preparing → indexing → post-processing → finalizing`; строка фиксируется переводом строки только
при смене фазы, немых этапов после обхода файлов нет. `Stage timings` содержит под-стадии
пост-обработки, `Finalizing`, `Total`, `Unaccounted`; сумма таймингов верхнего уровня +
`Unaccounted` равна `Total` с точностью до целых мс (остаток 2–5 мс на прогон, < 0.005 %).

Вид no-op-прогона `codebase update` (фиксированные строки, `Tests\Temp\progress-phases\after-update.log`):

```
preparing - load state files
indexing \ scanned=206559 indexed=0 unchanged=206559 errors=0
post-processing / done 15/15 | errors=0
finalizing | analyze
Updating completed: 2026-12-13 21:11:18
```

## 2. Статус задач

| Задача | Статус | Подтверждение |
|---|---|---|
| 1.1 Модель (`RunPhase`, `SubstageID`, `SubstageTiming`, поля `ScanStats`, удаление `CleanupMs`) | выполнена | `internal/model/model.go`; `go build ./...` |
| 1.2 Коллектор (`newStatsCollector(isUpdate)`, `SetPhase`, `Substage`, `SubstageDetail`, `SubstageNote`, `SubstageTimings`) | выполнена, с отклонением по `-race` (п. 4.10) | `TestStatsCollectorPostTotalByMode`, `TestStatsCollectorParallelSubstages`, `TestStatsCollectorSnapshotIsolation`, `TestStatsCollectorNotesAndSkipped`, `TestStatsCollectorDetailClearedOnEnd` |
| 1.3 Чистая функция рендера | выполнена | `TestRenderProgressLine` (9 сценариев), `TestRenderPostProcessingLineBudget`, `TestRenderClosingFrame` |
| 2.1 Репортер на функции рендера | выполнена | `TestProgressReporterStageRendering` (prep-строка как раньше, ровно один `\n`) |
| 2.2 Нет возврата к `indexing`, `stop()` ждёт горутину | выполнена | `TestProgressReporterPhaseFixing` (8 повторов подряд без flakes) |
| 3.1 Пайплайн init/rebuild: фазы, 13 под-стадий | выполнена | `TestInitPipelinePostSubstages`, `TestRebuildPipelinePostSubstages` |
| 3.2 Тайминги init по D6 | выполнена | те же тесты (`expectTimingsBalance`) |
| 4.1 `PrepPathsMs`, `HashUnchangedFiles`, `unchanged` | выполнена | `TestUpdateHashUnchangedFiles`, `TestUpdateNoopPostSubstages`, прогоны 6.2/6.3 |
| 4.2 Пайплайн update: 15 под-стадий, finalizing, тайминг D6 | выполнена | `TestUpdateNoopPostSubstages`, прогоны 6.2/6.3 |
| 4.3 LSA через под-стадии, `finish(detail)` | выполнена | `TestSpecLSAOutcomesThroughPipeline`, `TestSpecLSAOutcomesCorpusBranches`, `TestSpecLSADisabledNote`, `TestPostProcessDescLSA_TrainPublishIdempotent`; `decideLSARetrain` не менялась |
| 5.1 `printPipelineTimings` | выполнена | `TestFormatPipelineTimingsUpdate` (точный текст), `TestFormatPipelineTimingsInit` |
| 5.2 `Hash unchanged:` в Stats update | выполнена | `after-update.log`: `Pre-filtered: 206559`, `Hash unchanged: 0`; `after-incremental*.log`: `Pre-filtered: 206558`, `Hash unchanged: 0` |
| 5.3 vet/test, восстановление sidecar | выполнена, с оговорками (раздел 6) | раздел 6 |
| 5.4 buildNumber 1757, сборка | выполнена (после код-ревью — 1758, раздел 9) | `.\CodeBase.exe --version` → `build 1757`, затем `build 1758`; первые байты `cmd/root.go` — `70 61 63` (без BOM) |
| 6.1 Baseline | выполнена | `Tests\Temp\progress-phases\baseline-update.log` |
| 6.2 After, no-op update | выполнена | `Tests\Temp\progress-phases\after-update.log` |
| 6.3 Инкрементальный update с реальным изменением | выполнена | `Tests\Temp\progress-phases\after-incremental.log`, `after-incremental-restore.log`, `stats-before.log`, `stats-after.log` |
| 7.1 Отчёт | выполнена | этот файл |

Полная пересборка (`codebase update --modified=false`) не выполнялась — по решению из tasks.md;
путь rebuild покрыт `TestRebuildPipelinePostSubstages`.

## 3. Изменённые файлы

Код:

| Файл | Что сделано |
|---|---|
| `internal/model/model.go` | типы `RunPhase`, `SubstageID`, `SubstageTiming`; поля `Phase`, `PostDone`, `PostTotal`, `PostRunning`, `PostDetail`, `HashUnchangedFiles`, `PrepPathsMs`, `FinalizingMs`, `TotalMs`, `UnaccountedMs`, `PostSubstageMs`; удалён `CleanupMs`; подпись `PrepMiscMs` без FTS-backfill |
| `internal/indexer/indexer.go` | канонический список `postSubstages`; состояние под-стадий в `statsCollector` (copy-on-write `PostRunning`) и методы; `renderProgressLine`, `renderPostProcessingLine`, `renderClosingFrame`; репортер с ключом фазы и ожиданием горутины |
| `internal/indexer/runner.go` | `newStatsCollector(false/true)`; `preparing: starting` в init; фазы и под-стадии в `runInitPipeline`, `UpdateScopedStartedAt`, `runPostProcessingParallel`; общий хвост `finalizeRun`; `PrepPathsMs`; `HashUnchangedFiles`; удалены параметры `progressLabel`/`mode` |
| `internal/indexer/indexer_postprocess_spec_lsa.go` | под-стадия `spec-lsa`, шаги через `SubstageDetail`, `finish(outcome)`, `lsaDeferredNote` |
| `internal/indexer/indexer_postprocess_desc_lsa.go` | под-стадия `desc-lsa`, шаги, `finish(outcome)` |
| `cmd/init.go` | `formatPipelineTimings` (чистая функция) + `printPipelineTimings` |
| `cmd/update.go` | строка `Hash unchanged:` |
| `cmd/root.go` | `buildNumber = "1758"` (1757 — реализация, 1758 — правки по код-ревью) |

Тесты:

| Файл | Что сделано |
|---|---|
| `internal/indexer/progress_reporter_test.go` | переписан: рендер, бюджет, закрывающий кадр, фиксация фаз; исправлен `captureStdout` |
| `internal/indexer/stats_collector_test.go` | новый: режимы, параллельные begin/end, изоляция снапшота, заметки |
| `internal/indexer/progress_phases_integration_test.go` | новый: init, rebuild, no-op update, hash-unchanged |
| `internal/indexer/indexer_postprocess_lsa_outcomes_integration_test.go` | новый: исходы spec-LSA (retrained / skipped / deferred / empty / small / disabled) |
| `internal/indexer/indexer_postprocess_desc_lsa_integration_test.go` | добавлены проверки заметки `retrained` / `skipped: corpus unchanged` |
| `cmd/pipeline_timings_test.go` | новый: точный текст отчёта update и init |

Артефакты: `design.md` — обновлён пример подписи `Prep rel-path` (п. 4.3); по код-ревью L1
согласованы правило бюджета в `design.md` (D4) и формулировка задачи 1.3 в `tasks.md`.

`git diff --stat` (без `CodeBase.exe`): 10 файлов, +941/−164 (до код-ревью +902/−164); новых
файлов 4 (769 строк, после код-ревью).

## 4. Отклонения от design.md и их причины

1. **Закрывающий кадр фазы (дополнение к D9).** При смене фазы репортер перед `\n` печатает
   последний кадр предыдущей фазы по актуальному снапшоту (`renderClosingFrame`). Без него
   фиксированная строка `indexing` показывала счётчики последнего тика (`scanned=204419` из
   206559 — обход закончился между тиками), а строка `post-processing` — `done 13/15` вместо
   `15/15`. Это нарушало сценарии «Поля строки indexing в no-op-прогоне» и «…в последнем кадре
   фазы k=N». Для `preparing` и `finalizing` закрывающий кадр не нужен (нет счётчиков).
   Обнаружено на приёмке 6.2; после исправления все три прогона 6.2/6.3 повторены финальным
   бинарником.
2. **`PostRunning []model.SubstageID`** вместо `[]string` (D2) — типизированные идентификаторы;
   деталь (`PostDetail`) выводится у последнего активного имени в каноническом порядке:
   деталь одна, LSA идут последовательно и не пересекаются с другими под-стадиями.
3. **Подпись `Prep rel-path`** — `(rel_path backfill; --files: list canonicalize)` вместо
   `(list canonicalize + rel_path backfill)`: в полном и dir-скоупе канонизации списка нет, а
   спека требует соответствия подписи фактическим шагам. Пример в design.md (D6) поправлен.
4. **`Phase` в возвращённом `ScanStats`** — *(снято по код-ревью L3, раздел 9)*. Первоначально
   возвращалось значение на момент снимка до финализации (`post-processing`); теперь
   `finalizeRun` выставляет `Phase = finalizing` перед возвратом — возвращаемая структура
   описывает завершённый прогон. Снимок счётчиков и статуса по-прежнему берётся до
   `UpdateScanRun`, как и раньше.
5. **Имена исходов LSA** (D7 `failed: <шаг>`) конкретизированы: `failed: load corpus`,
   `failed: save state` (маркер повтора и итоговый state), `failed: svd`, `failed: save model`,
   `failed: publish`, `failed: activate model`. Формат отложенного: `deferred: pending N% (M/T)`
   (процент порога и абсолютные числа).
6. **Явная заметка невыполнявшейся под-стадии сохраняется**: `SubstageTimings` подставляет
   `skipped: not run` только если заметка пуста (иначе `skipped: disabled` из ранней ветки
   LSA терялся бы).
7. **Сигнатуры**: `startProgressReporter(snapshot)` (параметр `mode` удалён — строка обхода
   всегда `indexing`); `runInitPipeline(ctx, rootPath, parallel, prepStartedAt)` (метка
   `init`/`rebuild` не использовалась нигде, кроме репортера).
8. **Бюджет 120 символов на реальных размерах** *(правило изменено по код-ревью L1, раздел 9)*:
   кадр с деталью SVD desc-lsa (`svd (206559 docs x 123456 terms, k=200; first run may take a
   long time)`, 71 символ) с сегментом `errors=` — 132 символа; деталь усекается на 4 символа
   (`…take a long t... | errors=0`). Сегмент `errors=` больше не опускается ни при каких
   условиях: спека требует его безусловно, `design.md` D4 и `tasks.md` 1.3 согласованы.
9. **Нулевое значение `statsCollector`** соответствует режиму init/rebuild (список строится при
   первом обращении): в тестах пакета коллектор создаётся как `&statsCollector{}`; идентификатор
   чужого режима (`reconcile` в init) игнорируется.
10. **`-race` не выполнялся**: в окружении `CGO_ENABLED=0`, C-компилятора нет
    (`go test -race` требует cgo). Параллельный тест коллектора выполнен без детектора гонок;
    гонки исключены конструкцией: все записи под `c.mu`, `PostRunning` публикуется новым срезом.

## 5. Приёмка на корпусе FA (группа 6)

Каталог логов: `D:\GITHUB\GolandProjects\CodeBase\Tests\Temp\progress-phases\`.
Разбор лога — скрипт `analyze-log.ps1` (финальный кадр каждой строки прогресса, проверки,
баланс таймингов).

| Лог | Сборка | Прогон | Длительность | Total / Unaccounted |
|---|---|---|---|---|
| `baseline-update.log` | 1756 (HEAD, собран из `git worktree`) | no-op update, до изменения | 20:42:35 → 20:45:23 (168 с) | Total в старом формате нет; сумма известных таймингов 109 729 мс, остаток ≈ 58 с не атрибутирован |
| `after-update.log` | 1757 | no-op update | 21:09:33 → 21:11:18 (105 с) | 104 417 / 5 мс (0.0048 %) |
| `after-incremental.log` | 1757 | update с изменённым `spec.md` | 21:12:04 → 21:13:39 (95 с) | 95 259 / 4 мс (0.0042 %) |
| `after-incremental-restore.log` | 1757 | update после возврата файла | 21:14:18 → 21:15:48 (90 с) | 90 259 / 4 мс (0.0044 %) |
| `after-update-review.log` | 1758 (после код-ревью) | no-op update, контроль правок раздела 9 | 22:00:15 → 22:02:53 (158 с) | 155 246 / 2 мс (0.0013 %) |

Baseline vs after по длительности не сравниваются: baseline шёл на холодном кэше
(discovery 10.7 с против 2.4–2.7 с, walk 53.6 с против 10.7–12.0 с).

Baseline (старый формат): `update / scanned=206559 indexed=0 post-processed=0 errors=0` →
`spec-lsa | load corpus` → `desc-lsa / load corpus` → повторная строка `update \ …`;
`Prep misc: 318 ms (schema check/migrations, scan run, FTS backfill)`; строк `Finalizing`/`Total`
нет.

### 5.1 Чек-лист 6.2 (after-update.log)

| Проверка | Результат |
|---|---|
| Порядок строк | `preparing → indexing → post-processing → finalizing`, 4 строки прогресса, 3 фиксирующих `\n` |
| Повторная строка `indexing`, поле `post-processed=` | отсутствуют |
| Строка `indexing` | `indexing \ scanned=206559 indexed=0 unchanged=206559 errors=0` |
| Строка `post-processing` (закрывающий кадр) | `post-processing / done 15/15 \| errors=0` |
| Строка `finalizing` | `finalizing \| analyze` (150–190 кадров за фазу — ANALYZE виден на экране) |
| FTS-backfill | 167–261 мс на корпусе (< одного тика 250 мс) — отдельного кадра в логе нет; видимость имени подтверждена тестом `TestProgressReporterPhaseFixing` (`running: fts-backfill`) и выводом integration-сборки (`post-processing \| done 0/13 \| running: fts-backfill`) |
| Длина и алфавит строк прогресса | 420 кадров, максимум 117 символов, не-ASCII — 0 |
| Баланс | 104 412 + 5 = 104 417 мс; `Unaccounted` 0.0048 % < 1 % |
| `Total` против баннера | 104 417 мс против 105 с «started → completed» (расхождение — округление секунд в баннере); то же в 6.3: 95 259 против 95 с, 90 259 против 90 с |

Под-стадии no-op-прогона (мс): `reconcile` 0, `stale-files` 0, `fts-backfill` 175,
`include-directives` 0, `pas-references` 1539, `sql-calls` 0, `callback-events` 366,
`retcodes` 517, `sql-fragments` 0, `spec-mentions` 16218, `spec-deps` 5275,
`spec-profiles` 16078, `spec-lsa` 608 (`skipped: corpus unchanged`), `desc-lsa` 3540
(`skipped: corpus unchanged`), `cleanup-branches` 0. Подготовительные: `Prep misc` 66,
`Prep discovery` 2599, `Prep rel-path` 150, `Prep safety-net` 151, `Prep load state` 4914;
`Walk+save files` 11964; `Post-processing` 36700; `Finalizing` 47868.

### 5.2 Чек-лист 6.3 (after-incremental.log, after-incremental-restore.log)

- Изменён `FA\fa-contracts\openspec\specs\loan-bureau\formats\crexml\trade\trade-group\spec.md`
  (добавлено временное требование со сценарием), файл возвращён байт-точно
  (SHA-256 `ECE4B406…BEE644B` до и после), `git status` репозитория `fa-contracts` чист.
- Прогон с изменением: `indexing | scanned=206559 indexed=1 unchanged=206558 errors=0`,
  `post-processing - done 15/15 | errors=0`, `Files updated: 1`, `errors=0`;
  `reconcile` 65 мс, `stale-files` 65 мс (неотрицательны), `spec-lsa` 752 мс
  (`deferred: pending 29% (147/500)`), `Finalizing` 41666 мс, `Total` 95 259, `Unaccounted` 4.
- Прогон после возврата: `indexed=1` (файл переиндексирован обратно), `errors=0`,
  `done 15/15`, `spec-lsa` — `skipped: corpus unchanged` (fingerprint корпуса вернулся к
  обученному), `reconcile` 71 мс, `stale-files` 65 мс, `Total` 90 259, `Unaccounted` 4.
- Счётчики индекса до правки и после возврата: `stats-before.log` и `stats-after.log`
  различаются только метаданными последнего scan run (`Run ID`, `Started`, `Finished`) —
  6 строк, все счётчики сущностей совпадают.

### 5.3 Контрольный прогон после код-ревью (after-update-review.log, build 1758)

No-op update новым бинарником после правок раздела 9: порядок строк
`preparing → indexing → post-processing → finalizing`, фиксированные строки
`indexing | scanned=206559 indexed=0 unchanged=206559 errors=0`,
`post-processing \ done 15/15 | errors=0`, `finalizing | analyze`; все кадры `post-processing`
содержат `| errors=0`, максимум 117 символов, не-ASCII — 0; `Pre-filtered: 206559`,
`Hash unchanged: 0`, `errors=0`. Строки под-стадий в `Stage timings` выровнены по одной колонке
значений, включая `include-directives:`. Под-стадии (мс): `reconcile` 0, `stale-files` 0,
`fts-backfill` 184, `include-directives` 1, `pas-references` 1633, `sql-calls` 0,
`callback-events` 309, `retcodes` 559, `sql-fragments` 0, `spec-mentions` 14751, `spec-deps`
9249, `spec-profiles` 15661, `spec-lsa` 2177 (`skipped: corpus unchanged`), `desc-lsa` 3478
(`skipped: corpus unchanged`), `cleanup-branches` 0; `Walk+save files` 60584, `Post-processing`
36324, `Finalizing` 48647, `Total` 155246, `Unaccounted` 2. Прогон медленнее 6.2 (155 с против
105 с) за счёт walk (60.6 с против 12.0 с); причина не исследовалась — правки раздела 9 обход
не затрагивают, а walk на этом ПК колеблется от прогона к прогону (53.6 с в baseline 6.1, 10.7–12.0 с
в 6.2/6.3), на домашнем ПК прогон I/O-bound. На вывод изменений это не влияет. Корневые sidecar-файлы LSA не изменились
(сверка SHA-256 с `backup\*.orig`). Лог записан через пайп PowerShell, поэтому кадры `\r`
в файле разнесены по строкам (см. грабли, раздел 8).

### 5.4 Воздействие на окружение при приёмке

- Файл FA возвращён байт-точно (см. выше).
- Прогон с изменением увеличил `pending` в `spec_lsa_state.json` (корень CodeBase) на 5
  (1 capability + 2 требования + 2 сценария); после прогонов state-файл и `desc_lsa_state.json`
  возвращены из бэкапа `Tests\Temp\progress-phases\backup\` (fingerprint обученной модели
  совпадает с текущим корпусом — возврат консистентен).
- В `scan_runs` остались служебные прогоны приёмки (baseline 6.1 и восемь прогонов `update`
  за 20:42–22:02, последние четыре — бинарниками 1757/1758).
- Интеграционная сборка перезаписывает tracked `internal/indexer/desc_lsa_state.json` —
  восстановлено `git checkout --` (после целевых тестов код-ревью файлы не изменились).

## 6. Проверки (группа 5.3)

| Команда | Результат |
|---|---|
| `go build ./...` | ok |
| `go vet ./cmd/... ./internal/indexer/... ./internal/model/...` (обычный и `-tags=integration`) | ok |
| `go test ./cmd/ ./internal/indexer/ ./internal/model/ -count=1` | ok |
| `go test ./...` | все пакеты ok, кроме `Tests/Temp/spec-profile-compare` — предсуществующая ошибка vet `fmt.Printf %8d` с `float64` (`main.go:132`), нетегированный временный инструмент, к change не относится, не правился |
| `go vet ./...`, `go vet -tags=integration ./...` | единственная ошибка — та же, в `Tests/Temp/spec-profile-compare` |
| `go test -tags=integration ./internal/indexer/ ./cmd/ -count=1` | ok (193 с / 21 с); повторно после закрывающего кадра — целевые тесты ok (40 с) |
| `go test ./internal/indexer/ -run TestProgressReporterPhaseFixing -count=8` | ok (стабильность времязависимого теста) |
| `-race` | недоступен (п. 4.10) |
| `git status` | только ожидаемые изменения (раздел 3), `CodeBase.exe` (tracked) пересобран |

После правок по код-ревью (раздел 9), build 1758:

| Команда | Результат |
|---|---|
| `go build ./...`, `go build -o CodeBase.exe .` | ok; `.\CodeBase.exe --version` → `build 1758` |
| `go vet ./cmd/ ./internal/indexer/ ./internal/model/`, `go vet -tags=integration ./internal/indexer/ ./cmd/` | ok |
| `go test ./cmd/ ./internal/indexer/ ./internal/model/ -count=1` | ok |
| `go test -tags=integration ./internal/indexer/ -run "PipelinePostSubstages\|UpdateHashUnchangedFiles" -count=1 -v` и `-run TestUpdateNoopPostSubstages` | ok: `TestInitPipelinePostSubstages`, `TestRebuildPipelinePostSubstages`, `TestUpdateHashUnchangedFiles`, `TestUpdateNoopPostSubstages` — PASS (логи `review-integration.log`, `review-integration-noop.log`) |
| `codebase update` (no-op, корпус FA) | ok, `errors=0` — `Tests\Temp\progress-phases\after-update-review.log` (раздел 5.3) |

## 7. Побочные ветки и кандидаты-последователи

1. **ANALYZE в no-op-прогоне** — крупнейший «немой» этап: `Finalizing` 36–54 с из 90–117 с
   прогона (≈ 40–46 %), в том числе когда не изменилось ни одной строки. Кандидат: пропускать
   `analyzeAfterRun`, если `indexed=updated=added=deleted=0` (требует правки требования
   «ANALYZE после прогона»).
2. **Пост-обработка no-op-прогона ≈ 35 с**: `spec-mentions` 16 с, `spec-profiles` 16 с,
   `spec-deps` 5.3 с выполняются при нулевой дельте корпуса. Кандидат: ранний выход по дельте
   (с учётом `pending`-ссылок, оставшихся с прошлого прогона).
3. **`desc-lsa` 3.4–3.6 с в no-op** — загрузка всего корпуса описаний ради fingerprint.
   Кандидат: кэш fingerprint по счётчикам/параметрам корпуса.
4. **`pending` LSA растёт даже при возвращённом изменении** (+5 за один `spec.md`); на
   пороге 500 — примерно 100 таких правок до переобучения. Известный кандидат
   (spec-advisory-convoy-cleanup, п. 7).
5. **Текст детали SVD** с сегментом `errors=` даёт 132 символа — на 12 больше бюджета 120;
   деталь усекается на 4 символа (`…take a long t...`). Кандидат: сократить текст детали
   (убрать подсказку про первый запуск или размеры матрицы).
6. **`PostProcessed`** (`post-processed=`) больше не выводится в CLI ни в прогрессе, ни в
   `Stats` — счётчик числа связей вызовов процедур потерял видимость. Кандидат: показать в
   `Stage timings` у под-стадии `sql-calls` либо удалить.
7. **Тайминги не персистятся** (Non-Goal): `scan_runs` хранит только счётчики. Кандидат:
   колонки/JSON с таймингами и под-стадиями для истории прогонов.
8. **`Parallel efficiency: 0.0x`** при одном изменённом файле (Σ 50 мс против wall-clock 10 с) —
   существующая метрика, для инкрементальных прогонов малоинформативна.
9. **`removeLSASidecars` в пути rebuild** удаляет sidecar-файлы по путям глобальной конфигурации:
   интеграционные тесты rebuild обязаны сохранять/возвращать их (сделано в
   `TestRebuildPipelinePostSubstages` через `preserveSpecLSASidecars`).
10. **Закрывающий кадр** решает отставание последнего тика для `indexing` и `post-processing`;
    для `preparing` счётчиков нет — не требуется.

## 8. Грабли

- **`go test -race` на этой машине не работает**: `CGO_ENABLED=0`, gcc/clang/zig отсутствуют.
- **`go vet ./...` и `go test ./...` захватывают нетегированные инструменты `Tests\Temp\*`**:
  один из них (`spec-profile-compare`) падает на vet — «красный» результат `./...` не связан
  с change. Для чистой проверки — явный список пакетов.
- **`captureStdout`**: закрытие читающего конца пайпа до завершения `io.Copy` сбрасывает ещё
  не прочитанные данные — текст, напечатанный непосредственно перед `stop()`, терялся.
  Исправлено: `r.Close()` после `wg.Wait()`.
- **Глобальная конфигурация в integration-тестах**: к моменту конвейерных тестов LSA может быть
  включён другим тестом — нельзя рассчитывать на `skipped: disabled`; исход `disabled`
  проверяется отдельным тестом с явной конфигурацией.
- **Счётчики спек за прогон** — все сущности переиндексированного файла (2 требования +
  2 сценария для файла с двумя требованиями), а не только новые.
- **Кадр строки прогресса отстаёт от состояния на один тик** (до 3 500 файлов за 250 мс) —
  при проверках по фиксированной строке нужен закрывающий кадр.
- **Логи прогона**: байт-точный вывод — `cmd /c "CodeBase.exe update > log 2>&1"`; PowerShell
  `>` даёт UTF-16LE, `Out-File -Encoding utf8` добавляет BOM, а перенаправление через пайп
  PowerShell теряет кадры `\r`.
- **Baseline-бинарник**: `CodeBase.exe` tracked и был пересобран до прогона 6.1; старая сборка
  получена из `git worktree add --detach <temp> HEAD` + `go build`, затем worktree удалён.
- **gofmt** переводит CRLF→LF; при `core.autocrlf=true` diff остаётся чистым.
- **`TestSpecLSAOutcomesThroughPipeline`** пишет sidecar-файлы spec-LSA в текущий каталог
  теста — как и остальные LSA-тесты пакета.
- **`analyze-log.ps1` и лог из пайпа PowerShell**: когда кадры `\r` разнесены по строкам файла,
  скрипт считает каждый кадр отдельной строкой прогресса — флаг `repeated indexing line: True`
  в разборе `after-update-review.log` является артефактом способа записи, а не вывода
  (фиксирующих переводов строк в прогоне четыре — по числу фаз). Для байт-точного разбора
  писать лог через `cmd /c "... > log 2>&1"`.

## 9. Обработка код-ревью (`code-review-progress-phase-sectioning.md`)

Вердикт ревью: блокирующих замечаний нет, L1–L5 — необязательная полировка. Обработаны все
пункты (реакция автора по каждому — в самом отчёте ревью); принято 4 из 5, L5 отклонено с
обоснованием (состояние «начата, но не закрыта» недостижимо в момент формирования отчёта).

| Пункт | Решение | Правка | Проверка |
|---|---|---|---|
| L1 — `errors=` опускался при переполнении бюджета | принято (вариант «не опускать») | `renderPostProcessingLine`: удалена ветка без `errors=`; при переполнении — сокращение списка с `+N`, затем усечение детали. Согласованы `design.md` D4 и `tasks.md` 1.3 | `TestRenderPostProcessingLineBudget`: `... \| errors=0`, кадр ровно в бюджет, несколько активных имён; все кадры `after-update-review.log` с `\| errors=0` |
| L2 — колонка `Stage timings` сдвинута для `include-directives:` | принято | `cmd/init.go`: `%-18s` → `%-20s` | `TestFormatPipelineTimingsUpdate`: добавлена строка `include-directives`, явная проверка колонки значений (позиция ` ms` одна во всех строках под-стадий); выравнивание в `after-update-review.log` |
| L3 — возвращаемый `Phase = post-processing` | принято | `finalizeRun`: `stats.Phase = model.RunPhaseFinalizing`; комментарий поля в `model.go` | `expectTimingsBalance` (`Phase == finalizing`) в тестах init, rebuild, no-op update, hash-unchanged |
| L4 — усечение детали опиралось на неявный инвариант | принято (явная проверка) | усечение только при `len(items) == 1 && stats.PostDetail != ""`, размер считается от длины детали; при нескольких активных именах скрытый владелец детали показывается хвостом `+N` | новый кейс `TestRenderPostProcessingLineBudget` (13 активных, деталь у `desc-lsa`) |
| L5 — начатая без закрытия под-стадия помечается `skipped: not run` | не принято (информационное) | — | обоснование в отчёте ревью: все 15 открытий закрываются в своей горутине (`defer` либо синхронно до любого выхода), `SubstageTimings` вызывается после `wg.Wait()`; «начата без конца» возможна только при панике — отчёт не формируется |
| Информационно (`callback-events`, `-race`) | принято к сведению | — | тайминг `callback-events` = DELETE + резолвер (решение M1 ревью артефактов); `-race` — при появлении окружения с cgo |

Сборка после правок — **1758**. Изменения затрагивают только рендер строки/отчёта и поле
`Phase` возвращаемой структуры; горячий путь индексации не тронут, схема БД и machine-readable
вывод (`--json`, MCP) не менялись. Контрольный no-op прогон на корпусе FA — раздел 5.3.
