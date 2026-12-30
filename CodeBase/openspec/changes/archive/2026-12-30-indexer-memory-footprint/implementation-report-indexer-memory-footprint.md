# Отчёт о реализации: indexer-memory-footprint

Дата: 2026-12-29 (обновлено 30.12 после code-review). Исполнитель: ассистент (apply).
Сборки: A — `0.9.7 build 1900`, A+C — `0.9.7 build 1901` (измерения), после code-review —
`0.9.7 build 1902` (текущий `CodeBase.exe`; предыдущие бинари —
`Tests/Temp/CodeBase.old.1899.exe`, `CodeBase.old.1900.exe`, `CodeBase.old.1901.exe`).

Исправления по code-review (`code-review-indexer-memory-footprint.md`, все пункты
приняты): H1 — ключ таблицы интернинга стал клоном (`t.values[v] = v`; раньше
ключ-срез удерживал строку-источник для ~10⁵ уникальных имён), тест проверяет ключи;
M1 — в тесте пробы `MarkIndexingEnd` вызывается до пост-обработочной аллокации
(детерминированная метка пика); M2 — в `finalizeRun` проба явно останавливается до
чтения пиков; L1 — нормализация include-кандидатов только на промахе интерна;
L2 — `-race` невыполним без cgo/gcc, риск принят явно в отчёте приёмки.

## 1. Что реализовано

Рамка — A (измерение) + C (компактизация отложенных ссылок), по design D1–D6 и
с учётом all замечаний ревью артефактов (`change-review-indexer-memory-footprint.md`).

### A. Сэмплер памяти и отчёт (design D1)

- `internal/indexer/memory_probe.go` (новый): проба `memoryProbe` на `statsCollector`
  с **явным** жизненным циклом — `StartMemoryProbe()` / `StopMemoryProbe()` (Stop
  идемпотентен, nil-safe для `&statsCollector{}`), без автозапуска в конструкторе.
  Горутина с тикером 1 с, `runtime.ReadMemStats` под собственным мьютексом — без
  `c.mu` и без `Snapshot()` из-под `Lock` коллектора. Метка момента: `Phase`, при
  пустом — префикс `Stage` (`preparing`/`indexing`), под-стадии — все активные из
  `PostRunning` в каноническом порядке через запятую. `MarkIndexingEnd()` —
  внеплановый сэмпл границы индексация → пост-обработка. Пики кучи и Sys —
  независимо, метка — момента максимума кучи.
- `internal/indexer/runner.go`: старт пробы рядом с `stopProgress` в обоих
  пайплайнах (`defer StopMemoryProbe`), `MarkIndexingEnd()` после
  `SetPhase(PostProcessing)` (init — сразу после `workersWG.Wait()`), заполнение
  полей в `finalizeRun`.
- `internal/model/model.go`: `ScanStats.MemIndexingHeapMB/MemIndexingSysMB/
  MemPeakHeapMB/MemPeakSysMB` (`int`, MiB через существующий `bytesToMB` +
  `math.Round`) и `MemPeakAt`.
- `cmd/init.go`: `formatMemoryPeakLines` — строки `Memory (indexing)` /
  `Memory (peak)` в конце блока `Stage timings` после `Unaccounted`; `n/a` при нулях.

### C. Компактизация отложенных ссылок (design D2–D4)

- `internal/indexer/pending_intern.go` (новый): `internTable` — ключ по точным
  байтам, промах → `strings.Clone` (снимает substring retention), попадение →
  хранимая копия (одно хранилище данных на имя). Поле `interned` в
  `indexerSharedState`, доступ только под `pendingMu`.
- Интерн на границе `addPending*` (`indexer.go`, `indexer_postprocess_pas.go`):
  `PendingFragmentRef.TablesReferenced/ProcCalls`, `PendingJSCallRef.ProcName`,
  `PendingT01SubscriberRef.CalleeName`, `PendingAPIMacroRef.TargetName`,
  `PendingMethod.ClassName/MethodName`, `PendingClass.ClassName`; `FilePath` не
  интернится (самостоятельная строка `fswalk.FileInfo`).
- **Проекция SQL-calls** (design D3): `PendingSQLCallFile{FileID, FilePath, Procs
  []pendingProcRef{Name, ID, LineStart, LineEnd}, Calls []pendingCallRef{Caller,
  Callee, LineNumber}}` — без `model.SQLProcedure` (Description/Params/BodyHash) и
  без карты имён; `addPendingSQLCalls` сохраняет сигнатуру и заполняет проекцию
  (ID — из `procedureIDs` по ключу `lower(trim(name))`). Пост-обработка
  (`indexer_relations.go`, `indexer_postprocess_sql_calls.go`) переведена на
  проекцию; отдельный `findPendingProcForLine`, существующий `findProcedureForLine`
  не тронут (T01-ветка). `cloneInt64Map` удалён вместе с тестом.
- **Include** (design D4, B1 ревью): интернинг **списка** кандидатов по ключу
  `includeCandidatesKey{ext, dir, include}` (класс расширения источника, каталог,
  нормализованный include-путь) — `.pas`/`.inc` и SQL/H-файлы одного каталога
  списками не делятся; сигнатура `addPendingIncludeRef(directiveID, sourcePath,
  includePath, candidates)`, вызов в `saveIncludeDirectives` передаёт `path`; сырой
  `IncludePath` — интерн.

## 2. Тесты

Новые: `memory_probe_test.go` (метка ×6 случаев, no-op нулевого коллектора,
идемпотентный Stop, пик и граница индексации, отсутствие утечки по стекам
`(*memoryProbe).loop`), `pending_intern_test.go` (копия вне буфера 1 МБ, равные
байты → один указатель, разные байты → разные, 1000 refs → один указатель данных,
диагностика PAS побайтово, FilePath без копии, интерн JS/T01/API-macro),
`include_candidates_intern_test.go` (100 PAS-директив одного каталога → один
слайс с уровнями; `.pas` vs `.sql` одного каталога → разные списки независимо от
порядка; разные каталоги; `IncludePath` — копия).
Переведены/обновлены: `indexer_postprocess_sql_calls_test.go` (проекция; новый
`TestAddPendingSQLCalls_Projection` и `TestSQLCallsProjection_EquivalentToFullProcedures`
— A→B@10, A→A@15, B→A@5, вызов вне диапазонов без relation),
`indexer_relations_helpers_test.go` (удалён `TestCloneInt64Map`),
`indexer_include_pending_test.go` (новый аргумент),
`cmd/pipeline_timings_test.go` (`n/a` в обоих отчётах; новый
`TestFormatPipelineTimingsMemory` — значения с меткой, метка фазы, `n/a`, строки
последние в блоке).

Прогоны: `go test ./internal/indexer/ ./cmd/ ./internal/store/ ./internal/model/`
— зелёные; `go vet`, `gofmt -l` — чистые. **`go test -race`** на момент реализации
был невыполним (`CGO_ENABLED=0`, компилятора C нет: `-race requires cgo`);
30.12 после архивания установлен MSYS2/gcc 16.2 (`D:\msys64\ucrt64\bin`) —
`go test -race ./internal/indexer/ ./cmd/ ./internal/store/` — ok, гонок нет.

## 3. Измерения (подробно — `acceptance-report-indexer-memory-footprint.md`)

Текущий ПК, 209 903 файлов:

| | A₀ (лимит 1.5 GiB, build 1899) | A (build 1900) | A+C (build 1901) |
|---|---:|---:|---:|
| Wall-clock | 86.0 мин | 70.9 мин | 68.6 мин |
| `Memory (indexing)` heap / sys | — | 1 285 / 2 399 MB | **392 / 870 MB** |
| `Memory (peak)` heap | — | 2 111 MB (indexing) | **649 MB** (post-processing/…) |
| Внешний RSS-пик (private) | 1 504 MB (= лимит) | 2 338 MB | **784 MB** |
| Σ Parse | 41 913 s | 24 689 s | 28 412 s |

Рабочий ПК, 884 641 файлов:

| | A (build 1900) | A+C (build 1901) |
|---|---:|---:|
| Wall-clock | 55.8 мин (ночь, подкачка в VM) | 60.9 мин |
| `Memory (indexing)` heap / sys | 5 287 / 15 574 MB | **1 624 / 3 925 MB** |
| `Memory (peak)` heap / sys | 10 977 / 15 580 MB | **2 614 / 3 943 MB** |
| Внешний RSS-пик (private) | 15 088 MB | **3 819 MB** |

Live-куча к концу индексации на обоих ПК **×3.3 меньше** (цель ≥ 2×); пик
переехал на пост-обработку (текущий ПК) / остался на индексации с ×4 меньшим
RSS (рабочий); граф (19 / 20 типов relations, 5.16M / 21.6M рёбер) и блоки `Stats`
— **побайтово идентичны** до/после на обоих ПК.

## 4. Инструменты и артефакты

- `Tests/Temp/memory-probe/mem-sample.ps1` — внешний самплер (5 с; `cb_cpu_s`;
  `-ProgressIntervalMs` временно ставит `progress_interval_ms` в `codebase.toml`
  и восстанавливает в `finally`; `$null = $p.Handle` для `ExitCode`).
- `Tests/Temp/graphcount/main.go` — счётчики графа (`go run ./Tests/Temp/graphcount
  -out …`); на ПК есть и `psql` (`D:\Program Files\PostgreSQL\18\bin\psql.exe`,
  PostgreSQL 18).
- Артефакты прогонов — `Tests/Home_PC/full-rebuild-2026-12-29/` (baseline-a-*,
  after-c-*, a0-*, `a0-summary.md`, `*-graph.txt`); `Tests/Temp/memory-probe/` —
  только скрипт.

## 5. Статус задач

Выполнено **23/23**: группы 1, 3, 4, 5, 7 полностью; 2.1–2.5, 6.1–6.5. Прогоны
рабочего ПК выполнены пользователем 29–30.12 (`Tests/Work_PC/indexer-memory-footprint/`).
Невыполнимое на этих ПК: `go test -race ./internal/indexer/` (требует cgo/gcc —
на обоих ПК компилятора C нет); пакетные тесты зелёные обычным прогоном.
**30.12 после архивания:** gcc установлен (MSYS2, `D:\msys64\ucrt64\bin`), race-тесты
`./internal/indexer/ ./cmd/ ./internal/store/` — ok.

## 6. Наблюдения и кандидаты (вне scope)

- Тесный `GOMEMLIMIT` (запас ~1.2× к live) стоил +20 % wall-clock и +70 % Σ Parse
  (A₀ против A) — лимит имеет смысл только с запасом ≥ 2× (вход для B).
- Desc-LSA retrain после пересборки — крупнейший потребитель памяти: пик 5.5 GB
  heap / 8.0 GB sys (job 10, текущий корпус), 10.2 / 14.3 GB — рабочий; spec- и
  desc-retrain идут параллельно.
- Текущий ПК во время прогонов: CPU процесса ≈ 0.6 ядра при свободной RAM
  ≥1.2 GB всю индексацию — причина низкой утилизации не установлена (не память).
- Репортер прогресса индексатора пишет кадры в stdout без проверки терминала —
  `codebase update > file` даёт ~19 тыс. кадров; TTY-guard — кандидат.
- CPU-квадрат в `indexer_sql_pas.go:123` (фрагменты × таблицы файла) — не трогали.
- «Рабочий ПК» — физическая машина (B560M H, 32 GB DDR4 @2400, Hyper-V включён
  WSL2/Docker, `HypervisorPresent=True`): на базовой линии с пиком 15.1 GB свободно
  падало до 639 MB (Docker ≤10 GB, PG shared_buffers 6–8 GB, приложения, кэш) —
  «ходим рядом» было реальным; после C запас ≥7.3 GB.
- Ошибка интерпретации самплов (исправлено): `cb_cpu_s` с одним десятичным знаком
  в ru-RU давал «7,6» → 10 полей в строке CSV → `Import-Csv` и `min_sys_free_mb`
  в meta сдвигали колонки (под «free» читались private-байты PostgreSQL). Ранние
  выводы «свободно 120–500 MB / I/O-bound из-за RAM» и «VM с Dynamic Memory»
  были следствием этого сдвига и отозваны; пересчёт — `read-samples.ps1`, в скрипте
  `cb_cpu_s` теперь целые секунды.
- Самплер `mem-sample.ps1` в PS 5.1 с `-RedirectStandardOutput` не теряет отчёт
  при гибели самплера (наблюдение 29.12); тем не менее в исправленной версии
  redirected через `cmd /c`, ошибка записи сэмпла не фатальна.
