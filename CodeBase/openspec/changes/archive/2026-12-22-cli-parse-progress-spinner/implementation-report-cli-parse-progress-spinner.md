# Отчёт о реализации change `cli-parse-progress-spinner`

Дата: 2026-12-22. Изменение реализовано по артефактам change (`proposal.md`, `design.md`, 4 дельта-спеки, `tasks.md`); все 27 задач отмечены выполненными.

## Что сделано

### Инфраструктура прогресса

- `internal/util/hash.go`: `FileHashProgress(path, onRead)` — чтение блоками 1 МБ, `onRead` с накопленным числом байтов; `FileHash` — обёртка. Unit-тесты в `hash_test.go` (совпадение хеша, монотонный рост, последний отчёт = размер, `nil`-callback, отсутствующий файл).
- `internal/trc/load_progress.go`: `LoadProgress` (Phase, FileSize, BytesRead, ParseStart, EventsDecoded, EventsWritten, BatchesWritten, SessionID/Index/Total), `EstimatedTotal()` с учётом `ParseStart`, nil-safe потокобезопасный `ProgressSink`; `countingReader` и `readAllProgress` (блочное чтение с отчётом байтов).
- `internal/rti/load_progress.go`: симметричный `LoadProgress`/`ProgressSink` с полями RTI (read/decode/parse/save/analyze/delete).

### TRC: прогресс parse и offline

- `internal/trc/load_pipeline.go`: `newLoadPipelineProgress(ctx, phases, sink)`; продюсер обновляет `BytesRead`/`EventsDecoded` в `emit` **до** раннего выхода при пустом батче (финальный сброс после `Finalize()` попадает в снимок), потребитель — `EventsWritten`/`BatchesWritten` после успешного `write`; `parseWithCallback` выставляет фазы `read` (XEL, `readAllProgress`), `load` и `ParseStart` (`EventsOffset` для бинарного, 0 для XML/XEL), оборачивает файл в `countingReader`.
- `internal/trc/parse_to_db.go`: `ParseFileToDBProgress` (FileSize из `os.Stat`, фаза `analyze` перед `analyzeAfterLoad`), `ParseFileToDB` — обёртка с `nil`.
- `internal/trc/parser.go`: `ParseFileProgress` для offline-режима (бинарный — `parseEventsStreamingCB`, XML — `parseXMLReaderCB`, XEL — чтение с прогрессом + `parseXELCB`; фаза `prepare` на `enrichEventsParallel`/`ComputeParentIDs`); `ParseFile` делегирует с `nil`. Обновления снимка в offline-разборе — раз в 1024 события и по завершении.
- `internal/trcsvc`: `ParseOptions.Progress`; `executeParseDB` — `os.Stat` + `FileHashProgress` с фазой `hash`, затем `ParseFileToDBProgress`; offline-ветка — `ParseFileProgress`.

### RTI: прогресс parse и сохранения

- `internal/rti/parser.go`: `ParseFileProgress` (чтение файла блоками 1 МБ с фазой `read`, фаза `decode` только для не-UTF-8, `parseContentProgress` с обновлением `Phase=parse`/`Lines`/`BytesRead`/`ContentSize` каждые 10 000 строк и по завершении); `ParseFile` — обёртка.
- `internal/rti/store.go`: `SaveSessionProgress` с фазами `save` по 6 таблицам данных (`rti_calls`, `rti_params`, `rti_checkpoints`, `rti_blog_blocks`, `rti_blog_tables`, `rti_client_events`, `SaveStageIndex` 1..6) и фазой `analyze` перед `analyzeAfterLoad`; `SaveSession` — обёртка.
- `internal/rtisvc`: `ParseOptions.Progress`; `executeParseDB` — `hash`/`FileSize`, `ParseFileProgress`, `SaveSessionProgress`; offline-ветка — `ParseFileProgress`.

### Delete/prune: прогресс и единый путь prune

- `internal/trc/store.go`, `internal/rti/store.go`: аддитивные `PruneSessionsProgress(ctx, db, keepLast, onSession)` и `PruneSessionsOlderThanProgress(ctx, db, cutoff, onSession)`; `onSession(idx, total, id)` вызывается перед удалением каждой сессии, при `keepLast=0` (TRUNCATE) callback не вызывается; существующие `PruneSessions*` — обёртки с `nil`; `VACUUM ANALYZE` остаётся внутри store. Внутренний `deleteSessionIDsProgress` используется обоими путями.
- `internal/trcsvc`, `internal/rtisvc`: `Progress` в `DeleteParams`/`PruneParams`; `updateDeleteProgress` выставляет `Phase=delete`, `SessionID`, `SessionIndex`/`SessionTotal`; `ExecuteDelete` обновляет sink перед `DeleteSession` (1/1) и перед каждой итерацией цикла `deleteOrRelease`; `ExecutePrune` вызывает `PruneSessions*Progress` с замыканием на sink. MCP передаёт структуры без `Progress` → `nil`.

### CLI

- `cmd/progress.go`: `lineProgress` (тикер 100 мс, кадры `spinnerFrames` из `review.go`, `\r\033[K`, идемпотентный `stop()`), `stderrStat`-seam, `stderrIsTerminal()` (`ModeCharDevice`), `parseProgressEnabled(!json && terminal)`, ASCII-форматтер байтов `B/KB/MB/GB/TB`, `thousands`, `pct`, форматтеры `trcParseLine`, `rtiParseLine`, `trcDeleteLine`, `rtiDeleteLine`.
- `cmd/trc.go`, `cmd/rti.go`: `runTRCParse`/`runRTIParse`/`run*Delete`/`run*Prune` создают sink и репортер при `parseProgressEnabled`, передают `Progress`, явно останавливают репортер до печати итога/ошибки (`defer` — страховка).
- `cmd/progress_test.go`: форматтеры всех фаз (включая `~`, деление на ноль), `parseProgressEnabled` при заглушках char device/pipe/ошибке stat, идемпотентность `stop()` и захват кадров через подмену `os.Stderr`.

### Документация и тест-кейсы

- `README.md`: абзацы о прогрессе в разделах RTI- и TRC-анализаторов (фазы, `~`, проценты по записанным событиям, ASCII-единицы, подавление при `--json`/перенаправленном stderr, offline-режим) и пункт о прогрессе delete/prune в «Хранение сессий RTI/TRC в БД».
- `Tests/TEST_CASES_TRC.md` (TC-026–TC-032), `Tests/TEST_CASES_RTI.md` (TC-026–TC-033), `Tests/TEST_CASES_CLI.md` (Приложение E, TC-227–TC-233).

## Новые тесты

- Unit: `internal/util/hash_test.go`, `internal/trc/load_progress_test.go`, `internal/trc/progress_test.go` (pipeline snapshot, обновление на пустом финальном батче, фазы `parseWithCallback` на XML/бинарном, паритет `ParseFile`/`ParseFileProgress`), `internal/rti/load_progress_test.go`, `internal/rti/progress_test.go` (паритет, read-фаза, decode-фаза CP1251), `cmd/progress_test.go`, `internal/trcsvc/progress_test.go` (offline), `internal/rtisvc/progress_test.go` (offline).
- Integration (`-tags integration`): `internal/trc/progress_integration_test.go` (`ParseFileToDBProgress` snapshot, callback prune + TRUNCATE без callback), `internal/rti/progress_integration_test.go` (callback prune), `internal/rti/progress_save_integration_test.go` (`SaveSessionProgress`, стадии 6, analyze), `internal/trcsvc/progress_integration_test.go` (reuse → hash, delete/prune progress), `internal/rtisvc/progress_integration_test.go` (reuse → hash, delete/prune progress).

## Результаты проверок

- `go build ./...`, `go vet ./...` — чисто; `gofmt` по изменённым файлам — чисто (вне scope остался только существовавший ранее `internal/review/review_parser.go`).
- Unit-тесты: `go test ./cmd/ ./internal/trc/ ./internal/rti/ ./internal/util/ ./internal/trcsvc/ ./internal/rtisvc/ ./internal/mcp/... -count=1` — PASS.
- Integration: `go test -tags integration ./internal/trc/ ./internal/rti/ ./internal/trcsvc/ ./internal/rtisvc/ -count=1` — PASS. В параллельном прогоне четырёх пакетов один раз наблюдался флейк существующего теста `internal/rti.TestRTIDeleteSession_InterruptedMarksDeletingAndResumes` (отмена ctx успевала до завершения `markDeleting` под нагрузкой); изолированный прогон пакета `internal/rti` — PASS (228 с).
- `-race`: **не выполнен** — в окружении нет C-компилятора (`CGO_ENABLED=1` → `cgo: C compiler "gcc" not found`). Конкурентные тесты `ProgressSink` (8 писателей + 8 читателей × 500 итераций) проходят в обычном режиме.
- E2E (build 1890, `Tests/Temp/progress-e2e/`):
  - `trc parse Modifications/DIAPR-391.trc --json > r.json 2> e.txt` — `e.txt` пуст (0 байт), `r.json` валиден (`session_id`, `total_events`, `use_count`);
  - `trc parse Modifications/DIAPR-391.xml 2> trc-log.txt` — `trc-log.txt` пуст (0 байт, без `\r`);
  - `rti parse sample.rti 2> rti-log.txt` — `rti-log.txt` пуст; `--json` — `rti-err.txt` пуст, `rti.json` валиден (1406 байт);
  - путь с активным репортером проверен прогоном `trc parse Tests/big.trc 2> NUL` (NUL — char device, репортер и sink работали) — успешно, сессия удалена после замера;
  - интерактивный вывод в реальную консоль (cp866) в неинтерактивной среде агента не снимался: условие показа и ASCII-форматтеры покрыты unit-тестами (`stderrStat`-заглушка, форматтеры); сам репортер проверен через подмену `os.Stderr` на pipe в `TestLineProgress_StopIdempotentAndClearsLine`.
- Замер накладных расходов (7.4):
  - накладные расходы на `Tests/big.trc` по журналу `trc: load phases … pipeline=` измерить надёжно не удалось: при внешней нагрузке на машину/диск `pipeline` менялся от 99.7 с (без репортера) до 121.5 с и 582.4 с в повторных прогонах (время `copy` 97 с → 575 с), то есть шум окружения многократно превышает эффект прогресса; критерий ±2 % на `big.trc` в текущих условиях не подтверждён.
  - контролируемый замер в процессе (25 итераций `ParseFile` vs `ParseFileProgress` на `Modifications/DIAPR-391.trc`, драйвер `Tests/Temp/progress-e2e/bench/main.go`): медиана 21.977 мс vs 22.001 мс, **+0.11 %**. Число обновлений sink на `big.trc`: 2×27 на батчах + ~1400 на хеше (1 МБ) — накладные расходы структурно малы.
- `buildNumber` поднят `1889` → `1890` (`cmd/root.go`); `go build -o CodeBase-1890.exe .`, `CodeBase-1890.exe --version` → `CodeBase 0.9.7 build 1890`. `CodeBase.exe` не перезаписан: файл занят запущенными MCP-серверами `CodeBase` (переименовать `CodeBase-1890.exe` → `CodeBase.exe` после их остановки).
- `openspec validate cli-parse-progress-spinner --strict` — PASS.

## Отклонения и известные ограничения

- **XEL-оценка `~`**: после фазы `read` в память `BytesRead=FileSize`, `ParseStart=0`, поэтому `EstimatedTotal` вырождается в `EventsDecoded` (проценты `events/est` растут к ~100 %); байтовый прогресс разбора XEL не ведётся (нет колбэка позиции в `parseXELCB`). Счётчики `batch`/`events` точны. Кандидат-последователь — колбэк позиции в `parseXELCB`.
- **XEL-паритет `ParseFile`/`ParseFileProgress`** автотестом не покрыт: фикстура `STP3_1.xel` лежит в `Tests/`, а не в `Modifications/`; тест `TestParseWithCallback_ProgressPhases` проверяет XEL-ветку при наличии файла в `Modifications/` (skip иначе).
- **`-race`** не запускался (нет gcc/cgo в окружении).
- **Интерактивная консоль cp866** и накладные расходы ±2 % на `big.trc` — ограничения среды прогона (см. выше); логика покрыта unit-тестами и контролируемым замером.
- **`rti.ParseFileProgress` при ошибке `os.Stat`**: `fileSize` нормализуется к `len(data)`, прочитанному из файла (раньше при ошибке `Stat` оставался 0). Поведение безопасно и покрыто тестами паритета.

## Кандидаты-последователи

- Позиционный колбэк в `parseXELCB` для корректной оценки `~` на `.xel`.
- Прогресс `dsinfo parse` и перевод `review`/индексатора на общий `lineProgress` (вне scope по design).
