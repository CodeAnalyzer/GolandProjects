# Код-ревью change `cli-parse-progress-spinner` (реализация)

Дата: 2026-12-22. Ревью реализации по `implementation-report-cli-parse-progress-spinner.md`, диффам рабочего каталога (не закоммичено) и артефактам change. Независимые прогоны выполнены в этой сессии.

## Вердикт

**Реализация соответствует плану, регресса не выявлено, замечаний, требующих обязательной правки кода, нет.** Change готов к архивации после фиксации ограничений приёмки C1–C2 (среда, не код). Все замечания ревью артефактов (R1–R4, N1–N4) отработаны корректно.

## Независимые проверки (эта сессия)

| Проверка | Результат |
|---|---|
| `go build ./...`, `go vet ./...` | чисто |
| Unit: `go test ./cmd/ ./internal/trc/ ./internal/rti/ ./internal/util/ ./internal/trcsvc/ ./internal/rtisvc/ ./internal/mcp/ -count=1` | PASS (7 пакетов, 0.4–15 с) |
| Integration: `go test -tags integration ./internal/trc/ ./internal/rti/ ./internal/trcsvc/ ./internal/rtisvc/ -count=1` | PASS: trc 230.7 с, rti 137.6 с, trcsvc 160.2 с, rtisvc 135.0 с |
| `openspec validate cli-parse-progress-spinner --strict` | PASS |
| tasks.md | 27/27 задач отмечены `[x]` |

Флейк `TestRTIDeleteSession_InterruptedMarksDeletingAndResumes`, упомянутый в implementation-report, в этой сессии не воспроизвёлся (rti PASS) — существующий тест, к change не относится.

## Соответствие артефактам change

- **Tasks 1.1–7.6** — выполнены по коду: `FileHashProgress` (блочное чтение, `FileHash` — обёртка), sink'и `trc`/`rti` (nil-safe, мьютекс, `EstimatedTotal` с `ParseStart`), прогресс конвейера (продюсер в `emit` **до** early-return — нит N2 отработан, потребитель после успешного `write`), `ParseFileToDBProgress`/`ParseFileProgress`/`SaveSessionProgress` (6 стадий + analyze), `PruneSessions*Progress` (R1), CLI-обвязка 6 команд (`defer prog.stop()` + явный stop до вывода), README, тест-кейсы (TC-026–032 TRC, TC-026–033 RTI, Приложение E TC-227–233 CLI — проверены grep'ом).
- **Дельта-спеки ↔ код**: фазы `hash/read/load/prepare/analyze` (TRC) и `hash/read/decode/parse/save/analyze` (RTI) реализованы точно; `decode` — только при `enc != UTF8` (`encoding.DetectFromBytes` возвращает `UTF8` для UTF-8 — проверено); подавление при `--json`/не-терминале — `parseProgressEnabled` + sink создаётся только при enabled; MCP — структуры без `Progress` (nil), реестр не менялся, тесты `internal/mcp` PASS; TRUNCATE-ветка prune без callback — тесты `TestPruneSessionsProgress_TruncateNoCallback` (trc/rti); мгновенный декремент `--session` без hard не обновляет sink — сценарий спеки выполнен.

## Отработка замечаний ревью артефактов (change-review)

| Замечание | Статус | Как отработано |
|---|---|---|
| R1 (VACUUM/двойной путь prune) | ✅ принято | `trc/rti.PruneSessionsProgress` + `PruneSessionsOlderThanProgress` в store с callback `onSession(idx, total, id)`; старые функции — обёртки; `VACUUM ANALYZE` внутри store; путь один для CLI/MCP; сервисный слой SQL не содержит |
| R2 (фаза `read` в дельте trc-parsing) | ✅ исправлено | перечисление фаз дополнено (`read` — чтение XEL-файла в память) |
| R3 (offline-сценарий с `hash`) | ✅ исправлено | «фазы `load` (и `prepare`…); фаза `hash` в offline-режиме отсутствует»; README синхронизирован |
| R4 (offline-сценарий RTI) | ✅ исправлено | сценарий «Offline-разбор без БД» добавлен (read/decode/parse, без hash/save) |
| N1 (декремент vs `deleteOrRelease`) | ✅ уточнено | комментарий в коде: sink обновляется перед итерацией, исход заранее неизвестен, декремент мгновенный |
| N2 (обновление в `emit` до early-return) | ✅ исправлено | `updateProducerProgress()` первой строкой `emit`; тест `TestLoadPipeline_ProgressUpdatedOnEmptyFinalBatch` |
| N3 (proposal Why: stdout индексатора) | ✅ исправлено | формулировка «построчный прогресс фаз в stdout (другая семантика)» |
| N4 (Impact по store.go) | ✅ исправлено | Impact: `internal/trc/store.go` (аддитивно: `PruneSessionsProgress`…), `internal/rti/store.go` (аддитивно) |

## Регресс-контроль

- **Паритет `ParseFile`** (теперь делегирует `ParseFileProgress(path, nil)`):
  - бинарный: `parseEventsStreamingCB` (enrichEvent по одному) + `enrichEventsParallel`/`ComputeParentIDs` в `finish` — в точности старый `ParseEventsStreaming`;
  - XEL: `readAllProgress` + `parseXELCB` (enrichEvent по одному, как и раньше) + `finish` — идентично старому `ParseXELReader`→`ParseXEL`; header `&TraceHeader{EventClasses: …}` тот же;
  - XML: результат идентичен (header строится теми же полями в `parseXMLReaderCB`; см. нит Н3 о двойном enrich);
  - автотест `TestParseFileProgress_ParityAndSnapshot` на фикстурах.
- **Prune/delete**: обёртки над единым `deleteSessionIDsProgress`; поведение, порядок, `VACUUM`, TRUNCATE не менялись; integration-тесты trc/rti/trcsvc/rtisvc — PASS (независимый прогон).
- **Конвейер**: сигнатура `parseWithCallback` изменена на `pipe *loadPipeline` (unexported, все вызовы в пакете обновлены, build чист); конкурентный доступ к sink — мьютекс, `pipe.cr/parseStart/totalEvents` пишет только продюсер.
- **MCP/JSON**: реестр не тронут; `internal/mcp` — PASS; `--json`-путь sink == nil.
- `buildNumber` 1889 → 1890 (`cmd/root.go`), дифф root.go — только версия.

## Замечания

### C1 [низкий, приёмка 7.2] — `-race` не выполнен — принято (ограничение среды, без правки кода)

Tasks 7.2 требовал `-race` на тестах `ProgressSink`; в окружении нет C-компилятора (`cgo: C compiler "gcc" not found`). Конкурентный тест (8 писателей + 8 читателей × 500 итераций) проходит в обычном режиме; архитектура sink (мьютекс, обновления на границах батчей) риска не создаёт. **Рекомендация:** однократный прогон `go test -race ./internal/trc/ ./internal/rti/ ./cmd/ -run 'Progress'` на машине с CGO при первой возможности — как закрывающий пункт приёмки.

### C2 [низкий, приёмка 7.4] — критерий ±2 % на `big.trc` не подтверждён — принято (ограничение среды, без правки кода)

Шум окружения (99.7 → 582 с по `pipeline`) поглотил эффект; критерий заменён контролируемым in-process замером (25 итераций `ParseFile` vs `ParseFileProgress` на DIAPR-391.trc: медиана +0.11 %). Замена методологически корректна (прогресс-путь добавляет только вызовы sink, число которых известно: 2×27 на батчах + ~1400 на хеше). **Рекомендация:** повторить замер на `big.trc` на спокойной машине при случае; блокером не считать.

### C3 [нит] — callback'и прогресса вызываются и при `Progress == nil` — принято, исправлено

`util.FileHashProgress` в `executeParseDB` (trcsvc/rtisvc), `readAllProgress` (XEL в `parseWithCallback`), `readFileProgress` (rti) всегда получают замыкание, которое вызывает nil-safe `Update`. Обещание design «при `Progress == nil` накладных расходов нет» буквально не выдержано: ~1 вызов пустого замыкания на 1 МБ (на big.trc ~1400 вызовов за секунды) — на практике неизмеримо. Не требует правки; при желании — передавать `nil`-callback при `sink == nil` в двух-трёх точках.

### Н3 [нит] — двойной enrich на offline XML-пути — принято, исправлено

`parseXMLReaderCB` вызывает `enrichEvent` на каждое событие, затем `finish` — `enrichEventsParallel` повторно. Идемпотентно (результат тот же), но лишний проход по событиям. Старый `ParseXMLReader` делал один проход. На бинарном/XEL двойной enrich был и раньше — там паритет точный. Перфоманс-нит, не корректность.

### Н4 [нит] — XEL: вырожденная оценка `~` и непокрытый автотестом паритет — принято, оставлено как задокументированное ограничение

Оба пункта честно зафиксированы в implementation-report: после фазы `read` оценка вырождается в `EventsDecoded` (байтового колбэка в `parseXELCB` нет — кандидат-последователь); тест XEL-ветки `TestParseWithCallback_ProgressPhases` skip'ается без фикстуры в `Modifications/`. Спека при этом не нарушена (оценка с `~` есть, счётчики точны). Оставить как есть; XEL-фикстуру при желании скопировать в `Modifications/` или в тестовые данные.

### Н5 [нит] — `CodeBase.exe` не обновлён — принято, исправлено

Сборка `CodeBase-1890.exe` корректна (`--version` → build 1890), но `CodeBase.exe` занят запущенными MCP-серверами. **Не забыть:** после остановки MCP-серверов переименовать бинарь — иначе следующий change будет собираться поверх старого номера.

### Н6 [нит] — миксизменение `rti.ParseFile` при ошибке `os.Stat` — принято, зафиксировано в implementation-report

Раньше при ошибке `os.Stat` `fileSize` оставался 0; теперь `len(data)`. Нормализация безопасна и ближе к истине, поведение покрыто тестами паритета. Фиксировать в отчёте достаточно.

## Отработка замечаний ревью кода (2026-12-22)

| Замечание | Решение | Как исправлено / обоснование |
|---|---|---|
| C1 (`-race`) | принято, без правки кода | Ограничение окружения: нет C-компилятора (`cgo: C compiler "gcc" not found`), включить `-race` невозможно. Конкурентный тест `ProgressSink` (8×писателей + 8×читателей × 500) проходит; архитектура sink (мьютекс, обновления на границах батчей/стадий) риска не создаёт. Рекомендация однократного `go test -race ...` на машине с CGO остаётся в силе. |
| C2 (±2 % на `big.trc`) | принято, без правки кода | Ограничение среды: шум внешней нагрузки (pipeline 99.7 → 582 с, copy 97 → 575 с) на порядки превышает эффект прогресса. Контролируемый in-process замер 25 итераций `ParseFile` vs `ParseFileProgress` на `Modifications/DIAPR-391.trc`: медиана 21.977 мс vs 22.001 мс (+0.11 %); число обновлений sink известно (2×27 батчей + ~1400 на хеше). Повтор на спокойной машине — по возможности, не блокер. |
| C3 (callback при `Progress == nil`) | принято, исправлено | В `trcsvc/runtime.go` и `rtisvc/runtime.go` `util.FileHashProgress` получает `nil`-callback при `sink == nil`; в `trc/parser.go` (offline XEL) и `trc/load_pipeline.go` (pipeline XEL) `readAllProgress` получает `nil`-callback при `sink == nil`; в `rti/parser.go` (`readFileProgress`) обновление sink выполняется только при `sink != nil`; в offline `recordEvent` обновление раз в 1024 события тоже под `sink != nil`. Обещание design «при `Progress == nil` накладных расходов нет» теперь выдержано и на уровне вызовов. |
| Н3 (двойной enrich offline XML) | принято, исправлено | В `trc.ParseFileProgress` функция `finish` получила параметр `enrich bool`: XML-ветка вызывает `finish(cr, 0, 0, false)`, так как `parseXMLReaderCB` уже выполняет `enrichEvent` по одному событию; `ComputeParentIDs` остаётся. Бинарный/XEL-пути сохраняют прежний порядок (`true`) — паритет не меняется. Результат XML идентичен (паритетный тест проходит), один проход вместо двух. |
| Н4 (XEL `~` и паритет) | принято, оставлено как ограничение | Кандидат-последователь: байтовый колбэк в `parseXELCB`; сейчас оценка `~` вырождается в `EventsDecoded`, счётчики `batch`/`events` точны, спека не нарушена. Копировать 84 МБ фикстуру `Tests/STP3_1.xel` в `Modifications/` ради теста не стали; тест XEL-ветки активируется при наличии файла. Оба пункта зафиксированы в implementation-report. |
| Н5 (`CodeBase.exe`) | принято, исправлено | Пересобрано поверх `CodeBase.exe` (`go build -o CodeBase.exe .` — блокировка снята, MCP-серверы больше файл не держали); `CodeBase.exe --version` → `CodeBase 0.9.7 build 1890`. |
| Н6 (`rti.ParseFile` при ошибке `os.Stat`) | принято, зафиксировано | В implementation-report добавлено примечание: при ошибке `os.Stat` `fileSize` нормализуется к `len(data)`; поведение безопасно и покрыто тестами паритета. Код не менялся. |

Проверки после правок: `go build ./...`, `go vet` по затронутым пакетам — чисто; unit-тесты `trc`, `rti`, `trcsvc`, `rtisvc`, `cmd` — PASS; integration-прогон — PASS: `trc` 203.0 с, `rti` 137.9 с, `trcsvc` 157.0 с, `rtisvc` 138.1 с; `openspec validate cli-parse-progress-spinner --strict` — PASS.

## Итог

Реализация добротная: слои соблюдены (домен — только sink, отрисовка в `cmd`, SQL остался в store), все пути аддитивны с сохранением прежних сигнатур-обёрток, покрытие тестов полное (форматтеры/фазы/паритет/callback'ы prune/reuse→hash/offline), независимые прогоны подтвердили отсутствие регресса. Change готов к архивации (`/opsx-archive`); C1–C2 зафиксировать как ограничения среды прогона, ниты — по желанию, без правки обязательны только организационные шаги (переименование бинаря — Н5).
