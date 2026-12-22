## Context

См. `proposal.md` — Why. Текущее состояние, определяющее подход:

- В `cmd/review.go` уже есть однострочный спинер (`reviewProgress`, `reviewBatchProgress`): горутина с тикером 100 мс, кадры `| / - \`, запись в `os.Stderr` через `\r\033[K`, `stop()` затирает строку и ждёт горутину. `spinnerFrames` объявлен на уровне пакета `cmd`.
- Индексатор печатает прогресс отдельными строками в stdout — другая семантика, не переиспользуется.
- Домены `internal/trc` и `internal/rti` не знают о `cmd` и `os.Stderr`; MCP-реестр вызывает `trcsvc.ExecuteParse` / `rtisvc.ExecuteParse` / `ExecuteDelete` / `ExecutePrune` с теми же параметрами, что и CLI.
- TRC с БД грузит события через конвейер `loadPipeline` (продюсер: разбор и `totalEvents`, потребитель: запись батчей), без БД — `ParseFile` накапливает `[]TRCEvent` через `ParseEventsStreaming` / `ParseXMLReader` / `ParseXELReader`. RTI читает файл целиком `os.ReadFile`, при необходимости перекодирует (`decodeData`), затем `parseContent` (сканер строк) и `SaveSession` (вставка `rti_sessions` + 6 batch-вставок таблиц), затем `ANALYZE`.
- `util.FileHash` читает файл одним `io.Copy` без промежуточных отчетов.
- В `internal/store` есть `humanBytes` с кириллическими суффиксами единиц; он используется в сообщениях store.
- UI-прогресс не должен добавлять работу в горячий путь: обновления только на границах батчей/стадий, при `Progress == nil` — нулевые расходы.

## Goals / Non-Goals

**Goals:**

- Одна обновляемая строка прогресса в stderr для `trc/rti parse`, `trc/rti delete`, `trc/rti prune` в интерактивном CLI; строки — ASCII, не зависят от кодировки консоли.
- Домен только заполняет потокобезопасный снимок прогресса; отрисовка и условия показа — в `cmd`.
- Прогресс работает и в offline-ветке (`db == nil`), и в offline-ветке TRC `ParseFile`.
- MCP и JSON-выводы не меняются, при `Progress == nil` накладных расходов нет.

**Non-Goals:**

- Счётчики батчей/событий внутри store при delete/prune (фаза на уровне сервиса; для prune добавляются аддитивные `*Progress`-варианты с callback по сессиям, VACUUM остаётся в store).
- ETA/скорость, полоса `[#### ]`, прогресс через MCP `notifications/progress`.
- Перевод `review`/индексатора на общий `lineProgress`, изменение `dsinfo parse`.
- Правка `humanBytes` в `store` и перенос его в `util`.

## Decisions

### D1. Пулл-модель снимка (sink), а не push-callback

`ProgressSink` — мьютекс + структура `LoadProgress`/`Progress`, методы `Update(func(*LoadProgress))` и `Snapshot() LoadProgress`, nil-safe (вызовы на `nil` — no-op/zero value). `cmd` раз в 100 мс читает `Snapshot()` и рендерит строку. Домен не занимается троттлингом и не знает про интервалы отрисовки; частота обновлений в горячем пути (раз на батч, раз на 10 000 строк, раз на 1 МБ хеша) не связана с частотой кадров.

Альтернатива — push-callback как в `reviewProgress`: домену пришлось бы помнить про интервал и потокобезопасность вывода; отклонено.

### D2. Sink в домене, отрисовка в `cmd`

`internal/trc/load_progress.go`: `LoadProgress` (Phase: `hash|load|prepare|analyze|delete`, FileSize, BytesRead, ParseStart, EventsDecoded, EventsWritten, BatchesWritten, SessionID, SessionIndex, SessionTotal) и `ProgressSink`; `internal/rti/load_progress.go`: симметричный тип с полями RTI (Phase: `hash|read|decode|parse|save|analyze|delete`, BytesRead, FileSize, Lines, ContentSize, SaveStage, SaveStageIndex/Total, SessionID/Index/Total). Один sink на домен с фазой-дискриминатором: команда выполняет либо parse, либо delete/prune, пересечения фаз нет.

`cmd/progress.go`: `lineProgress`, `stderrIsTerminal()` (через `os.Stderr.Stat()` → `Mode()&os.ModeCharDevice != 0`, seam `stderrStat` для тестов), `parseProgressEnabled(outputJSON bool)`, форматтеры `trcParseLine`/`rtiParseLine`/`trcDeleteLine`/`rtiDeleteLine`, ASCII-форматтер байтов (`B/KB/MB/GB`) и тысяч (`1,234,567`). `spinnerFrames` берётся из `cmd/review.go`.

Альтернатива — общий `internal/progress` пакет: преждевременная абстракция ради двух похожих, но разных наборов полей; отклонено.

### D3. Условие показа и управление строкой

Показ только если `!outputJSON && stderrIsTerminal()`. `--json` подавляет прогресс даже в терминале (как у `review`). `lineProgress.stop()` идемпотентен (`sync.Once`), закрывает `stopCh`, дожидается `done` (горутина печатает `\r\033[K` и выходит). В `cmd`: явный `prog.stop()` сразу после вызова сервиса — до печати итога или возврата ошибки; `defer prog.stop()` — страховка на панике.

`--json`/перенаправление: при `outputJSON` spinner вообще не запускается; при не-терминале тоже — в файл/пайп не попадает ни одного `\r`.

### D4. Асинхронный вывод итога и флаги подкоманд

`trcOutputJSON`/`rtiOutputJSON` — persistent-флаги команд `trc`/`rti`; сервисы об этом не знают. `runTRCParse`/`runRTIParse`/`run*Delete`/`run*Prune` создают sink и репортер при включённом прогрессе и передают sink в `ParseOptions.Progress` / `DeleteParams.Progress` / `PruneParams.Progress`. MCP передаёт структуры без `Progress` → nil → сервис ничего не пишет в sink.

### D5. ASCII-формат байтов отдельно от `humanBytes`

Для строки прогресса вводится локальный форматтер `formatBytes(n int64) string` в `cmd/progress.go` (`612 MB`, `1.36 GB` — двоичные единицы, ASCII-суффиксы). `humanBytes` в `store` остаётся нетронутым (кириллица в сообщениях store — существующее поведение). Перенос `humanBytes` в `util` отклонён: не нужен, добавляет правку в `store` без пользы для change.

### D6. TRC: фазы, счётчики и единая база байтов

- `hash`: `executeParseDB` делает `os.Stat` (размер файла), выставляет `Phase = "hash"` до чтения и вызывает `util.FileHashProgress(path, onRead)`; колбэк обновляет `BytesRead` с шагом 1 МБ (`FileHash` — обёртка с `nil`). При reuse попадании прогресс завершается сразу после хеша.
- `load` (DB): `countingReader` оборачивает файл после `Seek` в область событий; в `LoadProgress` пишется абсолютная позиция `BytesRead = parseStart + прочитано` и `ParseStart` (для бинарного — `h.EventsOffset`, для XML/XEL — `0`). `EstimatedTotal()` считает `(fileSize - parseStart) × EventsDecoded / (BytesRead - parseStart)` — без смещения заголовком. Продюсер обновляет `BytesRead`/`EventsDecoded` в `emit` — обновление выполняется до раннего выхода при пустом батче, чтобы финальный сброс после `Finalize()` тоже попадал в снимок; потребитель — `EventsWritten`/`BatchesWritten` после успешного `write(b)` в `loadPipeline.run`. Оба потока пишут через мьютекс sink.
- XEL: до разбора `io.ReadAll` через `countingReader` с `Phase = "read"`, затем `parse`/`load`.
- `prepare` (offline): `ParseFileProgress(path, sink)` — прогресс-вариант `ParseFile`: бинарный через `parseEventsStreamingCB`, XML через `parseXMLReaderCB`, XEL через чтение с прогрессом + `ParseXEL`; события собираются в callback, после разбора фаза `prepare` на `enrichEventsParallel`/`ComputeParentIDs`. Паритет результата с `ParseFile` (header, events, SourceFormat) покрывается тестом; DB-конвейер не переводится на новый путь.
- `analyze`: в `ParseFileToDB`/`SaveSession` перед `analyzeAfterLoad` выставляется `Phase = "analyze"`.
- Формат строки: `load batch 14 events=687,000 / ~1,326,000 (52%)`; до первого батча — `load batch 0 events=0`; `~` только при `EstimatedTotal() > 0`.

### D7. RTI: read → decode → parse → save → analyze

- `ParseFileProgress(path, sink)`: `os.Stat` → `FileSize`; чтение файла чанками (1 МБ) в буфер с обновлением `Phase = "read"`, `BytesRead` (замена `os.ReadFile`); при не-UTF-8 — `Phase = "decode"` на время `decodeData` (без счётчика), для UTF-8 фаза пропускается; `parseContent` обновляет `Phase = "parse"`, `Lines` и `BytesRead` (сумма длин строк) каждые 10 000 строк, `ContentSize = len(content)` для процента. `ParseFile` остаётся обёрткой без прогресса (или делегирует с nil-sink).
- `SaveSessionProgress`: перед вставкой каждой из 6 таблиц данных (`rti_calls`, `rti_params`, `rti_checkpoints`, `rti_blog_blocks`, `rti_blog_tables`, `rti_client_events`) — `Phase = "save"`, `SaveStage = <таблица>`, `SaveStageIndex` 1..6, `SaveStageTotal = 6`; `rows` в строке не выводится (число строк таблиц не равно `len(result.Calls)` и требует суммирования). Вставка служебной `rti_sessions` — до первой стадии.
- `analyze`: перед `analyzeAfterLoad`.
- Строки: `rti parse | abs_e1.rti | read 210 MB / 1.02 GB (20%)`, `parse lines=1,204,553 (78%)`, `save rti_params (stage 2/6)`, `analyze`.

### D8. Delete/prune: фаза на уровне сервиса, единый путь prune через callback в store

В `DeleteParams`/`PruneParams` добавляется `Progress *<domain>.ProgressSink` (CLI заполняет, MCP — нет). Сервисы (`ExecuteDelete`/`ExecutePrune` в `trcsvc`/`rtisvc`) обновляют sink перед удалением каждой сессии: `Phase = "delete"`, `SessionID`, `SessionIndex`/`SessionTotal`.

- **`delete`**: для `session_id` — одна сессия `(1/1)` перед `DeleteSession`; для `name` — существующий цикл `deleteOrRelease`, sink обновляется перед каждой итерацией (исход «декремент или удаление» заранее неизвестен; при декременте без удаления данных операция мгновенная и завершается до первого кадра тикера 100 мс).
- **`prune`**: чтобы не терять `VACUUM ANALYZE` (сейчас он внутри `PruneSessions`/`PruneSessionsOlderThan`) и не заводить второй путь prune (CLI и MCP должны идти одной функцией), в store добавляются аддитивные варианты с callback:
  - `trc.PruneSessionsProgress(ctx, db, keepLast int, onSession func(idx, total int, id int64)) (int64, error)`;
  - `trc.PruneSessionsOlderThanProgress(ctx, db, cutoff time.Time, onSession func(idx, total int, id int64)) (int64, error)`;
  - симметрично `rti.PruneSessionsProgress` / `rti.PruneSessionsOlderThanProgress`.
  
  `onSession` вызывается перед удалением каждой сессии (после выбора списка целей, `idx` 1..total); существующие `PruneSessions`/`PruneSessionsOlderThan` становятся обёртками с `onSession = nil` (сигнатуры не меняются, `VACUUM ANALYZE` остаётся в store). При `keep_last = 0` — прежний путь `TRUNCATE` без callback. Сервисный слой SQL не содержит: `ExecutePrune` вызывает `*Progress`-функцию с замыканием, обновляющим sink. MCP-вызовы (без `Progress`) идут через те же функции с `nil`-callback.

Store-функции `DeleteSession`/`DeleteSessionIDs` и их сигнатуры не меняются. `FindPruneSessionIDs*`/`DeleteSessionIDs` остаются экспортированными для MCP-планирования бюджета.

### D9. `util.FileHashProgress`

`FileHashProgress(path string, onRead func(read int64)) (string, error)`: чтение буфером (например, 1 МБ) в цикле, вызов `onRead(cumulative)` после каждого блока; `onRead == nil` допустим. `FileHash` вызывает `FileHashProgress(path, nil)`. Хеш и обработка ошибок идентичны текущим. `dsinfosvc` продолжает использовать `FileHash`.

## Risks / Trade-offs

- **Две горутины пишут sink (TRC-конвейер)** → мьютекс в `ProgressSink`, обновления на батчах (27+27 на `big.trc`) и на 1 МБ хеша (~1400 вызовов за 3–20 с); замер накладных расходов входит в приёмку (±2 %).
- **Оценка `~` неточна при неоднородных событиях** (смешанные классы, XML с длинным TextData) → пометка `~`; точные счётчики `batch`/`events` показываются всегда, процент по записанным событиям — оценочный.
- **`ModeCharDevice` на Windows** → `NUL` тоже char device (кадры уйдут в `NUL`, безвредно); перенаправление в файл/пайп даёт обычный файл и подавляет прогресс. `\033[K` уже используется `review`/индексатором.
- **Паритет `ParseFile` и `ParseFileProgress`** → тест сравнивает результат на синтетических фикстурах всех трёх форматов; при расхождении приоритет у существующего `ParseFile` (progress-путь обязан повторить его семантику, включая header/SourceFormat).
- **Offline TRC и RTI дублирование путей** → тонкие progress-варианты с общим кодом разбора; старые функции остаются обёртками.
- **Прогресс на быстрых операциях** (reuse попадание, декремент, `TRUNCATE`) → первый кадр только через 100 мс, `stop()` ничего не оставляет; визуального мигания нет.
- **Изменение пути prune для прогресса** → единый путь через аддитивные `PruneSessions*Progress` в store (callback по сессиям), существующие `PruneSessions*` — обёртки; `VACUUM ANALYZE` и TRUNCATE-ветка остаются внутри store, поведение CLI и MCP не расходится; существующие тесты `trcsvc`/`rtisvc`/`trc`/`rti` — регрессионный контур.

## Migration Plan

Полностью аддитивно: новые файлы (`cmd/progress.go`, progress-типы доменов), новые поля опций (`Progress`, nil по умолчанию), новые `*Progress`-функции с прежними обёртками. Схема БД, конфигурация и MCP-контракт не меняются. Откат — удаление вызовов репортера и sink из CLI-команд; поведение без прогресса сохраняется. После реализации: `go build ./...`, unit/integration-тесты, E2E в консоли и с перенаправлением stderr, замер накладных расходов.
