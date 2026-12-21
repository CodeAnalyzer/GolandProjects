## 1. Общий интервальный алгоритм и метаданные

- [x] 1.1 Вынести интервальный расчёт родителей в общую функцию, работающую по компактным записям (`EventIndex`, `Start`, `End`, `Rank`) со стабильной сортировкой по `Start` и правилами pop/parent из `computeParentIDsInterval`; переключить на неё `ComputeParentIDs` (`tree.go`) — проверить, что существующие тесты `tree_test.go` и `parent_tracker_test.go` проходят без изменений поведения.
- [x] 1.2 Добавить тип минимальных метаданных события (без полного `TRCEvent`) и правило выбора представления времени, устойчивого к FILETIME-эпохе 1601 (не `UnixNano` без защиты); `Start` брать через `eventStartTime`, `End` — через `eventEndTime` (колонка 15, иначе `Start + DurationMs`); проверить юнит-тестом сравнение/сортировку интервалов, включая равные start time, отсутствие `StartTime` и отсутствие колонки 15 при ненулевом `DurationMs`.
- [x] 1.3 Зафиксировать в комментариях контракт: метаданные хранятся только для событий SPID без `Starting`, имеющих `StartTime`; события без SPID и без `StartTime` не требуют метаданных — проверить ревью диффа и юнит-тестами.

## 2. Трекер и конвейер

- [x] 2.1 Переработать `IncrementalParentTracker`: убрать `pendingCompleted map[int][]*TRCEvent` и порог `pendingFlushThreshold = 5000`; для SPID без `Starting` накапливать метаданные и оставлять событию `ParentID = -1`, `Depth = 0`; при первом `Starting` освобождать метаданные этого SPID и переходить в normal mode — проверить юнит-тестами normal/fallback/mixed SPID.
- [x] 2.2 Реализовать финализацию трекера (`Finalize() []ParentFixup` или эквивалент): для каждого SPID, оставшегося без `Starting`, посчитать интервалы по всему SPID через общую функцию и вернуть только отличающиеся от `-1/0` исправления; убрать мутирующий `Flush` — проверить юнит-тестом на вложенных completed-only событиях и на отсутствии исправлений для плоского дерева.
- [x] 2.3 Обновить `loadPipeline`: `callback` по-прежнему сразу копирует событие в батч и инкрементирует `totalEvents`; после успешного `produce` в `run` получить исправления финализации (при ошибке разбора финализацию не выполнять); порядок батчей и обработка ошибок записи/отмены не меняются — проверить тестами `load_pipeline_test.go` (`BatchesInOrder`, `WriteErrorStopsProducer`, `ProduceErrorKeepsWrittenBatches`).

## 3. Сохранение в БД и финальный fixup

- [x] 3.1 В `ParseFileToDB` применить исправления после успешного `pipe.run` и до `syncSequence`/обновления сессии: батчевый `UPDATE trc_events` только для изменившихся строк с `id = baseID + EventIndex`, `parent_id = baseID + ParentIndex` (NULL при `-1`), `depth`; ошибка UPDATE возвращается как ошибка загрузки без простановки `file_hash` — проверить интеграционным тестом на синтетическом completed-only трейсе.
- [x] 3.2 Реализовать батчевый способ UPDATE (через `UPDATE ... FROM (VALUES ...)` пачками либо `TEMP`-таблицу + `COPY` + `UPDATE ... FROM`) с учётом лимита параметров pq и индекса `idx_trc_events_session_parent`; проверить интеграционным тестом с > 5000 событий и отсутствием обновлений для normal-mode событий.
- [x] 3.3 Добавить учёт фазы финальной коррекции в `loadPhases` (`fixupNs`, число обновлённых строк) и вывод в строку фаз `trc parse`; обновить ожидаемую строку в существующем `TestLoadPhases_FormatWithCopy` (`load_pipeline_test.go`) — проверить юнит-тестом форматирования фаз и прогоном `trc parse`.

## 4. Версия парсера и комментарии

- [x] 4.1 Инкрементировать `ParserVersion` (1 → 2) в `internal/trc/parser_version.go`; проверить тестом reuse, что повторный `ExecuteParse` файла со старой `parser_version` создаёт новую сессию.
- [x] 4.2 Обновить устаревшие комментарии в `load_pipeline.go`, `parse_to_db.go`, `parent_tracker.go`, `store.go` (идентичность file-mode, финальный fixup вместо `Flush`, допустимость UPDATE для completed-only) — проверить ревью диффа.

## 5. Тесты и верификация

- [x] 5.1 Перевести юнит-тесты `parent_tracker_test.go` с проверки мутации исходных событий после `Flush` на применение результата `Finalize`; сохранить все существующие сценарии (fallback, siblings, разные SPID, StartingAfterCompleted) и добавить mixed SPID с вложенным префиксом до первого `Starting` — проверить `go test ./internal/trc`.
- [x] 5.2 Переписать/дополнить `TestParseFileToDB_PipelineEquivalentToSequential` (или заменить его) так, чтобы оракулом `parent_id`/`depth` был `ComputeParentIDs`, а не прежний последовательный путь с копией до `Flush`; проверить на синтетике с normal и completed-only SPID.
- [x] 5.3 Добавить интеграционные тесты `ParseFileToDB`: completed-only с вложенными интервалами → БД == `ComputeParentIDs`; > 5000 событий одного SPID → паритет с file-mode; mixed SPID (вложенный префикс до первого `Starting` → плоский, метаданные освобождены); события без `StartTime` сохраняются с `-1/0`; события без колонки 15 (EndTime) при ненулевом `DurationMs` → паритет с `ComputeParentIDs`; плоский completed-only не порождает UPDATE — проверить `go test -tags integration ./internal/trc`.
- [x] 5.4 Добавить E2E-проверку CLI: `trc tree --session N` совпадает с `trc tree <file>` для completed-only трейса (на синтетическом трейсе из зонда/тестов) — проверить вручную/скриптом в `Tests/Temp`.
- [x] 5.5 Замерить производительность на синтетическом completed-only трейсе ~1.3M событий с реальной вложенностью (скрипт в `Tests/Temp`): зафиксировать время фаз, включая fixup, суммарное время parse и фактический размер записи метаданных; прогнать `Tests/big.trc` и убедиться в отсутствии регресса и минимальных/нулевых UPDATE — результат зафиксировать в отчёте реализации.
- [x] 5.6 Прогнать полный набор тестов `go test ./...` и `go test -tags integration ./internal/trc ./internal/trcsvc`; проверить `openspec validate fix-trc-completed-only-parentids --strict` и обновить спеку при расхождениях — зафиксировать результат.

## 6. Сборка

- [x] 6.1 Поднять `buildNumber` в `CodeBase\cmd\root.go` с `"1884"` до `"1886"`, пересобрать `go build -o CodeBase.exe` и проверить `codebase --version` (ожидается `CodeBase 0.9.7 build 1886`).
