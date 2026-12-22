# TRC Parsing

## Purpose

Парсинг файлов SQL Server Profiler: бинарных .trc, XML-экспортов .xml и Extended Events .xel. Авто-детекция формата по сигнатуре содержимого. Декодирование событий (RPC:Completed, SQL:BatchCompleted, SP:StmtCompleted и др.), извлечение вызовов процедур и параметров из TextData, enrichment из индекса.

## Requirements

### Requirement: Авто-детекция формата

Система SHALL автоматически определять формат файла (.trc, .xml, .xel) по сигнатуре содержимого (content sniffing), без зависимости от расширения файла.

#### Scenario: Бинарный .trc

- **GIVEN** файл с бинарной сигнатурой SQL Server Profiler
- **WHEN** выполняется `codebase trc parse file.trc`
- **THEN** формат определён как бинарный .trc и обработан через `ParseHeader` + `ParseEvents`

#### Scenario: XML-экспорт

- **GIVEN** файл с XML-структурой трейса (UTF-16 или UTF-8)
- **WHEN** выполняется `codebase trc parse file.xml`
- **THEN** формат определён как XML-экспорт и обработан через `ParseXML`

#### Scenario: Extended Events .xel

- **GIVEN** файл с бинарной сигнатурой Extended Events
- **WHEN** выполняется `codebase trc parse file.xel`
- **THEN** формат определён как .xel и обработан через `ParseXEL`

### Requirement: Парсинг бинарного .trc

Система SHALL парсить бинарные .trc файлы: разбор заголовка (TraceHeader), извлечение метаданных (провайдер, сервер, версия), декодирование событий через OrderedColumns и TracedEvents.

#### Scenario: Декодирование события RPC:Completed

- **GIVEN** .trc файл с событием RPC:Completed
- **WHEN** выполняется парсинг
- **THEN** событие декодировано с event_class, event_name, text_data, procedure, spid, duration_ms, cpu, reads, writes, error

### Requirement: Парсинг XML-экспорта

Система SHALL парсить XML-экспорты трейсов с автоматическим определением кодировки UTF-16/UTF-8.

#### Scenario: XML в UTF-16

- **GIVEN** XML-файл трейса в кодировке UTF-16
- **WHEN** выполняется парсинг
- **THEN** кодировка определена как UTF-16 и файл корректно декодирован

### Requirement: Парсинг Extended Events .xel

Система SHALL парсить бинарные .xel файлы (Extended Events): декодирование dictionary-блока, TLV-структур ACTION и DATA, декодирование событий wait_completed, sql_batch_completed, sql_statement_completed, sp_statement_completed, калибровка timestamp.

#### Scenario: Декодирование wait_completed

- **GIVEN** .xel файл с событием wait_completed
- **WHEN** выполняется парсинг
- **THEN** событие декодировано с timestamp, wait_type, duration, signal_duration, wait_resource

#### Scenario: Декодирование sql_batch_completed

- **GIVEN** .xel файл с событием sql_batch_completed
- **WHEN** выполняется парсинг
- **THEN** событие декодировано с timestamp, cpu_time, duration, physical_reads, logical_reads, writes, row_count, batch_text

#### Scenario: Калибровка timestamp

- **GIVEN** .xel файл с калибровочными константами в заголовке (offset 620 = BASE_FILETIME, offset 628 = FREQ)
- **WHEN** выполняется парсинг
- **THEN** timestamps декодированы в UTC с точностью до миллисекунды

### Requirement: Извлечение процедур и параметров из TextData

Система SHALL извлекать имя процедуры и параметры из TextData событий (regex-эвристика для exec-statements) для агрегации и анализа. Извлечённые параметры SHALL сохраняться в `trc_events.params` как JSON-текст (тип TEXT).

#### Scenario: Извлечение процедуры из RPC:Completed

- **GIVEN** .trc файл с событием RPC:Completed, где TextData содержит `exec MyProc @Param1 = 1, @Param2 = 'test'`
- **WHEN** выполняется парсинг
- **THEN** procedure извлечена как `MyProc`, params сохранены как JSON-текст (TEXT)

### Requirement: Enrichment из индекса

Система SHALL обогащать события и агрегации из индекса: сопоставление имени
процедуры с `sql_procedures` для получения пути к файлу и номеров строк.
При заданном контексте профиля dsinfo (цепочка разрешения —
`dsinfo-analysis/dsinfo-resolution`) enrichment SHALL выбирать копию
процедуры с приоритетом продуктов и линий профиля (ось `profile_match` после
`not_generated`), а результат SHALL дополнительно содержать `product` и
`branch_used` — `branch_key` выбранной копии и `branch_requested`. Если выбранная линия не входит в линии
профиля, результат SHALL содержать предупреждение о возможном различии
кода (вычисляется по фактическим элементам ответа).

#### Scenario: Enrichment процедуры

- **GIVEN** .trc файл с событием, где procedure = `MyProc`, и проиндексированный проект
- **WHEN** выполняется enrichment
- **THEN** результат содержит путь к файлу процедуры и номера строк из индекса

#### Scenario: Enrichment с профилем

- **GIVEN** `MyProc` в develop и в `fa-contracts-11-01-7`; профиль задаёт линию `fa-contracts-11-01-7`
- **WHEN** выполняется enrichment трейса с контекстом профиля
- **THEN** источник — копия из `fa-contracts-11-01-7`, результат содержит `product = fa-contracts` и `branch_used = fa-contracts-11-01-7`

### Requirement: Параллельный enrichment для больших трейсов

Система SHALL поддерживать параллельный enrichment для больших трейсов с настраиваемым количеством workers через `trc.max_enrich_workers` и `trc.min_procs_for_parallel_enrich`. Параллельная обработка событий и JSON-сериализация выполняются в `enrich_parallel.go`, включая санитайзинг `\0x00` байт (недопустимых в текстовых значениях PostgreSQL) перед записью. Сериализованные снимки колонок и параметров записываются в `trc_events.columns` и `trc_events.params` как JSON-текст (тип TEXT): серверная jsonb-конвертация при загрузке не выполняется, содержимое остаётся валидным JSON.

#### Scenario: Параллельный enrichment

- **GIVEN** .trc файл с 10000+ уникальных процедур
- **WHEN** выполняется enrichment
- **THEN** enrichment выполняется параллельно с `max_enrich_workers` воркерами

#### Scenario: Санитайзинг \0x00 для jsonb

- **GIVEN** событие с TextData, содержащим `\0x00` байт (артефакт кодировки)
- **WHEN** выполняется JSON-сериализация параметров перед записью в `trc_events.params` (TEXT с JSON-содержимым; JSON валиден и для `jsonb`)
- **THEN** `\0x00` байты удалены/заменены, JSON валиден и восстанавливается при чтении

#### Scenario: Снимок без серверной конвертации

- **GIVEN** .trc файл с 1 000 000 событий
- **WHEN** выполняется загрузка сессии
- **THEN** `trc_events.columns` и `trc_events.params` содержат JSON-текст байт-в-байт с тем, что сериализовано в Go
- **AND** сервер не выполняет jsonb-разбор значений этих колонок при вставке

### Requirement: Streaming-парсинг с callback и ParseFileToDB

Система SHALL предоставлять streaming-режим парсинга через `parseEventsStreamingCB` (`parser.go:190-265`) с callback-ом на каждое событие, без накопления всех событий в памяти. На основе streaming-парсинга построен `ParseFileToDB` (`parse_to_db.go`) — связка «парсинг + сразу запись в БД», используемая `trcsvc.ExecuteParse` при доступной БД (без промежуточного накопления `parseResult.Events`).

Запись батча в БД и разбор/сериализация следующего батча SHALL перекрываться во времени: пока выполняется запись батча N, декодирование и подготовка батча N+1 идут параллельно, так что общее время загрузки определяется большей из двух составляющих, а не их суммой. Команда parse SHALL сообщать разбивку времени по фазам загрузки (чтение заголовка, декодирование, сериализация, запись в БД, финальная коррекция `parent_id`/`depth` при её наличии) в логе команды, чтобы узкое место клиентской части было наблюдаемо без внешних приборов.

Для событий SPID, у которого к моменту обработки ещё не встречалось `*:Starting`, streaming-загрузка SHALL записывать события в БД сразу с `ParentID = -1`, `Depth = 0` и удерживать в памяти только минимальные метаданные, достаточные для последующего интервального расчёта (`EventIndex`, время начала/окончания, класс события), а не полные объекты событий. После успешного завершения разбора система SHALL для SPID, оставшихся без Starting, вычислить `ParentID`/`Depth` по интервальному алгоритму и обновить в БД только строки, значения которых изменились. Память streaming-загрузки SHALL оставаться ограниченной метаданными (не всем файлом и не полными событиями) и не требовать повторного прохода по файлу.

#### Scenario: Streaming-парсинг большого .trc

- **GIVEN** .trc файл с 10M событий
- **WHEN** выполняется `parseEventsStreamingCB` с callback-ом, записывающим события в БД
- **THEN** события обрабатываются по мере парсинга, без накопления всех 10M событий в памяти

#### Scenario: ParseFileToDB при доступной БД

- **GIVEN** .trc файл и доступная БД
- **WHEN** `trcsvc.ExecuteParse` вызывает `trc.ParseFileToDB(ctx, filePath, db)`
- **THEN** события парсятся в streaming-режиме и записываются в `trc_events` по мере парсинга
- **AND** возвращается `session_id` и `totalEvents` без удержания всех событий в памяти

#### Scenario: Разбор и запись перекрываются

- **GIVEN** .trc файл, разбор которого занимает Tdecode, а запись батчей в БД — Tcopy
- **WHEN** выполняется `trc parse`
- **THEN** время загрузки не превышает max(Tdecode, Tcopy) плюс overhead первого и последнего батча

#### Scenario: Тайминги фаз в логе команды

- **GIVEN** завершённый `trc parse` сессии
- **WHEN** открывается лог команды за текущий день
- **THEN** для команды присутствует разбивка времени по фазам: заголовок, декодирование, сериализация, запись в БД (с числом батчей)
- **AND** при наличии финальной коррекции `parent_id`/`depth` в разбивке присутствует её время

#### Scenario: Completed-only SPID — метаданные вместо полных событий

- **GIVEN** .trc файл с 1.3M событий, все SPID которого не содержат `*:Starting`
- **WHEN** выполняется `codebase trc parse` с сохранением в БД
- **THEN** события записываются в `trc_events` по мере разбора
- **AND** в памяти удерживаются только минимальные метаданные событий, а не полные объекты событий
- **AND** после разбора `parent_id`/`depth` в БД совпадают с результатом file-mode (`ComputeParentIDs`)

#### Scenario: Появление Starting освобождает метаданные SPID

- **GIVEN** .trc файл, где для SPID 55 сначала идут Completed-события, а затем первое `RPC:Starting`
- **WHEN** выполняется `codebase trc parse` с сохранением в БД
- **THEN** при появлении `RPC:Starting` накопленные метаданные SPID 55 освобождаются
- **AND** префикс SPID 55 остаётся в БД с `parent_id IS NULL`, `depth = 0` (как в file-mode)
- **AND** финальная коррекция для SPID 55 не выполняется

### Requirement: Генерация словаря XEL-событий из CSV

Система SHALL генерировать карту XEL-событий (event name → decoder) через генератор `gen_xel_mapping.go` из CSV-источника, итоговый файл `xel_event_map_generated.go` коммитится в репозиторий. Это позволяет обновлять справочник XEL-событий без правок руками — пересоздаётся из CSV при изменении списка событий SQL Server Extended Events.

#### Scenario: Обновление справочника XEL

- **GIVEN** обновлённый CSV с новыми XEL-событиями SQL Server
- **WHEN** запускается `gen_xel_mapping.go` (через `go generate`)
- **THEN** `xel_event_map_generated.go` перегенерирован с обновлённой картой event name → decoder

### Requirement: Прогресс разбора и загрузки в CLI

В интерактивном режиме (без `--json` и при stderr, подключённом к терминалу) команда `codebase trc parse` SHALL выводить в stderr одну обновляемую строку прогресса: ASCII-кадр спиннера, имя файла, текущую фазу и счётчики. Фазы SHALL включать: `hash` (прочитано байтов / размер файла и процент), `read` (чтение XEL-файла в память перед разбором: прочитано байтов / размер файла и процент), `load` (число записанных батчей и событий; после первого записанного батча — оценка общего числа событий с пометкой `~` и процент по записанным событиям), `prepare` (пост-обработка offline-разбора: enrichment и расчёт родительских связей), `analyze` (анализ таблиц после загрузки). Прогресс SHALL выводиться и в offline-режиме при недоступной БД. Строка MUST использовать ASCII-символы и ASCII-единицы байтов (`B`, `KB`, `MB`, `GB`), чтобы не зависеть от кодировки консоли.

По завершении операции — успешном или с ошибкой — строка прогресса MUST быть затёрта, а итоговый вывод или сообщение об ошибке SHALL печататься с начала чистой строки. При `--json` и при перенаправленном stderr (файл, пайп) прогресс MUST NOT выводиться. Ответ и журнал MCP-инструмента `codebase_trc_parse` MUST оставаться без изменений.

#### Scenario: Интерактивный запуск показывает фазы и счётчики

- **GIVEN** большой `.trc`-файл и запущенный в терминале `codebase trc parse big.trc` без `--json`
- **WHEN** выполняется разбор с сохранением в БД
- **THEN** в stderr обновляется одна строка: сначала фаза `hash` с процентом по байтам, затем `load` с батчами и событиями (после первого батча — оценка общего числа с `~`), затем `analyze`
- **AND** по завершении строка затёрта, а итог (`TRC file`, `Total events`, `Saved session`) напечатан с чистой строки

#### Scenario: Offline-разбор без БД показывает прогресс

- **GIVEN** недоступная БД и запущенный в терминале `codebase trc parse file.trc`
- **WHEN** выполняется разбор без сохранения сессии
- **THEN** в stderr отображается строка прогресса с фазами `load` (и `prepare` при пост-обработке); фаза `hash` в offline-режиме отсутствует
- **AND** по завершении строка затёрта, выводится предупреждение о недоступной БД

#### Scenario: `--json` не загрязняется

- **GIVEN** запущенный в терминале `codebase trc parse file.trc --json`
- **WHEN** выполняется разбор
- **THEN** строка прогресса не выводится
- **AND** stdout содержит только валидный JSON-конверт

#### Scenario: Перенаправленный stderr чист

- **GIVEN** `codebase trc parse file.trc 2> log.txt` (stderr — файл)
- **WHEN** выполняется разбор
- **THEN** `log.txt` не содержит символов возврата каретки и кадров спиннера

#### Scenario: Ошибка разбора очищает строку прогресса

- **GIVEN** повреждённый файл и интерактивный запуск `codebase trc parse`
- **WHEN** разбор завершается ошибкой
- **THEN** строка прогресса затёрта, сообщение об ошибке напечатано с чистой строки

#### Scenario: MCP не затронут

- **GIVEN** MCP-сервер и вызов `codebase_trc_parse`
- **WHEN** инструмент выполняет разбор
- **THEN** прогресс не выводится и не влияет на ответ
- **AND** контракт ответа и диагностические записи журнала не изменились

## Related code

- `internal/trc/parser.go` — `ParseFile`, `DetectFormat`, `parseEventsStreamingCB`, точка входа
- `internal/trc/parse_to_db.go` — `ParseFileToDB` (streaming-парсинг + запись в БД)
- `internal/trc/header.go` — `ParseHeader`, `OrderedColumns`, `TracedEvents`, `EventsOffset`
- `internal/trc/xml_parser.go` — `ParseXML`, `DetectFormat` (UTF-16/UTF-8)
- `internal/trc/xel_parser.go` — `ParseXEL`, декодирование событий
- `internal/trc/xel_format.go` — dictionary-блок, TLV-структуры, калибровка timestamp
- `internal/trc/xel_event_map_generated.go` — карта событий XEL (event name → decoder), сгенерирована из CSV
- `internal/trc/gen_xel_mapping.go` — `go generate` генератор `xel_event_map_generated.go` из CSV
- `internal/trc/extract.go` — извлечение procedure/params из TextData
- `internal/trc/enrich.go` — `EnrichEvents`, `EnrichAggregates`
- `internal/trc/enrich_parallel.go` — параллельный enrichment, JSON-сериализация с санитайзингом `\0x00`
- `internal/trc/utf16.go` — UTF-16LE декодирование для .xel

## Notes

- Формат определяется по содержимому, а не по расширению
- .xel — самоописывающийся формат (dictionary-блок в начале файла)
- Калибровочные константы timestamp хранятся в заголовке .xel (offset 620/628) — могут отличаться для разных версий SQL Server
- События .xel: wait_completed (~83%), sql_batch_completed (~3.7%), sql_statement_completed (~3.8%), sp_statement_completed (~9.7%)
- Execution-слой `internal/trcsvc/runtime.go` — общая точка входа для CLI (`cmd/trc.go`) и MCP-инструментов `codebase_trc_*`; устраняет дублирование оркестрации. Парсинг специфицирован здесь; сохранение сессий и fallback при недоступной БД — в `trc-analysis/trc-storage`; транспорт MCP — в `mcp-server/mcp-transport-tools`.
- `xel_event_map_generated.go` — сгенерированный файл; обновляется через `go generate` (запуск `gen_xel_mapping.go`), не правится руками
- Streaming-парсинг (`parseEventsStreamingCB`/`ParseFileToDB`) — критичен для больших .trc (миллионы событий): без него парсер упирался бы в память
- JSON-санитайзинг `\0x00` байт перед записью в `trc_events.params` (JSON-текст, TEXT) — PostgreSQL не принимает `\0x00` в текстовых значениях (и в jsonb в том числе)
