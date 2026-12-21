## MODIFIED Requirements

### Requirement: Вычисление ParentID/Depth через IncrementalParentTracker

Система SHALL вычислять `ParentID` и `Depth` для каждого события через `ComputeParentIDs` (`tree.go`) с использованием `IncrementalParentTracker` (`parent_tracker.go`): для каждого SPID поддерживается стек Starting-событий, и при поступлении Completed-события со стека снимается соответствующее Starting. Это восстанавливает вложенность вызовов без полного перестроения дерева.

Для SPID, не содержащих Starting-событий, система SHALL использовать fallback-алгоритм интервального стека: события сортируются по start time, и для каждого события ищется ближайший открытый интервал с более высоким EventClass. ParentID и Depth вычисляются на основе этого интервального стека. Fallback SHALL применяться ко всему SPID целиком (без разбиения на окна по числу событий), чтобы результат совпадал с `ComputeParentIDs`.

При стриминг-парсинге в БД события SPID, для которого Starting ещё не встречен, SHALL записываться оптимистично с `ParentID = -1`, `Depth = 0`; после успешного завершения разбора для SPID, оставшихся без Starting, интервальный алгоритм SHALL применяться ко всем его событиям и корректировать сохранённые значения. При появлении первого Starting ранее записанные плоские значения для префикса SPID остаются корректными (в file-mode префикс до первого Starting также плоский).

#### Scenario: Восстановление вложенности для пары Starting/Completed

- **GIVEN** .trc файл с `Starting` для `ProcA`, затем `Starting` для `ProcB`, затем `Completed` для `ProcB`, затем `Completed` для `ProcA` (один SPID)
- **WHEN** `IncrementalParentTracker` обрабатывает события последовательно
- **THEN** `ProcB` получает `ParentID` = ID `ProcA`, `Depth` = 1
- **AND** `ProcA` получает `ParentID` = 0 (root), `Depth` = 0

#### Scenario: Несбалансированные Starting без Completed

- **GIVEN** .trc файл с `Starting` для `ProcA` без парного `Completed` (потерянное событие)
- **WHEN** `IncrementalParentTracker` завершает обработку SPID
- **THEN** `ProcA` остаётся в стеке; её `ParentID`/`Depth` проставляются по текущему состоянию стека (восстановление частично)

#### Scenario: Fallback для Completed-only SPID при стриминг-парсинге

- **GIVEN** .trc файл с SPID 122, содержащим только `SP:Completed` и `SP:StmtCompleted` без Starting-событий
- **WHEN** `IncrementalParentTracker` обрабатывает события последовательно и после завершения разбора выполняется финализация
- **THEN** `SP:StmtCompleted` получает `ParentID` = ID `SP:Completed` (если интервал вложен)
- **AND** `SP:Completed` получает `ParentID` = -1 (root), `Depth` = 0
- **AND** вычисленные `ParentID`/`Depth` совпадают с интервальным алгоритмом `ComputeParentIDs` (file-mode)

#### Scenario: Смешанный SPID — префикс до первого Starting плоский

- **GIVEN** .trc файл с SPID 55, где сначала идут вложенные `SP:Completed` и `SP:StmtCompleted`, а затем первое событие `RPC:Starting`
- **WHEN** вычисляются `ParentID`/`Depth` через `ComputeParentIDs` и через потоковую загрузку в БД
- **THEN** оба события префикса имеют `ParentID = -1`, `Depth = 0` в обоих режимах
- **AND** последующие события обрабатываются стеком Starting/Completed одинаково в обоих режимах

### Requirement: Fallback-вложенность для Completed-only трейсов

Система SHALL предоставлять fallback-алгоритм восстановления вложенности вызовов для трейсов, содержащих только Completed-события (без парных Starting). Алгоритм SHALL применять временное вложение интервалов строго в рамках одного SPID: событие B считается потомком события A, только если A и B принадлежат одному SPID, интервал B полностью вложен в интервал A (start_B >= start_A AND end_B <= end_A), и EventClass B находится ниже A в иерархии глубины: `RPC:Completed` (11) > `SP:Completed` (43) > `SP:StmtCompleted` (45) > `SQL:BatchCompleted` (12) > `SQL:StmtCompleted` (41). События из разных SPID SHALL NEVER образовывать отношение родитель-потомок, даже если их временные интервалы перекрываются.

Fallback SHALL активироваться только для SPID, у которых отсутствуют Starting-события (zero `*Starting` events). Для SPID, содержащих хотя бы одно Starting-событие, SHALL применяться существующий алгоритм Starting/Completed пар без изменений.

Fallback SHALL применяться в трёх компонентах:
- `IncrementalParentTracker` (`parent_tracker.go`) — при стриминг-парсинге: накопление минимальных метаданных событий SPID без Starting и интервальный расчёт во время финализации
- `ComputeParentIDs` (`tree.go`) — при файловом режиме: постфактум вычисление ParentID/Depth по интервалам
- `LoadEventsForTree` (`store.go`) — при серверном режиме: загрузка событий с parent_id, вычисленными при парсинге, и построение дерева через recursive CTE без изменений (parent_id уже корректен)

Интервальный расчёт SHALL выполняться по всему SPID целиком и давать одинаковый результат для file-mode и сохранённой сессии, независимо от числа событий SPID и границ батчей записи в БД.

#### Scenario: Completed-only трейс с временной вложенностью

- **GIVEN** .trc файл с SPID 122, содержащий только `SP:Completed` для `ProcA` (09:42:55–09:43:24) и `SP:StmtCompleted` для `MassDoc_Add` (09:42:55–09:43:24), без Starting-событий
- **WHEN** выполняется `codebase trc tree file.trc --spid 122`
- **THEN** `SP:StmtCompleted` для `MassDoc_Add` является дочерним узлом `SP:Completed` для `ProcA`
- **AND** `ProcA` — корневой узел с `Depth = 0`
- **AND** `MassDoc_Add` — дочерний узел с `Depth = 1`

#### Scenario: Fallback не активируется при наличии Starting-событий

- **GIVEN** .trc файл с SPID 55, содержащий как Starting, так и Completed события
- **WHEN** выполняется `codebase trc tree file.trc --spid 55`
- **THEN** применяется существующий алгоритм Starting/Completed пар
- **AND** fallback-алгоритм по интервалам не используется

#### Scenario: Несколько уровней вложенности в Completed-only трейсе

- **GIVEN** .trc файл с SPID 88, содержащий `RPC:Completed` (10:00–10:05), `SP:Completed` (10:01–10:04), `SP:StmtCompleted` (10:02–10:03), без Starting-событий
- **WHEN** выполняется `codebase trc tree file.trc --spid 88`
- **THEN** дерево имеет 3 уровня: `RPC:Completed` (root) → `SP:Completed` (child) → `SP:StmtCompleted` (grandchild)

#### Scenario: Перекрывающиеся, но не вложенные интервалы — siblings

- **GIVEN** .trc файл с SPID 77, содержащий `SP:Completed` для `ProcA` (10:00–10:03) и `SP:Completed` для `ProcB` (10:01–10:04), без Starting-событий
- **WHEN** выполняется `codebase trc tree file.trc --spid 77`
- **THEN** `ProcA` и `ProcB` — оба корневые узлы (siblings), т.к. ни один интервал не вложен в другой

#### Scenario: Fallback при серверном режиме (session_id > 0)

- **GIVEN** сохранённая TRC-сессия, SPID 122 содержит только Completed-события, parent_id вычислен через interval-nesting при парсинге
- **WHEN** вызывается MCP-инструмент `codebase_trc_tree` с `session_id` и `spid=122`
- **THEN** recursive CTE `LoadEventsForTree` строит дерево по parent_id из БД (без модификации CTE)
- **AND** вложенность восстановлена корректно

#### Scenario: Fallback с фильтром по процедуре

- **GIVEN** .trc файл с SPID 122, Completed-only, `ProcA` содержит вложенные `SP:StmtCompleted` для `MassDoc_Add`
- **WHEN** выполняется `codebase trc tree file.trc --proc ProcA --spid 122`
- **THEN** возвращено поддерево `ProcA` с дочерними `SP:StmtCompleted` узлами

#### Scenario: EventClass одинакового уровня — siblings

- **GIVEN** .trc файл с SPID 99, содержащий два `SP:Completed` события с одинаковым интервалом (10:00–10:05)
- **WHEN** выполняется `codebase trc tree file.trc --spid 99`
- **THEN** оба события — корневые узлы (siblings), т.к. EventClass одинаковый — нет отношения parent-child

#### Scenario: События из разных SPID не образуют parent-child

- **GIVEN** .trc файл с SPID 100 (`SP:Completed`, 10:00–10:05) и SPID 200 (`SP:StmtCompleted`, 10:01–10:04), без Starting-событий
- **WHEN** выполняется `codebase trc tree file.trc` (без фильтра по SPID)
- **THEN** `SP:Completed` в SPID 100 — корневой узел дерева SPID 100
- **AND** `SP:StmtCompleted` в SPID 200 — корневой узел дерева SPID 200
- **AND** между ними нет отношения родитель-потомок, несмотря на вложенность интервалов

#### Scenario: Более 5000 событий Completed-only SPID — паритет с file-mode

- **GIVEN** .trc файл с SPID 55, содержащим более 5000 Completed-событий с вложенными интервалами, без Starting-событий
- **WHEN** выполняется `codebase trc parse file.trc` и затем строится дерево по сохранённой сессии
- **THEN** распределение `parent_id`/`depth` всех событий SPID 55 совпадает с `ComputeParentIDs` (file-mode)
- **AND** вложенность не обрезается на границах батчей или числа событий

### Requirement: Маппинг parent_id из offset в реальный id при сохранении в БД

Система SHALL вставлять события в `trc_events` через COPY IN с явным `id = baseID + EventIndex`,
где `baseID = COALESCE(MAX(id), 0) + 1 FROM trc_events` определяется перед вставкой,
а `EventIndex` — 0-based порядковый индекс события в потоке (вычисляется `IncrementalParentTracker`).
`parent_id` SHALL содержать `baseID + ParentID` если `ParentID >= 0`, иначе NULL —
это реальный id строки родителя сразу после вставки. Для SPID без Starting, чьи события записаны оптимистично как корневые, система SHALL после успешного разбора выполнить батчевое обновление `parent_id`/`depth` только для событий, чьи вычисленные значения отличаются от записанных; общий post-insert маппинг всех событий SHALL NOT выполняться.

После вставки всех батчей система SHALL синхронизировать sequence:
`SELECT setval('trc_events_id_seq', (SELECT MAX(id) FROM trc_events))`.

`insertTRCEvents` SHALL NOT выполнять post-insert маппинг parent_id.
Корневые события (`ParentID < 0`) SHALL иметь `parent_id IS NULL`.

#### Scenario: Явный parent_id при COPY IN

- **GIVEN** 3 события: event[0] (root, ParentID=-1), event[1] (child of 0, ParentID=0), event[2] (child of 1, ParentID=1)
- **WHEN** `insertTRCEvents` выполняет COPY IN с `baseID=1000`
- **THEN** event[0] имеет `id=1000`, `parent_id IS NULL` в БД
- **AND** event[1] имеет `id=1001`, `parent_id=1000` (реальный id event[0]) в БД
- **AND** event[2] имеет `id=1002`, `parent_id=1001` (реальный id event[1]) в БД

#### Scenario: Маппинг parent_id после COPY IN

- **GIVEN** 3 события: event[0] (root, ParentID=-1), event[1] (child of 0, ParentID=0), event[2] (child of 1, ParentID=1)
- **WHEN** `insertTRCEvents` завершает COPY IN с явным id
- **THEN** event[0] имеет `parent_id IS NULL` в БД
- **AND** event[1] имеет `parent_id` = реальный `id` event[0] в БД
- **AND** event[2] имеет `parent_id` = реальный `id` event[1] в БД

#### Scenario: Маппинг для большой сессии без таймаута

- **GIVEN** TRC-сессия с 1.3M событий, которые вставлены через COPY IN батчами
- **WHEN** `insertTRCEvents` завершает COPY IN с явным id
- **THEN** общий post-insert маппинг (MapParentIDs) не выполняется
- **AND** `parent_id` содержит корректные реальные id сразу после вставки для событий с известным родителем

#### Scenario: Стриминг-парсинг файла с >1M событий без post-insert маппинга

- **GIVEN** .trc файл с 1.3M событий, стриминг через `ParseFileToDB` батчами по 50K
- **WHEN** `ParseFileToDB` завершает загрузку
- **THEN** `parent_id` в БД содержит корректные реальные id для всех событий, включая completed-only SPID
- **AND** общий post-insert маппинг (MapParentIDs) не выполняется
- **AND** финальное обновление затрагивает только события completed-only SPID, требующие изменения `parent_id`/`depth`

#### Scenario: Синхронизация sequence после вставки

- **GIVEN** сессия с 100K событий вставлена с явными id от 5001 до 510000
- **WHEN** вставка завершена
- **THEN** `trc_events_id_seq` синхронизирован с `MAX(id)` через `setval`
- **AND** следующий `nextval('trc_events_id_seq')` возвращает 510001
