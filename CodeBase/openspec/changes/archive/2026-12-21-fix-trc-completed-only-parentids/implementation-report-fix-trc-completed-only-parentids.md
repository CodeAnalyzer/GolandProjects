# Отчёт о реализации change `fix-trc-completed-only-parentids`

Дата: 21.12.2026
Статус: реализовано, все задачи `tasks.md` выполнены, `openspec validate fix-trc-completed-only-parentids --strict` — valid.

## Что сделано

### Общий интервальный алгоритм (`internal/trc/tree.go`)

- Введены компактные типы `intervalRecord` (`idx`, `start`, `end`, `rank`) и `intervalParent` (`idx`, `parentID`, `depth`).
- Выделена общая функция `computeIntervalParents(entries []intervalRecord) []intervalParent`: стабильная сортировка по `start`, тот же pop/parent по rank и end, что был в `computeParentIDsInterval`.
- `computeParentIDsInterval` (file-mode) переведён на общую функцию; `ComputeParentIDs` для SPID с `Starting` не менялся.

### Метаданные и трекер (`internal/trc/parent_tracker.go`)

- Удалены `pendingCompleted map[int][]*TRCEvent`, `completedOnly` и порог `pendingFlushThreshold = 5000`.
- `pendingMeta map[int][]intervalRecord` хранит только минимальные метаданные событий SPID без `Starting`, имеющих `StartTime`:
  - `Start` — `eventStartTime`, `End` — `eventEndTime` (колонка 15, иначе `Start + DurationMs`);
  - события без SPID и без `StartTime` метаданных не требуют и остаются корневыми `-1/0`.
- При первом `Starting` SPID его `pendingMeta` удаляется (в file-mode префикс до первого `Starting` тоже плоский), затем SPID переходит в normal-mode.
- Введён `ParentFixup` и `Finalize() []ParentFixup`: для оставшихся completed-only SPID считается интервальное дерево по всему SPID через `computeIntervalParents`, возвращаются только исправления, отличающиеся от оптимистично записанных `-1/0` (сортированы по `EventIndex`). Мутирующий `Flush` удалён.

### Конвейер и загрузка в БД (`internal/trc/load_pipeline.go`, `parse_to_db.go`, `store.go`)

- `loadPipeline.callback` по-прежнему сразу копирует событие в батч и инкрементирует `totalEvents`; порядок батчей не изменился.
- `loadPipeline.run` после успешного `produce` вызывает `tracker.Finalize()` и сохраняет `fixups`; при ошибке разбора финализация и fixup не выполняются.
- `ParseFileToDB` после успешного `run` и до `syncSequence`/обновления сессии применяет `applyParentFixups`; ошибка UPDATE возвращается как ошибка загрузки (сессия без `file_hash`).
- `applyParentFixups`: TEMP-таблица `trc_parent_fixups` + `COPY` исправлений + один `UPDATE trc_events ... FROM trc_parent_fixups` в одной транзакции (`ON COMMIT DROP`), проверка `RowsAffected == len(fixups)`, откат при ошибке. Добавлен seam `applyParentFixupsFn` для тестов.
- В `loadPhases` добавлены `fixupNs`/`fixupRows` и поля строки фаз `fixup=%dms fixup_rows=%d`; лог фаз пишется после fixup (и на ветках ошибок).
- `ParserVersion` инкрементирован 1 → 2.
- Обновлены устаревшие комментарии в `load_pipeline.go`, `parse_to_db.go`, `parent_tracker.go`, `store.go`.

## Тесты

- `go test ./...` — pass.
- `go test -tags integration ./internal/trc ./internal/trcsvc -count=1` — pass (`trc` 110.225s, `trcsvc` 59.384s).
- Финальный повторный прогон после добавления теста ошибки fixup: `go test -tags integration ./internal/trc -count=1` — pass (101.852s); целевой `TestParseFileToDB_FixupErrorReturnsErrorWithoutHash` — pass.
- Обновлены/добавлены тесты:
  - `parent_tracker_test.go`: тесты переведены с мутации после `Flush` на применение `Finalize`; сохранены сценарии normal/fallback/siblings/разные SPID/StartingAfterCompleted; добавлены mixed SPID с вложенным префиксом (плоский, `pendingMeta` освобождена), отсутствие `EndTime` при `DurationMs`, отсутствие `StartTime`, плоское дерево без fixups, стабильная сортировка при равных start.
  - `load_pipeline_test.go`: ожидаемые строки фаз обновлены (`fixup`, `fixup_rows`), добавлена проверка `addFixup` и nil-guard.
  - `load_pipeline_integration_test.go`:
    - `TestParseFileToDB_MatchesComputeParentIDs` — оракул `ComputeParentIDs` (file-mode) на 300k normal + completed-only SPID 99 (вместо сломанного последовательного эталона);
    - `TestParseFileToDB_CompletedOnlyNestedParentsStored` — completed-only вложенные интервалы == file-mode;
    - `TestParseFileToDB_CompletedOnlyOverThreshold` — 6000 событий одного SPID, внешний SP:Completed приходит после первых 5000 дочерних → паритет с file-mode, все 5999 дочерних имеют родителя;
    - `TestParseFileToDB_MixedSPIDNestedPrefix` — вложенный префикс до первого Starting плоский, fixup не вызывается;
    - `TestParseFileToDB_EventsWithoutStartTime` — сохраняется `-1/0`, fixup не вызывается;
    - `TestParseFileToDB_CompletedOnlyNoEndTimeDurationFallback` — без колонки 15, `Start + DurationMs`, паритет с file-mode;
    - `TestParseFileToDB_FlatCompletedOnly_NoFixup` — плоское дерево, fixup не вызывается;
    - `TestParseFileToDB_NormalMode_NoFixup` — normal-mode, fixup не вызывается;
    - `TestParseFileToDB_FixupErrorReturnsErrorWithoutHash` — ошибка UPDATE возвращается, `file_hash IS NULL`.

### E2E CLI (задача 5.4)

Скрипт: `Tests/Temp/e2e-completed-only-parentids/main.go` (собирает свежий `CodeBase-e2e.exe`, создаёт временную БД и конфиг, генерирует completed-only трейс SPID 55 с вложенным `SP:StmtCompleted`, выполняет `trc parse`, сравнивает `trc tree <file>` и `trc tree --session`).

Результат:

```
--- trc tree <file> ---
SPID 55:
  SP:Completed exec ProcOuter (1 children)
    SP:StmtCompleted exec ProcInner
  SP:Completed exec ProcSecond
--- trc tree --session ---
SPID 55:
  SP:Completed exec ProcOuter (1 children)
    SP:StmtCompleted exec ProcInner
  SP:Completed exec ProcSecond
E2E OK: trc tree --session == trc tree <file> для completed-only трейса
```

## Замеры производительности (задача 5.5)

Скрипт: `Tests/Temp/perf-completed-only-parentids/main.go`.
Синтетический completed-only трейс: 1 300 000 событий (13 000 блоков: внешний `SP:Completed` + 99 вложенных `SP:StmtCompleted`; внешний приходит в потоке последним, то есть fixup обновляет 1 287 000 строк — 99% строк, худший случай). Файл: `Tests/Temp/perf-completed-only-parentids/completed-only-1.3m.trc` (70 201 427 байт).

### Синтетический completed-only 1.3M

```
trc: load phases header=32ms first_event=0ms decode=891ms serialize=727ms copy=18025ms
    fixup=22143ms fixup_rows=1287000 batches=26 events=1300000 pipeline=40969ms
mode=synthetic session=1 total_events=1300000 elapsed=42.234s
rows=1300000 with_parent=1287000 roots=13000 max_depth=1
```

### `Tests/big.trc` (есть Starting)

```
trc: load phases header=2432ms first_event=1ms decode=54523ms serialize=2527ms copy=53587ms
    fixup=0ms fixup_rows=0 batches=27 events=1325655 pipeline=68371ms
mode=big session=1 total_events=1325655 elapsed=1m12.146s
rows=1325655 with_parent=1315734 roots=9921
```

Fixup на `big.trc` равен 0 (все SPID с Starting), регресс по фазам не проявился.

### Выбор способа UPDATE (микробенчмарк)

Скрипт: `Tests/Temp/perf-update-strategies/main.go` (1 287 000 исправлений, временная БД):

| Способ | Время |
|---|---|
| Батчевые `UPDATE ... FROM (VALUES ...)` (первая реализация) | 59.176s |
| TEMP-таблица с PK + COPY + один `UPDATE ... FROM` | 21.112s |
| TEMP-таблица без PK + COPY + один `UPDATE ... FROM` (выбрано) | 18.268s |
| TEMP + UPDATE + drop/recreate `idx_trc_events_session_parent` в транзакции | 20.301s |
| Контрольный полный `UPDATE trc_events SET parent_id=NULL, depth=0` | 14.7–18.4s |

По замеру выбран вариант TEMP-таблица без PK + COPY + один `UPDATE ... FROM`: он в ~3.2 раза быстрее батчевых VALUES-запросов, не трогает схему и индексы (drop/recreate не дал выигрыша и оставлен вне изменений). На первой реализации синтетического замера fixup занимал 76 467 мс (общее 109 882 мс), после оптимизации — 22 143 мс (общее 40 969 мс). Полный UPDATE 1.287M строк имеет нижнюю границу ~15–18 с (сопоставимо с контрольным массовым UPDATE), поэтому для худшего случая 99% изменяемых строк fixup остаётся заметной, но предсказуемой фазой; для типовых трейсов с Starting (`Tests/big.trc`) — 0.

### Фактический размер записи метаданных

`intervalRecord` на 64-битной платформе: `idx int` (8) + `start time.Time` (24) + `end time.Time` (24) + `rank int` (8) = **64 байта**. Для 1.3M событий — ~83 МБ метаданных; пик с учётом `[]ParentFixup` (24 байта × 1.287M ≈ 31 МБ) — порядка 115 МБ. `time.Time` выбран для точного сравнения интервалов без риска переполнения `UnixNano` на FILETIME-эпохе 1601.

## Сборка

- `cmd/root.go`: `buildNumber` поднят `"1884"` → `"1886"`.
- Пересобран `CodeBase/CodeBase.exe`: `go build -o CodeBase.exe .`.
- Проверка: `.\CodeBase.exe --version` → `CodeBase 0.9.7 build 1886` (и `codebase version 0.9.7`).

## Временные скрипты и артефакты (`Tests/Temp`)

- `Tests/Temp/e2e-completed-only-parentids/main.go` — E2E CLI-проверка; рядом сгенерированы `completed-only-e2e.trc`, `codebase-e2e.toml`, `CodeBase-e2e.exe`.
- `Tests/Temp/perf-completed-only-parentids/main.go` — замер синтетического completed-only 1.3M и `Tests/big.trc`; сгенерирован `completed-only-1.3m.trc`.
- `Tests/Temp/perf-update-strategies/main.go` — микробенчмарк способов UPDATE (оставлен как обоснование выбора TEMP+COPY).

## Примечания и кандидаты на будущее

- Старые сессии остаются с плоскими родителями; `ParserVersion = 2` гарантирует создание новой сессии при повторном `trc parse` того же файла. Схема БД не менялась.
- Ошибка/обрыв между COPY и fixup оставляет сессию-обрывок без `file_hash` с оптимистичными `-1/0` (покрыто тестом ошибки fixup); удаляется штатно `trc delete`/`prune`.
- Для десятков миллионов completed-only событий метаданные (~64 Б/событие) могут стать заметными по памяти — возможный следующий шаг: компактное представление времени (микросекунды от базы) или spill метаданных; в текущем change не реализовывалось.
- Для worst-case полностью вложенных completed-only трейсов (99% строк требуют fixup) стоимость фазы UPDATE ~22 с на 1.3M строк; дальнейшая оптимизация возможна только сменой подхода (например, запись completed-only строк в TEMP-таблицу с последующим INSERT с готовыми parent_id вместо UPDATE основной таблицы) — вне scope данного change, требует отдельного замера.
