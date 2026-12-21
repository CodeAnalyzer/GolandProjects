# Код-ревью change `fix-trc-completed-only-parentids`

Дата: 21.12.2026
Объём: `implementation-report-fix-trc-completed-only-parentids.md`, `tasks.md`, артефакты change (сверка учёта замечаний `change-review-*.md`), дифф `internal/trc/{tree,parent_tracker,load_pipeline,parse_to_db,store,parser_version}.go`, тесты `internal/trc/{parent_tracker,load_pipeline,load_pipeline_integration}_test.go`, `cmd/root.go`, `CodeBase.exe`; `internal/trcsvc/runtime.go` (контекст ошибок/reuse). Код и тесты change не правились.

## Итог

**Вердикт: APPROVED.** Реализация соответствует `design.md` (D1–D8) и закрывает все задачи `tasks.md` (1.1–6.1 отмечены и подтверждены кодом/тестами). Замечания предыдущего ревью учтены: S1 (`End` через `eventEndTime` + тесты без колонки 15) и N1–N5 внесены и в артефакты, и в код. Критичных дефектов, регресса и расхождений с планом не найдено; ниже — только ниты и заметки.

## Независимо проверено

| Проверка | Результат |
|---|---|
| `go build ./...`, `go vet ./internal/trc` | ok (без вывода ошибок) |
| `go test ./internal/trc -count=1` | ok (1.349s) |
| `go test -tags integration ./internal/trc -run <8 новых тестов ParseFileToDB> -v` | все 8 PASS (14.727s); в логах фаз видны `fixup=... fixup_rows=...` (напр. `fixup=105ms fixup_rows=5999` для теста порога 5000, `fixup=0ms fixup_rows=0` для mixed/без StartTime/плоского/normal) |
| `TestParseFileToDB_MatchesComputeParentIDs` (300k, оракул `ComputeParentIDs`) | ok (10.492s) |
| `TestExecuteParse_NewSessionForDifferentParserVersion_TRC` (`trcsvc`, reuse при смене версии) | ok (6.436s) |
| `openspec validate fix-trc-completed-only-parentids --strict` | valid |
| `CodeBase.exe --version` | `CodeBase 0.9.7 build 1886` (соответствует `cmd/root.go`) |
| Артефакты `Tests/Temp` из отчёта | `e2e-completed-only-parentids` (main.go, трейс, конфиг, лог, e2e-бинарь), `perf-completed-only-parentids` (main.go, `completed-only-1.3m.trc`), `perf-update-strategies/main.go` — на месте |

Полные `go test ./...` и полные интеграционные прогоны (`trc` 101–110 с, `trcsvc` ~59 с) из отчёта не перепрогонялись; выборочная проверка всех затронутых путей и заявленных в отчёте тестов прошла, противоречий с отчётом нет. `-race` не запускался (нет gcc/cgo в окружении); гонок по коду не видно: `pipe.fixups` пишется продюсером до отправки в `p.outcome` и читается в `ParseFileToDB` после `<-p.outcome` (`load_pipeline.go:203-218`), трекер и `phases` живут в одной горутине производителя/вызывающего.

## Соответствие плану и дизайну

- **D3 / 1.1:** общий `computeIntervalParents(entries []intervalRecord)` (`tree.go:262-341`), на него переведён `computeParentIDsInterval`; `ComputeParentIDs` для SPID с Starting не тронут. Семантика pop/parent/stable sort сохранена (сверено построчно с прежним кодом); `results` пишутся по `res.idx` — порядок результата не важен, `Finalize` дополнительно сортирует fixups по `EventIndex`.
- **D2 / 1.2–1.3 / S1:** `intervalRecord` — компактные `idx/start/end/rank` без `*TRCEvent`; `Start` — `eventStartTime`, `End` — `eventEndTime` (колонка 15, иначе `Start + DurationMs`); метаданные только для SPID без `Starting` и только при валидном `StartTime` (контракт в комментариях `parent_tracker.go:56-60,96-105`). Тесты на отсутствие колонки 15: юнит `TestIncrementalParentTracker_CompletedOnly_NoEndTime` и интеграционный `TestParseFileToDB_CompletedOnlyNoEndTimeDurationFallback` — оба pass.
- **D1/D4/2.1–2.3:** `pendingCompleted` и порог 5000 удалены; `Process` оставляет `-1/0` и копит `pendingMeta`; при первом `Starting` `delete(t.pendingMeta, spid)` и переход в normal mode; `Flush` удалён, `Finalize() []ParentFixup` возвращает только отличия от `-1/0`; `loadPipeline.run` вызывает `Finalize()` только при `err == nil` produce; `callback`/`totalEvents`/порядок батчей не изменились; `BatchesInOrder`/`WriteErrorStopsProducer`/`ProduceErrorKeepsWrittenBatches` pass.
- **D5/3.1–3.3:** `ParseFileToDB` применяет fixup после успешного `run` и до `syncSequence`/`UPDATE trc_sessions`/`analyzeAfterLoad`; ошибка UPDATE возвращает ошибку загрузки, `trcsvc.executeParseDB` (`runtime.go:115-118`) выходит до `SetSessionHash` — `file_hash` остаётся NULL (подтверждено `TestParseFileToDB_FixupErrorReturnsErrorWithoutHash`). `applyParentFixups`: одна транзакция, `TEMP TABLE ... ON COMMIT DROP`, `COPY` исправлений, один `UPDATE ... FROM` с `e.session_id = $1`, `RowsAffected == len(fixups)`, `defer tx.Rollback()`, `parent_id = NULL` для корня, `id = baseID + EventIndex`. `loadPhases`: `fixupNs`/`fixupRows`, строка фаз `fixup=%dms fixup_rows=%d` выводится на всех ветках (успех/ошибки/ошибка fixup); `TestLoadPhases_FormatWithCopy` обновлён.
- **D7/4.1–4.2:** `ParserVersion = 2`; reuse-тест проходит; комментарии в `load_pipeline.go`, `parse_to_db.go`, `parent_tracker.go`, `store.go` обновлены (устаревших упоминаний `Flush`/`pendingCompleted`/«идентично последовательному пути» в изменённых файлах не осталось).
- **D8/5.1–5.6:** оракул `TestParseFileToDB_MatchesComputeParentIDs` (замена сломанного sequential-эталона); тесты completed-only, >5000 (внешний родитель после 5000 дочерних — прямое воспроизведение старого порога), mixed SPID (плоский префикс, `applyParentFixupsFn` не вызван), без StartTime, без EndTime, плоское дерево, normal-mode, ошибка fixup; E2E и замеры зафиксированы в отчёте с воспроизводимыми скриптами.
- **6.1:** `buildNumber` 1884 → 1886, `CodeBase.exe` пересобран, версия подтверждена.

Замеры из отчёта внутренне согласованы: `fixup` на 1.3M completed-only — 22.1 с при 1 287 000 обновлённых строк (99% — худший случай, 26 батчей, pipeline 41.0 с); на `Tests/big.trc` (1 325 655 событий) — `fixup=0ms fixup_rows=0`; выбор TEMP+COPY без PK соответствует коду и таблице микробенчмарка. Фактический размер `intervalRecord` — 64 Б (~83 МБ метаданных + ~31 МБ fixups на 1.3M) — соответствует полям структуры.

## Ниты (не блокируют)

### I1. Устаревший комментарий в `TestIncrementalParentTracker_StartingAfterCompleted`

`parent_tracker_test.go:336` — «First event (SP:Completed) was in pending buffer, flushed with interval». Теперь механизм другой: событие сразу оптимистично `-1/0`, `pendingMeta` освобождена при первом `Starting`, фиксапов нет (результат `-1/0` совпадает, поэтому тест зелёный). Стоит поправить формулировку при следующем касании.

### I2. `TestIntervalRecords_TimeEqualityAndSorting` слабее своего комментария

Комментарий обещает «независимость результата от порядка входных записей», но тест проверяет только паритет с `ComputeParentIDs` на двух одинаковых по rank/интервалу событиях (оба корни — тривиальный случай). Полезнее кейс с равным `start`, но разными `rank`/вложенностью и/или подачей записей в другом порядке (равный start с разными rank даст родителя по стабильному порядку) — сейчас стабильность сортировки в общем коде фактически покрыта только косвенно.

### I3. Оценка памяти в `design.md` Risks не сверена с фактом

`design.md:94` всё ещё содержит «метаданные ~32 байта/событие; на 1.3M ≈ 40 МБ», далее — добавленное уточнение о пике; фактические цифры из отчёта — 64 Б/запись, ~83 МБ метаданных, пик ~115 МБ с fixups. На код не влияет, но при архивации спеки/дизайна цифру в Risks стоит привести к фактической.

### I4. `buildNumber` поднят 1884 → 1886

Пропущен 1885; если это намеренно (промежуточная сборка) — вопросов нет, если нет — поправить на 1885.

### I5. Seam `applyParentFixupsFn` — пакетная переменная

Безопасно при текущих тестах (в них нет `t.Parallel`), но если в `load_pipeline_integration_test.go` когда-либо появится параллельный тест, он получит подмену/подсчёт от соседнего. Достаточно помнить о контракте или комменте при `applyParentFixupsFn`.

### I6. Информационно: порядок при ошибке fixup

При ошибке fixup строки уже вставлены с явными `id`, `syncSequence` не выполнен (как и при ошибке COPY ранее); следующий успешный parse берёт `baseID = MAX(id)+1` и синхронизирует sequence. Соответствует Risks дизайна и прежней семантике обрывков, действий не требует.

## Заключение

Изменения целостные и минимальные, строго в границах change: общий интервальный алгоритм устраняет дублирование, оптимистичная запись + финальный TEMP+COPY+UPDATE даёт доказуемый паритет с `ComputeParentIDs` (включая mixed SPID, >5000 событий, отсутствие StartTime/EndTime) без регресса для normal-mode и `big.trc` (fixup=0). Тесты покрывают все заявленные сценарии и реально прогоняются; артефакты и сборка соответствуют отчёту. Замечаний, требующих доработки до архивации, нет (I1–I5 — по усмотрению).

## Отработка замечаний код-ревью

| Пункт | Статус | Что сделано / обоснование |
|---|---|---|
| I1 | Принято | `parent_tracker_test.go`: обновлён комментарий `TestIncrementalParentTracker_StartingAfterCompleted` (оптимистичная запись `-1/0`, освобождение `pendingMeta` при первом `Starting`, фиксапов нет); добавлена проверка `len(fixups) == 0`. |
| I2 | Принято | `parent_tracker_test.go`: `TestIntervalRecords_TimeEqualityAndSorting` переписан — проверяет равный `start` с разными rank/вложенностью (`RPC:Completed` → `SP:Completed` → `SP:StmtCompleted`) и оба порядка потока (прямой: вложенность 3 уровней; обратный: стабильная сортировка сохраняет порядок потока, все корни), сверяя `computeIntervalParents` с `ComputeParentIDs`; комментарий приведён к фактическому контракту (детерминированный tie-break, а не независимость от порядка). |
| I3 | Принято | `design.md`: D2 и Risks приведены к фактическим цифрам — `intervalRecord` 64 байта (8 + 24×2 + 8), ~83 МБ метаданных на 1.3M, пик ~115 МБ с учётом `[]ParentFixup` (~31 МБ); отмечено, что компактное представление времени (~32 Б) — возможное развитие, а `time.Time` выбран ради точности и FILETIME 1601. |
| I4 | Пропущено по указанию пользователя | `buildNumber` 1884 → 1886 — прямое указание пользователя (обоснование: несколько существенных изменений в коде); пропуск 1885 намеренный, правка не требуется. |
| I5 | Принято | `store.go`: в комментарий к `applyParentFixupsFn` добавлено предупреждение, что переменная мутабельная и без синхронизации — подменяющие её тесты (и соседние) нельзя запускать с `t.Parallel`. |
| I6 | Информационно, действий не требует | Порядок при ошибке fixup (строки вставлены с явными `id`, `syncSequence` не выполнен, следующий parse берёт `baseID = MAX(id)+1`) соответствует Risks дизайна и прежней семантике обрывков. |

После правок: `go test ./internal/trc -count=1` — pass; `openspec validate fix-trc-completed-only-parentids --strict` — valid.
