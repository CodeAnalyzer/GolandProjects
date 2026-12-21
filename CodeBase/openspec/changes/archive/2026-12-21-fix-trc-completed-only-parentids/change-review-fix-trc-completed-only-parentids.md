# Ревью change `fix-trc-completed-only-parentids`

Дата: 21.12.2026
Объём: артефакты change (`proposal.md`, `design.md`, `tasks.md`, `.openspec.yaml`, 2 дельты) + сверка с текущим кодом (`internal/trc/load_pipeline.go`, `parent_tracker.go`, `tree.go`, `parse_to_db.go`, `store.go`, `parser_version.go`, `model.go`, `parser.go`; тесты `load_pipeline_test.go`, `load_pipeline_integration_test.go`, `parent_tracker_test.go`, `tree_test.go`, `trcsvc/runtime_integration_test.go`; `internal/store/db_schema.go`; `trcsvc/runtime.go`; `Tests/big.trc`, `Tests/Temp/completed-only-probe/main.go`; bug-report `BUG-trc-completed-only-parentids-not-stored-20261220.md`). Код change не реализовывался.

## Итог

Артефакты структурно валидны (`openspec validate fix-trc-completed-only-parentids --strict` — valid), MODIFIED-требования воспроизводят полный текст основных спек с сохранением всех прежних сценариев и корректной заменой устаревшего утверждения «без дополнительного UPDATE» (`specs/trc-analysis/trc-aggregation-tree/spec.md:393`). Диагноз дефекта подтверждён кодом: копия события попадает в батч до `Flush` (`load_pipeline.go:139-140`), `pendingFlushThreshold = 5000` режет интервальное дерево на окна (`parent_tracker.go:87-90`), file-mode считает интервалы по всему SPID (`tree.go:196-210`). Ключевое проектное решение — общий интервальный алгоритм (D3) — делает паритет доказуемым, а не эмпирическим.

**Вердикт: approve (к реализации).** Одно существенное замечание (S1 — контракт вычисления `End` в метаданных, ловушка паритета) рекомендуется внести в артефакты до старта реализации; остальные — мелкие правки формулировок, по усмотрению.

## Существенное

### S1. `End` метаданных должен вычисляться через `eventEndTime` (fallback `Start + DurationMs`) — в design/tasks это не зафиксировано

D2 задаёт состав метаданных как `EventIndex, Start, End, Rank`, D3 и задача 1.1 говорят «работающая по компактным записям (`EventIndex`, `Start`, `End`, `Rank`)», но нигде не указано, как получается `End`. В file-mode `end` вычисляется `eventEndTime(ev)` (`tree.go:150-161`): при отсутствии/невалидности колонки 15 (EndTime) — `StartTime + DurationMs`. Текущий `flushPendingCompleted` делает так же (`parent_tracker.go:154`). Если реализатор метаданных возьмёт `End` только из колонки 15 (у событий без EndTime — нулевое время), интервальный стек будет мгновенно закрывать интервалы (`top.end.Before(e.start)` при нулевом end → pop, `tree.go:292-298`), и деревья разойдутся с `ComputeParentIDs` именно на событиях без EndTime. Контрольный прогон этого не поймает: оба существующих хелпера и синтетика всегда заполняют колонки 14 и 15 (`makeCompletedEventWithTime`, `tree_test.go:338-345`; `buildSyntheticTrace`), а задачи 5.2/5.3 покрывают только «события без StartTime».

**Рекомендация:** дополнить D2/D3 явным правилом («`End` вычисляется той же `eventEndTime`: колонка 15, иначе `Start + DurationMs`»), добавить в задачу 1.2 и в интеграционные тесты 5.3 кейс completed-only SPID событиями без колонки 15 при ненулевом `DurationMs` → паритет с `ComputeParentIDs`.

## Мелкие замечания

### N1. Сценарий «Fallback для Completed-only SPID при стриминг-парсинге» противоречит новому контракту `Process`

Дельта `trc-aggregation-tree` (`specs/trc-analysis/trc-aggregation-tree/spec.md`, сценарий на строках 24–29) и воспроизведённая основная спека оставляют формулировку «WHEN `IncrementalParentTracker` обрабатывает события последовательно / THEN `SP:StmtCompleted` получает `ParentID` = ID `SP:Completed`». По новому контракту (D4, задачи 2.1–2.2) `Process` для SPID без Starting оставляет `-1/0`, а результат появляется после `Finalize()` (и в БД — после fixup-UPDATE). Рядом стоящие требования уже сформулированы в новых терминах («после успешного завершения разбора … SHALL вычислить … и обновить»), а этот сценарий — нет.

**Рекомендация:** переформулировать сценарий в духе «WHEN события обрабатываются трекером и выполняется финализация … THEN вычисленные ParentID/Depth совпадают с интервальным алгоритмом», как в сценарии «Более 5000 событий … паритет с file-mode».

### N2. Задача 3.3 не учитывает существующий точный ассерт строки фаз

`load_pipeline_test.go:40` (`TestLoadPhases_FormatWithCopy`) проверяет точную строку `header=%dms first_event=%dms …`. Добавление `fixup`/`fixup_rows` в `loadPhases.format` (`load_pipeline.go:82`) сломает этот тест.

**Рекомендация:** дополнить задачу 3.3 явным пунктом «обновить ожидаемую строку в `TestLoadPhases_FormatWithCopy`», чтобы правка не выглядела побочной.

### N3. `big.trc` без пути

D8 и задача 5.5 ссылаются на `big.trc` без расположения; в репозитории файла с таким именем в `Modifications/` нет — реальный файл лежит в `Tests/big.trc` (1 457 435 367 байт, 1 325 655 событий, использовался в `speedup-session-load`).

**Рекомендация:** указать путь `Tests/big.trc` в задаче 5.5 (и D8), чтобы прогон был воспроизводим.

### N4. Пиковая память финализации и оценка по `time.Time`

`Finalize() []ParentFixup` возвращает все исправления сразу, при этом метаданные всех completed-only SPID ещё удерживаются — пик ≈ 2× объёма метаданных (~80–100 МБ на 1.3M при оценке D2). Оценка «~80 МБ с `time.Time`» сама по себе близка к реальности (24 Б `time.Time` + поля ≈ 36–40 Б/событие ≈ 50 МБ на 1.3M), т.е. разброс цифр не влияет на решение, но в отчёт реализации лучше фактический размер записи.

**Рекомендация:** не обязательно менять API — достаточно упомянуть пик в Risks; при желании — освобождать метаданные SPID по мере формирования исправлений.

### N5. Опечатка, унаследованная в дельту

Дельта `trc-parsing`, сценарий «ParseFileToDB при доступной БД»: «события парсятся streaming-режиме» (пропущено «в») — скопировано из основной спеки. Так как требование всё равно MODIFIED, стоит поправить.

## Проверенные факты (сверка артефактов с кодом)

| Утверждение артефактов | Проверка | Итог |
|---|---|---|
| Копия `*ev` в батч до досчёта родителя | `load_pipeline.go:139-140` (`Process` → `append(p.batch, *ev)`) | ✔ |
| `pendingCompleted map[int][]*TRCEvent`, порог 5000 | `parent_tracker.go:31`, `:87-90` | ✔ |
| `Flush` только при успешном `produce` | `load_pipeline.go:185-190` | ✔ (совпадает с планом D4 для финализации) |
| file-mode: интервальный fallback по всему SPID, префикс mixed-SPID до первого Starting — плоский | `tree.go:196-210` (hasStarting по всему SPID), `:214-245` (стек: префикс при пустом стеке → `-1/0`) | ✔ |
| Дублирование интервального алгоритма в двух местах | `computeParentIDsInterval` (`tree.go:253-327`) и `flushPendingCompleted` (`parent_tracker.go:135-215`) — идентичная логика pop/parent | ✔ (D3 обоснован) |
| Явные id `baseID + EventIndex`, `parent_id = baseID + ParentID` | `store.go:158-189`, `getBaseID` `:220`, отдельной колонки `event_index` нет → UPDATE по `id` возможен | ✔ |
| Порядок в `ParseFileToDB`: fixup до `syncSequence`/обновления сессии достижим, `SetSessionHash` — выше по стеку | `parse_to_db.go:124-156`; `trcsvc/runtime.go:115-124` | ✔ |
| `ParserVersion = 1`, ключ reuse `(file_hash, parser_version)` | `parser_version.go:11`; `store.go:426-442` (`AcquireSessionByHash`), unique index `db_schema.go:740` | ✔ |
| Тест reuse при смене версии парсера уже существует | `trcsvc/runtime_integration_test.go:226` (`TestExecuteParse_NewSessionForDifferentParserVersion_TRC`) | ✔ (задача 4.1 опирается на него) |
| `trc_events` UNLOGGED (схема v15), `parent_id` индексирован | `db_schema.go:755-787`, `:1263` (`idx_trc_events_session_parent`), `CurrentSchemaVersion = codebase_schema_v15` | ✔ |
| Существующий оракул `PipelineEquivalentToSequential` сломан так же, как конвейер (копия до `Flush`) | `load_pipeline_integration_test.go:133-150` — sequential-эталон копирует `*ev` до `tracker.Flush()` | ✔ (D8 верен, задача 5.2 корректна) |
| Упомянутые тесты конвейера существуют | `load_pipeline_test.go:66/116/177` (`BatchesInOrder`, `WriteErrorStopsProducer`, `ProduceErrorKeepsWrittenBatches`) | ✔ |
| `big.trc` с Starting, ~1.3M событий | `Tests/big.trc`, 1 457 435 367 байт; 1 325 655 событий (bug-report `BUG-trc-delete-partial-session-mcp-timeout-20261220.md`) | ✔ (но путь не указан, N3) |
| Предостережение D2 о FILETIME/UnixNano | `model.go:127-136` (`SystemTime.ToTime`, UTC, ok=false при Year==0); диапазон int64 UnixNano — 1678–2262, год 1601 вне его | ✔ |
| Ссылка `parseEventsStreamingCB (parser.go:190-265)` | фактические строки `parser.go:190-265` | ✔ |
| Модифицируемые требования существуют в основных спеках, имена совпадают | `trc-parsing:130` («Streaming-парсинг с callback и ParseFileToDB»), `trc-aggregation-tree:259/285/350` | ✔ |
| Зонд воспроизведения | `Tests/Temp/completed-only-probe/main.go` существует | ✔ |

## Замечания без правок (зафиксировано)

- Альтернативы A/B/C в D1 корректно отклонены и соответствуют разделу Suggested Fix bug-report'а; выбранный вариант — оптимистичная запись + UPDATE только для completed-only SPID — действительно отличается от «чистого C» (который обновлял бы и normal-mode события) объёмом UPDATE, формулировку можно чуть точнее, но противоречия нет.
- Поведение при ошибке fixup (сессия-обрывок без `file_hash`, удаляется `trc delete`/`prune`) согласуется с существующей семантикой обрывков (`trc-storage` spec, Risks design) — дополнительных дельт не требует; поведение reuse при смене `ParserVersion` уже покрыто требованием `trc-storage` «после инкремента версии парсера повторный парсинг создаёт новую сессию».
- Скрытая видимость сессии во время fixup (промежуточные плоские строки) уже отражена в Risks; изменение форматов CLI/MCP не требуется (`LoadEvents` возвращает `parent_id`/`depth` из БД как есть, `store.go:681-683`).

## Сверка с архивным change `2026-09-04-fix-trc-streaming-parent-id`

Архивная доработка ввела явные `id = baseID + EventIndex` при COPY IN и удалила post-insert маппинг `MapParentIDs` (Go round-trip на 1.3M строк занял 52 минуты). Текущий change строится поверх неё корректно: модифицируется то же требование «Маппинг parent_id из offset в реальный id при сохранении в БД», дельта воспроизводит его актуальный текст (проверено по основной спеке) и разрешает UPDATE только для completed-only SPID — то, ради чего 52-минутный общий UPDATE был отвергнут, не возвращается. Прецедент 52 минут на 1.3M строк усиливает значимость измерения стоимости fixup в задаче 5.5: батчевый UPDATE без Go round-trip по подмножеству строк должен быть существенно дешевле, но это следует подтвердить замером, а не предположением (в Risks это учтено).

## Вердикт

**Approve — к реализации.** Рекомендуется до старта внести S1 (правка design D2/D3 + задач 1.2/5.3: контракт `End` через `eventEndTime` и тест-кейс без колонки 15) и, по усмотрению, N1–N5. Блокирующих проблем нет: паритет алгоритма строится на общем коде, ключи UPDATE (`id = baseID + EventIndex`) однозначны, bump `ParserVersion` корректно разведёт старые/новые сессии, план тестов покрывает регресс порога 5000, mixed-SPID, >5000 событий и E2E `trc tree --session` == `trc tree <file>`.

## Отработка замечаний ревью

Все замечания приняты, отклонённых нет.

| Пункт | Статус | Что исправлено |
|---|---|---|
| S1 | Принято | `design.md` D2: явное правило `End` через `eventEndTime` (колонка 15, иначе `Start + DurationMs`) и пояснение про нулевой `End`, закрывающий интервалы; D3: `Start`/`End` вычисляются одинаково в обоих режимах; `tasks.md` 1.2: проверка `End` и тест-кейс без колонки 15 при ненулевом `DurationMs`; 5.3: интеграционный кейс «события без колонки 15 (EndTime) при ненулевом `DurationMs` → паритет с `ComputeParentIDs`». |
| N1 | Принято | Дельта `trc-aggregation-tree`, сценарий «Fallback для Completed-only SPID при стриминг-парсинге»: `WHEN` переформулирован на «обрабатывает события и после завершения разбора выполняется финализация»; добавлено `AND` о совпадении вычисленных `ParentID`/`Depth` с интервальным алгоритмом `ComputeParentIDs`. |
| N2 | Принято | `tasks.md` 3.3: добавлен явный пункт «обновить ожидаемую строку в существующем `TestLoadPhases_FormatWithCopy` (`load_pipeline_test.go`)». |
| N3 | Принято | `design.md` D8 и `tasks.md` 5.5: путь `big.trc` уточнён до `Tests/big.trc`. |
| N4 | Принято | `design.md` Risks: добавлен пик памяти при `Finalize()` (~2× объёма метаданных, порядка 80–100 МБ на 1.3M при компактной записи) и возможность освобождать метаданные SPID по мере формирования исправлений; D2: оценка уточнена (~36–40 Б на запись с `time.Time`, ~50–80 МБ на 1.3M); `tasks.md` 5.5: добавить фиксацию фактического размера записи метаданных в отчёт реализации. |
| N5 | Принято | Дельта `trc-parsing`, сценарий «ParseFileToDB при доступной БД»: исправлена опечатка «парсятся в streaming-режиме». |

После правок `openspec validate fix-trc-completed-only-parentids --strict` — valid.
