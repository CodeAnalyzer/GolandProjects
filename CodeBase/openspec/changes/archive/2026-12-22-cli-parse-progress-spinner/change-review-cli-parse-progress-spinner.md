# Ревью change `cli-parse-progress-spinner` (артефакты до реализации)

Дата: 2026-12-22. Ревью артефактов change и кода, на который опирается план. Код на момент ревью не изменялся (tasks пусты, все чек-боксы не отмечены).

## Вердикт

**Готов к реализации после правки артефактов по замечаниям R1–R3.** Ключевые решения design (pull-модель sink, отрисовка в `cmd`, ASCII-строки, подавление при `--json`/не-терминале, аддитивность) подтверждены кодом и внутренне согласованы. Замечания — в дельта-спеках и в одном решении D8; кодовых блокеров нет.

## Что проверено

- Артефакты: `proposal.md`, `design.md`, `tasks.md`, 4 дельта-спеки, `.openspec.yaml`.
- Первоисточник: `Modifications/cli-parse-progress-spinner.md`.
- Код: `cmd/review.go` (reviewProgress/reviewBatchProgress, spinnerFrames), `cmd/trc.go` (runTRCParse/Delete/Prune), `cmd/rti.go`, `internal/trcsvc/{runtime,types}.go`, `internal/rtisvc/{runtime,types}.go`, `internal/trc/{load_pipeline,parse_to_db,parser,store}.go`, `internal/rti/{parser,store}.go`, `internal/util/hash.go`.
- `openspec validate cli-parse-progress-spinner --strict` — PASS. Пути дельт зеркалируют существующие `openspec/specs/{trc,rti}-analysis/{*-parsing,*-storage}/spec.md`. `Tests/TEST_CASES_{CLI,TRC,RTI}.md` существуют — задачи 6.2 приложимы.

## Подтверждено кодом (существенные опорные утверждения design)

| Утверждение | Подтверждение в коде |
|---|---|
| Образец спинера: тикер 100 мс, `\r\033[K`, идемпотентный `stop()`, общие `spinnerFrames` | `cmd/review.go:227-292` (`reviewProgress`), идемпотентность через флаг `stopped` — замена на `sync.Once` эквивалентна |
| `trcOutputJSON`/`rtiOutputJSON` — persistent-флаги | `cmd/trc.go:780`, `cmd/rti.go:716` |
| TRC-конвейер: продюсер (callback/emit) и потребитель (`write(b)` в `run`) в разных горутинах — мьютекс sink обоснован | `internal/trc/load_pipeline.go:150-220` |
| `ParseStart = h.EventsOffset` для бинарного, 0 для XML/XEL — формула `EstimatedTotal` без смещения заголовком корректна | `load_pipeline.go:287-291` (Seek на EventsOffset), ветки XML/XEL читают с 0 |
| `FindPruneSessionIDs*`, `DeleteSessionIDs` экспортированы и в TRC, и в RTI (симметрия для D8) | `trc/store.go:620,729,772`, `rti/store.go:789,946,989` |
| `PruneSessions(keepLast>0)` / `PruneSessionsOlderThan` = `FindPruneSessionIDs*` + `deleteSessionIDs` + `VACUUM ANALYZE` внутри store; `keepLast=0` — TRUNCATE | `trc/store.go:697-768`, `rti/store.go:916+` |
| `markDeleting` идемпотентен к отсутствию строки — гонка Find→Delete не фатальна | `trc/store.go:641-655` |
| `util.FileHash` — один `io.Copy`; блочное чтение с тем же SHA-256 | `internal/util/hash.go:13-24` |
| RTI: `ParseFile` = `os.ReadFile` + `decodeData` + `parseContent` (сканер строк); `SaveSession` = вставка `rti_sessions` + 6 таблиц данных + `analyzeAfterLoad` | `rti/parser.go:74-95`, `rti/store.go:55-102` |
| Offline-ветка TRC/RTI (`db == nil`) вызывает `ParseFile` без хеша | `trcsvc/runtime.go:78`, `rtisvc/runtime.go:97` |
| Reuse-попадание завершает прогресс после фазы `hash` | `executeParseDB`: хеш → `AcquireSessionByHash` → ранний возврат |
| MCP не заполняет `Progress` (nil по умолчанию) | реестр вызывает `ExecuteParse/Delete/Prune` теми же структурами |

Осознанные отклонения от первоисточника, зафиксированные в design и подтверждённые как улучшения: стадия RTI save `k/6` (служебная `rti_sessions` — до первой стадии, у первоисточника было `k/7`); `EstimatedTotal` с учётом `ParseStart` (а не `fileSize × decoded / read`); ASCII-`formatBytes` отдельно вместо переноса кириллического `humanBytes` из store (первоисточник предлагал перенос — design снял противоречие с ASCII-требованием спеки корректно).

## Замечания

### R1 [средний, design D8 + tasks 4.2/4.3] — при переносе prune в сервис теряется `VACUUM ANALYZE` и появляется второй путь prune

D8 предлагает: сервис сам получает цели (`FindPruneSessionIDs*`) и удаляет (`DeleteSessionIDs`), «сохраняя `VACUUM ANALYZE`». Но сейчас `VACUUM ANALYZE` выполняется **внутри** store-функций `PruneSessions`/`PruneSessionsOlderThan` (`trc/store.go:722,766`, `rti/store.go:925+`). При переходе в сервис:

1. VACUUM придётся выполнять из `trcsvc`/`rtisvc` прямым SQL в обход доменного store — в текущей архитектуре сервисный слой SQL не содержит;
2. появляются **два пути prune**: CLI — новый (`Find` + `DeleteSessionIDs` + VACUUM), MCP — старый (`PruneSessions` целиком). Поведение одинаково сегодня, но рассинхрон при будущих правках (багфикс в `PruneSessions` не попадёт в CLI-путь).

**Предложение:** аддитивная store-функция с callback — `trc.PruneSessionsProgress(ctx, db, keepLast, onSession func(idx, total int, id int64))` и `PruneSessionsOlderThanProgress(...)`; существующие `PruneSessions*` становятся обёртками с `onSession = nil`. VACUUM остаётся в store, путь один для CLI и MCP, сигнатуры существующих функций не меняются (принцип «store-API не меняется» сохраняется в аддитивном смысле). Альтернатива — экспорт `trc/rti.VacuumSessionTables(ctx, db)` и явный вызов из сервиса — допустима, но двойной путь prune не устраняет.

### R2 [средний, дельта trc-parsing] — в теле требования пропущена фаза `read` (XEL)

Требование «Прогресс разбора и загрузки в CLI» перечисляет фазы `hash`, `load`, `prepare`, `analyze`. Design D6 и tasks 2.2 предусматривают фазу `read` (XEL: `io.ReadAll` через countingReader до разбора), первоисточник её показывает в таблице строк. Сценарий «Интерактивный запуск» в дельте тоже её не упоминает (допустимо — сценарий про бинарный `.trc`), но перечень фаз в теле требования должен включать `read`.

**Правка:** дополнить перечисление фаз: «…`read` (чтение XEL-файла в память перед разбором)…».

### R3 [средний, дельта trc-parsing] — offline-сценарий требует фазу `hash`, которой в offline-ветке нет

Сценарий «Offline-разбор без БД показывает прогресс»: «THEN в stderr отображается строка прогресса с фазами `hash` и `load`…». Хеш вычисляется только в `executeParseDB` (reuse-проверка, `trcsvc/runtime.go:92`); offline-ветка (`db == nil`, `trcsvc/runtime.go:78`) вызывает `ParseFile`/`ParseFileProgress` без хеширования — план (tasks 2.5) этого и не предусматривает. Требование в текущей формулировке невыполнимо.

**Правка:** «…с фазами `load` (и `prepare` при пост-обработке)…» — без `hash`.

### R4 [низкий, дельта rti-parsing] — offline-режим заявлен в требовании, но не покрыт сценарием

Тело требования: «Прогресс SHALL выводиться и в offline-режиме при недоступной БД» — сценария offline в RTI-дельте нет (в TRC-дельте есть). Валидатор это пропускает (минимум один сценарий на требование есть), но поведенческая полнота хромает.

**Правка:** добавить сценарий «Offline-разбор без БД»: THEN — фазы `read`/`decode`/`parse` (без `hash` и `save`), строка затёрта, выводится предупреждение о недоступной БД.

## Ниты

- **N1 (design D8).** Противоречие внутри абзаца: «Декремент `use_count`… прогресс не показывает» vs «включая цикл `deleteOrRelease`» (в цикле по имени исход декремент/удаление заранее неизвестен). На практике безвредно (обновление sink мгновенно, кадр не успевает), но формулировку стоит уточнить: sink обновляется перед каждой итерацией; мгновенные операции завершаются до первого кадра.
- **N2 (tasks 2.1, для реализации).** `emit()` начинается с early-return при `len(p.batch) == 0` — обновление счётчиков должно выполняться до возврата (или перед отправкой), иначе финальное обновление после `Finalize()` для пустого остатка не пройдёт. Мелочь, но её стоит держать в голове при реализации.
- **N3 (proposal, Why).** «В `codebase review` и `init`/`update` уже есть однострочный прогресс (спинер + счётчики в stderr)» — индексатор печатает прогресс построчно в **stdout** (design Context фиксирует это корректно). Уточнить фразу.
- **N4 (proposal, Impact).** `internal/trc/store.go (только чтение/сервисный слой)` — при принятии R1 этот файл меняется аддитивно (новые `PruneSessions*Progress`); при отклонении — не меняется, но в `trcsvc` появится SQL. Impact стоит синхронизировать с решением по R1.

## Проверка формата OpenSpec

- `proposal.md`: `## Why` / `## What Changes` / `## Capabilities` (New: «(нет)», Modified: 4 пути совпадают с `openspec/specs/`) / `## Impact` — все секции на месте.
- `design.md`: `## Context`, `## Goals / Non-Goals`, `## Decisions` (D1–D9 с альтернативами), `## Risks / Trade-offs`, `## Migration Plan` — на месте.
- `tasks.md`: группы `## 1.–7.`, чек-боксы с критериями проверки, приёмка включает build/test/E2E/±2 %/бамп buildNumber/`openspec validate --strict` — на месте.
- Дельты: `## ADDED Requirements` (мн. ч., уровень 2) + `### Requirement` + `#### Scenario`; `SHALL`/`MUST` в телах требований; сценарии с bold GIVEN/WHEN/THEN. `openspec validate --strict` — PASS.

## Итог

Замечания R1–R3 требуют правок артефактов (design + дельта-спеки) до старта реализации; R4 и ниты — по решению. Архитектурный каркас change корректен: слои не смешиваются, MCP и JSON-контракт не затронуты, накладные расходы контролируемы (обновления на границах батчей, nil-safe sink), откат тривиален.

## Отработка замечаний (2026-12-22)

Все замечания и ниты приняты и исправлены; отклонённых пунктов нет.

- **R1 — принято.** Design D8 переписан: вместо переноса prune в сервис (`Find` + `DeleteSessionIDs` + VACUUM из сервиса) в store добавляются аддитивные `PruneSessionsProgress` / `PruneSessionsOlderThanProgress` (TRC и RTI симметрично) с callback `onSession(idx, total, id)` перед удалением каждой сессии; существующие `PruneSessions*` — обёртки с `nil`; `VACUUM ANALYZE` и TRUNCATE-ветка остаются внутри store, путь prune один для CLI и MCP, сервисный слой SQL не содержит. Обновлены: proposal What Changes и Impact, design Non-Goals/Risks, tasks — добавлена задача 4.1 (store `*Progress`-варианты + тест), 4.3/4.4 вызывают их с замыканием на sink.
- **R2 — принято.** В дельту `trc-analysis/trc-parsing` в перечень фаз добавлена `read` (чтение XEL-файла в память перед разбором: байты/размер и процент).
- **R3 — принято.** Сценарий «Offline-разбор без БД показывает прогресс» в дельте `trc-analysis/trc-parsing` исправлен: фазы `load` (и `prepare`), фаза `hash` в offline-режиме отсутствует.
- **R4 — принято.** В дельту `rti-analysis/rti-parsing` добавлен сценарий «Offline-разбор без БД показывает прогресс»: фазы `read` (и `decode` для не-UTF-8) и `parse`, без `hash` и `save`, строка затёрта, выводится предупреждение о недоступной БД.
- **N1 — принято.** Формулировка D8 уточнена: sink обновляется перед каждой итерацией цикла `deleteOrRelease` (исход декремент/удаление заранее неизвестен); при декременте без удаления данных операция мгновенная и завершается до первого кадра тикера 100 мс.
- **N2 — принято.** В D6 и task 2.1 зафиксировано: обновление продюсера в `emit` выполняется до раннего выхода при пустом батче (`len(p.batch) == 0`), чтобы финальный сброс после `Finalize()` попадал в снимок; в task 2.1 добавлен тест на этот случай.
- **N3 — принято.** В `proposal.md` (Why) уточнено: в `codebase review` — однострочный спинер со счётчиком в stderr, в `init`/`update` — построчный прогресс фаз в stdout (другая семантика).
- **N4 — принято.** Impact в `proposal.md` синхронизирован с R1: `internal/trc/store.go` и `internal/rti/store.go` меняются аддитивно (`*Progress`-варианты prune/save), `internal/rti/load_progress.go` вместо `progress.go`.

После правок: `openspec validate cli-parse-progress-spinner --strict` — PASS.
