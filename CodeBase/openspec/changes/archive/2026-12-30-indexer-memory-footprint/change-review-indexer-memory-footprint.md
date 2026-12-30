# Ревью change `indexer-memory-footprint`

Дата: 29.12.2026
Объём: артефакты change (`proposal.md`, `design.md`, `tasks.md`, три дельты) + сверка с кодом, который планируется менять (`indexer.go`, `indexer_relations.go`, `indexer_sql_pas.go`, `indexer_postprocess_*.go`, `runner.go`, `model.go`, `cmd/init.go`, тесты) и с артефактами прогонов. Код change не реализовывался.

## Итог

Артефакты структурно валидны (`openspec validate indexer-memory-footprint` — OK), мотивация и оценки опираются на реальные прогоны (A₀-артефакты и `Tests/Work_PC/full-rebuild-2026-12-29` на месте), точки изменения и ссылки на строки в основном совпадают с кодом.

**Вердикт: требует доработки до реализации** — ключ интернинга include-кандидатов в D4 даёт ложное разделение списков между PAS и SQL-хостами одного каталога (искажение резолва, блокер), плюс пробелы в жизненном цикле сэмплера (утечка горутины на ранних выходах и в тестах), неопределённая метка пика и неполный список тестов для проекции SQL-calls.

## Блокирующее

### B1. Ключ D4 `(каталог источника, нормализованный include-путь)` склеивает кандидатов разных веток

`buildIncludePathCandidates` (`internal/indexer/indexer.go:2264-2306`) ветвится по расширению **источника**: `.pas`/`.inc` → same-dir + Intf-семейство предков (≤4 уровней), прочие (SQL/H/TPR/SMF) → bare + same-dir + `<parent>/Include/<base>`, все level 0. Файлы `a.pas` и `a.sql` одного каталога с одной директивой `{$I X.inc}` дают **разные** списки кандидатов при одинаковом ключе `(dir, normalizedInclude)`: кто зарегистрировался первым, тот и определит общий слайс для обоих — резолв include изменится, что прямо нарушает «Резолв неизменен» (`specs/indexing/include-resolution/spec.md:26-30`).

**Рекомендация:** включить в `candidatesKey` класс расширения источника (`strings.ToLower(filepath.Ext(sourcePath))`, либо класс PAS/INC vs прочие); сценарий «Резолв неизменен» дополнить смешанным случаем (`.pas` и `.sql` в одном каталоге с одной директивой). Заодно: `addPendingIncludeRef` (`indexer.go:671`) не получает `sourcePath` — задача 5.1 должна явно описать смену сигнатуры (передать `path` из `saveIncludeDirectives`, `indexer.go:2246`) и правку вызова в `indexer_include_pending_test.go:23` (ожидания те же, аргумент новый).

## Существенные

### S1. Сэмплер: утечка горутины на ранних выходах и в тестах

Design D1: «при создании коллектора запускается горутина», остановка — в `finalizeRun`. Но:
- В обоих пайплайнах есть ранние возвраты до `finalizeRun`: `runner.go:96` (`CreateScanRun`), `:162` (ошибка backfill в init), `:407` (`CreateScanRun`), `:496` (ошибка загрузки состояния), `:695` (ошибка backfill в update) — каждый оставляет горутину и её тикер жить до конца процесса;
- `newStatsCollector` вызывается в ~20 местах тестов, которые `finalizeRun` не зовут (`stats_collector_test.go:15,32,40`, `progress_reporter_test.go:54,214,338`, `indexer_lsa_retrain_integration_test.go:308,376`, `indexer_postprocess_lsa_outcomes_integration_test.go:168,185,199`, `runner_cancel_spec_mentions_integration_test.go:41,68,80,99,135,139,148,160`) — автозапуск в конструкторе даст утечку в каждом тесте, а собственный goroutine-лейк-тест задачи 1.1 (`runtime.NumGoroutine` вернулся к исходному) станет флакающим/падающим от чужих коллекторов;
- `&statsCollector{}` (нулевое значение) используется напрямую (`postprocess_scope_integration_test.go:112`) — проба должна быть nil-safe.

**Рекомендация:** явный запуск/остановка (`startMemoryProbe()`/`stopMemoryProbe()`, идемпотентный `Stop`) в `runInitPipeline`/`UpdateScopedStartedAt` сразу после `newStatsCollector` рядом с `stopProgress` (`defer`), а не в конструкторе; в задачах 1.1/1.2 это закрепить. Тест утечки — с опросом `NumGoroutine` с таймаутом (не мгновенное равенство).

### S2. Метка пика не определена для пустой фазы и параллельных под-стадий

- `ScanStats.Phase` во время preparing/indexing пуст (`model.go:495`: «`""` — preparing либо indexing по Stage»), поэтому `Memory (peak): … ()` / `(<phase>[/substage])` для пика до пост-обработки и в финализации не определён (какая метка: `preparing`, `indexing`, `finalizing`?);
- под-стадии пост-обработки идут **параллельно** (комментарий `cmd/init.go:75-77`, `PostRunning []SubstageID` канонического порядка, `indexer.go:290-302`): в тик может быть активно несколько под-стадий или ни одной (между стадиями). Спека требует «называет эту под-стадию» в единственном числе — правило выбора не задано.

**Рекомендация:** в D1/задаче 1.1 зафиксировать: метка фазы выводится из `Phase`, при пустом `Phase` — из префикса `Stage` (`preparing`/`indexing`); под-стадия — первая в каноническом порядке из `PostRunning` (либо список через запятую), при пустом `PostRunning` — только фаза. Также определить вывод при незапущенной пробе (нули или `n/a`) и не держать `c.mu` во время `runtime.ReadMemStats` (и тем более не звать `Snapshot()` из `SetPhase` под `Lock` — `RWMutex` не реентерабелен, будет дедлок).

### S3. Задачи 4.1/4.2: неполный список тестов и промежуточное несобираемое состояние

- Задача 4.2 перечисляет `postprocess_scope_integration_test.go` и `indexer_helpers_test.go`, но поля `PendingSQLCallFile` (`Procedures`, `ProcedureIDs`, `Calls` с `nil`-элементами) используются в `indexer_postprocess_sql_calls_test.go:13-20,35-50,80-88`; `cloneInt64Map` проверяется в `indexer_relations_helpers_test.go:108` — его удаление ломает тест;
- 4.1 допускает «временно `//TODO`» с несобираемым пакетом; лучше объединить 4.1+4.2 в один шаг с `go build ./...`;
- `findProcedureForLine` (`indexer_sql_pas.go:809`) остаётся нужен T01-ветке (`:765`) с `[]*model.SQLProcedure` — для проекции нужен отдельный искатель (или параметризация), а не замена существующего.

### S4. Сценарий интернинга обещает меньше памяти на ссылку, чем будет

`specs/indexing/relations-postprocessing/spec.md:29`: «память на каждую дополнительную ссылку растёт не более чем на размер заголовка строки». Фактически после интернинга на каждую `PendingFragmentRef` остаются собственные слайсы (`uniqueStrings` создаёт новый слайс на фрагмент: 24 B заголовок + массив элементов по 16 B на имя) и сама структура (~64 B) — интерн убирает только дублирование **данных** строк. Также ключ — точные байты, поэтому `tContract`/`TCONTRACT` — разные экземпляры (обоснованно, ради диагностики). **Рекомендация:** переформулировать THEN/AND: «данные строки хранятся одним экземпляром; на ссылку остаются заголовок строки и элемент слайса», уточнить «одинаковые байты».

### S5. Impact/задачи не упоминают часть затрагиваемых файлов

Не указаны: `internal/indexer/runner.go` (запуск/остановка пробы, заполнение полей в `finalizeRun`), `internal/model/model.go` (`ScanStats`), `cmd/pipeline_timings_test.go`, `internal/indexer/indexer_sql_pas.go` (искатель по проекции; в Impact назван только `indexer_relations.go:315`). Также в Impact не назван `indexer_postprocess_sql_calls_test.go`/`indexer_relations_helpers_test.go` (см. S3).

## Средние и мелкие

### N1. Расхождения формулировок «после блока Stage timings» vs «после Unaccounted»

Спека progress-reporting: «в финальный отчёт, следующий за `Stage timings`», сценарий — «сразу после блока `Stage timings`»; design/задача 1.3 — строки внутри блока, после `Unaccounted` (`cmd/init.go:87`). Привести спеку к фактическому формату («в конце блока `Stage timings`, после `Unaccounted`»).

### N2. Оценка накладных расходов пробы и `bytesToMB`

- `ReadMemStats` — STW; 1 с на куче в единицы GB — единицы мс на сэмпл; за 86–120 мин (~5–7 тыс. сэмплов) это единицы–десятки секунд, а не гарантированные «≤ 0.1 %» (design Risks). Оставить как оценку и подтвердить по wall-clock базовой линии (A vs A₀: 86 мин) в отчёте приёмки, не как контракт.
- `bytesToMB` уже есть в пакете (`lsa_retrain_worker.go:50`) и возвращает `float64` без округления — уточнить тип полей (`int`?), правило округления (`math.Round`/`%.0f`) и что второй `bytesToMB` не заводится.

### N3. Опечатки и мелочи ссылок

- `design.md:24`: `indexer_relation.go:591-603` → `indexer_relations.go`; `design.md:41`: `indexer.go:219-330` — фактически `statsCollector` до `:393`;
- опечатки: «по lowercase-ключю», «горяших» (design D2), «сейс» (tasks 1.2);
- задача 1.4: «`codebase update` … с stderr, перенаправленным в файл» — отчёт печатается в stdout (`printPipelineTimings`, `cmd/update.go:124`), перенаправлять stdout (stderr — отдельно);
- задача 7.2: не определена судьба `a0-*` файлов в `Tests/Temp/memory-probe` (вход задачи 2.5; их тоже перенести в постоянный каталог или оговорить удаление);
- задачи 2.2/2.5: `a0-gomemlimit1500-meta.txt` содержит `finished exit=` (пустой код выхода) — при разборе A₀ в 2.5 зафиксировать код возврата отдельно (по stdout/логу), чтобы не принять прерванный прогон за успешный.

## Что проверено и замечаний не вызвало

- `openspec validate indexer-memory-footprint` — valid; обязательные секции proposal/design/tasks на месте, дельты в формате `## ADDED Requirements`, `SHALL`/`MUST` в теле, сценарии GIVEN/WHEN/THEN.
- D2: все `addPending*` уже держат `pendingMu` (`indexer.go:584,607,624,641,658,679`; `indexer_postprocess_pas.go:27,38`) — интерн под той же критической секцией безопасен, новой синхронизации не требует; `strings.Clone` на промахе снимает substring retention; ключ по точным байтам сохраняет диагностику (`indexer_postprocess_pas.go:90` печатает `ClassName`/`MethodName`; `FilePath` не интернится — верно, он не срез содержимого).
- D3: проекции достаточно — пост-обработка читает только `CallerName`/`CalleeName`/`LineNumber` (`indexer_relations.go:311-339`, `indexer_postprocess_sql_calls.go:71-95`), `findProcedureForLine` — `ProcName`/`LineStart`/`LineEnd` (`indexer_sql_pas.go:809-828`); `procedureIDs` получена до `addPendingSQLCalls` (`indexer_sql_pas.go:319,384`) и ключ `lower(trim(name))` совпадает с текущим lookup (`indexer_relations.go:319`, `indexer_sql_pas.go:334`); `cloneInt64Map` (`indexer.go:696`) и копии срезов уходят обоснованно.
- D4 (кроме B1): `buildIncludePathCandidates` детерминирована, уровни сохраняются, нормализация кандидатов в `addPendingIncludeRef` (`store.NormalizeLookupPath`) сохраняет поисковую семантику; сырой `IncludePath` через интерн D2 остаётся независимой копией.
- D1-якоря: коллектор создаётся в обоих пайплайнах (`runner.go:86,395`), граница индексация→пост-обработка (`runner.go:157,626`), `finalizeRun` (`runner.go:251,187,720`), `formatPipelineTimings` (`cmd/init.go:33`, вызовы `init.go:208`, `update.go:124`); `model.ScanStats` не сериализуется в JSON/MCP/`stats_snapshot` (в `store`/`mcp`/`systemsvc` ссылок нет), отчёт печатается только при успешном завершении.
- Артефакты задач 2.x/7.x существуют: `Tests/Temp/memory-probe/mem-sample.ps1` (параметры `-Label`, `-ProgressIntervalMs`, восстановление `codebase.toml` в `finally`), `a0-gomemlimit1500-*` + `a0-summary.md` (RSS-пик 1499 MB, 86 мин), `Tests/Work_PC/full-rebuild-2026-12-29/`; колонки для SQL 2.3 есть (`include_directives.resolved_file_id` — `db_schema.go:355`, `pas_methods.class_id` — `:371,1186`).
- Тесты include-резолва для 5.2 присутствуют (`indexer_include_pending_test.go`, `indexer_include_candidates_test.go`, `save_include_directives_test.go`); README действительно описывает `Stage timings` (`README.md:384-415`) — задача 7.1 по адресу.

## Отработка замечаний (исполнитель, 29.12.2026)

Все пункты сверены с кодом (model.go:495, `bytesToMB`, вызовы `findProcedureForLine`, `cloneInt64Map` в тесте, поля `PendingSQLCallFile` в тестах, ранние возвраты `runner.go`) — замечания признаны точными, **отклонённых нет**. После правок `openspec validate indexer-memory-footprint --strict` — valid.

| Пункт | Решение | Что исправлено |
|---|---|---|
| B1 | принято | D4: ключ интернинга — тройка (класс расширения источника `strings.ToLower(filepath.Ext(sourcePath))`, каталог источника, include-путь) с объяснением ветвления `buildIncludePathCandidates`; смена сигнатуры `addPendingIncludeRef(directiveID, sourcePath, includePath, candidates)`, правка вызова в `saveIncludeDirectives` (`indexer.go:2246`) и `indexer_include_pending_test.go:23`. Спека include-resolution: требование дополнено тройкой, добавлен сценарий «PAS и SQL-файлы одного каталога не делят список», «Резолв неизменен» дополнен смешанными каталогами. Задача 5.1 переписана (тесты `.pas` vs `.sql`, порядок регистрации), 5.2 дополнена `indexer_include_candidates_test.go`, `save_include_directives_test.go`. |
| S1 | принято | D1: явные `StartMemoryProbe()`/`StopMemoryProbe()` (Stop идемпотентный, nil-safe для `&statsCollector{}`), старт в обоих пайплайнах рядом с `stopProgress` (`runner.go:86-88`, `:395-397`), остановка через `defer`; автозапуск в конструкторе отклонён явно — с перечислением ранних возвратов (`runner.go:96,162,407,496,695`) и ~20 тестов без `finalizeRun`. Risks дополнен пунктом об утечке. Задача 1.1 переписана: тест утечки — опрос `NumGoroutine` с таймаутом. |
| S2 | принято | D1: метка — `Phase`, при пустом — префикс `Stage` (`preparing`/`indexing`); под-стадии — все активные из `PostRunning` в каноническом порядке через запятую, при пустом — только фаза; граница — `MarkIndexingEnd()` из пайплайна после `SetPhase(PostProcessing)`, вне блокировки; проба не берёт `c.mu` и не зовёт `Snapshot()` под `Lock`; при нулевых полях — `n/a`. Спека progress-reporting: формулировка метки; сценарий «Пик на пост-обработке — метка называет активные под-стадии»; новый сценарий «Пик во время индексации — метка по стадии прогона». Задачи 1.1–1.3 дополнены. |
| S3 | принято | Задачи 4.1+4.2 объединены в один компилируемый шаг (`go build ./...` как проверка, без «временно //TODO»); в список тестов добавлен `indexer_postprocess_sql_calls_test.go`; `cloneInt64Map` удаляется вместе с тестом (`indexer_relations_helpers_test.go:106-108`); `findProcedureForLine` (`indexer_sql_pas.go:809`) остаётся для T01-ветки (`:765`), для проекции — отдельный `findPendingProcForLine` (D3, D6, задача 4.1). |
| S4 | принято | Спека relations-postprocessing: «идентификаторы с одинаковыми байтами … одним экземпляром данных»; THEN/AND переписаны — «на каждую ссылку остаются только заголовок строки и элемент слайса имён — копии данных строки на ссылку нет», «имя с другими байтами (другой регистр) хранится отдельным экземпляром». |
| S5 | принято | Impact proposal дополнен `internal/indexer/runner.go`, `internal/model/model.go`, `cmd/pipeline_timings_test.go`, `internal/indexer/indexer_sql_pas.go` (регистрация проекции, отдельный искатель), а также тестами `indexer_postprocess_sql_calls_test.go`, `indexer_relations_helpers_test.go`, `indexer_include_pending_test.go`. |
| N1 | принято | Спека: «в конец блока `Stage timings` финального отчёта, сразу после `Unaccounted`»; сценарий приведён к формату. |
| N2 | принято | Goals: накладные расходы — «оцениваемые в доли процента и подтверждаемые по wall-clock (A против A₀) в отчёте приёмки»; Risks: оценка ≤ 0.1–0.5 %, не контракт. D1/задача 1.2: поля `int` (MiB) через существующий `bytesToMB` (`lsa_retrain_worker.go:50`, float64) с `math.Round`; второй `bytesToMB` не заводится. |
| N3 | принято | `indexer_relations.go:591-603` и `indexer_relations.go:315-319` (в D3 и задаче 4.1 тоже), `indexer.go:219-393`; опечатки «lowercase-ключу», «горячих», «кейс»; задача 1.4 — stdout (stderr отдельно); задача 7.2 — переносятся и `a0-gomemlimit1500-*` с `a0-summary.md`; задача 2.5 — код возврата по `codebase_20261229.log` (`status=success`) и `Updating completed`, meta-файл с пустым `exit=` источником не считается; самплер `mem-sample.ps1` — `$null = $p.Handle` после `Start-Process`, чтобы `exit=` заполнялся (синтаксис проверен). |
