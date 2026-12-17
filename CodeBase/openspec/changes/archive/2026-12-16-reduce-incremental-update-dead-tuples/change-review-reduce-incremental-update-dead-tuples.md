# Ревью change `reduce-incremental-update-dead-tuples`

Дата: 16.12.2026
Объём: артефакты change (`proposal.md`, `design.md`, `tasks.md`, дельта-спеки) + сверка с текущим кодом и основными спеками. Код change не реализовывался.

## Итог

Артефакты структурно валидны (`openspec validate reduce-incremental-update-dead-tuples --strict` — OK), дельта-спеки корректно воспроизводят полный текст MODIFIED-требований основных спек (сверено с `infrastructure/database-schema`, `infrastructure/encoding-cli`, `indexing/openspec-parsing`, `indexing/progress-reporting`). Подход по существу обоснован измерениями, риски и альтернативы описаны.

**Вердикт: требует доработки до реализации** — есть противоречие сценария с фактическим устройством пост-обработки (блокер) и несколько пробелов, способных привести к неверным тестам/реализации.

## Блокирующее

### B1. Сценарий «Прогон без изменений не перевставляет рёбра» требует невозможного

`specs/indexing/openspec-parsing/spec.md:86-87`: «счётчик удалённых строк `relations` за прогон равен нулю, в таблице нет новых мёртвых кортежей перевставки».

Это противоречит текущему коду и самому же proposal/design (`proposal.md:3`, `design.md:7`): на каждом прогоне глобально перевставляются и другие семейства рёбер:
- `DeleteSpecDependencyRelations` (`internal/store/db_lookup_spec_deps.go:34-43`) — удаляет и пересоздаёт `depends_on_capability`, `usecase_involves`, `change_modifies` (~16 тыс. строк);
- `DeleteSubscribesToEventRelations` (`internal/indexer/runner.go:650`) — `subscribes_to_event`;
- оба идут в одном прогоне с `postProcessSpecCodeMentions` (`runner.go:657-691`).

То есть `n_tup_del`/`n_tup_ins` таблицы `relations` за no-op прогон никогда не нулевые.
**Рекомендация:** переформулировать THEN/AND сценария (и задачу 3.3(a)) в терминах `references_code`: «ни `DELETE`, ни `COPY` рёбер `references_code` от spec-сущностей не выполнялись» (проверка через `pg_stat_statements` либо изолированный вызов постпроцессора в интеграционном тесте, без общего `update`). В tasks.md 3.3(a) фраза «от перевставки» не задаёт метод измерения — уточнить.

## Существенные

### S1. Ранний выход `postProcessSpecCodeMentions` нарушает заявленный инвариант

`internal/indexer/indexer_postprocess_spec.go:27-29`: при `len(mentions) == 0` функция возвращает управление до удаления/сравнения. Если спек в дереве не осталось (все spec-файлы удалены), а в `relations` остались `references_code` (`DeleteSpecReferenceRelations` их чистил только при непустых `mentions`), — старые рёбра остаются навсегда.

Требование `specs/indexing/openspec-parsing/spec.md:7` заявляет инвариант «множество `references_code` в БД равно производному» после любого прогона. В design D3 и задаче 3.3 этот путь («производное множество пусто, а в БД непусто») не описан.
**Рекомендация:** в D3/3.3 явно предусмотреть обработку пустого `mentions` (не выходить до count/hash-проверки: при `n_db > 0` выполнить замену/удаление).

### S2. Сценарии VACUUM закрепляют семантику статистики, которой нет

`specs/infrastructure/database-schema/spec.md:28-35`:
- «`pg_stat_user_tables.n_dead_tup` для `relations` равен нулю» — по собственному же `design.md:15` `ANALYZE` перезаписывает `n_dead_tup` выборочной оценкой (30 тыс. страниц), а `VACUUM (ANALYZE)` выполняет ANALYZE после VACUUM. Строгое равенство нулю не гарантировано семантикой; для теста/приёмки нужен допуск (`n_dead_tup = 0` с оговоркой или `dead_pct` ниже порога), либо предварительная проверка на Work.
- «`pg_class.reltuples` для `relations` равно точному числу живых строк» — `reltuples` имеет тип `real` (float4, 24-битная мантисса): точное целое представимо только до 16 777 216; на Work в `relations` ~20.2 млн строк (`design.md:13`), т.е. шаг значений 2, и нечётное точное число строк в `reltuples` не представимо. Строгое равенство в интеграционном тесте (задача 2.2) будет «плавающим».
**Рекомендация:** в сценариях и задачах 2.2/2.5 задать допуск (±2 строки или относительный) и `n_dead_tup` как «≈ 0 / доля ниже порога», проверив фактическое поведение VACUUM (ANALYZE) на Work.

### S3. Расхождение спеки `health` и design D4

`specs/infrastructure/encoding-cli/spec.md:7` vs `design.md:73-75`:
- доля мёртвых: спека — «доля от живых строк», design — `dead_pct = dead / (live + dead)`. Нужна одна явная формула (в выводе — то, что реально считается).
- ошибки запросов: спека — «соответствующие поля опускаются и команда не завершается ошибкой»; design D4 и задача 4.3 — «секция заменяется полем `error`». В дельта-спеке поля `error` нет, то есть контракт JSON/MCP неполон.
- имена полей `stats_epoch` (`server_started_at`, `stats_reset`, `unclean_restart`) закреплены только в сценарии, не в теле требования — для machine-readable контракта (`--json`, MCP) стоит перечислить их в требовании.
**Рекомендация:** привести формулировки спеки и design к одному варианту (включить поле `error` и опускание полей при недоступности представления).

### S4. Задача 1.2 пропускает вызывающий код и DTO

- `UpdateScanRun` вызывается не только в `runner.go:194`, но и в `internal/store/copy_integration_test.go:121` (сборка по тегу `integration`). `go build ./... && go vet ./...` без `-tags integration` разрыв сигнатуры не поймает; нужно включить в задачу правку теста и проверку `go vet -tags integration ./...`.
- CLI `health` имеет собственный DTO `healthResponse` и ручную маппинг-функцию (`cmd/health.go:22-29, 88-103`) — недостаточно расширить `systemsvc.HealthResult`: `storage`/`stats_epoch` надо явно протянуть в `healthResponse` и текстовый вывод. В MCP (`internal/mcp/registry.go:360-362`) `HealthResult` возвращается как есть — правок почти не потребуется (задача 4.3 формулирует это корректно, но упомянуть DTO CLI в Impact стоит).

### S5. Задача 4.2: ветку `pg_stat_checkpointer`/`pg_stat_bgwriter` нельзя проверить unit-тестом

По design D4 выбор ветки — SQL-предикат `to_regclass('pg_stat_checkpointer') IS NOT NULL`. Юнит-тестом в Go это не проверяется без БД.
**Рекомендация:** либо выбирать текст запроса в Go (проверка наличия представления отдельным запросом — тогда ветка тестируется unit-тестом), либо в задаче 4.2 заменить «unit-тестом» на интеграционный тест/выделить чистую функцию выбора запроса.

### S6. Задача 1.3: не определено, как `finalizeRun` отличает init от update

`finalizeRun` (`internal/indexer/runner.go:177`) не получает режим прогона; в init `FilesAdded/FilesUpdated` не инкрементируются вовсе (инкрементируется только `FilesIndexed`), в update — инкрементируются `FilesAdded/FilesUpdated` (`runner.go:458-464`). Различить «init» и «update без добавленных файлов» по счётчикам нельзя.
**Рекомендация:** в D5/задаче 1.3 зафиксировать способ передачи режима (флаг/параметр в `finalizeRun` или заполнение `stats.FilesAdded = stats.FilesIndexed` в init-пайплайне до финализации, включая `fullRebuildCtx` → init-pipeline, `runner.go:262-264`).

## Средние и мелкие

### S7. Задача 5.2 содержит неверный адрес для «версия схемы v13»

`CodeBase/AGENTS.md` не содержит версии схемы (только правило о bump `CurrentSchemaVersion`); упоминание «build ≥ 1765 (схема БД v12)» находится в `Modifications/postgres-tuning-recommendations.md:120` (раздел 5). Задача 5.1 этот раздел не затрагивает.
**Рекомендация:** в 5.1/5.2 добавить обновление строки 120 (build ≥ 1769, схема v13), из 5.2 убрать пункт про версию в AGENTS.md (оставить build 1758→1769).

### S8. Задача 3.1: предикат и допущение о производительности

- «spec-источники» должны быть строго тем же списком `source_type IN ('spec_capability','spec_requirement','spec_scenario','spec_usecase')`, что и в `DeleteSpecReferenceRelations` (`db_lookup_spec_mentions.go:72-77`); лучше вынести общий предикат/константу, чтобы count/stream/delete не разъехались.
- «index-only count ~мс» опирается на свежую visibility map (она будет после VACUUM в конце прогона, но не гарантирована после массовых вставок до первого VACUUM); хеширование всё равно читает 5 колонок через heap (~1 млн строк). В приёмку не закладывать «мс» как контракт.

### S9. Заполнение порога autovacuum: не описан край `порог <= 0` и отключённый autovacuum

Design D4 задаёт `null` только для `reltuples < 0`. При `autovacuum_vacuum_threshold = 0` и `scale_factor = 0` (или `reltuples = 0`) порог равен нулю → деление на ноль в `threshold_fill_pct`; не оговорён и `autovacuum_enabled = false` в reloptions. Стоит явно определить (пустое заполнение/`n/a`), иначе тест/реализация разойдутся.

### S10. Мелочи консистентности артефактов

- `design.md:8` — «семь позиционных аргументов», `design.md:79` (D5) — «десять позиционных аргументов» (станет 10 после добавления трёх колонок). Привести к одной формулировке («текущие 7 → 10 после добавления колонок»).
- Сценарий `progress-reporting` «Очистка churn-таблиц видна на экране и в отчёте» (`specs/indexing/progress-reporting/spec.md:42-47`) проверяет только строку `finalizing`, не отличая VACUUM от ANALYZE; задача 2.3 требует деталь `vacuum` и `VacuumMs`. Стоит в THEN добавить деталь `vacuum` (или `VacuumMs` в статистике), иначе сценарий не отличает новый шаг от старого.
- В `Impact`/задачах не упомянут `internal/store/db_analyze_integration_test.go` (тест `TestAnalyzeCodebaseTables` проверяет только `symbols`, но при исключении `relations` комментарий/ожидания стоит перечитать) и `healthResponse` в `cmd/health.go`.

## Что проверено и замечаний не вызвало

- Обязательные секции proposal/design/tasks и формат дельт — валидно (`openspec validate --strict`).
- MODIFIED-требования воспроизводят полный текст основных спек (сверено построчно по 4 файлам), новые сценарии behavior-oriented, `SHALL`/`MUST` в теле на месте.
- Политика схемы: bump `CurrentSchemaVersion` v12→v13 и идемпотентные `ALTER TABLE ... ADD COLUMN IF NOT EXISTS` в `db_schema.go` соответствуют readonly-политике; следствие для read-only команд до первого `init`/`update` в design D5 отмечено.
- D1/D2 по VACUUM согласуются с текущей идиомой `analyzeAfterRun` (`runner.go:227-237`): warning в лог, статус не меняется, `FinalizingMs` считается по `finalizeDone` (`runner.go:203-205`), подпись — `cmd/init.go:85`.
- D3 hash-skip: сравнение счётчика + XOR-хеш по одинаковым строкам в Go, без SQL-хеша и сортировки — корректный и самовосстанавливающийся подход; отмечу лишь, что при `count` равном, но с дублями в БД различие ловится хешем (коллизия ~2⁻⁶⁴), это приемлемо.
- `VACUUM (ANALYZE) relations` через `ExecContext` без транзакции допустим; исключение `relations` из `analyzeCodebaseTablesList` (`db_analyze.go:14-29`) реализуется тривиально.
- Секции `health` информационные, механизм «не влиять на readiness» уже есть для `lsa_retrain` (`internal/systemsvc/runtime.go:21-60`); `pg_stat_user_tables ⋈ pg_class` и fallback по `to_regclass` соответствуют диапазону PG 14+.
- Задачи 2.4 (подпись `formatPipelineTimings` + тест `cmd/pipeline_timings_test.go`) и 6.1 (build 1765→1769, `cmd/root.go:29`) согласованы с кодом.

## Реакция на ревью (16.12.2026, автор change)

Все пункты приняты — каждый подтверждается кодом и/или семантикой PG; отклонённых нет. После правок: `openspec validate reduce-incremental-update-dead-tuples --strict` — OK, дельт стало 5 (добавлена `indexing/file-walking`).

| Пункт | Решение | Как исправлено |
|---|---|---|
| **B1** | Принято | `specs/indexing/openspec-parsing/spec.md`, сценарий «Прогон без изменений не перевставляет рёбра» переформулирован в терминах `references_code`: THEN — множество `references_code` от spec-сущностей не изменилось; AND — удаление и вставка рёбер `references_code` не выполнялись, остальные глобально пересобираемые семейства перевставляются как прежде и в критерий не входят; AND — заметка под-стадии. `tasks.md` 3.3(a): метод измерения — изолированный вызов постпроцессора (без общего `update`) и отсутствие в `pg_stat_statements` за вызов `DELETE … references_code` / `COPY "relations"` от spec-постпроцессора; 7.2 — та же формулировка. `design.md` D3 — явно указано, что общие счётчики `relations` критерием не являются. |
| **S1** | Принято | Ранний выход при пустых `mentions` убирается: производное множество пусто → при `n_db > 0` выполняется удаление без вставки. Правки: `openspec-parsing` — тело требования + новый сценарий «Спек не осталось — оставшиеся рёбра удаляются»; новая дельта `specs/indexing/file-walking/spec.md` («Порядок постобработки»: при отсутствии спек — удаляет оставшиеся `references_code`; сценарий «Спек в дереве отсутствует» дополнен AND); `proposal.md` — Capabilities и пункт What Changes; `design.md` — Context, D3, Risks; `tasks.md` 3.3(d). |
| **S2** | Принято | `database-schema`, сценарий «VACUUM очищает churn-таблицу после прогона»: `n_dead_tup` — допуск (≤ 0.5 % живых строк; ANALYZE в составе VACUUM даёт выборочную оценку), `reltuples` — «с точностью типа `real` (шаг 2 при ~20 млн)». `design.md`: Context (точный счётчик — `n_live_tup`, `reltuples` — `real`), D1, Risks. `tasks.md` 2.2, 2.5, 7.2 — допуски. |
| **S3** | Принято | `encoding-cli`: одна формула `dead_pct = dead / (live + dead)`; поля `storage` (`table`, `n_live_tup`, `n_dead_tup`, `dead_pct`, `autovacuum_threshold`, `threshold_fill_pct`, `last_vacuum`, `last_autovacuum`, `last_analyze`) и `stats_epoch` (`server_started_at`, `stats_reset`, `unclean_restart`) перечислены в теле требования; при ошибке запроса секция заменяется объектом с полем `error`, недоступные в версии/правах поля опускаются; новый сценарий «Ошибка запроса секции не ломает health». `design.md` D4 приведён к тем же формулировкам; `tasks.md` 4.1, 4.3. |
| **S4** | Принято | `tasks.md` 1.2: правка вызова в `copy_integration_test.go` (тег `integration`) и проверка `go vet -tags integration ./...` (также в 7.1); `tasks.md` 4.3 и `proposal.md` Impact: DTO `healthResponse` с ручным маппингом в текст и `--json`, MCP отдаёт `HealthResult` как есть; `design.md` Context, D4, D5. |
| **S5** | Принято | Выбор ветки перенесён в Go: наличие представления — отдельный запрос (`to_regclass('pg_stat_checkpointer') IS NOT NULL`), текст запроса `stats_reset` выбирает чистая функция `statsResetQuery(hasCheckpointer bool)`, покрытая unit-тестом без БД. `design.md` D4; `tasks.md` 4.2. |
| **S6** | Принято | Выбран вариант «init-пайплайн заполняет до финализации»: `runInitPipeline` (куда делегирует и `fullRebuildCtx`) выставляет `stats.FilesAdded = stats.FilesIndexed`, `FilesUpdated`/`FilesDeleted` — нули; `update` — из `statsCollector`. Вывод `init` эти поля не печатает (`cmd/init.go:208` — только `Files indexed`), изменение безопасно. `design.md` D5; `tasks.md` 1.3 (+проверка init в тесте). |
| **S7** | Принято | `tasks.md` 5.1: в разделе «Версия CodeBase» строка 120 «build ≥ 1765 (схема БД v12)» → «build ≥ 1769 (схема БД v13)»; 5.2: из пункта по `AGENTS.md` убрана версия схемы, оставлен build 1758 → 1769; `design.md` D6. |
| **S8** | Принято | Предикат (`relation_type = 'references_code' AND source_type IN (…)`) выносится в общую константу/хелпер store, используемый delete/count/stream; обещание «index-only ~мс» снято — скорость зависит от visibility map, при равенстве счётчиков всё равно читается ~1 млн строк (1–2 с). `design.md` D3; `tasks.md` 3.1. |
| **S9** | Принято | Порог не определён при `reltuples < 0`, эффективном пороге ≤ 0 или `autovacuum_enabled = false` в reloptions → поля `autovacuum_threshold`/`threshold_fill_pct` опускаются; новый сценарий «Порог не определён» в `encoding-cli`. `design.md` D4; `tasks.md` 4.1. |
| **S10** | Принято | `design.md`: «семь позиционных сейчас → десять после добавления» (Context и D5); сценарий progress-reporting «Очистка churn-таблиц видна на экране и в отчёте» дополнен THEN «деталь `vacuum` в строке `finalizing`»; Impact/задачи упоминают `db_analyze_integration_test.go` (2.1) и `healthResponse` (4.3). |
| **R1** (повторное ревью) | Принято | Тело требования «ANALYZE после индексации» в `specs/infrastructure/database-schema/spec.md`: «точным числом живых строк» → «ANALYZE в составе VACUUM идёт после фактического подсчёта VACUUM, поэтому статистика отражает живые строки, а не выборочную оценку» — согласовано со сценариями (допуск, `real`) и design. |
| **R2** (повторное ревью) | Принято | `proposal.md`: имя поля `checkpointer_stats_reset` → `stats_reset` (как в спеке и design D4); опечатка «при отсутствии представление» → «представления». |

## Повторное ревью (16.12.2026)

Проверены обновлённые артефакты (proposal, design, tasks, 5 дельт) и таблица реакции на ревью. `openspec validate --all` — 43/43 passed, включая `change/reduce-incremental-update-dead-tuples`.

**Закрыто корректно:** B1, S1, S2 (сценарии/задачи/design), S3 (формула, поля, `error`, сценарий), S4 (второй вызов `UpdateScanRun`, `go vet -tags integration`, DTO `healthResponse`), S5 (`statsResetQuery(hasCheckpointer bool)`), S6 (`runInitPipeline` выставляет `FilesAdded = FilesIndexed`), S7 (строка 120 `postgres-tuning-recommendations.md` в 5.1, AGENTS.md без версии схемы), S8 (общий предикат, снято обещание «мс»), S9 (три случая неопределённого порога + сценарий «Порог не определён»), S10 (формулировка 7→10, деталь `vacuum`, упоминания тестов/DTO). Новая дельта `indexing/file-walking` корректно воспроизводит полный текст требования «Порядок постобработки» и его сценарии.

**Остаточные мелкие правки (не блокируют реализацию):**

- **R1 (database-schema, тело требования).** `specs/infrastructure/database-schema/spec.md:13-14` всё ещё говорит: «`ANALYZE` в составе VACUUM обновляет статистику планировщика точным числом живых строк» — противоречит исправленным сценариям (`:32-34`: ANALYZE даёт выборочную оценку, `reltuples` — с точностью `real`) и `design.md:13-15` (точный счётчик — `n_live_tup`, не статистика ANALYZE). Переформулировать, например: «VACUUM возвращает фактический подсчёт живых строк (`n_live_tup`), а `reltuples` — с точностью типа `real`».
- **R2 (proposal, контракт полей).** `proposal.md:11` перечисляет поле `checkpointer_stats_reset`, тогда как спека, design и задачи закрепили `stats_reset`; там же строка 34 — опечатка «при отсутствии представление». Привести к `stats_reset` / «представления».

После правки R1/R2 change готов к реализации.
