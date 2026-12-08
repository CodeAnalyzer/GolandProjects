# Code review: walk-phase-roundtrip-cleanup

Дата: 2026-12-08
Объём: рабочий дифф change (17 изменённых + 3 новых test-файла; `git diff`),
соответствие D1/D2/D3 дизайн-решениям и обновлённым дельта-спекам, отсутствие
регресса. Читайте вместе с `change-review-…` (пред-реализационное ревью) и
`implementation-report-…` (приёмка на корпусе).

## Вердикт

Реализация **соответствует плану** (D1/D2/D3) и **не обнаружено функционального
регресса**: `go build ./...`, `go vet ./...` — чисто; полный `go test ./...`
(unit) — зелёный; целевые integration-тесты (батч директив, walk-roundtrip,
include-резолв, desc-query, FTS/store) — зелёные. Приёмочные метрики в
`implementation-report` подтверждают эквивалентность данных (агрегаты
сущностей и resolved/NULL include совпали с эталоном, errors=0).

К архивации **обязательно** закрыть один спек-код-разрыв (**C1**) и привести
код к gofmt (**C2**); остальное — некритичные уточнения.

## Соответствие запланированным изменениям

| План | Реализация | Оценка |
|---|---|---|
| **D1** кеш `(dsProductID, rootDir)` + отложенная фиксация после COMMIT | `specConfigCache`/`specConfigPending`, `processFileTx` публикует pending при `err == nil`, отбрасывает при ошибке (`indexer.go:1773-1797`); `resolveSpecConfigID`: shared → pending → полный путь (`indexer_spec.go:174-200`) | ✓ (кроме FK-инвалидации — C1) |
| **D1** инвалидация по «does not exist» | `isSpecConfigError` (`indexer_spec.go:164-169`) + `invalidateSpecConfigPending` по `used`-ключам | ✓ для change-ветки; ✗ для FK spec.md/usecase (C1) |
| **D2** единый `BackfillSearchVectors` после walk | `db_fts.go:34` (8 UPDATE `WHERE search_vector IS NULL`: 2 FTS + 6 spec); хук в `runInitPipeline` (`runner.go:142`) и `UpdateScopedStartedAt` (`runner.go:516`) | ✓ |
| **D2.2** удаление pre-walk `BackfillAPIContractSearchVectors` | оба вызова (`runner.go:97`, `runner.go:249`) удалены; метод поглощён | ✓ (двойной скан исключён) |
| **D2.3** `UpdateSpecConfig` сбрасывает вектор | `search_vector = NULL` в UPDATE (`db_insert_spec.go:430+`) | ✓ |
| **D3** батч `unnest` + multimap `(path,line)` | `BatchInsertIncludeDirectives` (`db_include_resolution.go:32`), `saveIncludeDirectives` (`indexer.go:2010`) с очередью id на ключ; guard рассинхрона длин и числа RETURNING | ✓ |
| **D3** 5 пайплайнов (SQL/H/PAS/SMF/TPR) одним батчем; PAS до раннего выхода | `parseSQLLikeFile`, `parseHFile`, `parsePASFile`, `parseSMFFile`, `parseTPRFile` переведены; старый `saveIncludeDirective` удалён (grep чист) | ✓ |
| Схема БД без bump `CurrentSchemaVersion` | DDL не менялся (только комментарий `db_schema.go:139-141`) | ✓ |

Дополнительно проверено: `pq.Array([]int32)` поддерживается используемым
`lib/pq v1.10.9` (`array.go:42`); батч идёт через `boundTx` файловой транзакции
(`db_tx.go:91-166`), т.е. откат файла снимает весь пакет.

## Замечания

### C1. [Medium] FK-инвалидация кеша spec-конфига заявлена, но не реализована

`isSpecConfigError` (`indexer_spec.go:164-169`) признаёт только текст
«spec_config … does not exist». FK-нарушение вставки спек-сущности по
протухшему `spec_config_id` даёт ошибку вида
`pq: insert or update on table "spec_capabilities" violates foreign key
constraint "…spec_config_id_fkey"` — без «does not exist», т.е. **не
распознаётся**. Ветки `parseSpecMD`/`parseUsecaseMD` существование конфига не
проверяют (в отличие от `resolveChangeID`/`UpsertSpecChange`, где текст
«does not exist» формируется явно, `db_upsert_spec.go:91`), поэтому при
внешнем удалении конфига в середине прогона кеш не инвалидируется и все
последующие spec.md/usecase этого корня падают.

Это расходится с артефактами change, которые требуют FK-ветку:
дельта `openspec-parsing` (требование и сценарий «Конфигурация удалена в
середине прогона … (spec.md, usecase или change)»), `design.md` D1
(«FK-нарушение … и явную „does not exist“»), `tasks.md` 1.3, а также с
утверждением `implementation-report` («isSpecConfigError: „does not exist“ +
FK-ветки»). Реально покрыта только change-ветка.

Практический риск низкий (write-путь один, MCP read-only; отравление кеша
откатом создателя закрыто отложенной фиксацией), но архивировать спеку,
которую код не выполняет для 2 из 3 веток, нельзя.

**Действие (согласен, обязательно до archive):** расширить распознавание —
по `*pq.Error` с кодом `23503` и именем constraint, содержащим `spec_config`
(надёжнее подстроки), либо синхронно сузить формулировку спеки/design/tasks
до реально реализованного («does not exist» + отложенная фиксация) и убрать
FK из сценария. Добавить тест на FK-кейс.

### C2. [Low] Нарушен gofmt; в `cmd/root.go` внесён BOM

`gofmt -l` отмечает два файла:
- `internal/indexer/indexer.go` — регресс отступов в `parseHFile`
  (блок `if len(procBatch) > 0` потерял один уровень, `indexer.go:649-656`)
  и выравнивание полей в клоне `processFileTx` (`indexer.go:1781-1786`).
  Семантика не изменилась (ветка `err != nil` и `stats.Procedures += …`
  остаются внутри блока) — подтверждено компиляцией и тестами, но код
  не отформатирован.
- `cmd/root.go` — добавлен UTF-8 BOM (`-package cmd` → `+﻿package cmd`).
  Go компилирует BOM, но `gofmt`/линтеры его помечают; это побочный эффект
  PowerShell-редактирования (предупреждение в AGENTS.md).

**Действие (согласен):** выполнить `gofmt -w` для `indexer.go` и убрать BOM в
`cmd/root.go` (пересохранить в UTF-8 без BOM), повторно проверить
`gofmt -l ./...` — пусто.

### C3. [Low] Тестовый разрыв по задачам 3.1/3.2 (маппинг дублей на уровне indexer)

`TestBatchInsertIncludeDirectives` (`db_include_resolution_integration_test.go`)
проверяет, что store возвращает отдельные id для дубля `(path, 1)`, но нет
indexer-уровневого теста, что `saveIncludeDirectives` раздаёт **обе** директивы
с собственными `DirectiveID` и обе резолвятся. `save_include_directives_test.go`
покрывает только пустой срез (задача 3.2 заявляла и непустый кейс «1 обращение»).
Маппинг-логика простая, риск низкий, но заявленная верификация не полностью
соответствует файлам.

**Действие (согласен, желательно):** добавить integration-кейс: SMF-подобный
файл с повторным `(path, 1)` → обе строки в `include_directives`, оба
`resolved_file_id` заполнены.

### C4. [Low] Неточности документации/отчёта

- `proposal.md` Impact указывает `db_upsert_spec.go` для «сброса вектора в
  `UpdateSpecConfig`», но метод находится в `db_insert_spec.go:430`.
- `tasks.md` 5.2 сверяет с эталоном `INSERT include_directives 327 631`, тогда
  как измеренный baseline в отчёте — 308 993 (объяснено FP-фиксом C5 прошлого
  change); стоит привести числа к одному эталону.
- `implementation-report` повторяет неверное утверждение о FK-ветках
  `isSpecConfigError` (см. C1).

**Действие (согласен):** поправить ссылки/числа.

### C5. [Info] Отклонение advisory от прогноза — принято

Факт: 20 832 вызова `pg_advisory_xact_lock` против оценки proposal «10–15k».
Остаток — container/upsert-локи (`GetOrCreateSpecCapabilityContainer`/
`UpsertSpec*`), выведенные в Non-Goals; среднее время −53%, конвой рассосался,
требование спеки (число разрешений по числу уникальных ключей) выполнено.
Замечание не является дефектом; зафиксировать расхождение прогноза в отчёте
(уже сделано).

### C6. [Info] Осознанные изменения поведения (не регресс)

- Сбой `BackfillSearchVectors` теперь прерывает прогон (fail-fast), тогда как
  ошибка per-file `Ensure*` ранее помечала файл и продолжала. Для
  единственного прохода это оправдано, но в design Risks не зафиксировано —
  стоит добавить одну строку.
- После сбоя прогона закоммиченные строки остаются без векторов до следующего
  прогона (раньше pre-walk успевал залечить хвосты `api_contracts`); next-прогон
  идемпотентно завершает — соответствует D2.2.

## Что проверено и возражений нет

- Транзакционность D3: батч в `boundTx`, откат файла удаляет пакет; пустой
  срез — без обращения; кратность дублей `(path,line)` сохранена (guard
  `len(inserted) == len(includePaths)`).
- D1: публикация только после COMMIT устранила отравление кеша откатом
  создателя (F2 пред-ревью); `used`-ключи инвалидируются по «does not exist»;
  конкурентные publish/invalidate/lookup под мьютексом (юнит-тест).
- D2: `WHERE search_vector IS NULL` + сброс вектора в
  `UpdateSpecConfig`/upsert спек дают пересчёт изменённых строк; пост-обработка
  от векторов не зависит (search_vector используется только в query-слое).
- Удаление `Ensure*`/`BackfillAPIContractSearchVectors` не оставило живых
  ссылок (grep по коду чист; остались только исторические документы/archive).
- Независимо выполнено: `go build ./...`, `go vet ./...`, `go test ./...`
  (все пакеты ok), integration: `TestBatchInsertIncludeDirectives`,
  `TestWalkRoundtrip_*`, `*Include*`, `TestSearchDescriptions*`,
  `TestBackfillSearchVectors*` — зелёные.

## Сводка приоритетов

| ID | Severity | Статус | Блокирует archive |
|----|----------|--------|-------------------|
| C1 | Medium | исправлено (FK-ветка + тесты) | нет |
| C2 | Low | исправлено (gofmt, BOM убран) | нет |
| C3 | Low | исправлено (тест добавлен) | нет |
| C4 | Low | исправлено (ссылки/числа) | нет |
| C5 | Info | принято (без правок) | нет |
| C6 | Info | зафиксировано в Risks | нет |

Итог: change реализован в соответствии с design, приёмка на корпусе
подтверждает отсутствие регресса; после закрытия C1 (и gofmt/BOM — C2) готов
к архивации.

## Резолюция замечаний (агент, 2026-12-08)

Все замечания приняты; отклонённых нет.

| ID | Как исправлено |
|----|----------------|
| C1 | `isSpecConfigError` (`indexer_spec.go`) дополнен FK-веткой: `errors.As` по `*pq.Error` с кодом `23503` и constraint, содержащим `spec_config`. Юнит-кейсы в `TestIsSpecConfigError`: FK capability/usecase, обёрнутая ошибка, не-spec FK, не-23503. Интеграционный кейс — шаг 5 `TestWalkRoundtrip_SpecConfigCachePendingTx`: конфиг опубликован в кеш → удалён в БД → `BatchInsertSpecCapabilities` по протухшему id → ошибка распознана `isSpecConfigError`. Спека/design/tasks не менялись — код приведён к ним. |
| C2 | `gofmt -w internal/indexer/indexer.go` (отступы блока `procBatch`, выравнивание полей клона в `processFileTx`); BOM убран из `cmd/root.go` побайтово (UTF-8 без BOM, buildNumber 1749 сохранён). `gofmt -l` по всем изменённым файлам пуст. |
| C3 | Новый `TestIncludeResolution_DuplicateDirectiveBatch` (`indexer_include_resolution_integration_test.go`): две директивы `(common.h, 1)` → 2 строки с разными id, 2 pending-ссылки с разными DirectiveID, после пост-обработки обе `resolved_file_id` заполнены. |
| C4 | `proposal.md` Impact: `UpdateSpecConfig` — `db_insert_spec.go`; сброс вектора в upsert спек — `db_upsert_spec.go`. `tasks.md` 5.2: числа приведены к измеренному baseline (308 993 include; 231 157 FTS-вызовов; advisory 27 857). `implementation-report`: формулировка FK-ветки уточнена (код 23503, constraint `spec_*_spec_config_id_fkey`). |
| C5 | Правок кода не требует; расхождение прогноза advisory зафиксировано в `implementation-report` (раздел «Отклонения и наблюдения»). |
| C6 | В `design.md` Risks добавлен пункт «Fail-fast глобального бэкфилла вместо per-file логов» (оправданность, лечение повторным идемпотентным прогоном). |

Повторная верификация после правок: `go build ./...` — ok; `go vet
./internal/indexer/ ./cmd/` — ok; `go test ./internal/indexer/` — ok;
`go test -tags integration ./internal/indexer/ -count=1` — ok (156 s),
включая оба новых кейса (FK и дубли директив).
