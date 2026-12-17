# Ревью кода: `reduce-incremental-update-dead-tuples`

Дата: 16.12.2026
Объём: `implementation-report-reduce-incremental-update-dead-tuples.md`, дифф рабочей копии (`git diff`), новые файлы кода/тестов, сверка с артефактами change (5 дельт, design, tasks). Интеграционные тесты с БД ревьюером не перезапускались (ориентир — отчёт и новые integration-тесты в коде); unit-пакет, сборка и vet перепроверены.

## Итог

**Изменение реализовано в соответствии с change, регресса не обнаружено. Рекомендуется к приятию после устранения двух нестыковок контракта `health` (C1, C2) и мелких правок (C3–C6).** Блокеров нет.

Проверено ревьюером: `go build ./...`, `go vet ./...`, `go test ./...` — зелёные; `openspec validate --all` ранее — 43/43.

## Соответствие change

- Схема: `CurrentSchemaVersion` v12→v13, три идемпотентных `ALTER TABLE scan_runs ADD COLUMN IF NOT EXISTS` (`db_schema.go:13,48-55`), колонки в `UpdateScanRun` (через `ScanRunTotals`), оба вызова обновлены (`runner.go:202`, `copy_integration_test.go:121`). Порядок параметров SQL ($1–$10) и аргументов совпадает.
- VACUUM: `db_vacuum.go`, `relations` исключена из `analyzeCodebaseTablesList` (`db_analyze.go`), шаг после ANALYZE в `finalizeRun` (`runner.go:221-225`), отмена — пропуск, ошибка — warning без изменения статуса/счётчиков, `VacuumMs` и деталь `vacuum`, подпись `formatPipelineTimings` `(scan run, ANALYZE, VACUUM)`.
- Hash-skip: общий предикат delete/count/stream (`db_lookup_spec_mentions.go:70-73`), ранний выход при `len(mentions)==0` убран, пустое derived при `n_db > 0` → удаление, при совпадении — заметка под-стадии `references_code unchanged (N rows)` (`indexer_postprocess_spec.go:60-80`). XOR-хеш по канонической строке пяти колонок, обе стороны в Go — соответствует D3.
- `health`: `health_storage.go` (секции `Storage`/`StatsEpoch`, статус warning ≥ 80 %, ошибка секции не меняет readiness), `GetChurnTableStorageStats` (reloptions, три случая неопределённого порога, `deadPct`, `thresholdFillPct`), `GetStatsEpoch` (ветка checkpointer/bgwriter выбрана в Go чистой `statsResetQuery`, окно 5 с), CLI DTO `healthResponse` + текст + `--json`, MCP отдаёт `HealthResult` (описание обновлено).
- init/update: `runInitPipeline` выставляет `stats.FilesAdded = stats.FilesIndexed` до финализации (`runner.go:163-169`), update пишет счётчики из коллектора; оба сценария покрыты `runner_scan_run_outcome_integration_test.go`.
- Документация и build: `cmd/root.go` 1769, `AGENTS.md`, `README.md`, `postgres-tuning-recommendations.md` обновлены.
- Принятые отклонения от плана (разумные): вместо проверки `pg_stat_statements` в integration-тесте идемпотентность проверяется неизменностью `xmin` при изолированном вызове постпроцессора — детерминированнее; формулировки про `n_live_tup`/`reltuples` уточнены по итогам Work (остатки — см. C3); попутный фикс `keptTables` (`lsa_retrain_jobs`) корректен — `db_reset.go` эту таблицу не усекает.

## Замечания

### C1 (среднее). `dead_pct`: единица измерения в спеке/design/README не совпадает с кодом

Код возвращает **проценты**: `deadPct = dead / (live + dead) * 100` (`db_health_stats.go:146`), тесты и Work-отчёт ожидают `13.9`, `0.12 %`. Спека (`specs/infrastructure/encoding-cli/spec.md:9,38`), design D4 (`design.md:78`) и README (`README.md:380`) задают формулу `dead / (live + dead)` без `× 100` (и там же «одна формула в коде, спеке и выводе»). Для machine-readable контракта это расхождение в 100 раз.
**Рекомендация:** в спеке/design/README привести формулу к `dead / (live + dead) × 100` (аналогично `threshold_fill_pct`).

### C2 (среднее). Контракт секций `health` при ошибке запроса

Спека: «при ошибке запроса секции она заменяется объектом с полем `error`». Фактически:
- `StorageSection` при ошибке отдаёт `{"status":"ok","error":"..."}` (`health_storage.go:36-41`) — статус `ok` при ошибке вводит в заблуждение;
- `StatsEpochSection` (`health_storage.go:28-31`, `db_health_stats.go:162-166`) и CLI-зеркало `healthStatsEpoch` (`cmd/health.go:45-51`) при ошибке сериализуют нулевые значения: `"server_started_at":"0001-01-01T00:00:00Z"`, `"unclean_restart":false` плюс `error`. Потребитель JSON/MCP видит фиктивную эпоху.
Тесты (`cmd/health_test.go:106-110`) проверяют только наличие `error`, отсутствие мусорных полей не проверяется.
**Рекомендация:** при ошибке отдавать только `error` (например, `Status`/`ServerStartedAt` — указателем или `omitempty`/отдельная ветка `MarshalJSON`), и добавить проверку JSON-контракта на отсутствие нулевых полей.

### C3 (низкое). Устаревшие комментарии/документация о семантике VACUUM

По итогам проверки на Work (п. 2 отчёта, design Context) исправлена семантика «`n_live_tup` точно / ANALYZE завышал на 11 %», но остались противоречащие места:
- `internal/store/db_vacuum.go:24-26`: «обновляет статистику … после фактического подсчёта VACUUM (n_live_tup точно; reltuples — с точностью real)» — при пропуске all-visible страниц `n_live_tup` — оценка `vac_estimate_reltuples`;
- `Modifications/postgres-tuning-recommendations.md:87-88`: «а заодно даёт `reltuples` от фактического подсчёта — оценка ANALYZE была завышена на 11 %» — противоречит разделу 9 того же файла (`:212-218`) и design Context.
Также в `design.md:20` (Goals) осталось «имеет `reltuples` от фактического подсчёта».
**Рекомендация:** синхронизировать формулировки с design Context/разделом 9.

### C4 (низкое). `specRelationKey`: комментарий про отсутствие аллокаций не соответствует коду

`indexer_postprocess_spec.go:133-147`: `make([]byte, …)` + `string(b)` — две аллокации на каждое ребро (~2 млн на прогон FA), а комментарий `:147` утверждает «inline — без аллокаций на миллион строк». Функционально корректно, но либо поправить комментарий, либо считать FNV-1a непосредственно по байтам без промежуточной строки (как `fnv1a64` по частям).

### C5 (низкое, тест). Строгий ноль `n_dead_tup` в `runner_vacuum_integration_test.go`

`internal/indexer/runner_vacuum_integration_test.go:92-93`: `if nDead > 0 { t.Fatalf(… "want 0 (tolerance 0.5%%)") }` — сообщение и спека обещают допуск до 0.5 %, а проверка строгая. В `db_vacuum_integration_test.go:73` допуск реализован корректно, но этот e2e-тест может флакнуть при удерживаемой recently-dead транзакции.
**Рекомендация:** применять тот же допуск (или явно обосновать нулевой порог для изолированной БД).

### C6 (низкое, тест/детализация)

- `internal/store/db_scan_runs_outcome_integration_test.go`: сценарий спеки — «БД с маркером v12 и историей `scan_runs`», но `schema_migrations` с маркером v12 тест не создаёт (просто legacy-таблица без маркера); путь v12→v13 с маркером не отличается. Для точности сценария стоит засидить v12 в `schema_migrations`.
- `internal/store/db_health_stats.go:63`: `WHERE s.relname = ANY($1)` без фильтра по схеме — при наличии одноимённой таблицы `relations` в другой схеме вернутся лишние строки; безопаснее `AND s.schemaname = current_schema()` (или резолв по `to_regclass`). В текущей эксплуатации (public) не проявляется.
- `internal/systemsvc/health_storage_test.go:34-48` (`TestHealthSectionsJSON`) JSON не маршалит, проверяет лишь строковые поля структуры; фактический JSON-контракт покрыт в `cmd/health_test.go`, тест можно упростить/удалить.

## Что проверено и замечаний не вызвало

- Сборка/линт/unit-тесты: `go build ./...`, `go vet ./...`, `go test ./...` — зелёные (ревьюер).
- `UpdateScanRun`: поля и порядок плейсхолдеров корректны; легаси-записи получают 0 через `DEFAULT 0`.
- `VacuumChurnTables`: `ExecContext` без транзакции, обёртка ошибки, пропуск при отменённом контексте в `vacuumAfterRun`, warning не меняет `Errors`/статус.
- Hash-skip: предикат общий для delete/count/stream; пустой `mentions` → удаление при `n_db > 0`, skip при совпадении; при ошибке сравнения — счётчик ошибок и без удаления (старое множество не теряется); `SubstageNote` вызывается внутри активной под-стадии `spec-mentions`.
- `health`: warning ≥ 80 % не меняет readiness; ошибки секций не роняют `ExecuteHealth`; `reloptions`/`autovacuum_enabled`/порог ≤ 0/`reltuples < 0` обработаны; `statsResetQuery` и `isUncleanRestart` покрыты unit-тестами; DTO CLI и `HealthResult` поимённо совпадают (`json`-теги проверены `cmd/health_test.go`).
- Документация в UTF-8, `buildNumber` 1769, MCP-описание обновлено, новых зависимостей нет.

## Реакция автора (16.12.2026)

Все замечания приняты — каждое подтверждается кодом; отклонённых нет. После правок: `go build ./...`, `go vet ./...`, `go vet -tags integration ./...`, `go test ./...` зелёные; затронутые integration-тесты (миграция v12→v13, vacuum, health-статистика, идемпотентность, hash) — зелёные; `openspec validate --strict` — valid. Бинарник пересобран: `CodeBase 0.9.6 build 1770` (пост-ревью; проверка на Work выполнялась build 1769).

| Пункт | Решение | Как исправлено |
|---|---|---|
| **C1** | Принято | Формула приведена к коду (`× 100`): дельта-спека `encoding-cli` (тело требования и сценарий «Секция storage показывает мёртвые кортежи и заполнение порога»), design D4, README (`dead_pct = dead / (live + dead) × 100`). |
| **C2** | Принято | Контракт «секция = только `error`» реализован на уровне сериализации: `MarshalJSON` для `systemsvc.StorageSection`/`StatsEpochSection` и CLI-DTO `healthStorage`/`healthStatsEpoch` — при `Error != ""` выводится ровно `{"error":"…"}` (без `status`, без нулевой эпохи и `unclean_restart`); в ошибочной ветке `storageSection` статус `error`. Спека дополнена («и только им, без фиктивных значений»), сценарий «Ошибка запроса секции не ломает health» ужесточён. Тесты проверяют точный JSON: `cmd/health_test.go` (DTO и секции внутри envelope), `systemsvc/health_storage_test.go` (теперь реально маршалит — закрывает и C6-3). |
| **C3** | Принято | Устаревшие формулировки синхронизированы с design Context/разделом 9: комментарий `VacuumChurnTables` (`db_vacuum.go`), раздел 3 рекомендаций (убрано «оценка ANALYZE была завышена на 11 %»), Goals в design («статистика строится по очищенной таблице»). |
| **C4** | Принято | Комментарий стал правдой: `Add` считает FNV-1a по частям (`fnv1a64String`/`fnv1a64Byte`/`fnv1a64Int` со стековым буфером цифр) без промежуточной строки; `specRelationKey` оставлена как эталон формы. Unit-тест закрепляет эквивалентность `Add == fnv1a64(key)` (включая нули и `MinInt64`) и `testing.AllocsPerRun == 0`. |
| **C5** | Принято | `TestFinalize_VacuumAndAnalyzeRelations` применяет допуск спеки: `n_dead_tup ≤ 0.5 % (live + dead)` вместо строгого нуля. |
| **C6-1** | Принято | `TestScanRunsOutcomeColumnsMigration` создаёт `schema_migrations` с маркером `codebase_schema_v12` до `InitSchema` (fast-path не срабатывает, полный проход DDL) и проверяет, что v12 сохраняется рядом с v13. |
| **C6-2** | Принято | `GetChurnTableStorageStats`: `AND s.schemaname = current_schema()`. |
| **C6-3** | Принято | `TestHealthSectionsJSON` переписан: маршалит `HealthResult`, проверяет обычную форму обеих секций, пропуск полей неопределённого порога и точный `{"error":"boom"}`. |
