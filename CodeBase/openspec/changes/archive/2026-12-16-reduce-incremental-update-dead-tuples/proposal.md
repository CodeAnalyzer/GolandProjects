## Why

Инкрементальный `update` производит мёртвые кортежи самостоятельно, независимо от объёма изменений: три пост-процессора глобально удаляют и перевставляют спек-рёбра на каждом прогоне, и 98.5 % этого churn'а приходится на `references_code` — **1 057 321 DELETE + INSERT, 42.5 с DB-времени и 1.25 ГБ WAL за прогон без единого изменённого файла** (Work ПК, PostgreSQL 18, прогоны 183–185 от 12–15.12.2026; `pg_stat_statements`). Пайплайн при этом выполняет только ANALYZE (решение D6 change `optimize-query-search-bottlenecks`), а дефолтный порог autovacuum для `relations` (50 + 0.2 × reltuples ≈ 4.04 млн = 3.8 прогона) означает, что между срабатываниями копятся миллионы dead-кортежей и 1–2 ГБ индексного bloat (9 ГБ индексов при 2.9 ГБ heap — 75 % таблицы). Измерение показало, что явный `VACUUM (ANALYZE) relations` на этой таблице занимает **12 секунд** — возражение D6 о непредсказуемой длительности для steady state не подтверждается.

Дополнительно: нечистый shutdown сервера (перезагрузка Windows при `WaitToKillServiceTimeout = 5000`) на PG 15+ обнуляет кумулятивную статистику — dead-счётчики таблиц вне ANALYZE-списка становятся слепы для autovacuum до их autoanalyze, а замеры `pg_stat_*` несравнимы между эпохами. Ни `health`, ни `scan_runs` сегодня не показывают ни dead %, ни заполнение порога, ни эпоху статистики, ни разбиение файлов на added/updated/deleted — из-за чего разбор проблемы занял день вместо минут.

## What Changes

- **VACUUM в финализации прогона.** После ANALYZE выполняется `VACUUM (ANALYZE) relations` (churn-таблица) вне транзакций прогона; шаг отображается фазой `finalizing` и входит в тайминг `Finalizing` (в подписи отчёта упоминается VACUUM), длительность шага доступна в статистике прогона (`VacuumMs`). Ошибка VACUUM — предупреждение в лог, статус прогона не меняется (идиома ANALYZE). `relations` выводится из ANALYZE-списка, чтобы не анализироваться дважды. Без флага конфигурации — как и ANALYZE.
- **Идемпотентная перевставка `references_code`.** Пост-процессор вычисляет канонический хеш производного множества рёбер и хеш текущего множества в БД; при совпадении DELETE и COPY не выполняются — прогон без изменений спек не пишет в `relations` рёбра `references_code`. При несовпадении — текущее поведение. Если спек в дереве не осталось, оставшиеся рёбра удаляются (сегодня пост-процессор в этом случае выходит до удаления). Хеш нигде не хранится, а вычисляется из фактического состояния БД, поэтому механизм самовосстанавливается после прерванных прогонов и TRUNCATE.
- **Наблюдаемость `health`.** Новая секция `storage`: по churn-таблицам — физический dead %, заполнение порога autovacuum (эффективные пороги с учётом per-table reloptions), `last_vacuum` / `last_autovacuum` / `last_analyze`. Секция `stats_epoch`: `server_started_at`, `stats_reset`, признак нечистого рестарта. Обе секции информационные — не влияют на exit code и общий статус; предупреждение при заполнении порога ≥ 80 %. Доступны в CLI (`--json`) и MCP `codebase_health`.
- **История прогонов.** `scan_runs` пополняется колонками `files_added`, `files_updated`, `files_deleted` (`ALTER TABLE … ADD COLUMN IF NOT EXISTS`, bump `CurrentSchemaVersion`); `UpdateScanRun` фиксирует разбиение.
- **Рекомендации по эксплуатации PostgreSQL.** Обновление `Modifications/postgres-tuning-recommendations.md`: останов службы Windows перед перезагрузкой / `WaitToKillServiceTimeout`, привязка замеров к эпохе статистики (`pg_postmaster_start_time()`), математика порога autovacuum для `relations`, baseline размера сразу после rebuild.
- **BREAKING-изменений нет.** Схемное изменение аддитивное (новые колонки с `DEFAULT 0`); применяется при следующем `init`/`update` (readonly-schema-policy).

## Capabilities

### New Capabilities

(нет)

### Modified Capabilities

- `infrastructure/database-schema`: требование «ANALYZE после индексации» — добавляется VACUUM churn-таблиц в финализации; требование «Управление scan runs» — колонки `files_added` / `files_updated` / `files_deleted`.
- `indexing/openspec-parsing`: требование «Пост-обработка — резолв упоминаний в references_code» — перевставка пропускается при совпадении производного множества с текущим; при отсутствии спек оставшиеся рёбра удаляются.
- `indexing/file-walking`: требование «Порядок постобработки» — при отсутствии индексируемых спек spec-постпроцессор удаляет оставшиеся `references_code` вместо «завершается без изменений».
- `indexing/progress-reporting`: требование «Фаза финализации и полнота учёта времени прогона» — очистка churn-таблиц как шаг фазы `finalizing`.
- `infrastructure/encoding-cli`: требование «Health checks» — секции `storage` и `stats_epoch`.

## Impact

- **Код:** `internal/store/db_analyze.go` (список ANALYZE) и новый `db_vacuum.go`; `internal/store/db_analyze_integration_test.go` (перечитать ожидания); `internal/indexer/runner.go` (`finalizeRun` / `analyzeAfterRun` → шаг vacuum; `runInitPipeline` → `FilesAdded`); `internal/model` (`ScanStats.VacuumMs`); `cmd/init.go` (`formatPipelineTimings`); `cmd/pipeline_timings_test.go`; `internal/indexer/indexer_postprocess_spec.go` (hash-skip, пустые mentions); `internal/store/db_lookup_spec_mentions.go` (общий предикат, count и поточная загрузка текущего множества `references_code`); `internal/store/db_schema.go` (колонки `scan_runs`, bump `CurrentSchemaVersion`); `internal/store/db_scan_runs.go` и вызов в `internal/store/copy_integration_test.go` (тег `integration`); `internal/systemsvc` (`ExecuteHealth`); `cmd/health.go` (DTO `healthResponse`, текст, `--json`); `internal/mcp` (`codebase_health` отдаёт `HealthResult`); `Modifications/postgres-tuning-recommendations.md`.
- **Схема БД:** аддитивные колонки `scan_runs`; bump версии схемы, fast-path `InitSchema` применит DDL на существующих БД.
- **Внешние зависимости:** нет. Используются `pg_stat_user_tables`, `pg_class.reloptions`, `pg_postmaster_start_time()`; `pg_stat_checkpointer.stats_reset` — PG 17+, при отсутствии представления поле опускается (поддержка PG 14+ сохраняется).
- **Данные / WAL / время:** прогон без изменений спек перестаёт писать ~1.25 ГБ WAL и ~1 млн dead в `relations`; каждый прогон удлиняется на ~12–20 с (VACUUM + ANALYZE `relations` поверх ~6-минутного пола).
- **Не входит (кандидаты-follow-up):** аудит индексов `relations` (`idx_scan` → удаление неиспользуемых, `REINDEX CONCURRENTLY` для возврата bloat); ANALYZE churn-таблиц вне списка после нечистого рестарта; FTS-вектор через generated column (убирает 1 dead/строку в `sql_procedures` / `api_contracts` / `spec_*`).
