# Отчёт о реализации: reduce-incremental-update-dead-tuples

Дата: 2026-12-16. Бинарник: `CodeBase 0.9.6 build 1770` (пост-ревью; проверка на Work — build 1769).
Спеки (дельты): `infrastructure/database-schema` («ANALYZE после индексации», «Управление scan runs»), `indexing/openspec-parsing` («Пост-обработка — резолв упоминаний в references_code»), `indexing/file-walking` («Порядок постобработки»), `indexing/progress-reporting` («Фаза финализации и полнота учёта времени прогона»), `infrastructure/encoding-cli` («Health checks»).

## Что реализовано

### Схема БД и store-слой
- `internal/store/db_schema.go` — `CurrentSchemaVersion` v12 → v13; три
  идемпотентных `ALTER TABLE scan_runs ADD COLUMN IF NOT EXISTS files_added |
  files_updated | files_deleted INTEGER NOT NULL DEFAULT 0`.
- `internal/store/db_scan_runs.go` — `ScanRunTotals` (итог прогона, 9 полей);
  `UpdateScanRun(ctx, id, totals)` вместо семи позиционных аргументов; пишет
  исход по файлам.
- `internal/store/db_vacuum.go` (новый) — `vacuumChurnTables = {relations}`,
  `VacuumChurnTables(ctx)`: `VACUUM (ANALYZE) relations` через `ExecContext` вне
  транзакции.
- `internal/store/db_analyze.go` — `relations` исключена из
  `analyzeCodebaseTablesList` (анализируется в составе VACUUM).
- `internal/store/db_lookup_spec_mentions.go` — общий предикат
  `specReferenceRelationsPredicate` для delete/count/stream;
  `CountSpecReferenceRelations`, `SpecReferenceRelationRow`,
  `StreamSpecReferenceRelations` (пять колонок COPY, без ORDER BY, callback).
- `internal/store/db_health_stats.go` (новый) — `HealthChurnTables()`,
  `ChurnTableStorageStats` (n_live/n_dead, dead_pct, эффективный порог с учётом
  reloptions, заполнение порога, last_vacuum/autovacuum/analyze),
  `GetChurnTableStorageStats` (один запрос `pg_stat_user_tables ⋈ pg_class`),
  чистые функции `parseRelOptions`, `effectiveVacuumThreshold` (три случая
  неопределённого порога), `deadPct`, `thresholdFillPct`; `StatsEpoch`,
  `GetStatsEpoch` (`pg_postmaster_start_time`, `to_regclass` →
  `statsResetQuery(hasCheckpointer)` → `pg_stat_checkpointer`/`pg_stat_bgwriter`,
  `isUncleanRestart` — окно 5 с).

### Пайплайн индексации
- `internal/indexer/runner.go` — init-пайплайн выставляет
  `stats.FilesAdded = stats.FilesIndexed` до финализации (режим прогона в
  `finalizeRun` не передаётся); `finalizeRun` пишет `ScanRunTotals`, после
  ANALYZA — шаг `vacuumAfterRun` (деталь `vacuum` фазы `finalizing`,
  `VacuumMs`, строка `VACUUM churn tables: elapsed_ms=…` в лог индексатора;
  пропуск при отмене, ошибка — предупреждение).
- `internal/indexer/indexer_postprocess_spec.go` — перевставка `references_code`
  идемпотентна по содержимому: `specReferencesUnchanged` (быстрый path по
  счётчику → XOR 64-битных FNV-1a по канонической строке пяти колонок, обе
  стороны в Go, FNV по частям без аллокаций); при совпадении DELETE/COPY не
  выполняются, заметка под-стадии `references_code unchanged (N rows)`;
  ранний выход при пустых `mentions` убран — без спек оставшиеся рёбра удаляются.
- `internal/model/model.go` — `ScanStats.VacuumMs`.

### health, CLI, MCP
- `internal/systemsvc/runtime.go`, `health_storage.go` (новый) — `HealthResult`
  получил секции `Storage` (`ok`/`warning` при заполнении ≥ 80 %) и `StatsEpoch`;
  ошибка запроса → секция с полем `error`, readiness не меняется.
- `cmd/health.go` — DTO `healthStorage`/`healthStatsEpoch` с ручным маппингом
  (`buildHealthResponse`), текстовый вывод секций (`formatHealthSections`).
- `internal/mcp/registry.go` — описание `codebase_health` дополнено секциями.
- `cmd/init.go` — подпись `Finalizing: … (scan run, ANALYZE, VACUUM)`.
- `cmd/root.go` — `buildNumber` 1765 → 1769; после ревью кода — 1770.

### Документация
- `Modifications/postgres-tuning-recommendations.md` — раздел 3 переписан
  (явный VACUUM в пайплайне, математика порога `relations`, churn-таблицы
  `pas_*` сохранены), раздел 5 (build ≥ 1769, схема v13), новые разделы
  8 «Эксплуатация PostgreSQL на Windows» и 9 «Протокол замеров».
- `AGENTS.md` (инкрементальный update, build 1769), `README.md` (финализация,
  исход прогона в `scan_runs`, секции `health`).

## Ключевые решения и отклонения от плана

1. **Hash-skip без хранения признака** (design D3): производное множество
   сравнивается с фактическим в БД — быстрый path по счётчику, при равенстве
   XOR-хеш FNV-1a по одинаковым строкам в Go (SQL-стороне не нужен `ORDER BY`).
   Самовосстанавливается после прерванного прогона и TRUNCATE; коллизия ~2⁻⁶⁴
   на элемент поверх сравнения счётчика.
2. **Уточнение семантики `n_live_tup` после VACUUM** (найдено по артефактам
   проверки на Work). Ручной VACUUM 16.12 отчитал `n_live_tup = 20 213 641`,
   выборки ANALYZE 15.12 и 16.12 — 22 782 510 / 22 855 443; «+2.64 млн живых
   строк» за два no-op-прогона оказалось не ростом (пишущих через INSERT в
   продакшн-коде нет, в окне прогона лишь 16 410 строк COPY других семейств), а
   оценкой `vac_estimate_reltuples` (REL_18 `vacuum.c`): при пропуске all-visible
   страниц непросканированные страницы считаются по старой плотности. Формулировки
   design/спеки/рекомендаций «`n_live_tup` после VACUUM — точно» и «ANALYZE
   завышал на 11 %» исправлены: точно только при полном скане; несмещённая
   оценка — выборка ANALYZE (±10 %); фактическое число — `VACUUM (VERBOSE)`.
3. **VACUUM безусловный** (D1), `relations` вне ANALYZE-списка; строка о
   длительности — в лог индексатора через `errorLogger` (прецедент
   `logReconcileResult`), не в консоль (разрывала бы строку прогресса).
4. **Детерминизация интеграционных тестов vacuum/health**: на свежей тестовой
   БД `reltuples = -1`, порог autovacuum ≈ 50 dead, и воркер конкурировал с
   VACUUM теста под нагрузкой полного прогона (флак 2.29 с при норме 1.4 с).
   В тесте `relations` получает `autovacuum_enabled = false`; dead проверяется
   до ANALYZA (на одностраничной таблице pruning убирает dead до выборки),
   после VACUUM — допуски (dead ≤ 0.5 %, `reltuples` ±2 как `real`).
5. **Ветка `pg_stat_checkpointer`/`bgwriter` выбирается в Go** чистой функцией
   `statsResetQuery(bool)` под unit-тестом (ревью S5), а не SQL-предикатом.
6. **Исход init**: `runInitPipeline` (включая full rebuild) заполняет
   `FilesAdded = FilesIndexed` до финализации (ревью S6); вывод init эти поля не
   печатает.

## Результаты проверок и замеров

### Тесты
- `go build ./...`, `go vet ./...`, `go vet -tags integration ./...`,
  `go test ./...` — все пакеты зелёные.
- Полный integration-прогон `internal/store` — `ok` (250 с); `internal/systemsvc`,
  `cmd` — ok; `internal/indexer -run Spec` (unit + integration) — зелёные,
  существующие сценарии резолва упоминаний без правок ожиданий.
- Новые: store — миграция колонок (легаси-форма v12 → v13, история с нулями,
  идемпотентность), `VacuumChurnTables` (last_vacuum, dead в допуске, live,
  `reltuples` ±2, отменённый контекст), `GetChurnTableStorageStats` (порог по
  умолчанию 50 + 0.2 × live, `autovacuum_enabled = false` → поля опущены),
  `GetStatsEpoch`; unit — `effectiveVacuumThreshold` (все случаи
  неопределённого порога), `parseRelOptions`, `statsResetQuery`,
  `isUncleanRestart`; indexer — исход `scan_runs` init/update (0/0/0 vs
  added/updated/deleted), `vacuumAfterRun` (отмена — без обращения к БД; ошибка —
  предупреждение, счётчики не меняются), e2e finalizing (`last_vacuum`/`last_analyze`
  свежие, `FinalizingMs ≥ VacuumMs`), hash-skip (порядок/мутации/каноническая
  строка), идемпотентность перевставки по `xmin` (a — без изменений, b —
  изменённая спека, c — прерванная перевставка, d — спек не осталось), общий
  предикат delete/count/stream; systemsvc — статус секции; cmd — DTO/JSON
  контракт/текст секций, подпись `Stage timings`.
- `openspec validate reduce-incremental-update-dead-tuples --strict` — valid;
  `openspec validate --all` — 43/43.
- Попутно (вне scope): сторож `TestResetCodebaseTables_GuardSchemaCoverage` был
  красным на main — `lsa_retrain_jobs` (предыдущий change) внесена в
  `keptTables` (фактическое поведение: не усекается, протухшие задачи разруливает
  reaper); `Tests/Temp/spec-profile-compare` (предсуществующая vet-ошибка
  `%8d`) по решению пользователя перенесён из модуля в
  `%LOCALAPPDATA%\Temp\opencode\spec-profile-compare`.

### Проверка на Work (7.2, артефакты `Tests/Work_PC/incremental-update-2026-12-16/`)
PG 18, `relations` 2.9 ГБ heap + 9.0 ГБ индексов, прогоны A (186) и B (187)
на неизменённом дереве, окно `pg_stat_statements` — только B.

| Показатель | До (15.12, build 1765, no-op прогон 185) | После (16.12, build 1769, прогон B) |
|---|---|---|
| `DELETE` `references_code` | 1 040 911 строк / 3.0 с / 238 MB | **нет** |
| перевставка `COPY "relations"` | 213 вызовов / 1 057 321 строка / 39.4 с / 1014 MB | **нет** (заметка `references_code unchanged (1040911 rows)`) |
| churn `relations` за no-op прогон | 1 057 321 dead / ~1.25 ГБ WAL | 16 410 строк / ~20 MB (два других семейства) — **−98.4 %** |
| dead в `relations` между прогонами | 3 277 977 (12.6 %, 3 цикла без vacuum) | 28 223 (0.12 %), заполнение порога 0.6 % |
| VACUUM `relations` | только autovacuum при пороге 4.04–4.57 млн (3.8–4.3 прогона) | A: 8 147 мс, B: 288 мс; `Finalizing` 21.9 / 13.4 с (остальное — ANALYZE) |
| `scan_runs` | без исхода по файлам | 186/187: `completed`, `files_indexed = 0`, `files_added/updated/deleted = 0/0/0`; маркер v13 применён в prep-окне A (1904 мс против 161 мс у B) |
| `health` | только readiness | `storage` (dead_pct 0.12 %, порог 4 571 138.8, fill 0.62 %, `last_vacuum`/`last_analyze`), `stats_epoch` (`unclean_restart: true` — эпоха reboot 15.12 10:49), readiness `ok` |

No-op прогон в целом: ~6 мин (A 6:23, B 6:02–6:04), из них `spec-profiles` 184 с,
`spec-mentions` 61 с, `Prep discovery` 23 с, `Prep load state` 10 с.

## Известные ограничения

1. Hash-skip убирает запись, но не стоимость резолва упоминаний: `spec-mentions`
   ~61 с на прогон остаётся; прогон с изменившимися спеками по-прежнему платит
   полную замену `references_code` (diff-apply — follow-up).
2. VACUUM после full rebuild — полный скан холодной таблицы (+1–3 мин к
   rebuild); ошибка/отмена VACUUM — только предупреждение.
3. `n_dead_tup` после VACUUM может быть ненулевым из-за recently-dead версий,
   удерживаемых открытой транзакцией (28 тыс. на Work) — в допуске спеки.
4. После нечистого рестарта таблицы вне ANALYZE-списка остаются слепыми для
   autovacuum до своего autoanalyze (B3 — follow-up); эвристика
   `unclean_restart` (5 с) информационная; на PG < 17 источник штампа —
   `pg_stat_bgwriter`, где crash статистику не сбрасывает.
5. Bump схемы: старый бинарник против новой БД блокируется readonly-политикой;
   откат — с возвратом маркера `schema_migrations` на v12.
6. VACUUM не сжимает B-tree: 9 ГБ индексов `relations` возвращаются только
   `REINDEX CONCURRENTLY` (аудит `idx_scan` — follow-up).

## Кандидаты-последователи

- Стоимость no-op прогона: `spec-profiles` 184 с, `spec-mentions` 61 с (резолв
  упоминаний), `Prep discovery`/`load state` — следующие узкие места.
- Diff-apply для `references_code` (dead ∝ реальному изменению).
- Аудит индексов `relations` (`idx_scan`, удаление неиспользуемых,
  `REINDEX CONCURRENTLY`).
- ANALYZE churn-таблиц вне списка после нечистого рестарта (B3); FTS-вектор
  через generated column (1 dead/строку в `sql_procedures`/`api_contracts`/`spec_*`).

## Отработка ревью артефактов

Отчёт: `change-review-reduce-incremental-update-dead-tuples.md` (в каталоге change). Все пункты приняты, отклонённых нет: B1 (критерий идемпотентности в терминах `references_code`, метод измерения — изолированный вызов + `pg_stat_statements`); S1 (ранний выход при пустых `mentions` убран, добавлена дельта `indexing/file-walking`); S2 (допуски `n_dead_tup`/`reltuples`); S3 (единая формула `dead_pct`, поля секций в теле требования, `error`); S4 (вызов `UpdateScanRun` в integration-тесте, `go vet -tags integration`, DTO `healthResponse`); S5 (выбор ветки в Go); S6 (init заполняет исход до финализации); S7 (строка 120 рекомендаций, AGENTS.md без версии схемы); S8 (общий предикат, без обещания «мс»); S9 (порог ≤ 0 / `autovacuum_enabled = false` → не определён); S10 (консистентность); R1/R2 (формулировка тела требования, имя поля `stats_reset`, опечатка).

## Отработка ревью кода

Отчёт ревью: `code-review-reduce-incremental-update-dead-tuples.md` (в каталоге change). Все пункты приняты, отклонённых нет.

- **C1 (принято).** `dead_pct` — проценты: формула `dead / (live + dead) × 100`
  приведена к коду в дельта-спеке, design D4 и README.
- **C2 (принято).** Контракт секций `health` при ошибке запроса — единственное
  поле `error`: `MarshalJSON` для `StorageSection`/`StatsEpochSection` и
  CLI-DTO (без `status: ok` при ошибке, без нулевой эпохи и фиктивного
  `unclean_restart`); спека и сценарий ужесточены; тесты проверяют точный JSON
  (DTO, секции внутри envelope, `HealthResult` целиком).
- **C3 (принято).** Устаревшие формулировки о семантике VACUUM синхронизированы
  (`db_vacuum.go`, раздел 3 рекомендаций, Goals design).
- **C4 (принято).** `specRelationSetHasher.Add` считает FNV-1a по частям без
  промежуточной строки; unit-тест закрепляет эквивалентность эталонной
  канонической строке (нули, `MinInt64`) и `AllocsPerRun == 0`.
- **C5 (принято).** e2e-тест финализации применяет допуск спеки
  (`n_dead_tup ≤ 0.5 %`).
- **C6 (принято).** Сид маркера `codebase_schema_v12` в тесте миграции (и его
  сохранение рядом с v13); `schemaname = current_schema()` в запросе
  dead-статистики; `TestHealthSectionsJSON` реально маршалит и проверяет
  контракт, включая ошибку.

После ревью: `go build ./...`, `go vet ./...`, `go vet -tags integration ./...`,
`go test ./...` — зелёные; затронутые integration-тесты — зелёные;
`openspec validate --strict` — valid; `buildNumber` 1770, `CodeBase.exe`
пересобран.

## Изменённые файлы

Код: `internal/store/db_schema.go`, `db_scan_runs.go`, `db_analyze.go`,
`db_vacuum.go` (новый), `db_lookup_spec_mentions.go`, `db_health_stats.go`
(новый); `internal/indexer/runner.go`, `indexer_postprocess_spec.go`;
`internal/model/model.go`; `internal/systemsvc/runtime.go`, `health_storage.go`
(новый); `internal/mcp/registry.go`; `cmd/health.go`, `cmd/init.go`, `cmd/root.go`.
Тесты: `internal/store/db_scan_runs_outcome_integration_test.go`,
`db_vacuum_integration_test.go`, `db_health_stats_test.go`,
`db_health_stats_integration_test.go` (новые), `db_reset_integration_test.go`,
`db_analyze_integration_test.go`, `copy_integration_test.go`;
`internal/indexer/runner_scan_run_outcome_integration_test.go`,
`runner_vacuum_integration_test.go`, `indexer_postprocess_spec_hash_test.go`,
`indexer_postprocess_spec_idempotency_integration_test.go` (новые);
`internal/systemsvc/health_storage_test.go` (новый); `cmd/health_test.go`
(новый), `cmd/pipeline_timings_test.go`.
Документация: `Modifications/postgres-tuning-recommendations.md`, `AGENTS.md`,
`README.md`. Артефакты проверки: `Tests/Work_PC/incremental-update-2026-12-16/`.
