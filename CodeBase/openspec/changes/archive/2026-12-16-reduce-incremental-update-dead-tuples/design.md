## Context

Мотивация и измеренные величины — в `proposal.md` (## Why). Здесь — только то, что определяет подход.

**Текущее состояние кода.**
- Финализация: `finalizeRun` (`internal/indexer/runner.go:177`) → `UpdateScanRun` → `analyzeAfterRun` → `AnalyzeCodebaseTables` (один `ANALYZE` по 14 таблицам, `relations` входит в список); ошибка — предупреждение в лог, отменённый контекст пропускает шаг. `FinalizingMs` покрывает оба шага; подпись отчёта — `formatPipelineTimings` (`cmd/init.go`): `(scan run, ANALYZE)`.
- Спек-рёбра: `postProcessSpecCodeMentions` (`internal/indexer/indexer_postprocess_spec.go:15`) → `ResolveSpecMentionSourceIDs` → `LoadAllSpecCodeMentions` (630 тыс. строк) → групповой резолв имён → `buildSpecMentionRelations` → **безусловный** `DeleteSpecReferenceRelations` → `saveRelations` (COPY-батчи). При пустых `spec_code_mentions` функция выходит **до** удаления (`:27-29`). На Work: 213 COPY / 1 057 321 строка / 39.4 с / 1014 МБ WAL; DELETE 1 040 911 / 3.0 с / 238 МБ. В том же прогоне глобально перевставляются и другие семейства (`DeleteSpecDependencyRelations`, `DeleteSubscribesToEventRelations`, ~16 тыс. строк) — они не меняются и в критерии идемпотентности `references_code` не входят.
- `scan_runs` (`db_schema.go:30-47`): id, root_path, started_at, finished_at, status, files_scanned, files_indexed, errors_count, encoding_refined, xml_skipped; `UpdateScanRun` — семь позиционных аргументов (станет десять после добавления трёх колонок); вызовы — `runner.go:194` и `copy_integration_test.go:121` (тег сборки `integration`). `model.ScanStats` уже несёт `FilesAdded`/`FilesUpdated`/`FilesDeleted` (печать в `cmd/update.go`), в БД они не пишутся; в init-пайплайне эти счётчики не заполняются — только `FilesIndexed`. `finalizeRun` режим прогона не получает.
- `ExecuteHealth` (`internal/systemsvc/runtime.go:29`) — только readiness: `HealthResult{Status, Checks, LSARetrain}`; CLI `cmd/health.go` имеет собственный DTO `healthResponse` с ручным маппингом (`:22-29, 88-103`), MCP `codebase_health` возвращает `HealthResult` как есть (`internal/mcp/registry.go`). `health` — read-only: `CheckSchemaVersion`.
- Политика схемы: любое изменение DDL-списка требует bump `CurrentSchemaVersion` (сейчас `codebase_schema_v12`); `InitSchema` применяет DDL только в `init`/`update`.
- Поддерживаемый диапазон — PostgreSQL 14+; `pg_stat_checkpointer` появляется в 17; `pg_stat_bgwriter.stats_reset` есть во всех версиях.

**Измерения (Work ПК, PostgreSQL 18, 15–16.12.2026).** Ручной `VACUUM relations` на 2.9 ГБ heap + 9.0 ГБ индексов (6 B-tree) — **12 с**; ANALYZE 14 таблиц — 15 с; порог autovacuum для `relations` 50 + 0.2 × reltuples ≈ 4.04–4.57 млн = 3.8–4.3 прогона по 1.06 млн. Число живых строк после VACUUM точно только при полном скане: при пропуске all-visible страниц VACUUM отчитывает оценку `vac_estimate_reltuples` (старая плотность × непросканированные страницы) — ручной VACUUM 16.12 дал `n_live_tup` = 20 213 641, тогда как независимые выборки ANALYZE 15.12 и 16.12 дают 22 782 510 / 22 855 443; несмещённую оценку даёт выборка ANALYZE (±10 %), `reltuples` хранится как `real` (24-битная мантисса: при ~20 млн шаг представления 2), поэтому его равенство проверяется с допуском.

**Семантика статистики PG 15+ (REL_18 `pgstat.c`, `pgstat_relation.c`, `analyze.c`).** TRUNCATE обнуляет только счётчики live/dead; ANALYZE перезаписывает `n_dead_tup` выборочной оценкой (30 тыс. страниц), VACUUM — точным числом неудалённых; `VACUUM (ANALYZE)` выполняет ANALYZE после VACUUM, поэтому итоговый `n_dead_tup` — снова выборочная оценка (на пустом остатке — нуль с допуском). Нечистый shutdown → `pgstat_reset_after_failure()`: записи таблиц отбрасываются, fixed-numbered статистика (checkpointer) получает `stats_reset` = момент recovery (на Work — старт + 147 мс); ручной `pg_stat_reset()` ставит штамп в записи самой БД.

## Goals / Non-Goals

**Goals:**
- `relations` после каждого прогона не содержит мёртвых кортежей перевставки, а её статистика строится по очищенной таблице — независимо от порогов autovacuum и от эпохи статистики.
- Прогон без изменений спек (в том числе no-op) не пишет в `relations` DELETE/INSERT рёбер `references_code` и их WAL.
- Множество `references_code` в БД равно производному после любого прогона — включая случай, когда спек не осталось.
- `health` отвечает на три вопроса, которых не было: сколько мёртвых и как близко порог; с какой эпохи считаются счётчики; был ли рестарт нечистым. `scan_runs` хранит исход прогона по файлам для форензики.
- Рекомендации коллегам отражают измеренные факты, а не дефолтные предположения.

**Non-Goals:**
- Per-table reloptions autovacuum (`autovacuum_vacuum_scale_factor`) для `relations` — при явном VACUUM за 12 с не нужны.
- Условный VACUUM по порогу и флаг конфигурации — безусловный шаг дешевле, чем логика условия и объяснение флага.
- Инкрементализация остальных глобальных семейств рёбер (`depends_on_capability`, `usecase_involves`, `change_modifies`, `subscribes_to_event`) — 16 тыс. строк за прогон, вне экономического смысла.
- VACUUM других таблиц; churn-таблицы вне ANALYZE-списка (`pas_*`, `dfm_*`) остаются в зоне autovacuum (малые, измерено).
- Аудит индексов `relations` (`idx_scan`, `REINDEX CONCURRENTLY`), FTS через generated column, ANALYZE churn-таблиц после нечистого рестарта — follow-up.

## Decisions

### D1. VACUUM безусловный, `VACUUM (ANALYZE) relations`, сразу после ANALYZE-списка; `relations` из списка исключается

Один оператор `VACUUM (ANALYZE) relations` в `finalizeRun` после `AnalyzeCodebaseTables`, вне транзакций прогона (та же идиома, что ANALYZE: `db.ExecContext` без tx). `relations` удаляется из `analyzeCodebaseTablesList`, чтобы не анализироваться дважды: ANALYZE в составе VACUUM строится по очищенной таблице (без мёртвых кортежей перевставки), а от `reltuples` зависит и порог autovacuum, и планировщик. Сам VACUUM отчитывает живые строки точно лишь при полном скане — при пропуске all-visible страниц это оценка по старой плотности (см. Context), поэтому «точным числом» считается выборка ANALYZE, а не счётчик VACUUM.

Безусловность: измеренная цена 12 с на 12 ГБ (ручной VACUUM идёт с `vacuum_cost_delay = 0`; lazy VACUUM пропускает all-visible страницы — churn локализован в регионе спек-рёбер) против ~6-минутного пола прогона. Условие по порогу потребовало бы сначала ANALYZE (двойная работа) и ещё одного порога в конфигурации.

Альтернативы: (a) `autovacuum_vacuum_scale_factor = 0.02` как reloption — срабатывает после каждого прогона, но по расписанию autovacuum и с дефолтным cost-бюджетом, а не детерминированно в финализации; (b) флаг `[indexer] vacuum_after_run` — не нужен при цене 12 с, усложняет документацию; (c) `VACUUM FULL`/`REINDEX` — блокируют чтение, вне scope.

Взаимодействие с autovacuum: ручной VACUUM и воркер autovacuum конфликтуют по `ShareUpdateExclusiveLock`; autovacuum при этом уступает (cancel mechanism), поэтому явный шаг всегда доводится до конца. Первый VACUUM после полной пересборки — полный скан (visibility map холодная), на пути rebuild (1.5 ч) приемлемо; длительность видна в `VacuumMs`.

### D2. Семантика ошибок и отмены — как у ANALYZE

Отменённый контекст прогона пропускает шаг (autovacuum догонит), ошибка VACUUM — предупреждение в лог индексатора, статус прогона не меняется, `UpdateScanRun` уже зафиксирован. Шаг отображается деталью `vacuum` фазы `finalizing` (как сегодня `scan run`/`analyze`); `FinalizingMs` включает VACUUM, отдельного тайминга верхнего уровня нет (баланс `Unaccounted` не меняется); подпись отчёта — `(scan run, ANALYZE, VACUUM)`. Длительность записывается в `ScanStats.VacuumMs` и в строку лога индексатора — это data point для протокола part-4.

### D3. Hash-skip: сравнение производного множества с фактическим в БД, без хранения признака

Порядок в `postProcessSpecCodeMentions` после `buildSpecMentionRelations` (ранний выход при пустых `mentions` убирается):

```
derived := buildSpecMentionRelations(mentions, lookups)   // как сейчас; пуст при пустых mentions
n_db    := count(references_code от spec_источников)       // тот же предикат, что у DELETE
if n_db != len(derived)  → замена (как сейчас; при derived = 0 — только удаление)
else {
    h_db := stream-hash(SELECT 5 колонок по тому же предикату)
    if h_db == hash(derived) → skip: без DELETE, без COPY; заметка в под-стадии
    else                    → замена
}
```

Предикат `relation_type = 'references_code' AND source_type IN ('spec_capability', …)` выносится в общую константу/хелпер store, используемую и в `DeleteSpecReferenceRelations`, и в count, и в stream — чтобы три операции не разъехались. Count идёт по `idx_relations_source_type_relation`; его скорость зависит от visibility map (после VACUUM в конце прогона — index-only, после массовых вставок до первого VACUUM — heap-доступ), поэтому «мс» не заявляется контрактом: при равенстве счётчиков всё равно читается ~1 млн строк (1–2 с).

Каноническая форма ребра — пять колонок, которые пишет COPY: `source_type|source_id|target_type|target_id|line_number` (`relation_type` и `confidence` фиксированы). Хеш — **не зависящий от порядка**: XOR 64-битных FNV-1a по каноническому тексту каждого ребра; обе стороны считаются в Go из одинаковых строк, поэтому нет риска формата между Go и SQL, а SQL-сторона не нуждается в `ORDER BY` (нет сортировки миллиона строк). Вероятность пропуска при различающихся множествах — ~2⁻⁶⁴ на отличающийся элемент, поверх быстрого path по счётчику.

Пустые `mentions`: сегодня функция возвращается до удаления, и после удаления всех spec-файлов рёбра `references_code` оставались бы навсегда — это нарушало бы заявленный инвариант. С убранным ранним выходом производное множество пусто, `n_db > 0` → выполняется удаление без вставки; предложение «при отсутствии спек — без изменений» в `indexing/file-walking` заменяется дельтой этого change.

Почему не хранить хеш: состояние в таблице потребовало бы bump схемы, правила инвалидации при TRUNCATE и ручных правках, и ломилось бы прерванным прогоном (удалили — не вставили — хеш «сохранён»). Чтение фактического множества самовосстанавливается: после прерванного прогона или пересборки первый же прогон приводит множество к производному. Стоимость чтения ~1 млн строк — 1–2 с (масштаб `LoadAllSpecCodeMentions`, который и так читается каждый прогон); быстрый path по счётчику исключает чтение в случае реального изменения.

Альтернативы: серверный `bit_xor(hashtextextended(...))` — требует воспроизведения хеш-функции PG в Go, отклонено; серверный `md5(string_agg(… ORDER BY … COLLATE "C"))` — 50 МБ строка в памяти сервера и хрупкость формата/коллации, отклонено; временная таблица с анти-джойном (diff-apply) — даёт dead ∝ изменению при любом прогоне, но требует записи миллиона строк во временную таблицу и двух анти-джойнов — как follow-up, если hash-skip окажется недостаточным (прогоны с изменёнными спеками всё ещё платят полную замену).

Инвариант после пост-процессора: множество `references_code` в БД равно производному — либо потому что не менялось, либо потому что заменено/удалено. Конкурентность: другие пост-процессоры пишут иные `relation_type`; чтение `references_code` под MVCC безопасно. Критерий идемпотентности относится только к `references_code`: общие счётчики `relations` за прогон ненулевые из-за остальных глобальных семейств.

### D4. `health`: секции `storage` и `stats_epoch` — информационные, read-only, отказоустойчивые

`storage` по константному списку churn-таблиц (`healthChurnTables`, изначально `relations`; расширение — без изменения спеки). Один запрос к `pg_stat_user_tables` ⋈ `pg_class`: `n_live_tup`, `n_dead_tup`, `reltuples`, `reloptions`, `last_vacuum`, `last_autovacuum`, `last_analyze`. Эффективный порог = COALESCE(reloption `autovacuum_vacuum_threshold`, `current_setting('autovacuum_vacuum_threshold')`) + COALESCE(reloption `autovacuum_vacuum_scale_factor`, `current_setting('autovacuum_vacuum_scale_factor')`) × reltuples; `threshold_fill_pct = dead / порог × 100`; `dead_pct = dead / (live + dead) × 100` — доля от общего числа кортежей в процентах, одна формула в коде, спеке и выводе. Порог не определён (`reltuples < 0`, эффективный порог ≤ 0, `autovacuum_enabled = false` в reloptions) → поля `autovacuum_threshold`/`threshold_fill_pct` опускаются. Статус секции `warning` при заполнении ≥ 80 %; на readiness-статус и exit code не влияет (как уже сделано для `lsa_retrain` — design D7 того change).

`stats_epoch`: `server_started_at` = `pg_postmaster_start_time()`; `stats_reset` — из `pg_stat_checkpointer`, иначе из `pg_stat_bgwriter`; наличие представления определяется отдельным запросом (`to_regclass('pg_stat_checkpointer') IS NOT NULL`), а текст запроса выбирает чистая функция `statsResetQuery(hasCheckpointer bool)` — так ветка покрыта unit-тестом без БД; `unclean_restart = |start − stats_reset| < 5 с` (на Work — 147 мс; чистый рестарт сохраняет старый штамп или NULL). Любая ошибка этих запросов → секция заменяется объектом с полем `error`, команда не падает: информация не должна ломать readiness-проверку. Поля, недоступные в данной версии/при данных правах, опускаются. `HealthResult` получает секции; CLI-DTO `healthResponse` в `cmd/health.go` маппит их явно (ручной маппинг) в текст и `--json`; MCP `codebase_health` отдаёт `HealthResult` как есть.

### D5. `scan_runs`: три колонки, bump схемы, структурный аргумент, режим прогона

`ALTER TABLE scan_runs ADD COLUMN IF NOT EXISTS files_added|files_updated|files_deleted INTEGER NOT NULL DEFAULT 0` в DDL-списке, `CurrentSchemaVersion` → `codebase_schema_v13`. `UpdateScanRun` получает структуру `ScanRunTotals` вместо позиционных аргументов (сегодня семь, стало бы десять — за пределами читаемости); правятся оба вызова — `runner.go` и `copy_integration_test.go` (тег `integration`), поэтому проверка включает `go vet -tags integration ./...`.

Режим прогона: `finalizeRun` его не получает, а по счётчикам «init» и «update без добавленных файлов» неотличимы. Решение — init-пайплайн (`runInitPipeline`, куда делегирует и `fullRebuildCtx`) до финализации заполняет `stats.FilesAdded = stats.FilesIndexed`, `FilesUpdated`/`FilesDeleted` остаются нулями; `update` — из `statsCollector` (в режиме `--files` удалений нет по построению). Вывод `init` эти поля не печатает, изменение безопасно. Старые записи сохраняют `DEFAULT 0`. Интеграционный тест миграции — по образцу `db_reset_integration_test.go`.

Следствие readonly-политики: до первого `init`/`update` новой сборкой `query`/`health` на существующей БД ответят `schema_update_required` — ожидаемо и задокументировано.

### D6. Рекомендации — переписать раздел 3, обновить раздел 5, добавить два раздела

`Modifications/postgres-tuning-recommendations.md`: раздел «Автовакуум» — явный VACUUM в пайплайне заменяет «разово после больших update'ов»; сохранить замечание о churn-таблицах пост-обработки (`pas_*`) и голодании дефолтных воркеров; добавить математику порога для `relations`. Раздел «Версия CodeBase» — строка «build ≥ 1765 (схема БД v12)» → «build ≥ 1769 (схема БД v13)». Новый раздел «Эксплуатация на Windows»: PG — служба; перед перезагрузкой останавливать (`pg_ctl stop -m fast` и дождаться) либо поднять `WaitToKillServiceTimeout` (5000 → 30000); последствия нечистого останова (crash recovery, потеря кумулятивной статистики, слепота autovacuum для таблиц вне ANALYZE-списка). Новый раздел «Протокол замеров»: baseline размеров сразу после rebuild; с каждым замером фиксировать `pg_postmaster_start_time()` и `stats_reset`; dead-оценки после ANALYZE — выборочные (±10 %), точные — после VACUUM. В `CodeBase/AGENTS.md` версии схемы нет — там обновляется только строка build (1758 → 1769) и упоминания VACUUM/health-секций.

## Risks / Trade-offs

- [Первый VACUUM после full rebuild — полный скан холодной таблицы, +1–3 мин к rebuild] → путь rebuild занимает 1.5 ч; тот же vacuum autovacuum сделал бы позже; длительность фиксируется в `VacuumMs`.
- [VACUUM держит `ShareUpdateExclusiveLock` на `relations` 10–30 с] → блокирует только конкурентный VACUUM/DDL; запросы MCP/CLI (AccessShareLock) не затронуты; autovacuum уступает.
- [`n_dead_tup` после `VACUUM (ANALYZE)` — выборочная оценка ANALYZE, `reltuples` — `real`; `n_live_tup` от VACUUM — оценка при пропущенных страницах] → сценарии и тесты задают допуск (dead ≤ 0.5 % живых; reltuples ±2 при 20 млн); «рост» живых строк между двумя VACUUM проверяется по выборке ANALYZE, а не по счётчику VACUUM; точное число — `VACUUM (VERBOSE)` или полный скан.
- [Hash-skip читает ~1 млн строк за прогон] → 1–2 с; быстрый path по счётчику исключает чтение при изменённом множестве; нетто −40 с DB-времени и −1.25 ГБ WAL на no-op-прогоне.
- [XOR-хеш пропускает различие] → ~2⁻⁶⁴ на элемент, поверх сравнения счётчика; приемлемо для детерминированного производного множества.
- [Ранний выход при пустых mentions убран → при удалении всех спек прогон делает DELETE оставшихся рёбер] → одноразовая операция; инвариант «множество равно производному» важнее сохранения сирот.
- [Долгая транзакция удерживает recently-dead → VACUUM оставляет часть кортежей] → сценарий спеки оговорён допуском; `health` показывает остаток.
- [Bump версии схемы: старая сборка против новой БД] → старый бинарник видит незнакомый маркер и откажет по readonly-политике; для dev-инструмента приемлемо, откат — вместе со схемой.
- [Эвристика `unclean_restart` даст ложное срабатывание при `pg_stat_reset()` в первые секунды после старта] → пренебрежимо; поле информационное.
- [`pg_stat_checkpointer` отсутствует (PG 14–16)] → фолбэк на `pg_stat_bgwriter.stats_reset`, выбираемый тестируемой функцией; при ошибках поля опускаются, `health` не падает.
- Trade-off: hash-skip убирает запись, но не стоимость резолва упоминаний (lookup'ы остаются) — time-выигрыш меньше, чем WAL/bloat-выигрыш.

## Migration Plan

1. Сборка → один `codebase update`: `InitSchema` применяет `ALTER TABLE` (v13) за миллисекунды в prep-окне; прогон выполняет hash-skip и VACUUM. Проверка: `pg_stat_user_tables` для `relations` — `n_dead_tup` в допуске, `last_vacuum` свежий; в `pg_stat_statements` за прогон нет `DELETE`/`COPY` рёбер `references_code`; `scan_runs` — новые колонки заполнены; `codebase health --json` — секции `storage`/`stats_epoch`.
2. Откат: предыдущий бинарник игнорирует лишние колонки, но заблокирован readonly-политикой по маркеру версии — откат бинарника требует возврата маркера `schema_migrations` на `codebase_schema_v12` (колонки можно оставить).
3. Документация применяется вместе с изменением; отдельного прогона для рекомендаций не требуется.
