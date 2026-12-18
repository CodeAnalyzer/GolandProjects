# Code review change `spec-mentions-incremental-resolve`

Дата: 18.12.2026
Объём: `implementation-report-spec-mentions-incremental-resolve.md`, diff рабочей копии (`internal/store`, `internal/indexer`, `cmd/root.go`, `AGENTS.md`, `README.md`), новые тесты, артефакты Work (`Tests/Work_PC/spec-mentions-incremental-2026-12-18/`). Проверено самостоятельно: `go build ./...`, `go vet ./...`, `go vet -tags integration ./...` — чисто; целевые integration-тесты(store: precise/replace/migration/indexes/returning — 36 с; indexer: `TestSpecMentions_*`, reconcile state, D8 — 31 с) и unit-тесты сборки множества — зелёные; заметки в артефактах Work совпадают с отчётом.

## Итог

Реализация соответствует спекам и дизайн-решениям в основном объёме: S = ALL при «застрявшем» pending (B1), all-or-nothing с транзакционной заменой DELETE+COPY (S8), правило 4 через `RETURNING` в обоих путях reconcile (S5), парный критерий правила 1 (S6), единый фрагмент приоритета `buildLookupPriority` для трёх lookup'ов и precise (S7), реатрибуция spec-файлов → S₁ (S4), seam lookup'ов (S3), индексы `file_id` (N2), D8. Регрессий в полном пути и других постпроцессорах не найдено; эквивалентность на Work (1 042 179 → `unchanged`) и no-op 258 мс подтверждены артефактами.

**Вердикт: принято с замечаниями — одно существенное отклонение от design/спеки (init и полная пересборка не идут по пути ALL, риск стоимости init), остальное среднее/мелкое.** Блокирующих нет.

## Существенное

### S1. `init` и `update --modified=false` не переводятся в `S = ALL`

Design D1 (`design.md:51`) и спека (`openspec-parsing`: «Полный резолв SHALL выполняться в `init`, полной пересборке…»), AGENTS.md — `init` должен идти полным путём. В коде `runInitPipeline` вызывает `beginSpecMentionsRun(scanRunID)` без признака полного режима (`runner.go:100-102`), а `assembleSpecMentionAffected` (`indexer_spec_mentions_affected.go:66-78`) знает только три триггера ALL: нет состояния, смена default, застрявший pending. На свежей БД (и после `--modified=false`, где `scan_runs` сохраняются с pending = FALSE) ни один не срабатывает → init идёт по инкрементальному пути с `touchedCode` = все файлы корпуса (~860 тыс. на Work):

- `SpecSourcesAffectedByTouchedEntities` принимает `pq.Array(touchedFileIDs)` **без чанков** (`db_spec_mentions_incremental.go:405-430`) — массив ~860K id в каждом из 6 precise-запросов; соединение `m × cand` идёт по всем копиям всех имён — ровно та стоимость («не копиями имён»), от которой precise должен был уйти;
- `EntityNamesByFileIDs` — ~860 чанков × 8 запросов; сравнение/удаление по источникам — ~230 чанков × 4 типа × 3 операции;
- заметка и лог пишут `mode=incremental`, `affected sources=N/M` вместо `ALL`.

Функционально множество получается полным (S₁ покрывает все spec-источники), поэтому корректности это не ломает, но (а) свойство «стоимость ∝ затронутым файлам» теряется ровно там, где оно дороже всего; (б) `init` на Work не проверялся (в verification-plan нет ни init, ни `--modified=false`). Это также единственный путь, где некомкованный `= ANY($1)` может получить массив в сотни тысяч элементов.

**Рекомендация:** флаг `ForceFull` в `specMentionsRunState` (или параметр `beginSpecMentionsRun`), выставляемый в `runInitPipeline` (тем самым и в `fullRebuildCtx`), с причиной `init` / `full rebuild` в `assembleSpecMentionAffected`; тест «init-пайплайн → ALL»; `touchedFileIDs` в precise чанковать по 1000, как остальные запросы файла.

## Средние

### M1. Полный и по-источникам пути определяют семейство `references_code` по-разному

Полный путь считает/стримит/удаляет по `specReferenceRelationsPredicate` (`source_type IN` 4 типа), а `Count/Stream/DeleteSpecReferenceRelationsBySources` и `ReplaceSpecReferenceRelationsBySources` (`db_lookup_spec_mentions.go:196-300`) — без ограничения `source_type`. При этом `buildSpecMentionRelations` не фильтрует ни тип источника, ни `SourceID == 0`, а `SpecMentionSourcesByNames` возвращает любые `source_type` из `spec_code_mentions`, включая `spec_change` (упоминания артефактов change создаются с `SourceType: "spec_change"`, `indexer_spec.go:560-650`). Итог: в полном пути `spec_change`-рёбра (если разрешатся) вставляются, но не удаляются предикатом, и `count ≠ len(relations)` делает `unchanged` недостижимым; в инкрементальном — тем же источникам они заменяются по source. На Work `unchanged` держится, значит таких разрешённых упоминаний в корпусе нет, но расхождение определений семейства теперь закреплено двумя путями.

**Рекомендация:** одна граница семейства: в загрузке/сборке пропустить упоминания с `source_id = 0` и типом вне четырёх (либо включить `spec_change` в оба предиката); unit-тест на `spec_change`-упоминание и сироту.

### M2. Сбор имён старых поколений при ошибке — не консервативный исход

`collectOldGenerationNames` (`indexer_relations_reconcile.go:150-162`) при ошибке только логирует; имена старых поколений выпадают из N для fallback-kind'ов (api_table/method/unknown). Правило 4 покрывает исчезнувших победителей, но не случаи «исчез не-победитель, изменивший состав владельцев api_table». По духу all-or-nothing лучше при ошибке помечать прогон к полному резолву (например, `DefaultBranchChanged`-подобный флаг «состояние неполное» → ALL), а не продолжать с неполным S₃.

### M3. Discovery: два неконсервативных края

- `discoveredProducts` теперь заполняется **до** upsert'ов линий (`source_registry.go:224-236`), поэтому `SetDefaultBranch` выполняется и для продуктов, у которых все upsert'ы линий завершились ошибкой (раньше — только для продуктов с успешной строкой линии). Последствие — возможное ложное «смена default» → лишний полный резолв; не опасно, но лучше множества ключей снимка строить из `resolved`, а `discoveredProducts` — из успешных upsert'ов.
- Ошибка снимка `DSProductBranchDefaults` → `defaultsBefore = nil` → смена default не обнаруживается вовсе (`source_registry.go:237-241, 266-274`). Здесь консервативно — пометить прогоны pending (`onDefaultBranchesChanged`) или выставить `DefaultBranchChanged`, а не пропускать проверку.

## Мелкие

- **N1.** `implementation-report…:31` — «`buildNumber` 1771 → 1775; `codebase --version` → 1775», фактически `cmd/root.go` = 1777 (заголовок отчёта говорит 1777). `AGENTS.md:60` — по-прежнему «build `1771`».
- **N2.** `buildSpecMentionRelations`: рёбра с `source_id = 0` в полном пути создавались и раньше; инкрементальный путь их не создаёт (фильтр по S) — пути расходятся на сиротах; guard `m.SourceID == 0 → skip` выравнивает оба пути и убирает рёбра к несуществующему источнику (см. также M1).
- **N3.** `SpecMentionSourcesByNames` получает общий список имён (api_table + method + form + procedure) для kinds `[api_table, method, unknown]` — unknown-упоминания, совпавшие с method/form-именем, отбираются зря; безвредное надмножество, но стоит передавать пары (kind → имена), чтобы лог `s3_simple` не завышался.

## Что проверено и замечаний не вызвало

- Схема: bump v14, колонка `spec_mentions_pending DEFAULT TRUE`, четыре индекса; `CheckSchemaVersion`/append-only история — текст отката в Risks теперь верен.
- `buildLookupPriority`: выражения ранга, фильтр ярусов и ORDER BY текстуально совпадают с прежними тремя lookup'ами (`$2/$3`), в precise подставляются `m.product_id`/`m.branch_id` — единый источник приоритета; `FindAPIContractIDsByTableNames` — один проход с оконным `BOOL_OR`, семантика каноничности сохранена, SQL экспортирован для план-теста.
- Транзакционная замена: `ReplaceSpecReferenceRelationsBySources` → `WithBatchTxCtx` → `deleteSpecReferenceRelationsBySources` и `txdb.BatchInsertRelations` идут в `boundTx` (`db_tx.go:9-35, 81`) — DELETE и все COPY-батчи действительно в одной транзакции, ошибка → rollback (тест с NOT VALID CHECK это подтверждает).
- Precise-запрос (правила 1–3): `winner` по паре (источник, имя) через `target_type` + `LOWER(name)`, правило 2 по `we.file_id = ANY(затронутые)`, правило 3 — кортежи `ROW(...)` из общего фрагмента; join `m × cand` с DISTINCT корректен при нескольких копиях имени в одном файле; тест эквивалентности на 5 мутациях и «два упоминания» зелёный.
- Reconcile: имена старых поколений собираются до purge/stale-files, `DeleteUnresolvedRelationTargetsReturning` — тот же DELETE с `RETURNING r.source_type, r.source_id, r.relation_type`, счётчики по числу возвращённых строк; safety-net передаёт то же состояние (`recordReconcileForSpecMentions` в обоих путях).
- Правило B1/D2: `PendingSpecMentionsRuns(exceptRunID)` → ALL независимо от состава файлов сбойного прогона; Work run 198 (kill на precise-запросе, `deleted_unresolved dfm_form=20`, Q1 = B − 20) → run 199 `full: pending run #198, replaced (1042179 rows)`, Q1 = B — восстановление подтверждено.
- D8: `specMentionsRunChangedNothing` (счётчики + отсутствие побочных эффектов) консервативен (файл сохранён, но воркер не завершён → `FilesUpdated > 0` → признак остаётся); снятие только своей записи, «застрявший» предыдущий не трогается; два места снятия идемпотентны.
- Полный путь (`specMentions = nil`) и существующие фикстуры стадии — без изменения assertions; `ClearSpecMentionsPending` на всех успешных ветках, включая пустое S и `unchanged`.
- Документация: `AGENTS.md` (триггеры S₁/S₃/ALL, аварийная пометка), `README.md` (приоритет/ярусы, build ≥ 1775), `tasks.md` — 32/32 отмечено; `openspec validate --strict` — valid.

## Реакция автора (18.12.2026)

Приняты все пункты (S1, M1–M3, N1–N3), отклонённых нет. Правки внесены в код, тесты, design.md и отчёт о реализации (раздел «Отработка ревью кода»); `openspec validate spec-mentions-incremental-resolve --strict` — valid; `buildNumber` 1778.

| Пункт | Вердикт | Что сделано |
|---|---|---|
| **S1** init/full rebuild не идут ALL | Принято | `specMentionsRunState.ForceFull`/`ForceFullReason`; `runInitPipeline` → `markSpecMentionsFull("init")` (тем самым и `fullRebuildCtx`); `assembleSpecMentionAffected` → `ALL` с причиной; `SpecSourcesAffectedByTouchedEntities` чанкует `touchedFileIDs` по 1000. Тест `TestInit_PipelineForcesFullSpecMentions` (init → `mode=full reason=init`, pending = 0, ребро создано). |
| **M1** разная граница семейства | Принято | Единая граница: `isSpecMentionSource` (4 spec-типа, id ≠ 0) — guard в `buildSpecMentionRelations` и фильтр S₃ в `assembleSpecMentionAffected`; рёбер вне предиката полного пути не возникает, `unchanged` достижим в обоих путях. Unit-тест `TestBuildSpecMentionRelations_FamilyBoundary` (spec_change-упоминание и сирота — без ребра), фильтр в `TestAssembleSpecMentionAffected_ForceFull`. |
| **M2** сбор имён при ошибке не консервативен | Принято | `collectOldGenerationNames` при ошибке → `markSpecMentionsFull("old generation names unavailable")` — полный резолв прогона. Тест `TestReconcile_OldNamesErrorForcesFull`. |
| **M3** два края discovery | Принято | `SetDefaultBranch` — только `upsertedProducts` (успешные upsert'ы); снимки до/после — по продуктам `resolved`; ошибка любого снимка → `onDefaultSnapshotUnavailable` → пометка всех прогонов pending (полный резолв). Тест `TestDiscovery_FailedUpsertProductNotDefaultMarked` (uniq-конфликт линии → upsert падает → default не выставлен, полного резолва нет); `TestDiscovery_DefaultBranchChangeMarksPending` без изменений. |
| **N1** номер сборки в отчёте/AGENTS.md | Принято | История 1771 → 1775 → 1776 → 1777 → 1778 в отчёте; `AGENTS.md` — build 1778. |
| **N2** рёбра с `source_id = 0` | Принято (вместе с M1) | Guard `isSpecMentionSource` выравнивает оба пути: сироты ребра не дают. |
| **N3** общий список имён для simple | Принято | `SpecMentionSourcesByNames` по видам: api_table ← контрактные таблицы, method ← методы + формы-фолбэк, unknown ← процедуры; `s3_simple` не завышается. |

Влияние на верификацию Work: правки не меняют измеренные пути (инкремент 5.3–5.7, полный на неизменном состоянии — guard M1 убирает только рёбра `source_id = 0`/вне семейства, которых на Work нет: `unchanged (1042179)`); `init` на Work не выполнялся — покрыт тестом.
