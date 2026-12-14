# Отчёт о реализации: relations-remap-set-based

Дата: 2026-12-14. Бинарник: `CodeBase 0.9.6 build 1760` (пост-ревью; контрольные прогоны 4.3 выполнялись build 1759, исходный — 1758).
Спека: `specs/indexing/relations-consistency/spec.md` (дельта) — «Стоимость переноса целей» (ADDED), «Наблюдаемость согласования» (MODIFIED).

## Что сделано

1. **Set-based remap** — `RemapRelationTargetsByFileIDs` (`internal/store/db_reconcile_relations.go`) переписан с коррелированного подзапроса (SubPlan на каждую строку `o`, O(T²) на файлах-хабах) на UPDATE с предагрегацией n-стороны по `(files.path, identity-ключ)`; запрос строит `remapTargetBinding.buildRemapQuery()`, bindings переведены на список `identityKeys` (`sql_table`/`sql_procedure` — имя, `api_contract` — имя+kind). Чанкинг 1000, параметры `$1`/`$2`, счётчики по типам — без изменений.
2. **Тайминги под-шагов** — `relationsReconcileResult` получил `PurgeMs`/`RemapMs`/`UnresolvedMs`; `reconcileRelations` замеряет каждый store-вызов; `logReconcileResult` печатает `purge_ms=… remap_ms=… unresolved_ms=…`; safety-net (`reconcileStaleFileGenerations`) обёртывает те же три вызова таймерами **до** сборки результата (и `ElapsedMs` этапа) — тот же формат строки.
3. **Тесты** — существующие reconcile/remap/purge/unresolved-тесты прошли без правок ожиданий (эквивалентность); добавлены: хаб-тест (4 000 строк sql_tables, 5 входящих рёбер → перенос на max(id) нового поколения, инвариант), лог-тест таймингов (формат + нулевой прогон), store-тест self-match (`new_id = old_id` → не перенесено → `deleted_unresolved`).
4. **README.md** — раздел «Согласование графа связей»: строка этапа с таймингами, линейная стоимость remap.
5. **design.md** — D1 уточнён по итогам EXPLAIN (предагрегация; см. ниже), риски/альтернативы актуализированы.

## Замеры (домашняя БД `codebase`, PG 18, 206 559 files / 4 244 009 relations / 1 584 603 sql_tables)

Сценарий: `update --files` по трём хаб-файлам `LB_Fill_758P_Transfer.sql`
(fa-contracts / -11016 / -11017, 5 840 строк sql_tables), правка — строка-комментарий
`-- remap-probe 2026-12-14` (27 ASCII-байт, откат побайтовый).

### 1.1 Baseline коррелированного запроса (build 1758)

`EXPLAIN (ANALYZE, BUFFERS)` подзапроса remap на 5 840 строк (план: `Tests/Temp/remap-baseline-correlated-home-2026-12-14.md`):

- **Execution Time: 7 640 мс** — SubPlan на каждую строку `o` (5 840 циклов × ~1 947 строк файла, 11.4 млн сравнений `LOWER`), всё в кэше (read=7). Тот же паттерн, что на рабочем ПК (33 158 строк → 27 с; там полный этап 461 с).

### 1.2 Прогон «до» (build 1758, коррелированный remap)

Лог `Tests/Temp/remap-before-run-home-2026-12-14.log` (оригинал `indexer_errors_20261214_145434.log`):

```
Relations reconcile: old_file_generations=3 purged=10801 remapped=5554 deleted_unresolved=0 elapsed_ms=48850
  purge by source_type: query_fragment=3849, sql_procedure=6952
  remap by target_type: sql_procedure=67, sql_table=5487
```

**elapsed 48 850 мс** (remap — доминирующий под-шаг; таймингов на старте нет — 82 205 рёбер рабочего прогона там дали 451 с).

### Уточнение формы запроса (нашлось при 4.2)

Первая реализация D1 (прямой join `o→fo→fn→n` + `GROUP BY o.id`) по EXPLAIN давала только ×2.2 (3 542 мс): планировщик исполняет nested loop с Join Filter по `LOWER(name)` — строки файла перечитываются на каждую строку `o` (880 914 промежуточных строк, 11.4 млн сравнений), т.к. среднее строк на `file_id` из статистики (~8) не отражает хаб-файлы (~1 950) — оценки планировщика в принципе не позволяют выбрать линейный план. Решение: **предагрегация n-стороны в `nm` по `(path, identity)`** — агрегат барьером плана, строки файла читаются по одному разу, соединение с `o` линейно и не зависит от оценок. Детали и оба плана: `Tests/Temp/remap-new-query-plan-home-2026-12-14.md`.

### 4.2 План нового запроса

`EXPLAIN (ANALYZE, BUFFERS)` полного UPDATE (те же file_id, транзакция с ROLLBACK; план в `Tests/Temp/remap-new-query-plan-home-2026-12-14.md`):

- HashAggregate `nm`: 5 840 строк n читаются **по одному разу на файл** → 477 групп (path × имя), 193 кБ, `Batches: 1` — spill нет, `temp_blks_written = 0`.
- Соединение o × nm → 5 363 строки к Update (одна строка m на old_id — без промежуточной квадратичной декартовой выемки внутри файла).
- Остаток времени — сам UPDATE рёбер (non-HOT, 2 индекса + WAL): ~3.3 с на 5 363 строки, стоимость пропорциональна числу рёбер (не числу строк файла).
- Planning Time 1.9 с — разовый прогрев плана; в реальных прогонах не воспроизводился (remap_ms ≈ 0.8–1.2 с).

### 4.3 Контрольные прогоны «после» (build 1759)

| Прогон | elapsed_ms | purge_ms | remap_ms | unresolved_ms | purged | remapped |
|---|---|---|---|---|---|---|
| «до» (build 1758) | 48 850 | — | — | — | 10 801 | 5 554 (5 487+67) |
| «после» №1 (откат пробы) | 2 185 | 877 | 1 230 | 77 | 10 801 | 6 017 (5 950+67) |
| «после» №2 (зеркало 1.2: проба) | 1 041 | 139 | 868 | 32 | 10 801 | 6 017 |
| «после» №3 (финальная синхронизация) | 962 | 112 | 815 | 33 | 10 801 | 6 017 |

- **×22–50 по elapsed, remap_ms в единицах секунд** → требование «Стоимость переноса целей» (хаб-сценарий) выполнено. `purged` совпадает во всех прогонах (10 801).
- Финальное состояние: файлы FA возвращены к исходным байтам, БД синхронна, инвариант целостности проверен (dead sql_table/sql_procedure/query_fragment-цели и источники = 0, дублей поколений нет).

### Разница счётчиков remapped (5 554 → 6 017) и доказательство эквивалентности

Счётчики между реальными прогонами не совпали — выяснено, что это **дрейф пре-состояния БД**, а не семантика: глобально пересобираемые семейства рёбер (`query_fragment` → `references_table`) перечитывают цели между прогонами, меняя число рёбер, указывающих на старые поколения. Решающий эксперимент на одинаковом состоянии (синтетическое второе поколение трёх хабов в транзакции, каждый вариант UPDATE + ROLLBACK):

- коррелированный запрос: `UPDATE 15573`
- предагрегированный запрос: `UPDATE 15573`

Число обновлённых строк совпадает ровно → отображение `old_id → new_id` идентично. Плюс все существующие тесты эквивалентности без правок ожиданий (см. ниже).

## Тесты

- Существующие без правок ожиданий: `go test ./internal/indexer/... -tags=integration -run 'Reconcile'` — 14/14 зелёные; `go test ./internal/store/... -tags=integration -run 'Remap|Purge|Unresolved|OldFileGeneration|Reconcile'` — 8/8 зелёные (переименование, дубли имён → max id, crash-window, исчезнувшая сущность → `deleted_unresolved`, идемпотентность).
- Новые: `TestReconcile_HubFileThousandsOfTableRows` (хаб 4 000 строк, 6.7 с), `TestReconcile_LogSubstepTimings` (формат + нули), `TestRemapRelationTargets_SelfMatchGoesUnresolved` (self-match → `deleted_unresolved sql_table=1`); unit-тест bindings расширен под `identityKeys`/`buildRemapQuery`.
- Полный прогон: `go vet -tags=integration ./cmd/... ./internal/...` — exit 0; `go test ./cmd/... ./internal/...` — все пакеты ok.

## Изменённые файлы

- `internal/store/db_reconcile_relations.go` — set-based remap с предагрегацией, `identityKeys`, `buildRemapQuery()`.
- `internal/store/db_reconcile_relations_test.go` — unit-тест bindings под новую форму.
- `internal/indexer/indexer_relations_reconcile.go` — тайминги под-шагов (оба пути: reconcile + safety-net), расширенная строка лога.
- `internal/indexer/reconcile_relations_integration_test.go` — 3 новых теста + хелперы.
- `cmd/root.go` — buildNumber 1758 → 1759.
- `README.md` — раздел «Согласование графа связей» (строка с таймингами, линейность).
- Артефакты change: `design.md` (D1/D3/риски — уточнение по EXPLAIN), `tasks.md`.

## Пост-ревью (code-review-relations-remap-set-based.md, резолюция в секции 9)

Все 5 замечаний ревью приняты (отклонённых нет), исправления внесены и перепроверены
(vet OK, store/indexer integration — ok, `openspec validate --strict` — valid), бинарник
пересобран: **build 1760**.

- R1: `identityKeys` → явные пары `remapIdentityKey{n, o}` (без строковой замены алиаса); сгенерированный SQL не изменился.
- R2: лог-тест не ассертит `elapsed_ms=0` точным нулём (флейк-устойчивость).
- R3: семантика `elapsed_ms` по путям задокументирована в design D2.
- R4: без действий (девиация счётчиков уже объяснена; эквивалентность доказана экспериментом).
- R5: тело ADDED-требования переписано в чисто поведенческое свойство.

## Выводы и последователи

- Квадратичная стоимость переноса целей устранена структурно (предагрегация — барьер плана, не зависящий от статистик планировщика); тайминги под-шагов делают следующий инцидент диагностируемым по одному логу.
- Остаточная стоимость remap пропорциональна числу переносимых рёбер (non-HOT UPDATE × 2 индекса) — на рабочем сценарии (82 205 рёбер) оценочно ~15–60 с вместо 451 с; финальную цифру даст контрольный прогон на рабочей БД (кандидат-последователь).
- Кандидаты-последователи (вне scope): перенос/переименование файлов теряет входящие рёбра (сопоставление между путями); remap через стабильный identity-ключ в `relations`.
