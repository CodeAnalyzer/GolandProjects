# Implementation report: pas-select-back-cleanup

**Дата:** 2026-12-10
**Build:** 1751 (schema `codebase_schema_v11`)
**Статус:** реализовано и принято на корпусе (полный rebuild 2026-12-10, errors=0)

## Что сделано

**D1 — удаление мёртвого field SELECT-back:**
- `internal/indexer/indexer_sql_pas.go` — удалён вызов `FindPASFieldIDsByUnit` и цикл резолва id полей с `addPendingField`; построение `fieldsBatch`, `BatchInsertPASFields` (COPY) и `stats.PASFields` без изменений.
- `internal/store/db_lookup_pas.go` — удалены `FindPASFieldIDsByUnit`, `BatchUpdatePASFieldClass`, `UpdatePASFieldClass` (последний уже был без вызовов). `BuildPASFieldLookupKey` сохранён как спецификация формата ключа (test-only).
- `internal/indexer/indexer_postprocess_pas.go` — удалены `PendingField`, `addPendingField`, ветка полей в `postProcessPASPending` (загрузка `fieldScopes`, формирование `fieldClassPairs`), параметры `pendingFields`/`fieldScopes` из `resolvePASClassTargets`.
- `internal/indexer/indexer.go` — удалено поле `pendingFields` и его инициализация; комментарий приведён к «методов с отсутствующими классами».

**D2 — индекс `pas_classes(unit_id)`:**
- `internal/store/db_schema.go` — `CREATE INDEX IF NOT EXISTS idx_pas_classes_unit_id ON pas_classes(unit_id)`; `CurrentSchemaVersion` v10 → v11.

**Тесты (5 новых, все зелёные):**
- `internal/store/db_pas_classes_unit_idx_integration_test.go` — создание индекса InitSchema (2.1), миграция с v10 + read-only канарейка (2.2), структурный EXPLAIN при `enable_seqscan=off` (2.3).
- `internal/indexer/indexer_pas_fields_integration_test.go` — индексация фикстуры: поля с `class_id` класса того же файла, символы, каскадное пересоздание при `Update` (3.1); поле с нерезолвнутым классом переживает пост-обработку без изменений (3.2).
- Регрессия (3.3): `go build ./...`, `go vet ./...`, unit + integration тесты `internal/store` и `internal/indexer` — ноль падений.

## Приёмка на корпусе

Прогон: `codebase update --modified=false`, build 1751, локальный ПК, 12 воркеров,
206 559 файлов. Сервер: shared_buffers 4 ГБ, max_wal_size 8 ГБ, min_wal_size 1 ГБ,
checkpoint_timeout 900 c, synchronous_commit=off; `pg_stat_statements_reset()` до
запуска. Вывод CLI — `Logs/CodeBase-update-after-20261210.md`; срез pg_stat и
сверки — `Tests/Temp/pas-select-back-accept-20261210.txt` (снят первым, до
посторонних запросов).

### Тайминги

| Метрика | baseline 2026-12-08 (1749) | after 2026-12-10 (1751) | Δ |
|---|---|---|---|
| Полный прогон | 7 087 c | **6 875 c** (14:55:45→16:50:20) | **−212 c (−3.0%)** |
| Walk+save (wall) | 4 782 c | 4 795 c | +13 c (+0.3%, шум) |
| Post-processing | 2 220 c | 1 989 c | −230 c (в пределах дисперсии LSA/ANALYZE) |
| Parse (Σ workers) | 54 198 c | 53 544 c | −654 c |
| Prep misc | 3.1 c | 13.5 c | +10 c — миграция v11 (полный DDL-проход после bump) |
| errors | 0 | 0 | = |

### pg_stat_statements

| Запрос | baseline | after | Δ серверного времени |
|---|---|---|---|
| Field SELECT-back (`FROM pas_fields pf … OR pf.class_id IS NULL`) | 16 759 × 111.96 мс = **1 876 c** | **0 строк** | −1 876 c |
| Lookup классов юнита (`FindPASClassIDsByUnit`) | seq scan, 10-29 мс/вызов | 16 759 × **0.02 мс** = **348 мс** | ≈ −0.2-0.5 тыс. c; стоимость перестала зависеть от размера таблицы |

Индекс `idx_pas_classes_unit_id` создан миграцией; в `schema_migrations` остаются
оба маркера (v10 + v11) — откат бинарника безопасен, как задокументировано в design.

### Эквивалентность данных — нулевой дифф

| Проверка | baseline | after |
|---|---|---|
| PAS: units / classes / methods / fields | 16 759 / 60 889 / 979 841 / 353 061 | **совпадает** |
| SQL: procedures / tables / columns / defines | 60 256 / 1 584 600 / 3 993 605 / 2 446 271 | **совпадает** |
| query_fragments / include_directives | 2 409 378 / 308 993 | **совпадает** |
| Report / API XML / Spec entities | 6 672+12 513+5 798+3 583 / 22 296+99 405+59 252+426 146+12 620 / 15+3 028+20 325+34 610+702+655 | **совпадает** |
| `pas_fields.class_id IS NULL` | 0 | **0** |
| Методы: total / classless / with class | 979 841 / 46 783 / 933 058 | **совпадает** |
| Символы PAS-методов | 975 232 | **975 232** |
| Бесклассовые со символами: standalone / owner | 42 174 / 0 | **совпадает** |
| Бесклассовые без символов | 4 609 | **4 609** |
| cross-unit fields / cross-file methods | 0 / 0 | **0 / 0** |
| Spot: FctPS_PreCalc_F.pas (classes/methods/fields) | 0 / 15 / 0 | **0 / 15 / 0** |
| Spot: SMRepStream.pas | 0 / 27 / 0 | **0 / 27 / 0** |

Spot-числа сняты запросом секции `SPOT_FILES` из
`Tests/Temp/pas-select-back-accept.sql` (фильтр `rel_path IN (...)`); в
первичном txt-срезе секция была оборвана конвейером съёма — строки и
пояснение дописаны при закрытии code-review F2 (см. примечание в txt).

Для справки (новые контрольные значения для будущих baseline): relations
5 119 504, symbols 5 836 481 — в отчётах 2026-12-08 этих сумм нет, эквивалентность
подтверждена всеми зафиксированными счётчиками и PAS-инвариантами.

## Оценка против прогноза design (D3)

- **Прогноз:** 7 087 → ~4.7-5.0 тыс. c. **Факт:** 6 875 c (−212 c, −3.0%); walk без изменений (+0.3%, шум).
- **Причина отклонения:** walk-фаза локально server-COPY-bound — клиентские query-ожидания перекрывались с COPY, и убранные ~1.9-2.4 тыс. c серверного времени не сократили wall, а перераспределились: COPY symbols 9.3→10.7 тыс. c (+15%), INSERT files 2.08→2.83 тыс. c (mean 10.06→13.71 мс) — серверная загрузка и дисперсия прогонов. Это соответствует прямой оговорке part-3: «Суммы pg_stat не аддитивны: ожидания воркеров перекрываются, выигрыши не складываются» — прогноз D3 её недооценил.
- **Классификация: приемлемо.** Подтверждены главные цели ветки 3: (1) O(N²)-запрос снят полностью — на корпусе 770 тыс. это оценочные ~19 тыс. c серверного времени, которые больше не возникнут; (2) lookup классов перестал расти с размером таблицы (0.02 мс через индекс вместо seq scan); (3) данные байт-в-байт, errors=0; (4) миграция и откат штатны. Локальный wall-выигрыш мал — прогноз был оптимистичным, действий не требует.

## Наблюдения (вне скоупа)

- `INSERT INTO files … RETURNING id`: 2.08 → 2.83 тыс. c серверного времени (mean 10.06 → 13.71 мс) — ветка 2 part-3, не затронута; рост объясняется перераспределением загрузки/дисперсией.
- Баг потери объявлений классов парсером (`Bug-reports/BUG-pas-parser-class-declaration-lost-20261210.md`) не затронут: spot-файлы идентичны baseline (классы по-прежнему не извлечены — ожидаемо, парсер в change не входил).
- `Tests/Temp/pas-select-back-accept.ps1` изначально не парсился PowerShell 5.1 (UTF-8 без BOM → кириллица читалась как ANSI); файл пересохранён с BOM, срез снят ASCII-only вариантом `pas-select-back-accept.sql`.

## Файлы

- Код: `internal/indexer/indexer_sql_pas.go`, `internal/indexer/indexer_postprocess_pas.go`, `internal/indexer/indexer.go`, `internal/store/db_lookup_pas.go`, `internal/store/db_schema.go`.
- Тесты: `internal/store/db_pas_classes_unit_idx_integration_test.go`, `internal/indexer/indexer_pas_fields_integration_test.go`.
- Приёмка: `Logs/CodeBase-update-after-20261210.md`, `Tests/Temp/pas-select-back-accept-20261210.txt` (+ `.sql`, `.ps1`).
- Документация: `Modifications/postgres-tuning-indexing-part-3.md` (ветка 3 закрыта).
