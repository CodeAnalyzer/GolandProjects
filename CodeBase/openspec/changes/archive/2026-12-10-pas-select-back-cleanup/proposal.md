## Why

Полный rebuild индексатора на 206 тыс. файлов тратит ~2 тыс. секунд на два per-file SELECT-back'а PAS-пайплайна, стоимость которых растёт с размером таблиц (O(N²) к корпусу): `FindPASFieldIDsByUnit` — parallel seq scan `pas_fields` (353 тыс. строк) на каждый PAS-файл (16 759 × 112 мс ≈ 1 876 c; на рабочем ПК 306 мс/вызов), `FindPASClassIDsByUnit` — seq scan `pas_classes` из-за отсутствия индекса по `unit_id` (ещё ~0.2-0.5 тыс. c). Экстраполяция на полный rebuild 770 тыс. файлов — оценочно ~19 тыс. c (≈5.3 ч) только на первом запросе. Исследование показало, что у field-SELECT-back'а единственный потребитель — регистрация pending-field — недостижим: условие регистрации (`ClassID==0 && ClassName!=""`) несовместимо с ключом БД (`COALESCE(pc.class_name,'')` даёт пустое имя класса у только что вставленной бесклассовой строки), а сами поля в Pascal всегда объявлены внутри своего класса (межфайловых ссылок нет; по БД cross-unit fields = 0). Поэтому вместо переноса в пост-резолв (исходный кандидат part-3) мёртвый путь удаляется целиком — меньше кода, тот же выигрыш, доказуемо нулевой дифф данных.

## What Changes

- **D1. Удалить мёртвый field SELECT-back**: запрос `FindPASFieldIDsByUnit` (`internal/store/db_lookup_pas.go:226`) и цикл резолва id полей в `parsePASFile` (`internal/indexer/indexer_sql_pas.go:995-1007`); вместе с ними — мёртвую pending-field механику: `PendingField`, `addPendingField`, поле `pendingFields` в shared-состоянии, ветку полей в `postProcessPASPending` (включая загрузку `fieldScopes`), `BatchUpdatePASFieldClass` и неиспользуемый `UpdatePASFieldClass`. Вставка полей (`BatchInsertPASFields`, COPY) и DFM-привязка полей (`FindPASFieldDFMLinkCandidates` + `BatchUpdatePASFieldDFMComponent`) не меняются.
- **D2. Добавить индекс `idx_pas_classes_unit_id ON pas_classes(unit_id)`** в DDL-список `InitSchema` и поднять `CurrentSchemaVersion` (v10 → v11) — по политике readonly-schema: существующие БД получают индекс штатной миграцией при следующем `init`/`update`.
- Ожидаемый эффект: полный rebuild локально 7 087 → ~4.7-5.0 тыс. c (−2.0-2.4 тыс. c), супер-линейный рост стоимости от размера корпуса снят; данные и схема (кроме нового индекса) без изменений.
- Вне скоупа: баг потери объявлений классов парсером (`Bug-reports/BUG-pas-parser-class-declaration-lost-20261210.md`), латентная несовместимость ключа SELECT-back для методов, per-row `INSERT INTO files`, advisory-хвосты и столлы, bulk-load.

## Capabilities

### New Capabilities

(нет)

### Modified Capabilities

- `indexing/pas-dfm-parsing`: добавляется требование к резолву id PAS-сущностей в per-file пайплайне — id полей не резолвятся обратной выборкой и не участвуют в pending-резолве (привязка полей к классам внутрифайловая), lookups внутри файловой транзакции не выполняют полнотабличных сканов (стоимость не зависит от размера корпуса).
- `infrastructure/database-schema`: добавляется требование индекса `idx_pas_classes_unit_id` на `pas_classes(unit_id)` — создание в `InitSchema`, миграция на существующих БД со сменой версии схемы.

## Impact

- **Код**: `internal/indexer/indexer_sql_pas.go` (удаление цикла), `internal/indexer/indexer_postprocess_pas.go` (удаление pending-field ветки), `internal/indexer/indexer.go` (поле `pendingFields`), `internal/store/db_lookup_pas.go` (удаление `FindPASFieldIDsByUnit`, `UpdatePASFieldClass`, `BatchUpdatePASFieldClass`), `internal/store/db_schema.go` (новый индекс + bump `CurrentSchemaVersion`).
- **Схема БД**: версия `codebase_schema_v10` → `codebase_schema_v11`; после замены бинарника read-only команды возвращают ошибку необходимости обновления схемы до первого `init`/`update` (readonly-schema-policy).
- **Данные**: нулевой дифф с baseline (symbols, pas_classes/methods/fields, привязки, include) — критерий приёмки.
- **Тесты**: юнит/интеграционные тесты эквивалентности (поля с нерезолвнутым классом, классы, символы) + структурная проверка плана `FindPASClassIDsByUnit` (index scan при отключённом seq scan).
- **Документация**: `Modifications/postgres-tuning-indexing-part-3.md` — ветка 3 закрывается по итогам приёмки.
