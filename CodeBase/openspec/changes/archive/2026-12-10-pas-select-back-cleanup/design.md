## Context

Мотивация — в proposal.md (раздел Why). Здесь — текущее устройство, важное для реализации.

PAS-пайплайн (`parsePASFile`, `internal/indexer/indexer_sql_pas.go`) работает в per-file транзакции: сущности вставляются через `COPY` (`pq.CopyIn`, id не возвращает), поэтому id «выбираются обратно» per-file SELECT'ами:

```
COPY pas_units   → FindPASUnitIDsByFile   (file_id, есть индекс)     ~0.1 мс   OK
COPY pas_classes → FindPASClassIDsByUnit  (unit_id, индекса НЕТ)     10-29 мс  seq scan
COPY pas_methods → FindPASMethodIDsByUnit (unit_id, есть индекс)     OK
COPY pas_fields  → FindPASFieldIDsByUnit  (OR + sort)                112-135 мс ← удаляется
```

`FindPASFieldIDsByUnit` (`internal/store/db_lookup_pas.go:226`): `WHERE pc.unit_id = $1 OR pf.class_id IS NULL ORDER BY pf.id DESC` — план: parallel seq scan `pas_fields` (353 тыс. строк, 2 parallel worker'а на вызов) + seq scan `pas_classes` + hash join + sort; 16 759 вызовов × 112 мс ≈ 1 876 c на полном rebuild (pg_stat 2026-12-08); на рабочем ПК 306 мс/вызов. Стоимость вызова ∝ размеру таблицы, число вызовов ∝ корпусу → O(N²); экстраполяция на 770 тыс. файлов — ~19 тыс. c.

Единственный потребитель результата — цикл в `parsePASFile` (`indexer_sql_pas.go:999-1007`), регистрирующий `addPendingField` для полей с нерезолвнутым классом. Путь недостижим:

- условие регистрации `field.ClassID == 0 && field.ClassName != ""` даёт ключ модели `lower(class)|lower(name)|line`;
- у только что вставленной строки `class_id` NULL → `COALESCE(pc.class_name, '')` даёт ключ БД `|lower(name)|line`;
- ключи не совпадают ни при каком `ClassName != ""` → `fieldID == 0` → `continue` до регистрации.

Дополнительные аргументы: в Pascal поле синтаксически внутри объявления своего класса (межфайловых ссылок поле→класс нет); по БД corpus: cross-unit fields = 0, `class_id IS NULL` = 0; единственный писатель `pas_fields.class_id` кроме INSERT — этот pending-путь.

`FindPASClassIDsByUnit` (`db_lookup_pas.go:158`) реально используется (id классов нужны сразу: привязка методов/полей, символы, pending классов для DFM-форм), но выполняет seq scan `pas_classes` (60 889 строк, ~10 мс warm) на каждый PAS-файл — индекса по `unit_id` нет (есть только `file_id`).

Ограничения: данные обязаны остаться байт-в-байт эквивалентными (кроме нового индекса); любое изменение DDL-списка требует bump `CurrentSchemaVersion` (readonly-schema-policy); COPY для `pas_fields` сохраняется (bulk-load путь).

## Goals / Non-Goals

**Goals:**

- Удалить из per-file пайплайна полнотабличный lookup `pas_fields` и мёртвую pending-field механику — снять O(N²) и ~1.9-2.3 тыс. c полного rebuild.
- Убрать seq scan `pas_classes` в lookup классов юнита индексом `pas_classes(unit_id)` — ещё ~0.2-0.5 тыс. c и снятие роста на больших корпусах.
- Доказуемый нулевой дифф данных и планов (кроме целевого) с baseline.

**Non-Goals:**

- Баг парсера потери объявлений классов (`Bug-reports/BUG-pas-parser-class-declaration-lost-20261210.md`) и латентная несовместимость ключа SELECT-back для методов — отдельные работы.
- Замена COPY на `INSERT … RETURNING` для fields/classes (D3-рецепт) — не требуется для выигрыша.
- `FindPASMethodIDsByUnit`, per-row `INSERT INTO files`, advisory-хвосты, столлы, bulk-load — другие ветки part-3.

## Decisions

### D1. Удаление мёртвого пути вместо переноса в пост-резолв

**Решение:** удалить `FindPASFieldIDsByUnit` и цикл в `parsePASFile` целиком вместе с pending-field механикой: `PendingField`, `addPendingField`, поле `pendingFields` в shared-состоянии (`indexer.go`), ветку полей в `postProcessPASPending` (включая загрузку `fieldScopes` и параметры `pendingFields`/`fieldScopes` в `resolvePASClassTargets`), `BatchUpdatePASFieldClass` и уже неиспользуемый `UpdatePASFieldClass`.

**Почему не исходный кандидат part-3 (pending-refs пост-резолв):** рецепт «проверен дважды», но здесь резолвать нечего — потребитель недостижим (см. Context), а структурно поле всегда в файле своего класса. Пост-резолв добавил бы код, который на корпусе не исполняется ни разу (непроверяем на реальных данных), и потребовал бы отдельного решения о семантике ключа. Удаление даёт тот же выигрыш с меньшим кодом.

**Почему не индекс под запрос:** индекс `pas_fields(class_id)` сделал бы мёртвый запрос дешёвым, но оставил бы 16 759 лишних round-trip'ов, мёртвый код и dead `LEFT JOIN pas_methods pm ON 1 = 0` в тексте запроса.

**Что не трогаем:** `BatchInsertPASFields` (COPY), `FindPASFieldDFMLinkCandidates` + `BatchUpdatePASFieldDFMComponent` (привязка полей к DFM-компонентам — независимая пост-фаза, работает по всем полям глобально), pending классов и методов (DFM-формы и привязка методов к классам).

**Эквивалентность:** текущий код не может зарегистрировать ни одного pending-field (ключи несовместимы по построению), удаление не меняет поведение ни на одном входе; единственное теоретическое отличие — исчезновение ложного срабатывания при коллизии натурального ключа внутри юнита (бесклассовое поле получало бы id чужой строки) — это устранение дефекта, а не изменение поведения.

### D2. Индекс `pas_classes(unit_id)` вместо INSERT … RETURNING

**Решение:** добавить в DDL-список `InitSchema` (`internal/store/db_schema.go`) `CREATE INDEX IF NOT EXISTS idx_pas_classes_unit_id ON pas_classes(unit_id)` и поднять `CurrentSchemaVersion` (`codebase_schema_v10` → `codebase_schema_v11`).

**Альтернатива — D3-рецепт** (`INSERT … SELECT unnest(…) RETURNING id, class_name, line_start` вместо COPY + SELECT-back): снимает и round-trip, и schema bump, но меняет путь вставки классов и требует маппинга id с воспроизведением текущей семантики дублей ключа (SELECT-back с `ORDER BY id DESC` и «первый выигрывает» = побеждает больший id). Для 1-10 классов на файл выигрыш D3 против индекса — доли миллисекунды на файл; индекс проще и не меняет вставку. D3 остаётся кандидатом на будущее, если понадобится убрать и этот round-trip.

**Сопровождение индекса:** `pas_classes` — 60 тыс. строк локально (~225 тыс. на 770 тыс. корпуса), один b-tree на `unit_id` — накладные расходы на COPY пренебрежимы; проверяется на приёмочном прогоне (copy-бакет не должен деградировать за пределы шума).

### D3. Верификация: нулевой дифф данных + планы + pg_stat

**Решение:** приёмка в три независимых среза (образец — `walk-phase-roundtrip-cleanup`):

1. **Данные:** полный rebuild с `pg_stat_statements_reset()` до запуска; сравнение с baseline по счётчикам таблиц (`pas_units`, `pas_classes`, `pas_methods`, `pas_fields`, `symbols`, `relations`, `include_directives`) и контрольным агрегатам (распределение `pas_fields.class_id IS NULL`, `symbols.owner_name`), spot-файлы (несколько PAS с классами/полями/`.inc`-хосты) сверяются построчно. Ожидание: полный нулевой дифф.
2. **Планы:** структурная проверка `FindPASClassIDsByUnit` при `enable_seqscan = off` — Index Scan по `idx_pas_classes_unit_id` (тест по образцу канарейки `idx_files_path`); `FindPASFieldIDsByUnit` отсутствует в кодовой базе и в pg_stat.
3. **pg_stat:** `FindPASFieldIDsByUnit` исчезает (−16 759 вызовов × 112 мс), среднее время `FindPASClassIDsByUnit` падает с 10-29 мс до <1 мс; итог полного rebuild ожидается 7 087 → ~4.7-5.0 тыс. c.

## Risks / Trade-offs

- [Скрытый потребитель pending-field] → доказательство недостижимости по построению (ключи), grep по использованию (единственный вызов — удаляемый цикл), полный дифф данных на приёмке; интеграционный тест (task 3.2) фиксирует инвариант: поле с нерезолвнутым классом (`class_id = NULL`) остаётся нетронутым пост-обработкой, ошибок нет, состав прочих сущностей не меняется. Природного парсерного входа для `ClassID=0 && ClassName!=""` у поля нет (поле синтаксически внутри объявления своего класса; `class_id IS NULL` = 0 в корпусе), поэтому тест симулирует состояние напрямую (`UPDATE pas_fields SET class_id = NULL`).
- [Planner не берёт новый индекс] → на реальном корпусе `pas_classes` велика, seq scan дороже index scan; структурный тест плана при `enable_seqscan=off` гарантирует доступность индекса; на пустой БД план может остаться seq scan — это нормально и тестом не требуется.
- [Накладные расходы индекса при bulk-load] → один b-tree на 60-225 тыс. строк; контролируется по copy-бакету приёмочного прогона (ожидание — в пределах шума).
- [Schema bump] → после замены бинарника до первого `init`/`update` read-only команды возвращают ошибку необходимости обновления схемы — штатное поведение readonly-schema-policy; откат бинарника безопасен: маркер `codebase_schema_v10` остаётся в `schema_migrations`, индекс безвреден для старой сборки.
- [Trade-off] class round-trip остаётся (per-file SELECT, становится <1 мс) — принято; альтернатива D3-рецепт отложена.
- [Trade-off] удаление `UpdatePASFieldClass` сужает API store — вызовов нет (включая тесты), считаем мёртвым кодом.

## Migration Plan

1. Замена бинарника (schema v11) → первый `codebase update` применяет миграцию: создаётся `idx_pas_classes_unit_id`, пишется маркер `codebase_schema_v11`.
2. До этого `update` read-only команды (`query`, `stats`, `mcp`) возвращают ошибку необходимости обновления схемы — ожидаемо и задокументировано.
3. Откат: возврат старого бинарника; `schema_migrations` хранит маркеры накопительно (v10 остаётся), индекс не мешает старой сборке; drop индекса не требуется.

## Open Questions

Нет вопросов, влияющих на спеки, подход или декомпозицию задач. Точный выигрыш в секундах фиксируется приёмочным прогоном.
