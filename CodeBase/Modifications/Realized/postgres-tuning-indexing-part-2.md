# Настройка PostgreSQL и производительность индексации CodeBase — часть 2

> Продолжение [`Realized/postgres-tuning-indexing.md`](Realized/postgres-tuning-indexing.md)
> (тюнинг 2026-11-13, резервы закрыты 2026-12-06). Здесь — открытые ветки и
> наблюдения по состоянию на 2026-12-06. Продолжение —
> [`postgres-tuning-indexing-part-3.md`](postgres-tuning-indexing-part-3.md)
> (полный rebuild 2026-12-07: часть веток закрыта, «батчинг» переоткрыт).

## Контекст

Часть 1 закрыта: per-file профилирование и pg_stat_statements реализованы
(change `2026-12-04-indexer-per-file-profiling`), точечный include-резолв
устранён (change `2026-12-04-batch-include-resolution`, схема v9→v10). Тюнинг
PostgreSQL из части 1 остаётся рабочим без изменений (чекпойнты 836 timed /
1 requested — WAL-настройки покрывают нагрузку). Центр тяжести сместился с
per-file транзакции на **пост-обработку**.

## Наблюдения: инкрементальный update после git pull (build 1743, 2026-12-05)

Прогон на рабочем ПК (`C:\NT\FA#\7.2GIT`, 12 воркеров, артефакты
`Tests/Work_PC`: `codebase_update_stats.md`, `codebase_index_profiler.ndjson`,
`pg_stat_statements.md`): **311 c**, scanned 777 939 → indexed 363
(285 updated / 78 added / 1 deleted), pre-filtered 735 805, errors=0, failed=0.
NDJSON пересчитан независимо — все агрегаты и поязыковые счётчики сходятся со
сводкой.

| Фаза | Время | Доля |
|---|---|---|
| Prep (misc+discovery+safety-net+state) | 58.6 c | 19% |
| Walk (wall-clock) | 54.3 c | 17% |
| Parse+save (Σ воркеров) | 111.6 c | уложилось в walk-окно |
| **Пост-обработка** | **183.1 c** | **59%** |

Ключевые наблюдения:

- **Пост-обработка — доминант инкрементального прогона** (59%): таблицы-резолв,
  spec-профили, relations, ANALYZE — см. таблицу ниже.
- **Parse-фаза уложилась в walk-окно** (`ProcessMs=0`, parallel efficiency 2.1x —
  в среднем заняты ~2 из 12 воркеров): при 363 файлах воркеры простаивают в
  ожидании walk, вставки не лимитируют прогон.
- **0.30 c/файл parse Σ** — минимум за историю наблюдений. Динамика per-file
  стоимости (батчи разного размера, абсолюты несопоставимы):
  build 1694 (21 696 инд.) 2.90 c → 1699 (2 622) 1.97 → 1703 (9 164) 4.01 →
  1712 (35 171) 3.89 → **1743 (363) 0.30** (тёплый кэш + устранение точечных
  SELECT-резолвов).
- **«Постоянный пол» инкрементального прогона**: walk 54.3 c +
  `BackfillFilesFromSources` 18.1 c + ANALYZE 14.5 c ≈ **90 c** независимо от
  числа изменённых файлов (обход 778k + глобальные операции).
- **Разовая стоимость миграции v10**: CREATE INDEX 10.1 + 8.4 = 18.5 c
  (уплачена рабочими БД при первом прогоне build 1743).
- **Include-резолв в топ-25 pg_stat_statements отсутствует** — подтверждение
  batch-include-resolution на второй БД (первая — fa-cards в change'е).
- CPU-остаток = 51.5 из 110.7 c (47%) Σ parse — см. ветку «профилировщик».
- Аутлаеры per-file: `LoanBureau_Fill_BCH_CREXML.sql` (обе ветки, 6.6/6.2 c,
  ~6 c чистого CPU — парсинг тяжёлого SQL); `DEALMAIN.H` (copy 4 064 мc при
  cpu 223 мc — большой объём COPY); `ReCalcPlanAmount_GetObjects.sql`
  (exec 2 426 мc); MD-спеки (exec 1.1–1.5 c/файл).
- Mojibake при сохранении консольного вывода в файл (теряются Σ/«−»): перед
  прогоном `[Console]::OutputEncoding=[Text.Encoding]::UTF8`, вывод через
  `Tee-Object`, либо `chcp 65001`.

## Открытые ветки

### 1. Серверные (из части 1, не реализованы)

1. **`effective_cache_size` 4GB → ~24GB** — влияет только на планировщик, дёшево.
   Своевременно: текущие топы серверного времени — пост-обработочные SELECT'ы
   (таблицы-резолв 703 мc mean, spec-директории 471 мc mean), чьи планы могут
   улучшиться. RAM 32GB, shared_buffers 8GB.
2. **Autovacuum churn-таблиц пост-обработки** (данные части 1, build 1712):
   pas_fields 49.6% dead (порог AV превышен в 5x, last_autovacuum NULL),
   pas_methods 21.2%, dfm_components 13.1% — голодание 3 воркеров на
   гигантских таблицах. Резервы: разовый `VACUUM (ANALYZE)` после больших
   update'ов (индексатор делает только ANALYZE), per-table
   `autovacuum_vacuum_scale_factor=0.05`, поднять
   `autovacuum_vacuum_cost_limit`/`autovacuum_max_workers`. Бьёт в UPDATE-фазу
   пост-обработки (relations remap 2×10.2 c).
3. **trc_events 2.5GB / desc_embeddings 1.2GB** — очистка старых сессий /
   вынос из горячей части: снизить давление на кэш 8GB при 35GB+ данных
   (relations 10GB, query_fragments 7.3GB, symbols 6.6GB).

### 2. Пост-обработка — новый доминант (59% инкрементального прогона)

pg_stat_statements build 1743, Work_PC (NB: копится с последнего reset — перед
замером сбрасывать):

| Запрос | total | calls × mean | Идея |
|---|---|---|---|
| `FindLatestSQLTableIDsByNames` (`db_lookup_sql.go:119`) | 50.6 c | 72 × 703 мc | функциональный индекс `LOWER(table_name)` по образцу v10 / укрупнение чанков |
| `hasSpecDirectory` (`db_lookup_spec_profile.go:432`) | 48.0 c | 102 × 471 мc | EXISTS c JOIN files всего scan_run (778k) и REPLACE по rel_path, per config×directory — кэш root_path / материализация директорий |
| COPY relations | 30.4 c | 366 | вставка relations |
| UPDATE relations remap | 20.5 c | 2 × 10.2 c | известный кандидат из batch-include |
| `BackfillFilesFromSources` (`db_products.go:136`) | 18.1 c | 1 | prep discovery; LIKE без индексного диапазона (план зафиксирован тестом) |
| ANALYZE (15 таблиц) | 14.5 c | 1 | постоянная стоимость каждого update — условность/сэмплирование |
| DELETE files `FilesByPathsExcept` | 14.0 c | 1 | известный кандидат из batch-include |
| advisory-lock | 13.0 c | 18 557 × 0.7 мc | per-file txn + пост-обработка |

### 3. Кандидаты-последователи batch-include-resolution (из design change'а)

- переразрешение прошлых `resolved_file_id IS NULL` — **закрыто** полным
  rebuild 2026-12-07: 38 068 dangling-ссылок перерезолвлены (SQL NULL
  37 591→40, TPR 453→52, H 373→272), см.
  [`postgres-tuning-indexing-part-3.md`](postgres-tuning-indexing-part-3.md);
- remap директив **неизменённых** источников при изменении только цели
  (pre-existing висячие ссылки);
- trgm-GIN для H-fallback (сейчас seq-scan `LIKE ANY` по чанку basename);
- `{$I}` в PAS-пайплайне — **закрыто** change `2026-12-07-pas-inc-include-graph`
  (build 1746): PAS/INC-директивы 20 752, resolved 99.04%, см.
  [`Realized/index-inc-pas-fragments.md`](Realized/index-inc-pas-fragments.md).

### 4. Открытые ветки профилировщика (из design 2026-12-04-indexer-per-file-profiling)

- **CPU-остаток доминирует** (47% Σ parse на инкрементальном прогоне):
  «вторая итерация» — раскладка residual по парсерам (decode vs parse vs
  Go-клей); тяжёлые CPU-файлы: `LoanBureau_Fill_BCH_CREXML.sql` 6.2 c.
- `UpsertSpecChange` (MD) попадает в copy-бакет (advisory-lock + SELECT через
  `withCopyInTxCtx`) — перевод на маршрутизируемые вызовы
  `ExecContext`/`QueryRowContext` (кандидат-последователь из ревью).
- `query_ns` занижен для многорядных SELECT-back (чтение строк уходит в остаток)
  — обёртка `*sql.Rows` с замером до `Close()` (вторая итерация).

### 5. Пониженные в приоритете

- **Батчинг транзакций** (резерв №1 части 1): Σ commit = 76.7 мc на 363 файла —
  COMMIT не узкое место; главный DB-wait устранён batch-include. Теоретический
  резерв для full-init больших батчей (3.9 c/файл) — требует свежей раскладки
  на большом батче до какого-либо дизайна.

## Мониторинг

Разделы «Мониторинг» и «Мониторинг после прогона build 1712» части 1 остаются
актуальными (чекпойнты, dead tuples, размеры таблиц):
[`Realized/postgres-tuning-indexing.md`](Realized/postgres-tuning-indexing.md).
Перед замером профиля запросов — `pg_stat_statements_reset()`.
