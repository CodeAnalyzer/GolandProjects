# Настройка PostgreSQL для индексации CodeBase

> **Статус (2026-12-06): резервы закрыты/переоценены, документ перенесён в `Realized/`.**
> Открытые ветки и свежие наблюдения (после закрытия резервов) —
> [`postgres-tuning-indexing-part-2.md`](../postgres-tuning-indexing-part-2.md).

## Контекст

`codebase update` выполняет per-file транзакцию (`WithBatchTxCtx`: INSERT + SELECT-back + COMMIT
на каждый файл) с 12 параллельными воркерами. С переходом на многоветочную модель
(несколько git-каталогов продуктов FA в одном корне, одна БД) объём вырос ~3.5x:
scanned 200k → 700k+ файлов, symbols 21M строк, query_fragments 8.8M, суммарно ~14GB
B-tree индексов. Рабочая точка вышла из кэша — скорость вставок деградировала с ~1.2 до
3.6 c/файл (измерение: Parse Σ workers / indexed files).

Раздувание таблиц (dead tuples) НЕ является причиной: autovacuum работает, максимум
14% у spec_scenarios. Причина — объём + частые чекпойнты + fsync на каждый COMMIT.

## Применённый тюнинг (проверено 2026-11-13)

Требуются права: `ALTER SYSTEM` (is_superuser=on в SQL); прав на редактирование
postgresql.conf на уровне ОС не нужно. `shared_buffers` — postmaster-level, требует
рестарта сервера (перезагрузки машины/службы); остальные параметры применяются
`pg_reload_conf()` к новым сессиям.

```sql
-- fsync на COMMIT больше не ждёт диска (риск: при аварийном падении ОС можно
-- потерять несколько последних транзакций; целостность БД не нарушается).
-- Для однопользовательской рабочей БД индексации — приемлемо.
ALTER DATABASE codebase SET synchronous_commit = off;

ALTER SYSTEM SET max_wal_size = '16GB';      -- было 1GB: частые чекпойнты, fsync-шторм
ALTER SYSTEM SET min_wal_size = '4GB';
ALTER SYSTEM SET checkpoint_timeout = '15min';  -- было 5min
ALTER SYSTEM SET shared_buffers = '8GB';     -- было 2GB (изначально 128MB!) при RAM 32GB
SELECT pg_reload_conf();
-- после рестарта проверить, что pending_restart = false:
SELECT name, setting, source, pending_restart FROM pg_settings
WHERE name IN ('checkpoint_timeout','max_wal_size','min_wal_size','shared_buffers','synchronous_commit');
```

Не менялось: `work_mem=4MB`, `maintenance_work_mem=64MB`, `effective_cache_size=4GB`
(стоит поднять до ~24GB при следующей ревизии — влияет только на планировщик),
`checkpoint_completion_target=0.9`.

## Результат A/B (build 1694, 12 воркеров, C:\NT\FA#\7.2GIT)

| Метрика | До тюнинга (18:50) | После (22:34, +65% файлов) | Ускорение на файл |
|---|---|---|---|
| scanned / indexed / post-processed | 702129 / 13161 / 4594 | 724309 / 21696 / 5617 | — |
| Walk+save wall | 66.2 мин | 88.2 мин | 301.9 → 244.1 ms/файл (1.24x) |
| Parse Σ / файл | 3.59 c | 2.90 c | 1.24x |
| Post-processing wall | 40.3 мин | 31.6 мин | 526 → 337 ms/файл (1.56x) |
| Всего | 107.4 мин | 120.6 мин | — |

Контрфакт: та же нагрузка (21696 файлов) на старых настройках ≈ 160 мин → экономия
~25%. Эффект умеренный: узкое место — сам паттерн per-file транзакции на разросшейся
БД, а не только чекпойнты/fsync. Разрыв с историческими 1.2 c/файл остаётся ~2.4x.

## Результат: инкрементальный update (build 1699, 2026-11-15)

Прогон `codebase update` на том же корне `C:\NT\FA#\7.2GIT` (12 воркеров), тот же
тюнинг PostgreSQL, CodeBase 0.9.5 build 1699. Инкрементальный: из 727274
просканированных файлов переиндексировано только 2622 (0.36% — сработал pre-filter
по mtime+size/hash), ошибок 0. Старт 18:29:36, финиш 18:40:28 → **10 мин 52 с (652 с)**.

| Фаза | Значение | На файл |
|---|---|---|
| Prep misc | 198 ms | — |
| Prep discovery | 18728 ms | — |
| Prep safety-net | 6125 ms | — |
| Prep load state | 8613 ms | — |
| Walk+save wall | 477.4 s (7.96 мин) | 0.66 ms/скан, 182 ms/индекс |
| Save (Σ workers) | 4514 ms | 1.7 ms/индекс |
| Parse (Σ workers) | 5170.1 s (86.2 мин) | 1.97 c/индекс |
| Parallel efficiency | 10.8x (90% от 12) | — |
| Post-processing | 128.7 s (2.15 мин) | 150 ms/post-processed |
| Итого (наблюдаемое) | 652 s (10.9 мин) | — |

Prep суммарно ≈ 33.7 s; Walk+save + Post-processing ≈ 606 s; остаток ~12 s —
финальные шаги (ANALYZE и пр.).

Сравнение с build 1694 (там переиндексировано 21696 файлов, поэтому абсолютные
значения несопоставимы — сравниваем per-file):

| Метрика на файл | build 1694 | build 1699 | Ускорение |
|---|---|---|---|
| Walk+save, ms/индекс | 244.1 | 182.1 | 1.34x |
| Parse Σ, c/индекс | 2.90 | 1.97 | 1.47x |
| Post-processing, ms/post-processed | 337 | 149.7 | 2.25x |

Parse-wall ≈ Σ/10.8 = 478.7 s практически совпадает с Walk+save wall (477.4 s):
фаза walk целиком определяется парсингом, а не I/O обхода. При малом батче (2622)
абсолютное время прогона определяется обходом всех 727k файлов (7.96 мин) и
глобальной пост-обработкой (2.15 мин), а не вставками.

Интерпретация: тюнинг остаётся рабочим. Parse Σ на файл 1.97 c — заметно ниже
2.90 c (build 1694) и ближе к историческим ~1.2 c. Разрыв с 1.2 c всё ещё есть, но
на малом инкрементальном батче per-file метрика шумная (кэш, состав изменённых
файлов); для чистого A/B нужен прогон на сопоставимом объёме изменённых файлов.

## Результат: добавлена ещё одна ветка (build 1703, 2026-11-16)

В корень `C:\NT\FA#\7.2GIT` добавлена ещё одна продуктовая ветка: scanned вырос
727274 → 736944 (+9.7k), переиндексировано 9164 файла, post-processed 3767,
ошибок 0. Тот же тюнинг PostgreSQL, 12 воркеров. Старт 22:35:04, финиш 00:06:02 →
**1 ч 31 мин (5458 с)**.

| Фаза | Значение | На файл |
|---|---|---|
| Prep misc | 216 ms | — |
| Prep discovery | 18334 ms | — |
| Prep safety-net | 6165 ms | — |
| Prep load state | 8966 ms | — |
| Walk+save wall | 3087.1 s (51.5 мин) | 4.2 ms/скан, 336.8 ms/индекс |
| Save (Σ workers) | 48.6 s | 5.3 ms/индекс |
| Parse (Σ workers) | 36737.6 s (612.3 мин) | 4.01 c/индекс |
| Parallel efficiency | 11.9x (99% от 12) | — |
| Parse+insert (post-walk) | 1.3 s | — |
| Post-processing | 2322 s (38.7 мин) | 616 ms/post-processed |
| Итого (наблюдаемое) | 5458 s (91 мин) | — |

Parse-wall ≈ Σ/11.9 = 3087.2 s — снова совпадает с Walk+save wall: фаза walk
целиком определяется парсингом. Prep ≈ 33.7 s; остаток ~15 s — parse+insert и
финальные шаги (ANALYZE, LSA spec/desc).

Per-file динамика по прогонам (батчи разного размера — абсолюты несопоставимы):

| Метрика на файл | build 1694 (21696 инд.) | build 1699 (2622 инд.) | build 1703 (9164 инд.) |
|---|---|---|---|
| Walk+save, ms/индекс | 244.1 | 182.1 | 336.8 |
| Parse Σ, c/индекс | 2.90 | 1.97 | 4.01 |
| Post-processing, ms/post-processed | 337 | 149.7 | 616 |

Интерпретация: после добавления ветки per-file метрики деградировали (Parse Σ
2.90 → 4.01 c/индекс, post-processing 337 → 616 ms) — БД выросла ещё на ~10k
файлов, и снова вышел за пределы кэша. Это подтверждает диагноз: доминирует
per-file транзакция на разросшихся B-tree, а не чекпойнты/fsync. Прогон 1699
(1.97 c) выглядит оптимистичным именно из-за малого батча (2622 файла, тёплый
кэш после предыдущих прогонов). Приоритет — батчинг транзакций (резерв №1).

## Результат: самый большой батч (build 1712, 2026-11-21/22)

Очередной прогон `codebase update` на `C:\NT\FA#\7.2GIT` (12 воркеров), тот же тюнинг
PostgreSQL, CodeBase 0.9.5 build 1712. scanned вырос 736944 → 775864 (+38.9k — в корне
появились новые файлы/ветка), переиндексировано 35171 файл, post-processed 14518,
**ошибок 1** (впервые ненулевой счётчик). Старт 23:37:39 (21-го), финиш 03:29:14 →
**3 ч 51 мин 35 с (13895 с)**.

| Фаза | Значение | На файл |
|---|---|---|
| Prep misc | 240 ms | — |
| Prep discovery | 20294 ms | — |
| Prep safety-net | 6622 ms | — |
| Prep load state | 9622 ms | — |
| Walk+save wall | 11438.8 s (190.6 мин) | 14.7 ms/скан, 325.2 ms/индекс |
| Save (Σ workers) | 120.9 s | 3.4 ms/индекс |
| Parse (Σ workers) | 136938.6 s (38.0 ч Σ) | 3.89 c/индекс |
| Parallel efficiency | 12.0x (100% от 12) | — |
| Parse+insert (post-walk) | 1.9 s | — |
| Post-processing | 2402.9 s (40.0 мин) | 165.5 ms/post-processed |
| Итого (наблюдаемое) | 13895 s (231.6 мин) | — |

Parse-wall ≈ Σ/12.0 = 11411.6 s — снова совпадает с Walk+save wall (11438.8 s):
фаза walk по-прежнему целиком определяется парсингом. Prep ≈ 36.8 s; остаток ~14 s —
parse+insert и финальные шаги (ANALYZE, LSA spec/desc).

Per-file динамика по прогонам (батчи разного размера — абсолюты несопоставимы):

| Метрика на файл | build 1694 (21696 инд.) | build 1699 (2622 инд.) | build 1703 (9164 инд.) | build 1712 (35171 инд.) |
|---|---|---|---|---|
| Walk+save, ms/индекс | 244.1 | 182.1 | 336.8 | 325.2 |
| Parse Σ, c/индекс | 2.90 | 1.97 | 4.01 | 3.89 |
| Post-processing, ms/post-processed | 337 | 149.7 | 616 | 165.5 |

Интерпретация: на самом большом батче (35171) Parse Σ 3.89 c/индекс — между
1694 (2.90) и 1703 (4.01): per-file стоимость вставки стабилизировалась в районе
~3.9 c, что подтверждает диагноз «per-file транзакция на разросшихся B-tree».
Post-processing вернулся к лучшим значениям (165.5 мс против 616 у 1703) —
пост-обработка чувствительна к составу батча/кэшу, а не к общему размеру БД.
Приоритет остаётся за батчингом транзакций (резерв №1).

## Дальнейшие резервы

1. **Батчинг транзакций в индексаторе**: COMMIT раз в N файлов вместо каждого —
   радикально срезает overhead, но меняет семантику восстановления после ошибки
   (нужен дизайн: re-rollback недозакрытого батча).
2. **Per-file профилирование** в `processFileCtx`: мин/медиана/макс + top-20 тяжёлых
   файлов в лог — чтобы понять, куда уходит 2.9 c (CPU-парсинг, SELECT-back, CopyIn, COMMIT).
3. `shared_preload_libraries='pg_stat_statements'` (нужен рестарт) — фактический
   профиль запросов вместо догадок.

## Мониторинг

```sql
-- чекпойнты: num_requested > num_timed — WAL не хватает
-- (PG 17+: статистика чекпойнтов перенесена из pg_stat_bgwriter в pg_stat_checkpointer;
-- в PG <=16 было: SELECT checkpoints_timed, checkpoints_req, buffers_checkpoint FROM pg_stat_bgwriter)
SELECT num_timed AS checkpoints_timed,
       num_requested AS checkpoints_req,
       buffers_written AS buffers_checkpoint
FROM pg_stat_checkpointer;

-- мёртвые кортежи (раздувание)
SELECT relname, n_live_tup, n_dead_tup,
       round(100.0*n_dead_tup/nullif(n_live_tup+n_dead_tup,0),1) AS dead_pct,
       pg_size_pretty(pg_total_relation_size(relid)) AS size, last_autovacuum
FROM pg_stat_user_tables ORDER BY n_dead_tup DESC LIMIT 15;

-- топ таблиц/индексов по размеру
SELECT relname, pg_size_pretty(pg_total_relation_size(relid)) FROM pg_stat_user_tables
ORDER BY pg_total_relation_size(relid) DESC LIMIT 15;
```

После каждого update выполняется ANALYZE (без VACUUM) — `db_analyze.go`.

## Мониторинг после прогона build 1712 (2026-11-22)

**Чекпойнты: тюнинг работает.** `num_timed=836` против `num_requested=1` — запрошенных
чекпойнтов практически нет, WAL-настройки (16GB / 15 мин) покрывают нагрузку.
836 × 15 мин ≈ 8.7 сут — сходится с датой применения тюнинга (2026-11-13). Средний
чекпойнт пишет 3.84M buffers / 837 ≈ 36 MB (0.45% от shared_buffers 8GB) —
fsync-шторма нет.

**Dead tuples: глобально не проблема, но есть локальные аномалии.** Крупнейшие
таблицы <1% (sql_columns 0.7%, query_fragments 0.9%, symbols 0.2%), autovacuum
отрабатывал по ходу прогона (last_autovacuum внутри окна 23:40–02:28). Аномалии —
mid-size таблицы, где autovacuum ни разу не запускался (last_autovacuum NULL):

| Таблица | dead_pct | n_dead_tup | Порог AV (0.2) |
|---|---|---|---|
| pas_fields | 49.6% | 58489 | ~11.9k — превышен в 5x |
| pas_methods | 21.2% | 16423 | ~12.3k — превышен |
| dfm_components | 13.1% | 7551 | ~10.1k — не достигнут |
| sql_procedures | 8.6% | 20504 | ~43.8k — не достигнут |
| sql_index_definitions | 5.7% | 13014 | ~43.4k — не достигнут |

Dead-кортежи порождены UPDATE-фазой пост-обработки. Причины по таблицам (проверено
по коду):

- **pas_fields / pas_methods / sql_procedures** — паттерн «INSERT с NULL → глобальный
  backfill UPDATE»: отложенный резолв обновляет class_id/dfm_component_id
  (`db_lookup_pas.go`: UpdatePASFieldClass/DFMComponent + batch-варианты), FTS-бэкфилл
  обновляет search_vector (`db_fts.go:28`). Каждый UPDATE = мёртвая версия строки;
  у pas_fields затронута почти каждая строка (dead 58.5k ≈ live 59.3k).
- **dfm_components / sql_index_definitions** — INSERT-only (COPY, UPDATE в коде нет):
  dead от каскадных DELETE при переиндексации изменившихся файлов; накопились с
  рестарта из-за добавления веток (1703: +9.7k, 1712: +38.9k файлов).
- **last_autovacuum NULL — голодание воркеров**: непустой last_autovacuum только у
  гигантских таблиц — это insert-triggered vacuum (порог 1000+0.2×reltuples пробивают
  миллионы COPY-вставок). При дефолтных autovacuum_max_workers=3 и cost_limit=200
  вакуум 7–10GB таблицы идёт часами, воркеры хронически заняты крупными таблицами,
  mid-size не получают слот, даже превысив dead-порог в разы.

Резерв: разовый `VACUUM (ANALYZE)` после больших update'ов (индексатор делает только
ANALYZE) или per-table `autovacuum_vacuum_scale_factor=0.05` для churn-таблиц
пост-обработки; системно — поднять `autovacuum_vacuum_cost_limit` /
`autovacuum_max_workers`.

**Размеры: ~35 ГБ только top-15 таблиц.** relations 10GB (стала крупнейшей),
query_fragments 7.3GB, symbols 6.6GB, trc_events 2.5GB, desc_embeddings 1.2GB.
Рабочая точка всё дальше от кэша 8GB — объясняет стабилизацию Parse Σ ~3.9 c/индекс
и подтверждает приоритет резерва №1 (батчинг транзакций). trc_events/desc_embeddings —
кандидаты на очистку старых сессий / вынос из горячей части БД.

## Закрытие резервов (2026-12-06) — что сделано и с каким результатом

Судьба трёх резервов раздела «Дальнейшие резервы»:

1. **Батчинг транзакций — мотивация устарела, не реализован.** Пофайловое
   профилирование (резерв №2) дало ответ, ради которого создавалось: на
   инкрементальном прогоне build 1743 (363 файла) Σ commit = **76.7 мс**
   (0.2 мс/файл при `synchronous_commit=off`) — COMMIT не узкое место. Главный
   источник прежнего DB-wait — точечные SELECT-резолвы include-директив —
   устранён change'ом `2026-12-04-batch-include-resolution`. Идея сохраняется
   как теоретический резерв для full-init на больших батчах (3.9 с/файл), но
   приоритет понижен: риск смены семантики отката не подтверждён измеренной
   выгодой.
2. **Per-file профилирование — реализовано** change'ом
   `2026-12-04-indexer-per-file-profiling`
   (`openspec/changes/archive/`): раскладка `parse_ms` по бакетам
   copy/query/exec/commit + CPU-остаток в per-file транзакции, сводка
   min/median/max + top-20 в лог, NDJSON-дамп (`[logging] per_file_profile_enabled`
   / `per_file_profile_out`, разовый флаг `--profile-out`). Результат на
   инкрементальном прогоне (build 1743, 363 файла, 0 failed): Σ parse 110.7 c =
   DB 59.2 c (copy 26.6 + query 14.3 + exec 18.2 + commit 0.08) + CPU 51.5 c,
   медиана 73 мc. Именно это профилирование выявило точечные include-запросы
   (18 637 × 699 мc) — триггер batch-include-resolution.
3. **pg_stat_statements — включён** (`shared_preload_libraries`, reset перед
   замерами): рабочий инструмент обоих change'ов и всех последующих анализов.

Результаты изменений поверх тюнинга:

- **`2026-12-04-batch-include-resolution`** (схема v9→v10, функциональные
  индексы `files(LOWER(path))`/`files(LOWER(rel_path))`, пакетный резолв
  include-директив в постобработке): прогон fa-cards (13 677 файлов)
  43.6 → 37.1 мин (**−15%**); точечные exact 18 637 × 699 мc (13.0 млн мc) и
  H-LIKE 9 693 × 161 мc исчезли из pg_stat_statements; стоимость include-резолва
  ~4 ч → ~2.5 c; dangling-ссылки 6 390 → 0.
- **Инкрементальный update после git pull** (Work_PC, build 1743, 2026-12-05,
  артефакты `Tests/Work_PC`): 311 c на 363 файла (scanned 778k, pre-filtered
  735 805, errors=0, failed=0); **пост-обработка 183.1 c = 59% прогона — новый
  доминант**; parse-фаза уложилась в walk-окно (parallel efficiency 2.1x);
  include-резолв в топ-25 pg_stat_statements отсутствует (подтверждение
  batch-include на второй БД); разовая миграция v10 — 18.5 c CREATE INDEX.

Тюнинг PostgreSQL из раздела «Применённый тюнинг» остаётся рабочим без изменений
(чекпойнты 836 timed / 1 requested). Открытые ветки (effective_cache_size,
autovacuum churn-таблиц, очистка trc_events/desc_embeddings, пост-обработка,
ветки профилировщика) и наблюдения — в
[`postgres-tuning-indexing-part-2.md`](../postgres-tuning-indexing-part-2.md).
