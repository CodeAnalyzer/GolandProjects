# Итоги разработки: walk-phase-roundtrip-cleanup

> Это отчёт о результатах разработки и приёмки, не код-ревью.
> Независимое код-ревью проводит пользователь в отдельной сессии (другой
> моделью); его замечания обрабатываются отдельно.

**Change:** `openspec/changes/walk-phase-roundtrip-cleanup`
**Сборка:** CodeBase 0.9.6 build 1749 (бамп пользователем)
**Дата приёмки:** 2026-12-08, локальный ПК (MASTER), тюнингованный PostgreSQL 18.1
**Корпус:** FA, полный rebuild — 206 559 файлов, parallel=12

## Резюме

Все запланированные правки (D1 кеш spec-config, D2 глобальный FTS-бэкфилл,
D3 батч include-директив) реализованы, покрыты тестами и проверены на реальном
корпусе. Регресса не обнаружено: все счётчики сущностей и resolved/NULL
include совпадают с эталоном, errors=0.

Итог: полный прогон **9 358 c → 7 087 c (−24.3%)** против тюнингованного
baseline (и −36.8% против нетюнингованного), walk+save wall −29.9%.
Три целевых семейства SQL дали суммарно ≈ −4 352 c (advisory −2 653,
include −1 949, FTS −750).

## Реализация (соответствие design)

### D1. Кеш разрешения spec-конфигурации

- `indexerSharedState`: кеш `specConfigCache` по ключу `(dsProductID, rootDir)`
  под мьютексом (`indexer.go`).
- Per-file `specConfigPending` (misses/used): публикация в общий кеш только
  после успешного COMMIT файловой транзакции, отбрасывание при ошибке
  (`processFileTx`).
- Инвалидация по ошибкам `spec_config` (`isSpecConfigError`: «does not
  exist» + FK-нарушение 23503 с constraint `spec_*_spec_config_id_fkey`)
  с повтором полного разрешения.
- `resolveSpecConfigID`: shared → pending → `GetOrCreateSpecConfig`.

### D2. Глобальный бэкфилл векторов после фазы обхода

- `BackfillSearchVectors(ctx)` (`db_fts.go`): 8 UPDATE с предикатом
  `WHERE search_vector IS NULL` (sql_procedures, api_contracts + 6 spec-таблиц
  включая spec_configs через `specSearchVectorUpdateStatements`).
- `EnsureDescriptionSearchVectors`/`EnsureSpecSearchVectors` и их 6 вызовов
  удалены; `UpdateSpecConfig`/`UpsertSpecCapability`/`UpsertSpecChange`
  сбрасывают вектор в NULL — глобальный проход пересчитывает.
- Хук в `runner.go`: после фазы обхода в `InitCtx` и `UpdateCtx`,
  pre-walk вызовы `BackfillAPIContractSearchVectors` удалены (двойной скан
  исключён), fail-fast.

### D3. Батч-вставка include-директив

- `BatchInsertIncludeDirectives` (`db_include_resolution.go`):
  `INSERT … SELECT unnest(text[], int4[]) RETURNING id, include_path,
  line_number`; пустой вход — без обращения; guard рассинхрона длин.
- `saveIncludeDirectives` + маппинг id по ключу `(include_path, line_number)`
  multimap-очередью (сохраняет кратность дублей, SMF line=1).
- 5 пайплайнов (SQL/H/PAS/SMF/TPR) переведены на один батч на файл;
  PAS-цикл `result.Includes` — до раннего выхода по юниту.

## Тесты и сборка

- `go build ./...`, `go vet ./...` — чисто.
- Юнит: `spec_config_cache_test.go` (publish/invalidate, конкурентность,
  isSpecConfigError), `save_include_directives_test.go` (пустой срез без БД).
- Интеграционные (все зелёные): indexer 237.8 c, store 229.8 c,
  query 146.7 c, specsvc 108.1 c; обновлены 6 файлов под новый API,
  добавлены `TestBatchInsertIncludeDirectives`,
  `TestWalkRoundtrip_BackfillVectorsAfterInit`,
  `TestWalkRoundtrip_SpecConfigCachePendingTx`.
- Полный `go test ./...` — exit=0, FAIL/panic/race нет.

## Приёмка на корпусе

### Тайминги (before → baseline → after)

| Фаза | before | baseline | after |
|---|---|---|---|
| Walk+save (wall) | 9 270 715 мс | 6 819 932 мс | 4 781 940 мс |
| Parse (Σ workers) | 107 579 180 мс | 77 345 199 мс | 54 197 849 мс |
| Post-processing | 1 841 148 мс | 2 149 597 мс | 2 219 695 мс |
| Полный прогон | 11 210 c | 9 358 c | **7 087 c** |

Walk wall: −29.9% (baseline→after), −48.4% (before→after). Post-processing
+3.3% — сюда переехал глобальный бэкфилл (664 c) при удалении per-file FTS
(−1 413 c) из walk. Σ exec −67.3%, Σ commit −59.6%, Σ query −46.4%.

### pg_stat_statements (5.2)

| Семейство | baseline | after | Δ total |
|---|---|---|---|
| INSERT include_directives | 308 993×9.54 мс = 2 947 c | 110 585×9.03 = 998 c | −66% |
| UPDATE search_vector | 231 157 вызовов = 1 413 c | 8 вызовов = 663 c | −53% |
| advisory pg_advisory_xact_lock | 27 857×179.6 = 5 004 c | 20 832×112.8 = 2 351 c | −53% |

- include: 110 585 ≈ числу файлов с директивами (цель достигнута).
- FTS: 0-8 глобальных вызовов (цель достигнута); по таблицам
  sql_procedures 385.8 c, spec_requirements 145.0, api_contracts 60.6,
  spec_scenarios 52.6, spec_capabilities 18.7, spec_usecases 0.5,
  spec_configs 0.2, spec_changes 0.04.
- advisory: вызовов 20 832 — выше оценки 10-15k (остаток конфиг-уровневые
  container/upsert-локи, Non-goals дизайна), но mean −37%, конвой рассосался.

### Эквивалентность (5.3)

- Include resolved/NULL: sql 40, pas+inc 199 (vendor), tpr 52, h 272,
  smf 644/3 958 — совпадает с эталоном 2026-12-07 точно; директив 308 993
  (−1 = FP-фикс C5 прошлого change).
- Сущности: все агрегаты идентичны baseline (Procedures 60 256,
  Tables 1 584 600, Columns 3 993 605, Defines 2 446 271, Units 16 759,
  Classes 60 889, Methods 979 841, Fields 353 061, Query fragments 2 409 378,
  Report/API/Spec — все совпали). Errors=0.
- Инфраструктура: чекпойнты мягкие (+3 timed / +7 requested за 118 мин,
  sync ≈51 c/чекпойнт), WAL +34.9 ГБ; pagefile max 39 МБ (walk) / 82 МБ
  (post) против 2.8 / 4.4 ГБ в baseline — своповое давление исчезло.

### 5.4 Инкрементальный бэкфилл

Замер выполнен 2026-12-08 17:06:12→17:08:41: инкрементальный
`codebase update` (default `--modified=true`, 0 изменённых файлов; walk
63 069 мс, post 42 806 мс, полный 149 c). Бэкфилл выполняется на каждом
update (хук в UpdateCtx; по каждому из 8 запросов calls 1→2).

Дельта `total_exec_time` за прогон при отсутствии новых/переиндексированных
строк: **Σ ≈ 135 мс** (sql_procedures +48.0, spec_requirements +38.8,
spec_scenarios +23.8, api_contracts +18.0, spec_capabilities +5.1,
spec_usecases +1.0, spec_changes +0.2, spec_configs 0.0). NULL-векторов
после прогона: **0** по всем 8 таблицам (идемпотентный no-op подтверждён).

Для сравнения, в полном rebuild проход пишет все строки: Σ ≈ 488 c на
тёплом кэше и ≈ 663 c под нагрузкой (12:28). Вывод: цена инкрементального
бэкфилла — единицы сотен миллисекунд (доли процента прогона); партиальный
индекс/скоупинг не требуется (остаётся опциональным при росте корпуса).

## Отклонения и наблюдения

- advisory: count выше прогноза (20.8k vs 10-15k), время перевыполнено (−53%).
- spec_requirements глобальный UPDATE 145 c медленнее суммы per-file (89 c);
  по сумме FTS выигрыш −53% за счёт sql_procedures/api_contracts.
- postgres WS пик в walk выше (12.2 против 10.8 ГБ) — pagefile не задействован,
  деградации нет.
- Post-processing растёт на +70 c — осознанный перенос (трейд-офф
  FTS-невидимости во время прогона документирован в design).
- Повторный full rebuild (восстановление индекса после инцидента, 15:21→16:57):
  5 764 c — на 18.7% быстрее приёмочного (тёплые кэши, сервер не
  перезапускался); сущности идентичны, errors=0. Приёмочные числа не меняются.

## Follow-up (вне скоупа)

- Ветка №2 part-3: PAS SELECT-back (`FindPASFieldIDsByUnit`) — 1 876 c.
- Ветка №5: bulk-load (stage-2).
- Разбор столлов 98-234 c по `profiler-20261208-tuned.ndjson` (данные
  о свопе/чекпойнтах уже указывают: walk-столлы не связаны с сервером).
- Остаток advisory (container/upsert).
- Частичный индекс/скоупинг глобального бэкфилла (по итогам 5.4).

## Итог разработки

Изменение соответствует design, цель по сокращению walk-фазы достигнута
(−29.9% wall, −24.3% полного прогона), данные эквивалентны эталону,
регресса нет. Все задачи закрыты; change готов к независимому код-ревью
(пользователь, отдельная сессия) и архивации после обработки замечаний.
