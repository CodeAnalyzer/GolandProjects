# Отчёт о реализации: optimize-spec-profiles-detection

Дата: 2026-12-17. Бинарник: `CodeBase 0.9.6 build 1771`.
Спека: `specs/indexing/openspec-parsing/spec.md` (дельта) — «Профиль продукта» (MODIFIED), «Стоимость детекции профиля» (ADDED).

## Что реализовано

### Store
- `internal/store/db_lookup_spec_profile.go` — `hasSpecDirectory`/`HasSpecAudit`/
  `HasSpecADR` заменены на `DetectSpecDirectories(ctx, rootDir string)
  (hasAudit, hasADR bool, err error)`: один SELECT с `bool_or` по одному
  диапазонному скану `LOWER(rel_path) >= root||'/' AND < root||'0'`
  (`idx_files_lower_rel_path`, без `scan_run_id`), regex `(^|/)audit(/|$)` /
  `(^|/)adr(/|$)` по пути относительно корня; пустой корень — `false, false`
  без SQL. Смещение `SUBSTRING` считается в символах (`utf8.RuneCountInString`),
  как прежний `CHAR_LENGTH`. Helper `normalizeSpecRootDir` (`\`→`/`, `TrimSuffix
  "/"`) применяется в `LoadAllSpecConfigsForProfile` к обоим источникам `RootDir`.

### Indexer
- `internal/indexer/indexer_postprocess_spec_profile.go` — два вызова заменены
  одним `DetectSpecDirectories(ctx, cfg.RootDir)`; обработка ошибок —
  действующая конвенция детекторов (молчаливый ignore, значения по умолчанию).

### Документация и сборка
- `README.md` — абзац о стоимости `spec-profiles` (детекция каталогов ≤ 1 с на
  FA, под-стадия ≤ 10 с, прежняя область по `scan_run_id`).
- `cmd/root.go` — `buildNumber` 1770 → 1771; `AGENTS.md`.

## Ключевые решения и находки при реализации

1. **Разрешение типов `SUBSTRING` с параметром** (найдено интеграционным тестом):
   и `SUBSTRING(x FROM $2)`, и `SUBSTRING(x, $2)` с нетипизированным параметром
   резолвятся в **regex-форму** `substring(text, text)` (= `substring(string FROM
   pattern)`), для которой PG предпочитает `text` — смещение трактуется как
   шаблон, результат `NULL`/пустая строка, детекция возвращает `false/false`.
   Прежний код спасался типом `int` выражения `CHAR_LENGTH(...) + 2`. Решение:
   явный каст `SUBSTRING(f.rel_path, $2::int)`; комментарий в коде.
2. **Один скан вместо двух `EXISTS`**: форма с `bool_or(...)` по подзапросу
   гарантирует один диапазонный скан без материализации (design D2 допускал
   выбор по EXPLAIN).
3. **Регрессионный фикс предыдущего change** (найден полным integration-прогоном
   `internal/indexer`, который после `reduce-incremental-update-dead-tuples` не
   прогонялся целиком): `vacuumAfterRun` писал информационную строку
   `VACUUM churn tables: elapsed_ms=…` в `errorLogger` (`indexer_errors_*.log`),
   а `TestRegTableIndexing` требует, чтобы безошибочный init оставлял лог ошибок
   пустым — тест падал. Контракт теста признан верным (лог ошибок — только
   ошибки), исправлено production-поведение: строка убрана из лога, `VacuumMs`
   печатается в `Stage timings` в скобках `Finalizing` —
   `(scan run, ANALYZE, VACUUM 13403 ms)` (`cmd/init.go`, ожидания
   `cmd/pipeline_timings_test.go`, README). Спека progress-reporting («подпись
   `Finalizing` упоминает VACUUM») остаётся выполненной.
4. Остальное — по design: корень параметром без `configID`, пустой корень без
   SQL, конвенция ошибок без изменений, схема без изменений.

## Замеры

### Локальная БД (206 559 файлов, 15 конфигураций; `Tests/Temp/spec-profiles-timing`)
Старый запрос (2 вызова на конфигурацию) против `DetectSpecDirectories`:

| Показатель | Старый (scan_run_id) | Новый (префикс корня) |
|---|---|---|
| Суммарно по 15 конфигурациям | **17 101 мс** | **97 мс** (×176) |
| На конфигурацию | 179–1 818 мс | 0–17 мс |
| Расхождение признаков audit/adr | — | **0** |

Скрипт: `go run ./Tests/Temp/spec-profiles-timing` из корня модуля (читает
`codebase.toml`, таймирует оба варианта, сверяет признаки).

### Экстраполяция на Work (860 тыс. файлов, 57 конфигураций)
Прежняя стоимость: 114 вызовов × 1 557 мс = 177.6 с под-стадии (184 с).

### Work, no-op прогон build 1771 (17.12.2026; `Tests/Work_PC/spec-profiles-2026-12-17/`)

| Критерий | Порог | Результат |
|---|---|---|
| `spec-profiles` (Stage timings) | ≤ 10 000 мс | **493 мс** (было 184 197 мс — **×373**) |
| Детекция каталогов: `calls` / `total_ms` / `mean_ms` / `rows` | calls = конфигурации с корнем; ≤ 1 000 мс | **57 / 151 / 2.65 / 57** |
| Старый запрос (`WITH config_root AS … scan_run_id`) в `pg_stat_statements` | отсутствует | **0** |
| План нового запроса (`fa-cards/openspec`, 927 файлов под корнем) | Index Scan по `idx_files_lower_rel_path` | Index Scan, `Index Cond` по обеим границам, 914 buffers, 3.5 мс |
| Признаки `has_audit`/`has_adr` до/после (57 конфигураций) | различия — только исправления | **идентичны** (5 / 21): на Work все файлы корней — из одного прогона с `config.yaml`, старая область была корректна |
| `indexer_errors_*.log` | только ошибки | только строка reconcile (прецедент `logReconcileResult`); строки VACUUM нет — регрессионный фикс подтверждён |
| `Finalizing` | — | 13 404 мс = ANALYZE ~13.1 с + **VACUUM 282 мс** (новая подпись) |
| Прогон в целом | — | no-op 181 с (было 362–383 с): `spec-mentions` 61 952 мс (`references_code unchanged (1 041 607 rows)`) — следующее узкое место |

Остаток под-стадии сверх детекции — **~340 мс**, а не оценённые по прежнему отчёту
~6.6 с: шесть детекторов + 57 UPDATE + загрузка конфигураций по
`pg_stat_statements` — ~110 мс; прежняя оценка остатка (184.2 − 177.6) была
завышена — часть стоимости старого запроса (планирование 114 тяжёлых
statement'ов, передача и кеш-давление) не попадала в `total_exec_time` его
агрегата. Порог ≤ 10 с остаётся в спеке как верхняя граница с запасом.

## Тесты

- Unit: `TestNormalizeSpecRootDir` (9 кейсов: хвостовой `/`, обратные слэши,
  пустая строка, `/`).
- Integration (`-tags integration`), store: `TestDetectSpecDirectories_ScopeByRootPrefix`
  — файлы корня с разными `scan_run_id`, `config.yaml` — третий прогон;
  сегментность (`auditor`, `adr-spec` → false); нормализация регистра и
  хвостового `/`; соседний корень; пустой корень; кириллица в корне и пути
  (`продукты/а/openspec` → true/true, в верхнем регистре с хвостовым `/` →
  true/true, без каталогов → false/false) — рунное смещение `SUBSTRING`
  эквивалентно символьной семантике PostgreSQL; пустой корень — без SQL
  (счётчик вызовов запроса детекции в `pg_stat_statements` не растёт, если
  расширение доступно — иначе логируется и остаётся ранний возврат);
  `EXPLAIN (ANALYZE, FORMAT JSON)` — `idx_files_lower_rel_path` с фактическими
  строками только под корнем (5 000 посторонних строк с тем же `scan_run_id` не
  читаются), нет Seq Scan по `files`; эквивалентность интервала префиксному
  условию для пяти корней, включая кириллические (collation-сторож).
  `TestSpecProfileDirectoriesAreScopedToConfigRoot` (мигрирован) — корень из пути
  `config.yaml` (`root_dir` NULL), сегментность, сохранённый `root_dir` с `\` и
  хвостовым `/`.
- Integration, indexer: `TestSpecProductProfiles_DirectoryScopeIndependentOfRuns`
  — через `postProcessSpecProductProfiles`: поздние файлы другого прогона
  распознаются; переиндексация только `config.yaml` (смена `scan_run_id`) не
  сбрасывает признаки; конфигурация без корня — `false/false`.
- Существующие тесты профилей (`-run Profile`, unit и integration) — зелёные без
  правок ожиданий.
- Полные integration-прогоны: `internal/store` — `ok` (413 с); `internal/indexer` —
  первый прогон выявил регрессию предыдущего change (`TestRegTableIndexing`,
  см. «Ключевые решения», п. 3), после фикса повторный полный прогон — `ok`
  (234 с).
- `go build ./...`, `go vet ./...`, `go vet -tags integration ./...`,
  `go test ./...` — зелёные; `openspec validate --all` — 43/43;
  `CodeBase 0.9.6 build 1771` (пересобран после фикса).

## Известные ограничения

1. Порог ≤ 10 с в спеке — верхняя граница с запасом: фактическая под-стадия на
   Work — 493 мс (детекция 151 мс, остаток ~340 мс); ускорение шести детекторов
   потеряло актуальность (кандидат снят).
2. Ошибки детекторов профиля по-прежнему игнорируются молча (конвенция без
   изменений).
3. Корректность интервала `[root/, root0)` зависит от collation БД (проверена на
   `Russian_Russia.1251`); тест эквивалентности ловит смену collation.
4. `LOWER`-диапазон избыточно захватил бы корни, отличающиеся только регистром —
   на FA не встречается.

## Кандидаты-последователи

- `spec-mentions` (резолв упоминаний, ~62 с на no-op и 102 с на инкременте) —
  теперь крупнейшая под-стадия пост-обработки; `Prep discovery`/`load state`.
- Обработка ошибок детекторов профиля (лог/`Errors++`, решение про частичный профиль).

## Отработка ревью артефактов

Отчёт: `change-review-optimize-spec-profiles-detection.md`. Все пункты приняты
(1 — порог ≤ 10 с согласован с остатком; 2 — конвенция ошибок (а); 3 — миграция
теста; 4 — сигнатура без `configID`; 5 — collation и тест эквивалентности;
6 — «не более одного запроса»; 7 — формулировки 1.1; 8 — «приходит»).

## Отработка ревью кода

Отчёт: `code-review-optimize-spec-profiles-detection.md`. Все ниты приняты:

- **1 (README, пример `Stage timings`).** Строка примера приведена к новому
  формату: `(scan run, ANALYZE, VACUUM 13403 ms)`.
- **2 (рунное смещение без теста).** В `TestDetectSpecDirectories_ScopeByRootPrefix`
  добавлены кириллические кейсы: корень `продукты/а/openspec` с `audit/` и `adr/`
  → true/true (в верхнем регистре с хвостовым `/` — тоже), корень без каталогов
  → false/false; кириллические корни включены в collation-эквивалентность
  диапазона. Код не менялся.
- **3 («без корня — без SQL» только по результату).** В тот же тест добавлена
  проверка через `pg_stat_statements` (счётчик вызовов запроса детекции по
  `dbid` текущей БД не растёт для трёх форм пустого корня); если расширение
  в кластере недоступно — логируется (в локальном кластере его нет; на Work,
  где оно есть, проверка выполнится при запуске тестов).
- **4 (список файлов в отчёте).** Дополнен `cmd/pipeline_timings_test.go`.

После правок: `go vet -tags integration ./internal/store/`, целевой тест —
зелёный; `openspec validate --all --strict` — 43/43.

## Изменённые файлы

Код: `internal/store/db_lookup_spec_profile.go`, `internal/indexer/indexer_postprocess_spec_profile.go`,
`cmd/root.go`; регрессионный фикс предыдущего change: `internal/indexer/runner.go`
(`vacuumAfterRun` без информационной строки в логе ошибок), `cmd/init.go`
(`VacuumMs` в подписи `Finalizing`), `cmd/pipeline_timings_test.go` (ожидания
подписи). Тесты: `internal/store/db_lookup_spec_profile_test.go` (новый),
`db_lookup_spec_profile_integration_test.go` (новый),
`schema_integration_test.go` (миграция теста),
`internal/indexer/indexer_postprocess_spec_profile_integration_test.go` (новый).
Документация: `README.md`, `AGENTS.md`. Инструмент замера:
`Tests/Temp/spec-profiles-timing/main.go`.
