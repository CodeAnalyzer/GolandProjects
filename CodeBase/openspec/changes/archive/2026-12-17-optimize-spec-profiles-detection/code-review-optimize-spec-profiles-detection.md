# Ревью кода: optimize-spec-profiles-detection

Дата: 17.12.2026
Объект: реализация change `openspec/changes/optimize-spec-profiles-detection/` (`implementation-report-optimize-spec-profiles-detection.md`, diff рабочего дерева, новые тесты).

## Итог

Реализация соответствует design, tasks и дельте-спеке. Блокирующих замечаний и регрессов не найдено; есть только ниты по документации и полноте тестов. Change готов к архивации после (необязательного) устранения нитов.

Проверено мной дополнительно:
- `go build ./...`, `go vet ./...`, `go vet -tags integration ./...` — зелёные;
- `go test ./internal/store/ -run TestNormalizeSpecRootDir`, `go test ./cmd/ -run TestFormatPipelineTimings` — зелёные;
- `go test -tags integration ./internal/store/ -run "TestDetectSpecDirectories_ScopeByRootPrefix|TestSpecProfileDirectoriesAreScopedToConfigRoot"` — зелёные;
- `go test -tags integration ./internal/indexer/ -run TestSpecProductProfiles_DirectoryScopeIndependentOfRuns` — зелёный;
- `openspec validate --all --strict` — 43/43 passed;
- grep по коду: старых `HasSpecAudit`/`HasSpecADR`/`hasSpecDirectory` в коде нет (остались только в docs/archive/change).

## Замечания

### 1. README: пример `Stage timings` не обновлён под новый формат `Finalizing` (нит, документация)

- Код теперь печатает `Finalizing: <ms> ms (scan run, ANALYZE, VACUUM <VacuumMs> ms)` (`cmd/init.go:85`), и абзац README:419 это описывает.
- В примере `Stage timings` в `README.md:410` осталась старая строка `Finalizing:       48647 ms (scan run, ANALYZE, VACUUM)` без длительности VACUUM.
- Правка: привести строку примера к новому формату (например, `(scan run, ANALYZE, VACUUM 13403 ms)`).

### 2. Смещение в рунах для кириллицы не покрыто тестом (нит, тесты)

- В `DetectSpecDirectories` смещение `SUBSTRING` считается как `utf8.RuneCountInString(rootDir) + 2` (Go) и сравнивается с символьной семантикой PostgreSQL `SUBSTRING(text, int)`; в отчёте отмечено «смещение в рунах закреплено кодом», но во всех тестах (`TestNormalizeSpecRootDir`, `TestDetectSpecDirectories_ScopeByRootPrefix`, `TestSpecProfileDirectoriesAreScopedToConfigRoot`, `TestSpecProductProfiles_DirectoryScopeIndependentOfRuns`) пути только ASCII.
- Код при UTF-8 БД корректен, но именно заявленный рунный сценарий не защищён от регресса.
- Правка: добавить в интеграционный тест один кейс с кириллицей в корне/пути (например, `продукты/а/openspec/audit/x.md`) и проверить `true,true`; это закроет эквивалентность `RuneCount` ↔ `char_length`.

### 3. Сценарий «конфигурация без корня — без SQL» проверен только по результату (нит, тесты)

- Задача 2.1 и дельта-спека требуют для конфигурации без корня не выполнять запрос. В `TestSpecProductProfiles_DirectoryScopeIndependentOfRuns` для `bare` проверяется только `false/false`; отсутствие SQL автоматически не фиксируется (в коде ранний возврат действительно есть, на Work подтверждено `calls = 57` по `pg_stat_statements`).
- Правка (по желанию): в интеграционном тесте можно дополнительно проверить, что для конфигурации без корня `DetectSpecDirectories` не растёт счётчик запросов к `files` (или оставить как есть, опираясь на ранний возврат и замер Work).

### 4. Отчёт реализации: неполный список изменённых файлов (нит, отчёт)

- В разделе «Изменённые файлы» не указан `cmd/pipeline_timings_test.go` (он изменён в рамках регрессионного фикса и упомянут выше в разделе «Ключевые решения»). Правка — дополнить список.

## Соответствие change

| Пункт tasks/design/спеки | Реализация |
|---|---|
| 1.1 `DetectSpecDirectories(ctx, rootDir)`, один запрос, `bool_or` по одному диапазонному скану `idx_files_lower_rel_path`, без `scan_run_id`, пустой корень — `false,false` без SQL | Выполнено: `internal/store/db_lookup_spec_profile.go`; явный каст `$2::int` для `SUBSTRING` (найденный и объяснённый в отчёте нюанс разрешения перегрузки `substring(text,text)`); старых методов нет |
| 1.2 `normalizeSpecRootDir` (`\`→`/`, `TrimSuffix "/"`) в `LoadAllSpecConfigsForProfile` | Выполнено: helper добавлен и применён к сохранённому `root_dir`; каталог из `rel_path` нормализуется inline (`ReplaceAll` + `[:slash]`, хвостовой `/` невозможен) — функционально эквивалентно; unit-тест helper есть |
| 1.3 Интеграционный тест: разные `scan_run_id`, сегментность, соседний корень, пустой корень, EXPLAIN/Index Scan/5 000 посторонних строк, эквивалентность диапазона префиксу | Выполнено: `db_lookup_spec_profile_integration_test.go`; тест зелёный |
| 1.4 Миграция `TestSpecProfileDirectoriesAreScopedToConfigRoot` на новый API, корень из `config.yaml` при `root_dir NULL`, сегментность, сохранённый `root_dir` с `\` и `/` | Выполнено: `schema_integration_test.go`; тест зелёный |
| 2.1 Один вызов `DetectSpecDirectories(ctx, cfg.RootDir)`, конвенция молчаливого ignore ошибок, интеграционные сценарии поздних файлов/переиндексации config.yaml/без корня | Выполнено: `indexer_postprocess_spec_profile.go`, `indexer_postprocess_spec_profile_integration_test.go`; тест зелёный |
| 2.2/4.1 Существующие тесты профилей и сборки/вет/полный integration | Отчёт фиксирует полные прогоны `internal/store` и `internal/indexer` зелёными; мной проверены build/vet и целевые тесты — зелёные |
| 3.1 README | Выполнено (см. нит 1 про устаревший пример) |
| 3.2 build 1770 → 1771, `AGENTS.md`, пересборка | Выполнено: `cmd/root.go`, `AGENTS.md`, `CodeBase.exe` |
| 4.2 Ручная приёмка Work (≤10 с под-стадия, ≤1 с детекция, отсутствие старого запроса, снимки признаков) | Отчёт: 493 мс под-стадия, детекция 57/151 мс = 2.65 мс/вызов, старый запрос 0, признаки 5/21 идентичны; артефакты в `Tests/Work_PC/spec-profiles-2026-12-17/` |
| Дельта-спека: область по всем файлам под корнем, не более одного запроса на конфигурацию, стоимость | Соответствует; фактические замеры укладываются в пороги с большим запасом |
| Ограничения: collation-зависимость диапазона, `LOWER`-избыточность для регистровых корней, молчаливый ignore ошибок | Зафиксированы в отчёте и коде; collation-сторож в интеграционном тесте есть |

## Регрессионный фикс вне исходного scope

Отдельно отмечен в отчёте: `vacuumAfterRun` больше не пишет информационную строку `VACUUM churn tables: elapsed_ms=…` в `errorLogger` (лог ошибок должен оставаться пустым при безошибочном init — контракт `TestRegTableIndexing`), а `VacuumMs` выводится в подписи `Finalizing` (`cmd/init.go`), тесты `cmd/pipeline_timings_test.go` и README-абзац обновлены.

Проверка: поведение при ошибке VACUUM сохранено (предупреждение в лог, прогон успешен), спецификации `progress-reporting` («подпись `Finalizing` упоминает VACUUM») и `database-schema` (ошибка VACUUM — предупреждение, статус не меняется) выполняются; регрессом не является. Единственное замечание — устаревший пример в README:410 (нит 1).

## Вывод

Код реализован аккуратно, соответствует change и подтверждён тестами и замерами Work; регрессов не выявлено. Ниты 1–4 не блокируют архивацию change.

## Реакция автора (17.12.2026)

Все ниты приняты; отклонённых нет. После правок `go vet -tags integration ./internal/store/` и целевой тест зелёные, `openspec validate --all --strict` — 43/43.

| Пункт | Решение | Как исправлено |
|---|---|---|
| **1** README:410 | Принято | Пример приведён к новому формату: `Finalizing: 48647 ms (scan run, ANALYZE, VACUUM 13403 ms)`. |
| **2** Рунное смещение | Принято | `TestDetectSpecDirectories_ScopeByRootPrefix`: корень `продукты/а/openspec` с `audit/` и `adr/` → true/true (также в верхнем регистре с хвостовым `/`), кириллический корень без каталогов → false/false; кириллические корни добавлены в collation-эквивалентность диапазона. Код не менялся — тест подтвердил `utf8.RuneCountInString` ↔ `char_length`. |
| **3** «Без корня — без SQL» | Принято | В тот же тест добавлена проверка через `pg_stat_statements` (sum(calls) запроса детекции по `dbid` текущей БД не растёт для `""`, `"/"`, `"\"`); при отсутствии расширения в кластере — `t.Log` (в локальном кластере его нет, на Work есть), ранний возврат в коде остаётся основной гарантией; замер Work `calls = 57` — независимо подтверждает. |
| **4** Список файлов | Принято | В отчёт добавлен `cmd/pipeline_timings_test.go`. |
