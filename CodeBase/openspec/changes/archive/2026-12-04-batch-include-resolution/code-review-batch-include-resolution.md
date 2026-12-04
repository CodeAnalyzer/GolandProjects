# Code review: `batch-include-resolution` (этап реализации)

- Дата: 2026-12-04
- Объект: рабочее дерево `CodeBase` (build 1743, схема `codebase_schema_v10`) —
  код change `batch-include-resolution`; сверка с `proposal.md`, `design.md`,
  `tasks.md`, дельтами `specs/indexing/include-resolution` и
  `specs/infrastructure/database-schema`, резолюциями
  `change-review-batch-include-resolution.md` (R1–R16).
- Метод: чтение диффа и новых файлов, сверка с планом и спекой, `go build ./...`,
  `go vet ./...`, `go test ./...`, полные интеграционные сюиты
  `-tags integration ./internal/store ./internal/indexer`, точечные интеграционные
  тесты change, сверка с отчётом приёмки `Tests/Temp/include-batch/acceptance-summary.md`.

## Вердикт

Реализация соответствует change: все 17 задач `tasks.md` закрыты по коду,
решения D1–D7 воплощены (с одним уточнением формы запроса — S2), все сценарии
обеих дельт покрыты кодом и тестами, замечания R1–R16 артефактов учтены.
Публичные контракты (`ScanStats`, JSON-envelope, структура `include_directives`)
не затронуты. Регресса нет: `go build`/`go vet`/`go test ./...` — зелёные;
интеграционные: `store` — полностью, `indexer` — одно падение вне области
change (pre-existing, N1).

Найдено: **0 блокирующих (Must), 2 к исправлению (Should, гигиена),
5 наблюдений (Notes, без обязательных действий)**.

## 1. Соответствие плану (tasks.md)

| Задача | Реализация | Вердикт |
|---|---|---|
| 1.1 Индексы `idx_files_lower_path` / `idx_files_lower_rel_path`, bump схемы | `db_schema.go:13` (`v10`), `:1074-1079` (`CREATE INDEX IF NOT EXISTS`, сразу после `idx_files_path`); тест `TestIdxFilesLower_CreatedByInitSchema` (pg_indexes + indexdef) | ✓ |
| 1.2 Миграция, read-only до `update`, EXPLAIN production-формы | `TestIdxFilesLower_MigrationAndReadOnly` (маркер сброшен → `CheckSchemaVersion` ошибка → `InitSchema` → норма, 2 индекса); `TestIdxFilesLower_ExplainUsesIndex` (`enable_seqscan=off`, обе ветки → свои индексы) | ✓ |
| 2.1 `FindLatestFileIDsByLowerPaths` | `db_include_resolution.go:47-105`: нормализация `NormalizeLookupPath`, уникализация, чанки 2000, подзапрос `UNION ALL` + внешний `GROUP BY p, MAX(id)` (слияние веток в SQL), страховочное слияние в Go; тесты: дубли поколений, совпадение по обеим веткам, отсутствующие, регистр/слэши/TrimSpace, чанки 2100 | ✓ |
| 2.2 `FindLatestHFileIDsByLowerBaseNames` | `:113-175`: `NormalizeLookupBaseName`, паттерны `'%/<name>'`, `LIKE ANY` + `LOWER(extension)='h'`, `GROUP BY LOWER(substring(path from '[^/]+$'))`, `MAX(id)`; тест: один basename в разных каталогах → max id, два basename в одном запросе, не-H не матчится, rel_path без `/` | ✓ |
| 2.3 `UpdateIncludeDirectiveResolutions` | `:181-210`: `UPDATE … FROM (VALUES ($n::bigint, $n::bigint)…)`, чанки 2000; тест: заполнение существующих, несуществующий id → 0 rows без ошибки, nil → no-op | ✓ |
| 3.1 `pendingIncludeRefs` в shared state | `indexer.go:69`, тип `PendingIncludeRef` `:139-143`, add `:442-454` (кандидаты нормализуются при регистрации — R15, вариант b), snapshot `:456-462`; unit-тест `TestPendingIncludeRefs_ConcurrentAddSnapshot` (12×200 горутин, нормализация, очистка) | ✓ |
| 3.2 `saveIncludeDirective` — только INSERT + pending | `indexer.go:1944-1956`: `INSERT … VALUES ($1,$2,NULL,$3) RETURNING id` через `QueryRowContext().Scan` (bound-tx), оба SELECT удалены; тест `TestIncludeResolution_TxRollbackDropsDirective` | ✓ |
| 3.3 `postProcessIncludeDirectives` первым в `runPostProcessingParallel` | `indexer_postprocess_include.go:19-74`; вызов `runner.go:610` (до `DeleteSubscribesToEventRelations` и 7 горутин); no-op при пустом pending; max по кандидатам — `latestIncludeTargetID` `:109-117`; тесты `TestIncludeResolution_InitRun`, `_PostProcessDirect` | ✓ |
| 3.4 Удаление мёртвых методов | `db_files.go` (−39), `db_lookup_h.go` (−28, импорт `database/sql` убран); grep по репозиторию — 0 совпадений | ✓ |
| 4.1 Порядконезависимость + смешанный регистр | `InitRun`: `sub/main.sql → inc/common.h` (rel_path), `sub/mixed.sql → INC/COMMON.H` | ✓ |
| 4.2 H-fallback + отсутствующая цель | `InitRun` (`fallback.sql`, `missing.sql`), `PostProcessDirect` | ✓ |
| 4.3 Отказы и отмена | `PostProcessDirect`: отменённый ctx → `Errors=1`, директива NULL, прогон продолжается; откат — `TxRollbackDropsDirective` (отмена до постобработки — структурно, см. N2a) | ✓ |
| 4.4 Идемпотентность update | `TestIncludeResolution_UpdateIdempotency`: no-op update (PreFiltered, число директив и resolved неизменны), изменённый файл → старая директива удалена с поколением, новая разрешена | ✓ |
| 4.5 build/vet/test | См. §3 (проверено ревьюером) | ✓ |
| 5.1–5.4 Приёмка | `Tests/Temp/include-batch/` (два бинаря, три снимка TSV, логи прогонов, `acceptance-summary.md`) — сверка в §4 | ✓ (по отчёту автора) |

## 2. Соответствие спеке

| Сценарий | Код / тест | Вердикт |
|---|---|---|
| Цель обработана раньше / позже источника | Резолв после walk+save (`runner.go:145`, `:518`); `InitRun` | ✓ |
| Fallback по имени H-файла | `resolveIncludeFallbacks` `:79-105`; `InitRun`, `PostProcessDirect` | ✓ |
| Цель отсутствует → NULL | `:100-104` (нет в `baseIDs` → не попадает в UPDATE); `InitRun`, `PostProcessDirect` | ✓ |
| Дубли поколений → max id | SQL `MAX(id)`; `TestFindLatestFileIDsByLowerPaths` | ✓ |
| Несколько кандидатов → разные файлы → max id, порядок не влияет | `latestIncludeTargetID`; `InitRun` (`two.sql`: `sub/x.h` vs `Include/x.h` — max id) | ✓ |
| Число обращений = ⌈уникальных / чанк⌉, не растёт с директивами | Уникализация + `chunkStrings(…, 2000)`; `TestFindLatestFileIDsByLowerPaths_Chunks` (2100 → 2 чанка, полнота) | ✓ (число запросов — по построению, см. N2b) |
| Прогон без include-директив → запросов нет | `:21-23` ранний возврат | ✓ (структурно, N2c) |
| Откат файловой транзакции | INSERT в той же tx; `TxRollbackDropsDirective` | ✓ |
| Ошибка пакетного резолва не прерывает прогон, NULL, учёт в ошибках | `:46-51`, `:95-99`, `:70-73` (`logError` + `Errors++`); `PostProcessDirect` | ✓ |
| Отмена до постобработки — директивы сохранены | `runPostProcessingParallel` не вызывается при `ctx.Err()` (`runner.go:144`, `:517`); INSERT уже закоммичен файловой tx | ✓ (структурно, N2a) |
| Идемпотентность: неизменённые файлы не переписываются, NULL прошлых прогонов не переразрешаются | UPDATE только по id из pending текущего прогона; `UpdateIdempotency` | ✓ |
| Индексы создаются InitSchema / миграция / read-only до update | `db_schema.go`, `db_schema_version.go` (без изменений); тесты 1.1/1.2 | ✓ |
| EXPLAIN: ветка path → `idx_files_lower_path`, ветка rel_path → `idx_files_lower_rel_path` | `TestIdxFilesLower_ExplainUsesIndex` | ✓ |

Опоры, проверенные по коду: `rel_path` строится как `filepath.Rel` + `ToSlash`
(`fswalk.go:243`) → `basename(path) = basename(rel_path)` (D4) верно;
`files.path` хранится с `/` (`runner.go:399`) → `[^/]+$` корректен.

## 3. Анализ регресса

- **Per-file путь.** `saveIncludeDirective` сохранил сигнатуру и семантику
  ошибки для 4 call-сайтов (`indexer.go:698`, `:1126`, `:1366`,
  `indexer_sql_pas.go:418` — не менялись): ошибка INSERT по-прежнему валит файл.
  Число round-trip на директиву: было 3 (2 SELECT + INSERT), стало 1.
  Поведенческое изменение (задокументировано спекой, N4): ошибка SELECT-резолва
  раньше откатывала файл, теперь не влияет на файл.
- **Транзакционность директив.** INSERT идёт через `QueryRowContext` bound-tx
  (`db_tx.go:155-166`) — откат/commit-failure файла удаляет строку; «осиротевший»
  pending-элемент даёт 0 rows в UPDATE. `TxRollbackDropsDirective` — зелёный.
- **Консистентность при сбое reconcile.** Старые поколения не удаляются
  (`runner.go:501-515` гейтится `reconcileOK`) — `MAX(id)` выбирает новое
  поколение, как и раньше «последний id».
- **Схема.** `v9 → v10`; маркер `v9` в коде/тестах больше не упоминается; DDL
  идемпотентен (`IF NOT EXISTS`), fast-path и `ErrSchemaUpdateRequired` не
  менялись. Миграция на живой БД: 3.7 с + ~2 с (отчёт приёмки).
- **Удалённые методы.** Вызовов нет (grep), `db_lookup_h.go` компилируется без
  `database/sql`.
- **Память pending.** Кандидаты нормализуются при регистрации (новые строки),
  IncludePath — сырой; порядок величин соответствует Risks (≈15–20 МБ на fa-cards).
- **Постобработка.** Резолв идёт последовательно до параллельной группы — на
  fa-cards 2.1 с exact + 0.09 с fallback; читателей `include_directives` в
  постобработке нет, конфликтов таблиц нет.
- **Проверки ревьюера.** `go build ./...`, `go vet ./...` — чисто;
  `go test ./...` — все пакеты ok; `-tags integration ./internal/store` — ok
  (288 с, вся сюита); `-tags integration ./internal/indexer` — 1 FAIL
  `TestDiscovery_ParallelDetection_ReachesPoolSize` (N1, вне change), остальное ok.
  `-race` не запускался (CGO выключен в окружении); конкурентность pending
  покрыта unit-тестом без race-детектора.

## 4. Сверка приёмки (по отчёту автора, ревьюером не перепрогонялась)

| Метрика | Значение | Согласованность |
|---|---|---|
| Ключи директив baseline / new | 18 637 / 18 637 (0 добавлено, 0 удалено) | = числу бывших вызовов `FindLatestFileIDByPaths` (18 637) ✓ |
| resolved | 17 280 → 17 280; dangling 6 390 → **0** | ✓ (R4: не уменьшилось, dangling не вырос) |
| Смены цели | 2 932, все `newID > oldID` | Соответствует требованию max id ✓ |
| batch exact | 1 вызов, 2 127 мс | Уникальных кандидатов ≤ 2000 → 1 чанк ✓ |
| batch H-fallback | 1 вызов, 94 мс | ≤ 2000 уникальных basename → 1 seq-скан ✓ (R3: замер вместо априорной оценки) |
| batch UPDATE | 9 чанков, 253 мс | ⌈17 280 / 2000⌉ = 9 ✓ |
| Прогон | 43.6 → 37.1 мин (−15%), 0 errors | Точечные запросы исчезли ✓ |

Артефакты на месте: `CodeBase-baseline-1740.exe`, `CodeBase-1743.exe`,
`snapshot0/1/2.tsv`, логи, `codebase.toml`.

## 5. Замечания

### Should (исправить до архивации)

**S1. Дублирование константы чанка.** `db_include_resolution.go:185` — локальный
`const chunkSize = 2000` вместо `includeResolveChunkSize` (`:13`). Заменить на
общую константу (единая точка настройки).

**S2. Design D3 расходится с реализацией по форме запроса.** В design —
`… GROUP BY 1 UNION ALL … GROUP BY 1`; в коде (`:78-85`) — подзапрос с
`UNION ALL` и внешний `GROUP BY p, MAX(id)`. Семантика идентична (слияние веток
по max делается в SQL, Go-слияние — страховка между чанками), но при архивации
design останется с другой формой. Привести эскиз D3 к коду.

### Notes (без обязательных действий)

**N1. Pre-existing падение интеграционного теста вне change.**
`TestDiscovery_ParallelDetection_ReachesPoolSize`
(`source_discovery_parallel_integration_test.go:126`): после
`discoverGitSources` стадия `"preparing: source registry upsert"` не сброшена.
Стадия ставится в `source_registry.go:193` (HEAD, change
`2026-11-06-update-startup-visibility`), этим change файл не трогается; падает
детерминированно 3/3 на текущем дереве. Кандидат в баг-репорт, к
`batch-include-resolution` отношения не имеет.

**N2. Сценарии, покрытые структурно, а не ассертом:** (a) «отмена до
постобработки — директивы сохранены» (гейт `runner.go:144/517` + коммит
файловой tx); (b) «число обращений равно числу чанков» — chunk-тест доказывает
полноту результата, но не число запросов; (c) «прогон без директив — запросов нет»
— ранний возврат без счётчика запросов. При желании (b)/(c) закрываются счётчиком
запросов на тестовой обёртке DB.

**N3. Постороннее в рабочем дереве.** (a) `runner_scoped_integration_test.go` —
удалён BOM перед `//go:build` (безвредно, вне плана); (b) незакоммиченный код
архивированного `indexer-per-file-profiling` (`cmd/init.go`, `cmd/update.go`,
`cmd/profile*.go`, `config*`, `db.go`, `db_tx.go`, `tx_profile*`,
`indexer_profile*`, `codebase.toml`) — hunks профилирования в диффах
`indexer.go`/`runner.go` относятся к нему, не к этому change. При коммите
разделять осознанно (как в `2b3b863` — «Реализованы две доработки»).

**N4. Поведенческое изменение (учтено спекой):** ошибка DB в точном резолве
ранее откатывала файл целиком; теперь файл сохраняется, директива остаётся
NULL, ошибка учитывается на постобработке. Для пользователей — только
положительное (меньше потерянных файлов), зафиксировано требованием
«Корректность при отказах и отмене».

**N5. EXPLAIN-тест проверяет ветки отдельными SELECT**, а не подзапросом
`UNION ALL` из production-кода. Планировщик обрабатывает ветки подзапроса теми
же индексами (подтверждается приёмкой: 2.1 с на exact), отдельный тест
production-формы не обязателен.

## 6. Вывод

Change реализован в полном объёме и соответствует артефактам после правок
R1–R16; регресса нет. До архивации: S1 (константа), S2 (синхронизировать эскиз
D3 с кодом). `TestDiscovery_ParallelDetection_ReachesPoolSize` — независимый
pre-existing дефект (N1), вынести в баг-репорт. Готов к архивации после
устранения S1/S2.

## 7. Резолюция (2026-12-04)

| Пункт | Вердикт | Действие |
|---|---|---|
| S1 | Принято | `db_include_resolution.go` — локальный `const chunkSize = 2000` в `UpdateIncludeDirectiveResolutions` заменён на общую `includeResolveChunkSize` (единая точка настройки). |
| S2 | Принято | `design.md` D3 — эскиз запроса приведён к production-форме кода: подзапрос `UNION ALL` + внешний `GROUP BY p, MAX(id)` (слияние веток по max в SQL), оговорено страховочное слияние в Go между чанками. |
| N1 | Исправлено по просьбе пользователя | Тест `TestDiscovery_ParallelDetection_ReachesPoolSize` ассертировал устаревший контракт (`stage == ""`): коммит `0841744` (change `2026-12-01-update-files-batch`) намеренно убрал сброс Stage из `discoverGitSources` — prep-строку освобождает вызывающий код (init `runner.go:110`, update `runner.go:368`). Ассерт заменён на новый контракт: `strings.HasPrefix(stage, "preparing: ")` с комментарием-обоснованием. Продукция не менялась; весь discovery-блок и полный `-tags integration ./internal/indexer` — PASS. |
| N2 | Без действия | Сценарии (a)–(c) покрыты структурно; счётчик запросов на тестовой обёртке DB — опциональное усиление, не обязательное для архивации. |
| N3 | Без действия | BOM-фикс `runner_scoped_integration_test.go` — гигиена (коммитился с BOM); смешение диффов двух change в дереве — учесть при коммите (разделить hunks профилирования и include-резолва). |
| N4 | Без действия | Поведенческое изменение закодифицировано спекой («Корректность при отказах и отмене»). |
| N5 | Без действия | EXPLAIN по отдельным веткам достаточен; production-форма подтверждена приёмкой (2.1 с). |

Проверки после правок: `go build ./...` / `go vet ./...` — чисто; точечные
интеграционные тесты change (`TestIdxFilesLower_*`, `TestFindLatest*`,
`TestUpdateIncludeDirectiveResolutions`, `TestIncludeResolution_*`,
`TestPendingIncludeRefs_*`) — PASS; `gofmt -l` — пусто; артефакты UTF-8 без
BOM, LF; `openspec validate batch-include-resolution --strict` — valid.
