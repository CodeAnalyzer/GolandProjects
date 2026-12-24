# Ревью кода change: mcp-review-min-severity

- **Дата**: 2026-12-24
- **Ревьюер**: независимая сессия OpenCode (реализация — другая сессия)
- **Объект**: implementation-report, диф 4 файлов + новый тест, артефакты прогона на FA
- **Изменённые файлы**: `internal/mcp/registry.go`, `internal/mcp/review_batch.go`, `internal/mcp/review_sql_tool_test.go` (новый), `cmd/review.go`, `cmd/root.go`, `CodeBase.exe`
- **Вердикт**: **блокирующих замечаний нет**; регресс не обнаружен; соответствие плану полное. Два нита — N1 (артефакт design.md), N2 (наблюдение по размещению кода, правка опциональна).

## 1. Сверка с планом (tasks.md → код)

| Задача | Реализация | Проверка |
|---|---|---|
| 1.1 Описание `min_severity` в схеме `codebase_review_sql` | `registry.go` — `intProp(minSeverityParamDescription)` вместо `"Minimum severity"` | `TestReviewTools_MinSeveritySchemaDescription` — PASS |
| 1.2 `BuildOptions` в хендлере, `rawRules` игнорируется | `registry.go` — хендлер сведён к `filePath` → `buildReviewSQLOptions(args)`; ручная сборка `review.Options` и прямой `review.ValidateRuleIDs` удалены | `TestBuildReviewSQLOptions_Normalization` — PASS (8 subtests) |
| 1.3 Выравнивание batch-схемы и CLI-help | `review_batch.go` — общая константа `minSeverityParamDescription` для обеих схем; `cmd/review.go:374` — help флага переформулирован | Тест на описание покрывает оба инструмента; `go test ./internal/mcp/... ./cmd/...` — ok |
| 2.1 Unit-тест нормализации | `review_sql_tool_test.go`: omitted/0/-1 → 3, 1/2 сохраняются, `rules`+`dsinfo_id` прокидываются, unknown rule → ошибка | Прогон `-count=1 -v` — все PASS |
| 2.2 Поведение на реальном файле FA | Пробник `Tests/Temp/mcp-review-min-severity/`, файл `fa-contracts/.../BaseAlgAccFactor.sql`, матрица из 7 вызовов | `run.log` сверен с implementation-report — совпадает; см. п. 3 |
| 3.1 Бамп сборки | `cmd/root.go` — `"1890"` → `"1891"`; пересборка | `CodeBase.exe --version` → `CodeBase 0.9.7 build 1891` — подтверждено ревьюером |

## 2. Анализ изменений кода

- **`internal/mcp/review_batch.go`**: добавлены константа `minSeverityParamDescription` (единый текст для обеих input-схем) и хелпер `buildReviewSQLOptions`. Хелпер корректно переиспользует `reviewsvc.BuildOptions` (валидация правил + нормализация `min_severity <= 0 → 3`); второе возвращаемое значение отброшено через `opts, _, err` с поясняющим комментарием — контракт одиночного ответа не тронут. Комментарии на русском, стиль соответствует окружению.
- **`internal/mcp/registry.go`**: хендлер `codebase_review_sql` упрощён на 13 строк; извлечение параметров (`optionalStringSlice`/`optionalInt`) сохранено — тексты ошибок валидации аргументов не меняются. Ошибка неизвестного правила приходит из того же `review.ValidateRuleIDs` (вызывается внутри `BuildOptions`), т.е. текст ошибки для MCP-клиентов не изменился.
- **`cmd/review.go`**: изменён только help-текст флага `--min-severity` (семантика и default `review.SeverityFineCode` не тронуты).
- **`internal/mcp/review_sql_tool_test.go`**: тест схем проверяет оба инструмента по ключевым словам и **отсутствие** «Minimum severity» (регрессионный guard на возвращение старой формулировки); тест нормализации покрывает матрицу значений, включая отрицательные (C4).
- Нигде не тронуты: `internal/review/runner.go`, `internal/reviewsvc/batch.go`, контракты ответов обоих инструментов.

## 3. Отсутствие регресса

**Поведенческая эквивалентность до/после** (по путям кода):

| Путь | До | После | Вывод |
|---|---|---|---|
| `min_severity > 0` | без изменений в opts | то же значение через `BuildOptions` | эквивалентно |
| omitted / 0 / -1 | нормализация только в runner (`runner.go:241-242`) | нормализация в `BuildOptions`, runner идемпотентен | эквивалентно |
| `rules` пустой/omitted | `ValidateRuleIDs` → пустой срез → `enabledRuleSet` (`len == 0`) → все включённые правила | `BuildOptions` → `nil` → тот же `len == 0` | эквивалентно (`review_helpers.go:213-217`) |
| неизвестное правило | ошибка `unknown review rule: X` | тот же текст (тот же `ValidateRuleIDs` внутри `BuildOptions`) | эквивалентно |
| batch-инструмент | — | изменён только текст описания параметра | поведение не тронуто |
| CLI `review` | — | изменён только help флага | поведение не тронуто |

**Прогоны ревьюера (независимые, `-count=1`, без кэша)**:

- `go test -count=1 ./internal/mcp/... ./cmd/...` — **ok** (5.9s / 1.1s).
- Новые тесты `-v` — все PASS (schema description ×2 инструмента, нормализация ×7 subtests).
- `openspec validate mcp-review-min-severity --strict` — **valid**.
- `CodeBase.exe --version` → `CodeBase 0.9.7 build 1891`.
- Реальный файл FA (`BaseAlgAccFactor.sql`): состав findings в `run.log` совпадает с implementation-report — CLI default 13 (1:1, 2:9, 3:3) ≡ MCP omitted/0/-1; `min_severity=2` → 10; `min_severity=1` → 1 (только ansiInJoin).
- **SHA-256**: `mcp-omitted.json` ≡ `mcp-0.json` ≡ `mcp--1.json` (`1B9E2EBC…`) — побайтовое доказательство эквивалентности нормализации; `mcp-1.json` отличается (`D196BEBD…`) — как и ожидалось.
- Остаточных «Minimum severity»/«minimum severity» в коде нет — только исторический документ `Modifications/Realized/rule-catalog-single-source-3c7e1b.md` (не подлежит правке) и сам тест-ассерт.

## 4. Судьба замечаний ревью артефактов (change-review, C1–C4)

| # | Замечание | Статус | Где закрыто |
|---|---|---|---|
| C1 | batch-схема и CLI-help сохраняют «Minimum severity» | **Принято (вариант расширения scope)** | proposal What Changes/Impact, design Decision 2, дельта-спека (стр. 7 — «в input-схемах обоих MCP-инструментов»), задача 1.3; код: `review_batch.go` (константа для обеих схем), `cmd/review.go:374` |
| C2 | судьба `rawRules` в задаче 1.2 | **Принято** | tasks 1.2 (формулировка), `buildReviewSQLOptions` — `opts, _, err` с комментарием |
| C3 | THEN сценария нормализации — внутренняя механика | **Принято** | дельта-спека, сценарий «Нормализация…» — THEN «ответ содержит findings severity 1, 2 и 3, как CLI `review` без `--min-severity`» |
| C4 | кейс `-1 → 3` | **Принято** | дельта-спека WHEN (`min_severity = -1`), тест `TestBuildReviewSQLOptions_Normalization/negative`, проверено прогоном `mcp--1.json` |

## 5. Замечания текущего ревью

### N1 — Нит (артефакт design.md). Goals уже́, чем Decisions

- **Суть**: `design.md`, Goals, п. 2 — «Однозначное описание `min_severity` в input-схеме `codebase_review_sql`…» — упоминает только одиночную схему, тогда как Decision 2, proposal (What Changes/Impact) и реализация покрывают обе схемы и CLI-help.
- **Предложение**: расширить формулировку Goals п. 2: «…в input-схемах обоих review-инструментов и help-тексте флага `--min-severity`». Косметика, на реализацию не влияет.
- **Статус**: **принято**.
- **Исправление**: `design.md`, Goals п. 2 переформулирован: «Однозначное описание `min_severity` в input-схемах обоих review-инструментов и help-тексте флага `--min-severity` как верхнего порога severity» — теперь согласовано с Decision 2, proposal и реализацией.

### N2 — Нит (код-организация, опционально). Хелпер одиночного инструмента в `review_batch.go`

- **Суть**: `buildReviewSQLOptions` обслуживает одиночный `codebase_review_sql`, но размещён в `review_batch.go` (файл batch-инструмента). Общая константа там же — оправдано (используется batch-схемой). Размещение осознанное (implementation-report: «рядом с batch-схемой»), на поведение и читаемость пакета влияет слабо — двухинструментная связка в одном файле.
- **Предложение**: оставить как есть; при желании перенести хелпер в `registry.go` (рядом с хендлером-потребителем) в любом последующем touch-файле change'а — отдельной правки не требует.
- **Статус**: **принято (без изменений кода)** — оставляем как есть.
- **Обоснование**: хелпер и общая константа `minSeverityParamDescription` образуют единую связку описания/нормализации обоих review-инструментов; перенос в `registry.go` — косметика без изменения поведения, лишний шум в диффе. Перенесём при следующем касании файла, как и предложено ревьюером.

## 6. Вердикт

Change реализован в полном соответствии плану (6/6 задач), замечания этапа ревью артефактов C1–C4 приняты и закрыты в артефактах и коде. Регресс не обнаружен: поведенческая эквивалентность подтверждена анализом путей кода, свежими тестами и побайтовым сравнением ответов на реальном файле FA. Блокирующих замечаний нет — ниты N1 (исправлен в design.md) и N2 (оставлено как есть, обосновано) разобраны, change готов к архивации (`opsx-archive`).
