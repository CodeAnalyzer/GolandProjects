# Implementation Report: forceorder-wo-loopjoin-nospool-macro

Дата: 27.12.2026
Сборка: `CodeBase 0.9.7 build 1893`

## Что сделано

### Код `internal/review`

- `types.go`:
  - в `forceOrderMacros` добавлен `"M_FORCEORDER_WO_LOOPJOIN_NOSPOOL"` (единый источник истины для `containsForceOrderMacro`, `hasConditionEnded`, `extractOrderByColumns` и текста сообщения `forceOrder2Tbl`);
  - в `sqlMacrosMap` добавлен `"m_forceorder_wo_loopjoin_nospool": true`.
- `review_parser.go` (`hasConditionEnded`): литеральный список force-order макросов заменён итерацией по `forceOrderMacros` (в нижнем регистре) через `findKeywordPosition`; `m_keepplan`/`m_isolat` оставлены отдельным циклом. Новый макрос теперь завершает условие `WHERE`/`ON`/`HAVING` в `checkUseEqColumn`.
- `review_rules.go` (`analyzeStatementForForceOrder2Tbl`): перечисление допустимых макросов в сообщении finding собирается из `forceOrderMacros`; `M_FORCEORDER` исключается из «остальных» явным сравнением имени, а не по позиции в списке.

### Тесты

- `review_rules_test.go`:
  - `TestContainsForceOrderMacro` — кейс `M_FORCEORDER_WO_LOOPJOIN_NOSPOOL` → true;
  - `TestSqlMacrosMap_ContainsKnownMacros` — проверка `m_forceorder_wo_loopjoin_nospool`;
  - `TestAnalyzeStatementForForceOrder2Tbl_MissingMacro` — проверка, что сообщение перечисляет `M_FORCEORDER_WO_LOOPJOIN_NOSPOOL`;
  - `TestAnalyzeStatementForForceOrder2Tbl_WithWoLoopjoinNospool` — запрос с 2+ таблицами и новым макросом (отдельная строка после JOIN) не даёт finding;
  - `TestExtractOrderByColumns_ForceOrderWoLoopjoinNospool` — хвост `order by a, b M_FORCEORDER_WO_LOOPJOIN_NOSPOOL` → `["a","b"]` (регресс-фиксатор: без правки `forceOrderMacros` падает);
  - `TestCheckUseEqColumn_ConditionEndsAtForceOrderWoLoopjoinNospool` — условие `WHERE tA.ID = tA.ID`, строка `M_FORCEORDER_WO_LOOPJOIN_NOSPOOL`, затем `and tB.ID = tB.ID` и `exec SomeProc @X = @X`: ровно один finding (строка 2, `ta.id`), `tB.ID = tB.ID` и `@X = @X` в finding не попадают (регресс-фиксатор: без правки `hasConditionEnded` падает с 2 findings).
- `review_parser_test.go`:
  - `TestHasConditionEnded_MacrosAndBatchSeparators` — кейс `M_FORCEORDER_WO_LOOPJOIN_NOSPOOL` → true (регресс-фиксатор: без правки падает).

### Примечание по задаче 2.5

Сценарий из tasks (только `exec SomeProc @X = @X` после макроса) сам по себе не падает без правки 1.3: `conditionBodyEnd` уже отсекает `@X = @X` после строки макроса для ветки самосравнения переменных. Чтобы тест был настоящим фиксатором протекания условия, в него добавлена строка-продолжение `and tB.ID = tB.ID` (колоночная ветка `analyzeConditionForEqColumn` не защищена `conditionBodyEnd`). Проверено вручную: при временном возврате литерального списка `hasConditionEnded` тест даёт 2 findings (`ta.id` и `tb.id`) и падает; с правкой — 1 finding. Сценарий дельты спеки (exec `@X = @X` не попадает в finding) остаётся истинным.

### Сборка

- `cmd/root.go`: `buildNumber` `"1892"` → `"1893"`.
- `go build -o CodeBase.exe .`; `CodeBase.exe --version` → `CodeBase 0.9.7 build 1893`.

## Проверки

| Проверка | Результат |
|---|---|
| `go build ./...` | ok |
| `go vet ./...` | ok |
| `go test ./internal/review/...` | ok (все тесты пакета зелёные) |
| `openspec validate forceorder-wo-loopjoin-nospool-macro --strict` | valid |
| `CodeBase.exe --version` | `CodeBase 0.9.7 build 1893` |
| `rg -l -i M_FORCEORDER_WO_LOOPJOIN_NOSPOOL FA -g "*.sql"` | 0 файлов (список сохранён в `Tests/Temp/forceorder-wo-loopjoin-nospool-occurrences.txt`, пуст) |
| Полная перепроверка без фильтров ignore: `Get-ChildItem FA -Recurse -File -Include *.sql,*.SQL` + `Select-String -SimpleMatch` | `total_sql=107115`, `hits=0` — регресс на корпусе FA невозможен, unit-тестов достаточно |

## Изменённые файлы

- `internal/review/types.go` (включая `forceOrderMacrosLower`, `gofmt -w` по замечанию N1 code-review)
- `internal/review/review_parser.go`
- `internal/review/review_rules.go`
- `internal/review/review_parser_test.go`
- `internal/review/review_rules_test.go`
- `cmd/root.go`
- `CodeBase.exe` (пересобран)

## Доработка по code-review (27.12.2026)

- N1: `gofmt -w internal/review/types.go`, пересборка `CodeBase.exe` (build 1893).
- N2: `gofmt -w` для `review_parser.go` не запускался (предсуществующий комментарий `skipStringLiteral`).
- N3: `tasks.md` 2.5 и сценарий дельты спеки дополнены строкой-хвостом `and tB.ID = tB.ID`.
- N4: `hasConditionEnded` использует предвычисленный `forceOrderMacrosLower` без `ToLower` на каждый вызов.
- Повторно: `go build ./...` ok, `go vet ./internal/review/... ./cmd/...` ok, `go test -count=1 ./internal/review/...` ok, `openspec validate --strict` valid, `CodeBase.exe --version` → build 1893.
