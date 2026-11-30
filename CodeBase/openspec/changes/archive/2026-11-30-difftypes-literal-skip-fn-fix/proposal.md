## Why

Конвейер извлечения сравнений (`extractComparisons` → `splitByAndOr` → `findComparisonOperator`) пропускает строковые литералы только на нулевой глубине скобок, а unwrap-цикл `extractComparisons` — вообще не пропускает. Скобки и слова `and`/`or`/`case` внутри `'…'` портят счётчики глубины: сравнения с литералом в скобках левее оператора (`f(')') = @x`, `isnull(x, 'abc)def') = 5`) и скобочные сравнения с `)` в литерале (`(x = 'a)')`) молча не извлекаются — латентный false negative правила `diffTypesComparison`. Задокументировано в `Bug-reports/BUG-diffTypesComparison-string-literal-not-skipped-inside-parens-20261129.md` как кандидат-последователь change `2026-11-29-difftypes-unbalanced-paren-fp-fix`: guard того change (`scanUnbalancedCloseParen`) уже декларирует «скобка внутри литерала границей не является», но вышестоящие сканеры это семантическое соглашение нарушают.

## What Changes

- Пропуск строковых литералов при **любой** глубине скобок в трёх сканерах конвейера `extractComparisons`: `findComparisonOperator` (перенос проверки литерала в начало цикла, до инкремента глубины от `(`), `splitByAndOr` (новый пропуск литералов), unwrap-цикл скобочной рекурсии в `extractComparisons` (пропуск, отсутствующий в баг-репорте и найденный при исследовании: `extractComparisons("(x = 'a)')")` → `[]`).
- Сравнения с операндами вида `f(')')`, `isnull(x, 'abc)def')` начинают извлекаться и проходить проверку на разнотипность (маскировка сравнений с литеральным контроперандом — существующее поведение `isLiteralArg` — сохраняется) — behavior change: возможны новые findings (скрытые TP); на приёмочном корпусе FA инстансы FN-формы эмпирически отсутствуют (0 вхождений), ожидаемый дифф — нулевой.
- Разрез `AND`/`OR` внутри строковых литералов устранён: `a = 'x and y'` больше не делится на огрызки `'x` / `y'`.
- Escape `''` не обрабатывается — консистентно с существующим сканом и решением D3 change `2026-11-29-difftypes-unbalanced-paren-fp-fix`.
- Тесты: возврат исходной (недостижимой до правки) формы `f(')') = @x`, кейсы unwrap-формы и разреза по литералу; bump buildNumber, корпусная приёмка.

## Capabilities

### New Capabilities

(нет)

### Modified Capabilities

- `review/postgre-requirements`: требование «Сравнение выражений разных типов» — сканирование баланса скобок расширяется с операндов (guard 1731) на весь конвейер извлечения сравнения: пропуск содержимого строковых литералов при любой глубине скобок в поиске оператора, разрезе по AND/OR и скобочной рекурсии.

## Impact

- `internal/review/review_parser.go` — `findComparisonOperator`, `splitByAndOr`, `extractComparisons` (unwrap-цикл): возможно выделение общего примитива пропуска литерала.
- `internal/review/review_rules_test.go` — unit-кейсы `TestFindComparisonOperator_*` / `TestExtractComparisons_*` / `splitByAndOr`.
- `cmd/root.go` — bump buildNumber (1731 → 1732), пересборка `CodeBase.exe`.
- Радиус — только правило `diffTypesComparison`: потребители `extractComparisons`/`findComparisonOperator`/`splitByAndOr` — `checkDiffTypesComparison` (review_rules.go:7137/7220) и тесты. `extractWherePartForIndexWrong`/`extractOnPartsForIndexWrong` (шарятся с `indexWrong` и другими правилами) и `extractCaseWhenConditions` не затрагиваются.
- Приёмка: корпус `FA\fa-contracts\Consumer\SERVER` по `--rules diffTypesComparison`, дифф по `(file, rule, left, op, right)` — критерий идентичности с классификацией диффа (детали в design.md).
