## Why

`diffTypesComparison` (build 1730) выдаёт ложное срабатывание на `Cons_MainGridSelect.sql:198`:
`gc1.GracePeriodDateStart (DSOPERDAY) <= @DateCurrent), 0) + case when @DelayTerm = 1 then 0 else 1 end (int)`.
Причина — огрызок оператора: построчный SQL-парсер режет UPDATE по пустым строкам
(sql_parser.go:1057–1062, flush на пустой строке внутри процедуры), и фрагмент, начинающийся
с `else 0`, содержит подзапросный WHERE, чьё последнее условие склеено с хвостом SET-выражения
`…@DateCurrent), 0) + case … end`. `findComparisonOperator` берёт весь хвост как правый операнд
(guard `containsSQLStatementKeyword` не срабатывает — слов case-семьи нет в словаре, и они туда
не должны попадать: `case … end` — легитимный операнд). Тип хвоста резолвится как `int` — через
арифметическое разбиение по ` + ` единственный числовой тип даёт ветка `case … end`; DSOPERDAY vs
int → finding. Реальное сравнение `gc1.GracePeriodDateStart <= @DateCurrent` — DSOPERDAY vs
DSOPERDAY (`@DateCurrent` объявлена как DSOPERDAY), эквивалентно: замечания быть не должно.

## What Changes

- В `findComparisonOperator` (internal/review/review_parser.go) — определение границ операндов
  по балансу скобок:
  - правый операнд усекается на первой закрывающей скобке, не имеющей парной открывающей внутри
    операнда (скобка, открытая до начала сравнения, — граница операнда; текст за ней принадлежит
    объемлющему выражению);
  - сравнение, левый операнд которого содержит такую непарную закрывающую скобку (захват начала
    объемлющего выражения), пропускается как артефакт нарезки фрагмента;
  - усечение, оставляющее пустой операнд, пропускает сравнение;
  - сканирование баланса пропускает строковые литералы (как уже делает поиск оператора).
- Радиус правки — только правило `diffTypesComparison`: `extractComparisons`/`findComparisonOperator`
  больше никем не потребляются (проверено grep'ом: вызовы только в `checkDiffTypesComparison`
  review_rules.go:7137, 7220, и в тестах).
- Unit-тесты: FP-кейс формы `Cond <= @DateCurrent), 0) + case … end` (усечение правого операнда,
  эквивалентные типы — finding нет; несовпадающие — finding с усечённым операндом), сбалансированные
  скобки в операндах (`x > isnull(y, 0)`), операнд-CASE (`case when … end = 0`), литералы со скобками.
- Приёмка на корпусе `FA\fa-contracts\Consumer\SERVER` (3783 .sql) с `--rules diffTypesComparison`,
  сопоставление baseline/after по идентичности `(file, rule, left, op)`: допустимы исчезающие
  findings (каждый разобран как FP скобочной формы), усечение правого операнда до строгого префикса
  при неизменных `left`/`op` и снятие маскировки — новые findings там, где baseline-правый операнд был
  нерезолвимым хвостом той же формы (проверяется реальное различие типов); добавления/изменения без
  префикс-соотношения операндов, изменение `left`/`op` — стоп. Spot-файл `Cons_MainGridSelect.sql` —
  0 findings по правилу.

## Capabilities

### New Capabilities

(нет)

### Modified Capabilities

- `review/postgre-requirements`: требование «Сравнение выражений разных типов» — границы операндов
  сравнения определяются по балансу скобок, текст за непарной закрывающей скобкой операндом не является.

## Impact

- Код: `internal/review/review_parser.go` (`findComparisonOperator`), возможно `review_helpers.go`
  (общий helper скана баланса при необходимости).
- Тесты: `internal/review/review_rules_test.go` (расширение `TestFindComparisonOperator` /
  `TestExtractComparisons` и интеграционный кейс правила `TestCheckDiffTypesComparison_*`).
- Спеки: дельта к `openspec/specs/review/postgre-requirements/spec.md` (MODIFIED одного требования).
- Не затрагивается: парсер фрагментов (sql_parser.go — пустые строки продолжают резать операторы,
  это отдельный кандидат-последователь), хвосты огрызков без непарной `)` (приклеенные арифметика/
  макрос — вне scope, кандидат-последователь), другие правила review, словарь
  `containsSQLStatementKeyword` (не расширяется — избегаем FN на легитимных CASE-операндах).
- Сборка: bump buildNumber (cmd/root.go), пересборка CodeBase.exe.
