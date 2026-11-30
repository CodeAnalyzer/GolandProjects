## 1. Реализация (review_parser.go)

- [x] 1.1 Хелпер `skipStringLiteral(s string, i int) int` — для `'` в позиции `i` возвращает индекс закрывающей кавычки или `len(s)` для незакрытого литерала; проверить компиляцией `go build ./...`
- [x] 1.2 `findComparisonOperator` (:2922): перенос проверки литерала в начало итерации — до инкремента depth от `(` и до CASE/END-проверок, с использованием хелпера; `scanUnbalancedCloseParen` не трогать
- [x] 1.3 `splitByAndOr` (:2882): пропуск литералов первым делом цикла (скан по `lower`, прыжок на закрывающую кавычку через хелпер)
- [x] 1.4 unwrap-цикл `extractComparisons` (:2858–2875): пропуск литералов при подсчёте `allMatched` — `)` внутри `'…'` не роняет depth

## 2. Тесты (review_rules_test.go)

- [x] 2.1 Unit `findComparisonOperator`: вернуть исходную форму `f(')') = @x` (оператор находится, left сохранён целиком — сегодня кейс недостижим), сохранив существующий `'ab)cd' = @x`; добавить `isnull(x, 'abc)def') = 5` и `g('(') = @x` (плюсовая форма порчи depth)
- [x] 2.2 Unit `splitByAndOr`: `a = 'x and y'` → один фрагмент (сегодня — разрез внутри литерала); `a = 1 and b = f(')') and c = 2` → три фрагмента (no-regression)
- [x] 2.3 Unit `extractComparisons`: `(x = 'a)')` и `(a = 1 and b = f(')'))` извлекаются (сегодня `[]`); `a = 'x and y' and b = 2` → два сравнения, правый операнд первого — цельный `'x and y'`
- [x] 2.4 Rule-level по образцу интеграционных тестов 1731 (seed `Runner.colTypeCache` и `Runner.macroTypeCache` — «isnull» → «», иначе `cachedLookupMacroType` уйдёт в БД; assertion `Line`): «Литерал со скобкой в левом операнде» (`isnull(tA.Col, 'abc)def') = tB.NumCol` — контроперанд нелитеральный, литеральный отсекается `isLiteralArg` и finding недостижим; finding сформирован, операнд целиком); «Скобочное условие со скобкой в литерале» (`(tA.Col1 = 5 and tA.Col2 = isnull(tB.Col, ')'))`); «AND внутри литерала» (`tA.TxtCol = 'msg (x and y' and tB.NumCol = tC.IntCol` — finding по соседнему сравнению, негативный по литеральному операнду)
- [x] 2.5 Прогон `go test ./internal/review/` — все тесты зелёные, включая негативные покрытия `TestCheckDiffTypesComparison_NegativeCoverage`

## 3. Приёмка на корпусе (D6)

- [x] 3.1 Baseline build 1731: переиспользовать JSON приёмки 1731 (1001 findings) либо fresh-прогон exe 1731 по `FA\fa-contracts\Consumer\SERVER` с `--rules diffTypesComparison --min-severity 2 --json` (запустить первым, до правок, в фоне; вывод буферизуется до конца)
- [x] 3.2 Bump buildNumber 1731 → 1732 в `cmd/root.go`, пересборка `CodeBase.exe` (`go build`), свап через `Rename-Item`
- [x] 3.3 After-прогон новым exe (режим и флаги идентичны baseline)
- [x] 3.4 Дифф multiset `(file, rule, left, op, right)` с подсчётом вхождений; ожидание — дифф 0; классификация отклонений по D6 (допустимо: добавление FN-формы с ручной проверкой тип-пары, удаление split-формы; стоп: изменение left/op/right, прочие формы) — скрипт диффа в `Tests\Temp`, ключи с подсчётом, `"`-экранирование в PS выносить в function
- [x] 3.5 Spot-прогон `Cons_MainGridSelect.sql` — 0 findings по правилу; контрольный повтор прогона after идентичен (MD5)
