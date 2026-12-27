## 1. Код review

- [x] 1.1 Добавить `"M_FORCEORDER_WO_LOOPJOIN_NOSPOOL"` в `forceOrderMacros` (`internal/review/types.go`); проверка: `go build ./...` без ошибок, `grep M_FORCEORDER_WO_LOOPJOIN_NOSPOOL internal/review/types.go` находит запись
- [x] 1.2 Добавить `"m_forceorder_wo_loopjoin_nospool": true` в `sqlMacrosMap` (`internal/review/types.go`); проверка: `TestSqlMacrosMap_ContainsKnownMacros` (после задачи 2.1) зелёный
- [x] 1.3 Перевести `hasConditionEnded` (`internal/review/review_parser.go`) с литерального списка force-order макросов на итерацию по `forceOrderMacros` (в нижнем регистре) плюс `m_keepplan`/`m_isolat`; проверка: `go test ./internal/review/ -run 'TestHasConditionEnded'` зелёный, новый кейс из 2.3 проходит
- [x] 1.4 Собирать перечисление допустимых макросов в сообщении `forceOrder2Tbl` (`internal/review/review_rules.go`) из `forceOrderMacros`, исключая `M_FORCEORDER` явным сравнением имени (не по позиции в списке); проверка: тест `forceOrder2Tbl` показывает в сообщении `M_FORCEORDER_WO_LOOPJOIN_NOSPOOL`

## 2. Тесты

- [x] 2.1 Расширить `TestContainsForceOrderMacro` кейсом `select * from t M_FORCEORDER_WO_LOOPJOIN_NOSPOOL` → true и `TestSqlMacrosMap_ContainsKnownMacros` проверкой `m_forceorder_wo_loopjoin_nospool`; проверка: `go test ./internal/review/ -run 'TestContainsForceOrderMacro|TestSqlMacrosMap_ContainsKnownMacros'` зелёный
- [x] 2.2 Добавить тест `analyzeStatementForForceOrder2Tbl` для запроса с 2+ таблицами и макросом `M_FORCEORDER_WO_LOOPJOIN_NOSPOOL` (отдельная строка после JOIN) — finding не формируется; проверка: `go test ./internal/review/ -run 'ForceOrder2Tbl'` зелёный
- [x] 2.3 Добавить кейс `{"M_FORCEORDER_WO_LOOPJOIN_NOSPOOL ends condition", "M_FORCEORDER_WO_LOOPJOIN_NOSPOOL", true}` в `TestHasConditionEnded_MacrosAndBatchSeparators`; проверка: тест зелёный (без правки 1.3 должен был бы падать — регресс-фиксатор пробела)
- [x] 2.4 Добавить тест `extractOrderByColumns` с хвостом `order by a, b M_FORCEORDER_WO_LOOPJOIN_NOSPOOL` → колонки `["a","b"]` без макроса (регресс-фиксатор: без правки 1.1 должен падать); проверка: `go test ./internal/review/ -run 'ExtractOrderByColumns'` зелёный
- [x] 2.5 Добавить регресс-тест `useEqColumn`: условие `WHERE tA.ID = tA.ID`, следом строка `M_FORCEORDER_WO_LOOPJOIN_NOSPOOL`, строка-хвост `and tB.ID = tB.ID` и `exec SomeProc @X = @X` — формируется ровно один finding на строке условия (`tA.ID = tA.ID`), а `tB.ID = tB.ID` и `@X = @X` из `exec` не попадают (положительный контроль отличает «условие завершено» от «условие не начато»; строка-хвост делает тест фиксатором — без правки 1.3 колоночная ветка даёт второй finding из-за протекания); проверка: `go test ./internal/review/ -run 'EqColumn'` зелёный

## 3. Приёмка

- [x] 3.1 Полный прогон пакета: `go build ./...`, `go vet ./...`, `go test ./internal/review/...` — все зелёные, регрессий существующих тестов нет
- [x] 3.2 Валидация change: `openspec validate forceorder-wo-loopjoin-nospool-macro --strict` — valid
- [x] 3.3 Проверить вхождения нового макроса: `rg -l -i M_FORCEORDER_WO_LOOPJOIN_NOSPOOL FA -g "*.sql"`; если 0 файлов — unit-тестов достаточно; если вхождения появились — сохранить список путей в файл и выполнить целевой прогон `CodeBase.exe review --files <список> --rules forceOrder2Tbl,useEqColumn` до/после правок и сверить findings

## 4. Сборка

- [x] 4.1 Поднять `buildNumber` в `CodeBase/cmd/root.go` с `"1892"` до `"1893"`, пересобрать `go build -o CodeBase.exe .`, проверить вывод `CodeBase.exe --version` — `CodeBase 0.9.7 build 1893`
