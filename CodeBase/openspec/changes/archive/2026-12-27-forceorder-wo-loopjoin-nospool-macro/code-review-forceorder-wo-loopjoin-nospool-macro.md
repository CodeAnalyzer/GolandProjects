# Code review: forceorder-wo-loopjoin-nospool-macro

Дата: 27.12.2026
Объект: `implementation-report-forceorder-wo-loopjoin-nospool-macro.md`, дифф кода (`internal/review/types.go`, `review_parser.go`, `review_rules.go`, `review_parser_test.go`, `review_rules_test.go`, `cmd/root.go`, `CodeBase.exe`), артефакты change после отработки change-review, артефакт прогона `Tests\Temp\forceorder-wo-loopjoin-nospool-occurrences.txt`. Реализация проверялась на текущем рабочем дереве (build 1893).

## Вердикт

Реализация соответствует design/tasks (D1–D5) и всем принятым замечаниям change-review (S1, N1–N7). Регрессий нет: единственный потребитель `hasConditionEnded` — `checkUseEqColumn`, семантика для прежних макросов не изменилась, текст сообщения `forceOrder2Tbl` для прежних четырёх макросов байт-в-байт тот же, вхождений нового макроса в FA — 0, значит множество finding'ов на корпусе не меняется. Независимо подтверждено: `go build ./...`, `go vet` (`./internal/review/`, `./cmd/`), `go test -count=1 ./internal/review/...` (ok, 1.673s), `openspec validate --strict` — valid, `CodeBase.exe --version` → build 1893.

**К архивации готов после исправления одного нита (N1 — `gofmt` для `types.go`).**

## Соответствие change

| Task / Decision | Код | Проверка |
|---|---|---|
| 1.1 / D1 — макрос в `forceOrderMacros` | `types.go:108` | `TestContainsForceOrderMacro` новый кейс; `extractOrderByColumns` (`review_parser.go:3442`) срезает хвост через `HasSuffix` без правок — порядок списка безопасен (ни одно из 5 имён не суффикс другого) |
| 1.2 / D3 — `sqlMacrosMap` | `types.go:222` | `TestSqlMacrosMap_ContainsKnownMacros` дополнен |
| 1.3 / D2 — `hasConditionEnded` из `forceOrderMacros` | `review_parser.go:1529-1541`: два цикла — `forceOrderMacros` (lowercase через `strings.ToLower`) + `m_keepplan`/`m_isolat`; матчинг `findKeywordPosition` с границей слова сохранён | `TestHasConditionEnded_…` новый кейс — фиксатор (без записи в списке `m_forceorder`/`m_forceorder_wo_loopjoin` не матчат длинное имя из-за `_`-границы) |
| 1.4 / D4 — сообщение из списка, `M_FORCEORDER` исключается по имени | `review_rules.go:938-945, 950` | `TestAnalyzeStatementForForceOrder2Tbl_MissingMacro` проверяет наличие нового имени в сообщении |
| 2.2 — 2+ таблицы с новым макросом на отдельной строке | — | `TestAnalyzeStatementForForceOrder2Tbl_WithWoLoopjoinNospool`; отдельная строка макроса остаётся в тексте оператора (`reParserStmtBoundary` макросы границей не считает) |
| 2.4 — хвост `ORDER BY` | — | `TestExtractOrderByColumns_ForceOrderWoLoopjoinNospool` — фиксатор (без 1.1 `cols[1]` = `b M_FORCEORDER_WO_LOOPJOIN_NOSPOOL`) |
| 2.5 — `useEqColumn` без протекания + положительный контроль | — | `TestCheckUseEqColumn_ConditionEndsAtForceOrderWoLoopjoinNospool`: ровно 1 finding на строке 2, `tB.ID = tB.ID` и `@X = @X` не попадают |
| 3.3 — проверка вхождений в FA | — | `rg` → 0 файлов, артефакт сохранён (0 байт); в отчёте дополнительно полная перепроверка без ignore-фильтров: `total_sql=107115`, `hits=0` |
| 4.1 — сборка | `cmd/root.go:29` `1893` | `CodeBase.exe --version` → `CodeBase 0.9.7 build 1893` |

Отработка замечаний change-review в артефактах подтверждена: S1 — спека (`spec.md:32`) сужена до фактического множества завершителей (DML `select|update|delete|insert`, `go`, `__END_PROCEDURE__`/`$_END`, клаузы, `;`) с явным перечислением не-терминаторов (`exec`, `if`, `while`, `begin`, `declare`, `set`, DDL); design D2 и Risks дополнены кандидатом-последователем. N1 — «семейство `M_FORCEORDER*`» заменено явным перечнем, design D1 фиксирует «набор распознаваемых имён — ровно элементы `forceOrderMacros`». N2 — положительный контроль в сценарии спеки и тесте. N3 — исключение по имени. N4 — задача 3.3. N5 — 2.4/2.5 помечены фиксаторами. N6 — ограничение `extractOrderByColumns` в Risks. N7 — формулировка про ветки `MACROS.H` уточнена.

## Отклонение от tasks 2.5 — обоснованно

Изначальный сценарий (только `exec SomeProc @X = @X` после макроса) не является фиксатором: в `analyzeConditionForEqColumn` ветка самосравнения переменных отсекается `bodyEnd` из `conditionBodyEnd` (`review_rules.go:3486, 3502`), а `isConditionTerminatorLine` (`:3623-3639`) строку `m_*`/`exec` считает терминатором хвоста. Колоночная ветка (`:3532-3563`) этой защитой не пользуется, поэтому реализатор добавил строку `and tB.ID = tB.ID` — именно она без правки 1.3 даёт второй finding. Вывод в implementation-report верен, отклонение улучшает тест и не противоречит спеке.

## Замечания

### N1. `gofmt`: внесённое правкой нарушение выравнивания в `types.go` — исправить до архивации

`gofmt -l internal/review/types.go` помечает файл; копия из `HEAD` — чистая, т.е. нарушение внесено данным change. Причина: строка 222 стала двухэлементной (`"m_forceorder_wo_loopjoin": true, "m_forceorder_wo_loopjoin_nospool": true,`) и выпала из блока выравнивания, поэтому gofmt требует перекалибровки двух следующих строк:

```go
	"m_keepplan":     true,
	"m_with_rowlock": true, "m_p_with_rowlock": true,
```

**Рекомендация:** `gofmt -w internal/review/types.go` (для этого файла безопасно — `gofmt -d` показывает только этот фрагмент), пересобрать exe (текст обрабатываемого файла меняется — формально это та же сборка 1893, но чтобы бинарь соответствовал дереву, пересобрать).

### N2. `review_parser.go` помечен `gofmt` и в `HEAD` — не связан с change; **не запускать** `gofmt -w` на этом файле

Единственное отличие — doc-комментарий `skipStringLiteral` (`review_parser.go:2847`): `s[i] == '\''` (байты `0027 005C 0027 0027 002E`). Форматтер doc-комментариев gofmt (Go ≥ 1.19) превращает пару `''` в типографскую `”`, т.е. `gofmt -w` испортил бы комментарий. Это существующее состояние репозитория, вне scope; фиксируется только переписыванием комментария (например, «`s[i]` — одиночная кавычка»), отдельной задачей.

### N3. tasks 2.5 / сценарий спеки не упомянают строку-хвост `and tB.ID = tB.ID`, которая и делает тест фиксатором

Фактический тест строже, чем описание задачи и сценарий `spec.md:66-71`. Для трассируемости стоит дополнить 2.5 (и при желании GIVEN сценария) этой строкой; implementation-report отклонение уже фиксирует, поэтому пункт необязательный.

### N4. (необязательно) `strings.ToLower(macro)` на каждый вызов `hasConditionEnded`

`hasConditionEnded` вызывается на каждую строку условия в `checkUseEqColumn`; пять `ToLower` над константами с заглавными буквами дают по аллокации на макрос на строку. На фоне разбора файла это пренебрежимо, но если хочется аккуратности — предвычислить lowercase-копию списка при инициализации (`forceOrderMacrosLower`), не меняя сам `forceOrderMacros` (он используется в исходном регистре в сообщении и в `extractOrderByColumns` для среза по длине).

## Что проверено и замечаний не вызвало

- Дифф строго в заявленных границах: 6 файлов + exe; ничего лишнего (`.openspec.yaml`, отчёты — новые файлы change).
- `hasConditionEnded` — единственные вызовы `review_rules.go:3432, 3440` (`checkUseEqColumn`); изменение D2 не влияет на другие правила.
- `containsForceOrderMacro` (`review_helpers.go:410-417`) не менялся — семантика для `forceOrder2Tbl`/`indexWrong` прежняя; новый макрос покрывался подстрокой и раньше, теперь — ещё и в списке (консистентность с D1).
- Сообщение `forceOrder2Tbl`: для текущего списка `otherForceOrder` = `NOSPOOL, FAST, WO_LOOPJOIN, WO_LOOPJOIN_NOSPOOL`; префикс «M_FORCEORDER (или …)» и прежняя часть перечня байт-в-байт совпадают со старым текстом, новый макрос добавлен в конец. Тестов/документов, фиксирующих точную строку вне архива и `Bug-reports`, нет.
- Русские комментарии в коде — в UTF-8 без двойного кодирования (дифф и `gofmt -d` отображают кириллицу корректно; кодовые точки строки 2847 проверены вручную).
- Новые тесты следуют существующим паттернам пакета (`reviewExecContext` + `replaceMacros` + `normalizePath`, как в соседних `checkUseEqColumn`-тестах); проверка `findings[0].Line != 2` фиксирует атрибуцию строки условия.
- Фиксаторы 2.3/2.4/2.5 проверены рассуждением по коду (совпадает с ручной проверкой из implementation-report): 2.3 — `findKeywordPosition` с `_`-границей; 2.4 — `HasSuffix` без записи в списке; 2.5 — колоночная ветка без `bodyEnd` даёт второй finding на `tB.ID = tB.ID`.
- Артефакт `Tests\Temp\forceorder-wo-loopjoin-nospool-occurrences.txt` существует и пуст (0 вхождений), что согласуется с независимым прогоном `rg -l -i … FA -g "*.sql"` → 0 файлов на дату change-review.
- Временные файлы проверки gofmt из `Tests\Temp` удалены.

## Отработка замечаний code-review (27.12.2026)

Приняты все замечания (N1–N4); отклонённых пунктов нет.

| Пункт | Статус | Как исправлено |
|---|---|---|
| N1 | Принято | Выполнен `gofmt -w internal/review/types.go` (перекалиброваны строки `m_keepplan`/`m_with_rowlock`); `gofmt -l internal/review/types.go` чист; `CodeBase.exe` пересобран (`go build -o CodeBase.exe .`), `--version` → build 1893. |
| N2 | Принято (без правок файла) | `review_parser.go` остаётся помеченным `gofmt` из-за существующего doc-комментария `skipStringLiteral` (`'\''`) в `HEAD`; `gofmt -w` на файле не запускался (риск порчи комментария), правка этого комментария — вне scope. |
| N3 | Принято | Задача 2.5 в `tasks.md` и сценарий `spec.md:66-71` дополнены строкой-хвостом `and tB.ID = tB.ID` с уточнением, что именно она делает тест фиксатором (колоночная ветка без `bodyEnd`). |
| N4 | Принято | В `types.go` добавлен предвычисленный `forceOrderMacrosLower` (строится из `forceOrderMacros` при инициализации); `hasConditionEnded` итерирует по нему, `strings.ToLower` на каждый вызов убран. |

После правок: `go build ./...`, `go vet ./internal/review/... ./cmd/...`, `go test -count=1 ./internal/review/...` — ok; `openspec validate forceorder-wo-loopjoin-nospool-macro --strict` — valid; `CodeBase.exe --version` → `CodeBase 0.9.7 build 1893`.
