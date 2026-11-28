# Tasks: cursor-block-fp-fixes

## 0. Базовый замер (до правок)

- [x] 0.1 Снять базу «до» СТАРЫМ бинарником, до любых правок кода: `rg -l "__DECLARE_CURSOR__" D:\GITHUB\GolandProjects\FA\fa-contracts -g "*.sql" -g "*.h" > Tests\Temp\cursor_files.txt` (1062 файла); batch-review `--files Tests\Temp\cursor_files.txt` полным набором правил `--json` → `Tests\Temp\cursor_baseline.json`; зафиксировать общий count и count по правилам

## 1. Parser: границы оператора (починка A)

- [x] 1.1 Расширить `reParserStmtBoundary` (review_parser.go) ключевыми словами `open|fetch|close|deallocate` и макро-литералами `__DECLARE_CURSOR__`, `__FETCH_NEXT__`, `__DEALLOCATE_CURSOR__`; перед матчем маскировать `@`-идентификаторы (`reParserAtVar`, review_parser.go:52); проверить юнит-тестами `hasStatementEnded`: строки `fetch C into @a, @b`, `open C`, `close C`, `deallocate C`, `__DECLARE_CURSOR__(C)`, `__FETCH_NEXT__ C into @a, @b`, `__DEALLOCATE_CURSOR__ C` рвут оператор
- [x] 1.2 Негативные юнит-тесты на не-коллизии: `while @@FETCH_STATUS = 0` и `while __FETCH_STATUS__ = 0` не рвут оператор; `from openrowset(...)`/`openquery` не рвут; строковый литерал `'... fetch ...'` не рвёт (маскирование); строка `@Close = 0,` внутри многострочного оператора не рвёт его (маскирование `@`-идентификаторов)

## 2. Parser: терминаторы FROM (починка B)

- [x] 2.1 Расширить `hasFromClauseEnded` (review_parser.go) полным зеркалом словаря D1 (`open|fetch|close|deallocate`, `__DECLARE_CURSOR__`, `__FETCH_NEXT__`, `__DEALLOCATE_CURSOR__`, `while|begin|declare|exec|execute|if|return|go`); матчинг перевести с подстрочного на `findKeywordPosition` (границы слова) с маскировкой `@`-идентификаторов; юнит-тесты: FROM открыт на `from #T` — `M_ISOLAT` не закрывает, `open C` закрывает без finding'а ansiInJoin; строка `@Close = 0,` не закрывает скан
- [x] 2.2 Расширить терминаторы конца FROM-части тем же словарём: общий путь — `findTopLevelFromClauseBounds` (review_lookup.go:1121), UPDATE-ветка — `extractTablesFromFromClause` (review_lookup.go:1394); юнит-тест: `select ... from #T M_ISOLAT open C fetch C into @a, @b` даёт ровно одну таблицу `#T`; юнит-тест на `__FETCH_NEXT__`-форму. Унификация словарей двух веток (сегодня в UPDATE-ветке нет `union/except/intersect`) — вне scope, кандидат-последователь
- [x] 2.3 (по итогам замера 6.2, D5) В `checkAnsiInJoin` (review_rules.go): закрытие FROM-региона на начале нового оператора нулевой глубины (`ansiJoinLineStartsStatement`); подсчёт запятых от `from` до терминатора нулевой глубины (`ansiJoinTerminatorAt`, @-маскирование NUL); курсорный гард открытия региона `cursorOpPrecedesFrom` (`fetch next from C into @a, @b`); убрать двойной подсчёт скобок на строке открытия. Тест `TestAnsiInJoin_CommaClasses` — 8 кейсов из реального корпуса (patch_dml7_2_382/1882, patch_dml10_1_179, REB_Credit_HM_Proc_CheckAim, select-list/group-by однострочные)

## 3. Предохранитель `@`-имён (починка C)

- [x] 3.1 В `parseTableWithAlias` (review_lookup.go) вернуть пустую структуру для `@`-префиксного имени таблицы (зеркально `sqlReservedTableNames`-гарду); юнит-тест: `extractTablesFromFromClause("select x from @t1, t2 where ...")` возвращает только `t2`
- [x] 3.2 Юнит-тест: строковый литерал лог-макроса `M_BUSINESSLOG_CHECKPOINT('@x from @ProgNumber')` внутри оператора не порождает фантомных таблиц

## 4. Wording `procParamDefValue`

- [x] 4.1 Заменить сообщение в review_rules.go на «Параметр со значением по умолчанию NULL требует присвоения в начале процедуры» и Description в каталоге правил (`catalog.go:77`); добавить в `TestCheckProcParamDefValue_Coverage` кейс `DefaultValue: ""` (обязательный параметр, wantCount 0) и ассерт на формулировку сообщения; по старой строке сообщения в тестах ассертов нет (grep — 0)

## 5. Регрессия на юнит-уровне

- [x] 5.1 Добавить табличные кейсы по мотивам bch_cls.sql (вставки в #+таблицу, `__DECLARE_CURSOR__`, cursor-select без WHERE, `open`, `fetch into` с запятыми, `while`, присваивающий select с запятыми): `tableFullScan`/`forceOrder2Tbl`/`ansiInJoin` дают 0 findings на курсорном блоке; существующие позитивные кейсы трёх правил не сломаны
- [x] 5.2 Прогнать `go test ./internal/review/... ./cmd/...` — все зелёные; при падениях несвязанных правил — разобрать как эффект более ранних разрывов буферов

## 6. Приёмка на реальных данных

- [x] 6.1 Пересобрать CodeBase.exe (bump buildNumber в root.go); прогнать `codebase review` на bch_cls.sql: findings 21 → 18; эталон ушедших FP: `tableFullScan` line=232 object=`@classifier`; `forceOrder2Tbl` line=246 object=`#classes, @classifier, @rubrika, @instrbrief, @dsmoduleid`; `ansiInJoin` line=264 object=`#Classes`; остальные 18 идентичны базе 0.1
- [x] 6.2 Замер «после»: batch-review `--files Tests\Temp\cursor_files.txt` полным набором правил `--json` (тот же файл-лист, что в 0.1); сверить с `Tests\Temp\cursor_baseline.json`: ушедшие findings соответствуют сигнатуре семьи (объект `@`-префикс, таблицы из fetch-списка, line на fetch/присваивании), новые findings верифицированы вручную (каждый — либо корректный детект, либо заведён как дефект). Итог по двум замерам: after1 (D1–D4) 18888 (−60; −130 FP-семья / +70: ~50 TP-скрытых, сдвиги строк, атрибуция, 13 регрессионных FP); after2 (D1–D5) 18853 (−95; ушедшие 152 = 130 + 22 пре-существующих ansiInJoin-FP, появившиеся 57 = 70 − 13 — все TP/сдвиги/атрибуция, регрессионных FP 0); дельта D5 = −35 ansiInJoin / +0 новых; bch_cls 21→18
- [x] 6.3 Зафиксировать результаты приёмки (числа диффа) в отчёте code-review-cursor-block-fp-fixes.md в каталоге change

## 7. Финализация

- [x] 7.1 `openspec validate cursor-block-fp-fixes --strict` — без ошибок; ревью артефактов change (change-review-cursor-block-fp-fixes.md отработан: R1–R11; code-review-cursor-block-fp-fixes.md — ревью реализации); архивация `/opsx-archive` со «Sync now»

## 8. Правки по independent review (independent-review-cursor-block-fp-fixes.md)

- [x] 8.1 I1: комментарий в `hasStatementEnded` — `@@FETCH_STATUS` не матчится `\bfetch\b` (за `FETCH` идёт word-символ `_`, `\b` не проходит; синхронизировано с D1), маска нужна для `@Close`-класса
- [x] 8.2 I2: убрать `end` из `ansiJoinStatementStartKeywords` (CASE…`end` отдельной строкой внутри `JOIN … ON` — токен уровня выражения, закрытие региона на нём — FN-риск без защитной ценности); тест `TestAnsiJoinLineStartsStatement_EndExcluded`; перечисление в дельта-спеке дополнено `goto`/`commit`/`rollback` (точное соответствие спека↔код)
- [x] 8.3 I3: `;` — терминатор подсчёта запятых (`ansiJoinTerminatorAt`), приведение к спеке; кейс в `TestAnsiInJoin_CommaClasses`; корпус: 23 хита `from…;` (REVOKE/`delete from X;`) без запятых после `;` — дельты нет
- [x] 8.4 I7: proposal Impact — влияние на `checkAnsiInJoin` (D5) вынесено явно; I4/I5/I6 — отклонены как пре-существующие классы/кандидаты-последователи (I6 = R7)
