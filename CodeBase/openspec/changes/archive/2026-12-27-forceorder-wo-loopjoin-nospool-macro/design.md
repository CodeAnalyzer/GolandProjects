## Context

См. `proposal.md` — Why. В `internal/review` знание о семействе `M_FORCEORDER*` размазано по нескольким местам:

- `types.go`: `forceOrderMacros` (используется в `containsForceOrderMacro` — `forceOrder2Tbl` и `indexWrong` — и в `extractOrderByColumns` для срезания хвоста `ORDER BY` по `HasSuffix`); `sqlMacrosMap` (отсечение макросов от имён-колонок в `extractFuncColumnRefs` и `filterKnownNames`).
- `review_parser.go`: `hasConditionEnded` содержит **отдельный** литеральный список force-order макросов и ищет их через `findKeywordPosition` с проверкой границы слова (`isWordChar` включает `_`). Из-за границы слова `m_forceorder` не матчит `m_forceorder_wo_loopjoin_nospool` (после него `_`), поэтому новый макрос не терминирует условие `WHERE`/`ON`/`HAVING` в `checkUseEqColumn`.
- `review_rules.go`: текст сообщения `forceOrder2Tbl` перечисляет допустимые макросы строкой.

`containsForceOrderMacro` использует `strings.Contains`, поэтому новый макрос уже распознаётся как force-order (по подстроке `m_forceorder`), но `extractOrderByColumns` (`HasSuffix`) — нет. SQL-парсер индексатора (`internal/parser/sql`) использует generic-regexp `hintMacroRe = ^#?M_[A-Z0-9_]+$` и правок не требует.

## Goals / Non-Goals

**Goals:**
- Новый макрос `M_FORCEORDER_WO_LOOPJOIN_NOSPOOL` распознаётся во всех местах review, где значимо семейство `M_FORCEORDER*`.
- Устранить дрейф списков: единый источник истины `forceOrderMacros` для проверки наличия, терминирования условия, срезания хвоста `ORDER BY` и текста сообщения.
- Регрессионные unit-тесты на каждую точку.

**Non-Goals:**
- Не менять SQL-парсер индексатора и схему БД; переиндексация не требуется (0 вхождений в `.sql` FA).
- Не менять семантику `containsForceOrderMacro` (подстрочный поиск без границ слова) — поведение существующих макросов сохраняется.
- Не добавлять новые макросы, кроме `M_FORCEORDER_WO_LOOPJOIN_NOSPOOL`.

## Decisions

**D1. Единый источник — `forceOrderMacros` в `types.go`.**
Добавить `"M_FORCEORDER_WO_LOOPJOIN_NOSPOOL"` в конец `forceOrderMacros`. `extractOrderByColumns` продолжает работать по `HasSuffix` без правок (порядок в списке безопасен: ни одно из 5 имён не является суффиксом другого). `containsForceOrderMacro` автоматически покрывает новый макрос. Набор распознаваемых имён — ровно элементы `forceOrderMacros` (подстрочный матч только в `containsForceOrderMacro`; `hasConditionEnded`/`extractOrderByColumns` матчат перечисленные имена по границе слова / суффиксу).
Альтернатива — дописать литерал в каждый список отдельно; отклонено, т.к. именно такой дрейф привёл к пропуску в `hasConditionEnded`.

**D2. `hasConditionEnded` строит список из `forceOrderMacros`.**
Заменить литеральный слайс force-order макросов на итерацию по `forceOrderMacros` (в нижнем регистре) плюс `m_keepplan`, `m_isolat`. Матчинг через `findKeywordPosition` оставить как есть: имя макроса целиком, границы слова корректны. `conditionNewStmtRe` (`select|update|delete|insert`) и список блочных макросов (`__END_PROCEDURE__`/`$_END`) не расширяем: протекание условия через `exec`/`if`/`while`/`ddl` и т.п. — существующее поведение вне scope (см. Risks). Альтернатива — добавить строку в литеральный список; отклонено по D1.

**D3. `sqlMacrosMap` дополняется новым именем.**
Добавить `"m_forceorder_wo_loopjoin_nospool": true` для консистентности семейства (сейчас в map есть `m_forceorder`, `m_forceorder_nospool`, `m_forceorder_fast`, `m_forceorder_wo_loopjoin`). Макрос без скобок редко попадает в пути использования map, но инвариант «все force-order макросы в map» сохраняется.

**D4. Текст сообщения `forceOrder2Tbl` собирается из `forceOrderMacros`.**
Вместо захардкоженного перечисления: `M_FORCEORDER` в префиксе, затем «или <остальные из forceOrderMacros через ", ">», причём `M_FORCEORDER` исключается из «остальных» явным сравнением имени, а не по позиции в списке (перестановка элементов не меняет текст). Это исключает ручное обновление текста при следующем макросе семейства. Точный формат сообщения тестами не зафиксирован.

**D5. Тесты.**
Добавить/расширить:
- `TestContainsForceOrderMacro` — кейс нового макроса;
- `TestAnalyzeStatementForForceOrder2Tbl_*` — запрос с новым макросом не даёт finding;
- `TestHasConditionEnded_MacrosAndBatchSeparators` — `M_FORCEORDER_WO_LOOPJOIN_NOSPOOL` → true (регресс-фиксатор пробела D2);
- `TestSqlMacrosMap_ContainsKnownMacros` — наличие `m_forceorder_wo_loopjoin_nospool`;
- `extractOrderByColumns` — хвост с новым макросом срезается;
- `useEqColumn` — условие с последующей строкой нового макроса не протекает в следующий оператор; обязателен положительный контроль (finding на самом условии), чтобы тест отличал «условие завершено» от «условие не начато».

## Risks / Trade-offs

- [Подстрочный `containsForceOrderMacro` может дать false positive на более длинном имени, начинающемся с `m_forceorder`] → существующее поведение для всех force-order макросов; не расширяем скоуп, при необходимости границы слова — отдельный change.
- [Изменение `hasConditionEnded` на итерацию по `forceOrderMacros` меняет порядок/набор проверок для существующих макросов] → набор имён не меняется (4 прежних force-order + `m_keepplan`/`m_isolat`), поведение для них идентично; полный прогон `go test ./internal/review/...` это подтверждает.
- [Протекание условия через `exec`/`if`/`while`/`declare`/`set`/DDL: `hasConditionEnded` завершает условие только на DML-операторах (`conditionNewStmtRe`), а не на любом SQL-операторе] → существующий FP/поведение вне scope; в спеку занесено фактическое множество завершителей. Кандидат-последователь: расширение `conditionNewStmtRe` требует отдельного решения, тестов и контрольного прогона review на FA.
- [`extractOrderByColumns` срезает только один макрос в самом хвосте (`break` после первого совпадения): `order by a, b M_FORCEORDER_WO_LOOPJOIN_NOSPOOL M_KEEPPLAN` останется несрезанным] → существующее ограничение, для нового макроса в одном хвосте работает; кандидат-последователь — цикл срезания хвостовых макросов, вне scope.
- [Реальных вхождений нового макроса в FA нет] → приёмка ограничена unit-тестами; в tasks закреплена повторная проверка вхождений `rg`: при 0 вхождений регресс невозможен, при появлении — целевой прогон `codebase review --files ... --rules forceOrder2Tbl,useEqColumn` до/после.
