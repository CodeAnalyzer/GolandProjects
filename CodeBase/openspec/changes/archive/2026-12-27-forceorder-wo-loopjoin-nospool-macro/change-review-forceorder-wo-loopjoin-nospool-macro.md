# Ревью change `forceorder-wo-loopjoin-nospool-macro`

Дата: 27.12.2026
Объём: артефакты change (`proposal.md`, `design.md`, `tasks.md`, дельта `specs/review/deploy-stoppers/spec.md`) + сверка с кодом (`internal/review/types.go`, `review_parser.go`, `review_helpers.go`, `review_rules.go`, `review_lookup.go`, `catalog.go`, тесты `review_parser_test.go`, `review_rules_test.go`, `internal/parser/sql/sql_parser.go`, `cmd/root.go`) и `FA/fa-commonfiles/CommonFiles/SERVER/Include/MACROS.H`. Код change не реализовывался.

## Итог

Пробел локализован верно и подтверждается кодом: `hasConditionEnded` не завершает условие на строке `M_FORCEORDER_WO_LOOPJOIN_NOSPOOL` (word-boundary матчинг `m_forceorder` не покрывает длинное имя), `extractOrderByColumns` не срезает хвост `ORDER BY`. Дизайн соответствует коду, все решения D1–D4 состоятельны, дельта воспроизводит прежний текст дословно, `openspec validate --strict` — valid.

**Вердикт: готов к реализации** после точечной правки формулировки спеки (S1 — только артефакты, код не затрагивает). Блокирующих замечаний нет.

## Существенные

### S1. Новый абзац дельты фиксирует MUST шире реализации: «начало нового SQL-оператора»

`spec.md:32`: «Условие MUST завершаться … на начале нового SQL-оператора …». Реализация (`hasConditionEnded`, `review_parser.go:1515-1546`) признаёт началом нового оператора только `select|update|delete|insert` (`conditionNewStmtRe`, `review_parser.go:13`). `exec`/`execute`, `if`, `while`, `begin`, `declare`, `set`, `create`/`alter`/`drop`, `return` условие **не** завершают. При этом сценарий самого change использует `exec SomeProc @X = @X` — и без строки макроса этот `exec` «протекает» в условие (существующий FP `useEqColumn`, вне scope). Дополнительно в перечне терминаторов пропущены `__END_PROCEDURE__`/`$_END` (`review_parser.go:1537`).

**Рекомендация (вариант а, минимальный):** сузить формулировку до фактического множества — «на строке, начинающей новый DML-оператор (`select`/`update`/`delete`/`insert`)», добавить `__END_PROCEDURE__`/`$_END`; `exec`-протекание зафиксировать в Risks как кандидата-последователя.
**Вариант б:** включить `exec|execute` в `conditionNewStmtRe` в рамках change — но это поведенческое изменение на реальном коде: потребуется решение в Decisions, отдельный тест и контрольный прогон review на FA (против заявленного «полный прогон не обязателен»).

## Мелкие и ниты

- **N1. «Семейство `M_FORCEORDER*`» читается как префикс-матчинг** (`spec.md:5`, `:32`). Единый источник истины по D1 — явный список `forceOrderMacros`; для `hasConditionEnded`/`extractOrderByColumns` работают только перечисленные имена (word-boundary / `HasSuffix`), подстрочный матч — только в `containsForceOrderMacro`. Рекомендация: «макрос из списка `forceOrderMacros` (в настоящее время: …)» — тогда спека, design и код говорят об одном.
- **N2. Сценарий-негатив без положительного контроля.** «Условие завершается на строке с M_FORCEORDER_WO_LOOPJOIN_NOSPOOL» (`spec.md:66-70`) пройдёт и при полном нераспознавании условия. Добавить AND: при `WHERE tA.ID = tA.ID` перед строкой макроса формируется ровно один finding (на строке условия), `@X = @X` из `exec` не попадает. То же — в регресс-тесте tasks 2.5 (иначе он не отличает «условие завершено» от «условие не начато»).
- **N3. D4 / tasks 1.4: текст сообщения зависит от порядка `forceOrderMacros`** («первый — `M_FORCEORDER`»). При перестановке списка сообщение изменится; надёжнее исключать `M_FORCEORDER` явно. Проверено: точную строку «требует макроса» не фиксирует ни один тест/документ вне архива и `Bug-reports` — смена текста ничего не ломает.
- **N4. Приёмка опирается только на unit-тесты.** Тезис «0 вхождений в `.sql` FA» подтверждён прогоном `rg -l -i M_FORCEORDER_WO_LOOPJOIN_NOSPOOL FA -g "*.sql"` → 0 файлов (на дату ревью). Поскольку к моменту реализации вхождения могут появиться, в tasks 3.x стоит закрепить эту же проверку и, если вхождения найдутся, целевой прогон `codebase review --files <список> --rules forceOrder2Tbl,useEqColumn` до/после.
- **N5. Tasks 2.1/2.2 — покрытия, а не фиксаторы** (проходят и до правок: `containsForceOrderMacro` подстрочный, `reParserStmtBoundary` макрос границей не считает). Фиксаторы — 2.3, 2.4, 2.5; пометить это в 2.4/2.5 так же, как сделано в 2.3.
- **N6. `extractOrderByColumns` срезает один макрос только в самом хвосте** (`break` после первого совпадения, `review_parser.go:3442-3448`): `order by a, b M_FORCEORDER_WO_LOOPJOIN_NOSPOOL M_KEEPPLAN` останется несрезанным. Существующее ограничение, вне scope — упомянуть в Risks как кандидата-последователя.
- **N7. Proposal Why: неточность про `MACROS.H`.** «`option (FORCE ORDER, KEEPFIXED PLAN, [NO_PERFORMANCE_SPOOL])` во всех трёх ветках»: `MS2016` (`:288`) → с `NO_PERFORMANCE_SPOOL`, `!SYB_STYLE` (`:292`) → без, `SYB_STYLE` (`:295`) → макрос целиком в комментарий (раскрывается в пусто). Для review не важно, но формулировку стоит уточнить.

## Что проверено и замечаний не вызвало

- `openspec validate forceorder-wo-loopjoin-nospool-macro --strict` — valid.
- Дельта: первые абзацы обоих требований и все 7 прежних сценариев воспроизведены дословно (сверено с основной спекой `:295-308`, `:375-409`); `SHALL`/`MUST` в телах требований; добавлены 1 абзац и 2 сценария.
- Локализация пробела по коду: `hasConditionEnded` (`review_parser.go:1530`) — литеральный список 4 force-order + `m_keepplan`/`m_isolat`; `findKeywordPosition` (`review_lookup.go:1676-1692`) проверяет границы слова через `isWordChar` (`:960-962`, `_` — word-символ), поэтому `m_forceorder` и `m_forceorder_wo_loopjoin` не матчат `m_forceorder_wo_loopjoin_nospool`; `conditionNewStmtRe` строку макроса не завершает. Трассировка `checkUseEqColumn` (`review_rules.go:3369-3452`): буфер условия уходит до EOF и `@X = @X` из `exec` попадает в finding — FP `useEqColumn` реален, тест 2.5 является настоящим фиксатором.
- D1: `containsForceOrderMacro` (`review_helpers.go:410-417`) — `strings.Contains`; новый макрос уже покрывается в `forceOrder2Tbl` (`review_rules.go:928`) и `indexWrong` (`:366`) — assertion design Context верно. Для `extractOrderByColumns` порядок списка безопасен: ни одно из 5 имён не является суффиксом другого (проверено попарно); `#M_`-вариант тоже матчится (`#` — не word-символ).
- D3: `sqlMacrosMap` (`types.go:220-236`) содержит ровно 4 force-order имени, как указано; используется в `extractFuncColumnRefs` (`review_parser.go:3489`) и `filterKnownNames` (`review_lookup.go:2110`).
- Других захардкоженных перечислений семейства в `internal/review` нет: `review_parser.go:1350` и `review_helpers.go:2929` — только комментарии; `catalog.go:180-186` и `README.md:1296` — описания без перечня, правок не требуют.
- Impact: `hintMacroRe = ^#?M_[A-Z0-9_]+$` (`internal/parser/sql/sql_parser.go:69`) покрывает новый макрос — заявление про SQL-парсер верно; БД/схема не затрагиваются.
- `MACROS.H:288/292/295` — макрос присутствует во всех трёх ветках. Коммит подтверждён в репозитории `FA/fa-commonfiles` (каждый fa-продукт — отдельный git-репозиторий): `599a7d69`, 22.12.2026, Dmitry Zotov, `qtskt-893965 Добавление M_FORCEORDER_WO_LOOPJOIN_NOSPOOL в MACROS.h` — ссылка в proposal верна.
- Тесты, на которые ссылаются tasks, существуют с указанными именами: `TestHasConditionEnded_MacrosAndBatchSeparators` (`review_parser_test.go:290`), `TestContainsForceOrderMacro` (`review_rules_test.go:7889`), `TestSqlMacrosMap_ContainsKnownMacros` (`:7790`), `TestExtractOrderByColumns_Simple` (`:7823`).
- `buildNumber = "1892"` (`cmd/root.go:29`) — задача 4.1 (`1893`) корректна; `TestAnalyzeStatementForForceOrder2Tbl`-тесты (`review_rules_test.go:1080-1155`) под формат сообщения не завязаны.
- «0 вхождений нового макроса в `.sql` FA» подтверждено: `rg -l -i M_FORCEORDER_WO_LOOPJOIN_NOSPOOL FA -g "*.sql"` → 0 файлов.
- Основание «полный прогон review не обязателен» корректно: на корпусе без нового макроса меняется только текст сообщения `forceOrder2Tbl` (D4), множество finding'ов — нет.

## Отработка замечаний (27.12.2026)

Приняты все замечания (S1, N1–N7); отклонённых пунктов нет.

| Пункт | Статус | Как исправлено |
|---|---|---|
| S1 | Принято | Дельта `spec.md` (требование «Сравнение столбца с самим собой»): формулировка сужена до фактического множества — новый DML-оператор (`select`/`update`/`delete`/`insert`), добавлены блочные макросы `__END_PROCEDURE__`/`$_END`, явно указано, что `exec`/`if`/`while`/`begin`/`declare`/`set`/DDL завершителями не являются. Протекание через `exec` зафиксировано в `design.md` Risks как кандидат-последователь (вариант б отклонён в рамках change); D2 отмечает, что `conditionNewStmtRe` не расширяется. |
| N1 | Принято | Из дельты убрано «семейство `M_FORCEORDER*`» — в обоих требованиях макросы перечислены явно (`M_FORCEORDER`, `M_FORCEORDER_NOSPOOL`, `M_FORCEORDER_FAST`, `M_FORCEORDER_WO_LOOPJOIN`, `M_FORCEORDER_WO_LOOPJOIN_NOSPOOL`); формулировки proposal.md уточнены; D1 фиксирует, что набор распознаваемых имён — ровно элементы `forceOrderMacros` (подстрочный матч только в `containsForceOrderMacro`). |
| N2 | Принято | Сценарий в дельте переписан с положительным контролем: `WHERE tA.ID = tA.ID` → ровно один finding `useEqColumn` на строке условия, `@X = @X` из `exec` не попадает. Задача 2.5 в `tasks.md` обновлена аналогично; D5 требует положительный контроль. |
| N3 | Принято | D4 и задача 1.4: `M_FORCEORDER` исключается из «остальных» явным сравнением имени, а не по позиции в списке; перестановка `forceOrderMacros` не меняет текст сообщения. |
| N4 | Принято | Добавлена задача 3.3: повторная проверка `rg -l -i M_FORCEORDER_WO_LOOPJOIN_NOSPOOL FA -g "*.sql"`; при 0 — unit-тестов достаточно, при появлении вхождений — целевой прогон `CodeBase.exe review --files <список> --rules forceOrder2Tbl,useEqColumn` до/после. Risks в `design.md` дополнены. |
| N5 | Принято | Задачи 2.4 и 2.5 помечены как регресс-фиксаторы с указанием, что без правок 1.1/1.3 они падают; 2.1/2.2 остаются покрытием. |
| N6 | Принято | В `design.md` Risks добавлено ограничение `extractOrderByColumns` (срезается только один макрос в самом хвосте) как кандидат-последователь, вне scope. |
| N7 | Принято | `proposal.md` Why уточнён по веткам `MACROS.H`: `MS2016` — с `NO_PERFORMANCE_SPOOL`, `!SYB_STYLE` — без него, `SYB_STYLE` — макрос целиком в комментарии (раскрывается в пусто). |

После правок: `openspec validate forceorder-wo-loopjoin-nospool-macro --strict` — valid.
