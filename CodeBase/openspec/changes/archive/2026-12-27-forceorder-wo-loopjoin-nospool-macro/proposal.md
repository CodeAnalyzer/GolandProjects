## Why

В общей библиотеке `FA/fa-commonfiles/CommonFiles/SERVER/Include/MACROS.H` (коммит `599a7d69`, `qtskt-893965`) добавлен новый хинт-макрос `M_FORCEORDER_WO_LOOPJOIN_NOSPOOL`: в ветке `MS2016` — `option (FORCE ORDER, KEEPFIXED PLAN, NO_PERFORMANCE_SPOOL)`, в ветке `!SYB_STYLE` — `option (FORCE ORDER, KEEPFIXED PLAN)`, в ветке `SYB_STYLE` — макрос целиком в комментарии (раскрывается в пусто). В `CodeBase/internal/review` макросы `M_FORCEORDER*` перечислены вручную в нескольких списках, и часть из них новый макрос не покрывает: `hasConditionEnded` (word-boundary матчинг по списку) не завершает условие `WHERE`/`ON`/`HAVING` на строке с новым макросом — условие «протекает» в следующие операторы (риск ложных срабатываний `useEqColumn`), а `extractOrderByColumns` не срезает новый макрос в хвосте `ORDER BY`. В `.sql`-файлах корпуса FA вхождений нового макроса пока 0, поэтому переиндексация не требуется, но правила review должны корректно понимать его до начала использования.

## What Changes

- Добавить `M_FORCEORDER_WO_LOOPJOIN_NOSPOOL` в центральный список `forceOrderMacros` (`internal/review/types.go`), который используют `containsForceOrderMacro` (`forceOrder2Tbl`, `indexWrong`) и срезание хвоста в `extractOrderByColumns`.
- Перевести `hasConditionEnded` на единый источник `forceOrderMacros` (плюс `m_keepplan`, `m_isolat`) вместо отдельного захардкоженного списка, чтобы новый макрос семейства завершал условие `WHERE`/`ON`/`HAVING`.
- Добавить `m_forceorder_wo_loopjoin_nospool` в `sqlMacrosMap` (отсечение макросов от имён-колонок/функций).
- Обновить текст сообщения finding `forceOrder2Tbl` — перечислить новый допустимый макрос (или описать семейство `M_FORCEORDER*`).
- Покрыть тестами: `containsForceOrderMacro`, `hasConditionEnded`, `extractOrderByColumns`, `sqlMacrosMap`, `forceOrder2Tbl` и регресс `useEqColumn` на протекание условия через новый макрос.
- Уточнить дельты спецификации `review/deploy-stoppers`: допустимые force-order макросы перечислены явно (`M_FORCEORDER`, `M_FORCEORDER_NOSPOOL`, `M_FORCEORDER_FAST`, `M_FORCEORDER_WO_LOOPJOIN`, `M_FORCEORDER_WO_LOOPJOIN_NOSPOOL`); условие завершается на строке с любым из них.

## Capabilities

### New Capabilities

(нет)

### Modified Capabilities

- `review/deploy-stoppers`: требование «Запрос с 2+ таблицами без M_FORCEORDER» явно перечисляет допустимые макросы (`M_FORCEORDER`, `M_FORCEORDER_NOSPOOL`, `M_FORCEORDER_FAST`, `M_FORCEORDER_WO_LOOPJOIN`, `M_FORCEORDER_WO_LOOPJOIN_NOSPOOL`); требование «Сравнение столбца с самим собой» получает сценарий завершения условия на строке с force-order макросом.

## Impact

- Код: `internal/review/types.go`, `internal/review/review_parser.go`, `internal/review/review_rules.go`, тесты `internal/review/*_test.go`.
- SQL-парсер индексатора (`internal/parser/sql`): изменений не требуется — `hintMacroRe` (`^#?M_[A-Z0-9_]+$`) уже покрывает новый макрос.
- БД/схема/переиндексация: не затрагиваются; вхождений `M_FORCEORDER_WO_LOOPJOIN_NOSPOOL` в `.sql`-файлах FA — 0.
