# Proposal: forceseek-hints-insert-comment-fp-fixes

## Why

Review-прогон build 1729 на реальном файле `FA/fa-administrator/Administrator/Server/Core/HT_PrepareGrid.sql` дал 12 findings, из которых 4 — ложные срабатывания двух пре-существующих семей:

1. `tableHintExists` (line 693): таблица с валидным хинтом `M_FORCESEEK_INDEX(XPKpHumanTaskID)` помечена «не имеет допустимого хинта индекса». Семья тиражная: 177 .sql-файлов FA используют FORCESEEK-макросы. FP двух разных механизмов:
   - **не-COL-варианты** (`M_FORCESEEK_INDEX`, `M_ROWLOCK_FORCESEEK_INDEX`, `M_UPDLOCK_FORCESEEK_INDEX`, MACROS.H:403/407/406): хинт извлекается парсером, блокируется только отсутствием в `allowedTableHints` (internal/review/types.go:110) — исправляется пополнением списка. Воспроизведено: HT_PrepareGrid.sql:693, Cons_MainGridSelect.sql:55 (tpayschedule, хинт на строке 86).
   - **`*_INDEX_COL`-варианты** (3 макроса): хинт не извлекается вовсе — `reLookupIndexHintExtract` (review_lookup.go:24) требует `(` сразу после `_INDEX`, для `M_FORCESEEK_INDEX_COL(...)` совпадения нет, `parseTableWithAlias` возвращает пустой Hint → finding. Пополнение allowlist их не исправляет. Воспроизведено: API_Counter_SaveRangeByBrief.sql:73 (taudit), HT_DeleteTask.sql:71 (thumantask). Эта подсемья — отдельный change-кандидат: требует расширения общего regex извлечения хинта, затрагивающего `tableHintIsRight` и `indexWrong`/`indexExistsInDB` (см. design Non-Goals).
2. `columnInsert` (lines 389/396/402): findings «отсутствует явное перечисление столбцов» на трёх вызовах макроса M_TITLE_MODE2, внутри которого INSERT содержит список столбцов `(SPID, HumanTaskID)`. Причина: `findInsertWithoutColumns` (internal/review/review_parser.go:2314-2326) между именем таблицы и списком столбцов пропускает только whitespace и строчные `--` комментарии, но не блочные `/* ... */`; нераспознанный токен `/` попадает в ветку «не распознали следующий токен — тоже finding» (review_parser.go:2339-2340). В теле M_TITLE_MODE2 между `M_WITH_ROWLOCK` и `(` стоит `/* исполнитель */`.

Обе семьи пре-существующие: коммит faf2202 (cursor-block-fp-fixes, build 1728→1729) не изменял types.go и `findInsertWithoutColumns`.

## What Changes

- `allowedTableHints` пополняется 3 не-COL макросами FORCESEEK-семейства: `M_FORCESEEK_INDEX`, `M_ROWLOCK_FORCESEEK_INDEX`, `M_UPDLOCK_FORCESEEK_INDEX`. Точка использования списка одна — `isHintAllowed(table.Hint, allowedTableHints)` в `analyzeStatementForTableHintExists` (review_rules.go:2730); другие правила не затронуты.
- `findInsertWithoutColumns` пропускает блочные комментарии (одно- и многострочные) в цепочке skip между именем таблицы/макросами M_* и списком столбцов — расширение существующего цикла skip whitespace + `--`.
- MODIFIED-требования «Отсутствие required table hints» и «INSERT без явного указания колонок» (review/deploy-stoppers): допустимость FORCESEEK-хинтов и комментарий-толерантность детекта списка столбцов.

## Capabilities

### New Capabilities

(нет)

### Modified Capabilities

- `review/deploy-stoppers`: требование «Отсутствие required table hints» — расширяет словарь допустимых хинтов тремя не-COL макросами FORCESEEK-семейства; требование «INSERT без явного указания колонок» — блочный комментарий между таблицей и списком столбцов не отменяет перечисление.

## Impact

- Код: `internal/review/types.go` (allowedTableHints), `internal/review/review_parser.go` (findInsertWithoutColumns), тесты в `review_rules_test.go` (TestFindInsertWithoutColumns) / `review_rule_coverage_test.go` (TestCheckTableHintExists_Coverage).
- Ожидаемая дельта на корпусе прогона `FA\fa-contracts\Consumer\SERVER` (3783 .sql — срез полного fa-contracts, содержит оба наблюдаемых FORCESEEK-файла корпуса): −1 tableHintExists (Cons_MainGridSelect.sql:55); в matching.sql (243/244 — курсорная семья, отдельный кандидат) FORCESEEK-употребления дельты не дают; API_Cover_GetListDebtByDate.sql (API_Credit, вне среза, 0 findings). columnInsert: паттерн «блочный комментарий перед списком столбцов» в fa-contracts не встречается — 0 дельта.
- Spot-файлы: HT_PrepareGrid.sql 12→8 (уходят ровно 4 FP: columnInsert×3 + tableHintExists×1, остальные 8 идентичны); API_Counter_SaveRangeByBrief.sql и HT_DeleteTask.sql — без изменений (их tableHintExists-FP — `*_INDEX_COL`-подсемья, вне скоупа).
- `forceOrderMacros`, `fromClauseTerminators` и таблицезависимые правила не затрагиваются.
