# Change-review: forceseek-hints-insert-comment-fp-fixes

Дата: 2026-11-28. Build 1729. Артефакты: proposal.md, design.md, tasks.md, specs/review/deploy-stoppers/spec.md.

## Вердикт

`openspec validate --strict` — valid. Часть `columnInsert` готова к реализации. Часть `tableHintExists` — **блокирующее замечание R1**: 3 из 6 макросов (`*_INDEX_COL`) пополнением allowlist не исправляются (хинт вообще не извлекается), и 2 из 4 воспроизведённых FP — именно такие. До реализации нужно решение по скоупу (варианты A/B в R1).

## Что проверено

- Артефакты: дельты MODIFIED воспроизводят полные тексты требований (specs/review/deploy-stoppers/spec.md:155-163 и 457-465), SHALL есть, старые сценарии сохранены, новые 3+3.
- Код к изменению: types.go:110-125 (`allowedTableHints`, 14 имён; единственное использование — review_rules.go:2730); review_parser.go:2314-2326 (skip-цикл whitespace + `--`), 2339-2340 (безусловный finding); MACROS.H:403-409/413-419/422-428.
- Эмпирика: временный probe-тест в `internal/review` (прогон `checkTableHintExists`/`checkTableHintIsRight` через `replaceMacros` на реальном HT_PrepareGrid.sql и на строках HT_DeleteTask.sql:71-74), удалён; `rg` по fa-administrator.

## Замечания

### R1 — блокирующее: `*_INDEX_COL` не извлекается как хинт, allowlist их не исправит

- Факт: `reLookupIndexHintExtract` (review_lookup.go:24) = `(?i)\s+(M_\w+_INDEX)\s*\(\s*([^\s,)]+)` — требует `(` сразу после `_INDEX`. Для `M_FORCESEEK_INDEX_COL(...)` совпадения нет → `parseTableWithAlias` (review_lookup.go:1340) возвращает `Hint=""` (probe: все три `_COL`-макроса → `hint=""`). `isHintAllowed("", …)` всегда false → finding остаётся.
- Реальные файлы (probe):
  - HT_PrepareGrid.sql:694 `M_FORCESEEK_INDEX(XPKpHumanTaskID)` → hint=`m_forceseek_index` — **будет исправлен**.
  - HT_DeleteTask.sql:73 `M_FORCESEEK_INDEX_COL(XIE3tHumanTask, M_COL)` → finding на tHumanTask (line 71) **останется**.
  - API_Counter_SaveRangeByBrief.sql:74 `M_FORCESEEK_INDEX_COL(XIE3tAudit, ObjectID)` — единственное FORCESEEK-употребление файла, finding line 73 **останется**.
- Масштаб (fa-administrator, `.sql`): файлов с `*_INDEX_COL` — 44, с не-COL — 13, только-COL — 39. По всему FA не считал (uncertain).
- Последствия в артефактах: proposal Why п.1 неверно диагностирует 2 из 4 FP и design Context «Хинт извлекается единым токеном» верен только для `*_INDEX(`; tasks 1.3 — красный тест на `_COL` останется красным после 2.1; tasks 3.2 — «API_Counter_SaveRangeByBrief.sql и HT_DeleteTask.sql → 0» не достигнется; спек-сценарий «FORCESEEK-хинт с перечислением колонок допустим» не выполним.
- Решение (выбрать одно, синхронно внести во все 4 артефакта):
  - **Вариант A (рекомендую, минимальный):** скоуп — 3 не-COL макроса. `_COL`-семья — отдельный change-кандидат: требует изменения общего regex извлечения хинта, что затрагивает `tableHintIsRight` (см. R2) и `indexWrong`/`indexExistsInDB` (начнут проверять первый аргумент `_COL` как индекс). В proposal Why — разведить диагнозы; в design Non-Goals — добавить `_COL` с причиной и масштабом; из дельты убрать `_COL`-сценарий (заменить на сценарий с `M_ROWLOCK_FORCESEEK_INDEX`/`M_UPDLOCK_FORCESEEK_INDEX`, он уже есть как «Комбинированный»); tasks 1.1/3.2 — для HT_DeleteTask.sql и API_Counter_SaveRangeByBrief.sql зафиксировать «остаётся 1 (COL-семья, вне скоупа)»; 3.3 — дельта −1 только по не-COL.
  - **Вариант B (расширить):** `reLookupIndexHintExtract`/`reLookupIndexHintRemove` → `(?:_COL)?` + 3 `_COL` в allowlist. Обязательно вместе с этим: FORCESEEK-имёна в `readHints`/`deleteHints`/`updateHints` (types.go:80-101), иначе `tableHintIsRight` начнёт срабатывать на `_COL`; и зафиксировать в Impact/Risks, что `indexWrong`/`indexExistsInDB` получают новый класс проверок → tasks 3.3 требует расширенной дельта-сверки. Это уже не точечное изменение.

### R2 — существенное: обоснование Non-Goal для `tableHintIsRight` фактически неверно

- `analyzeStatementForHintType` (review_rules.go:4052) сравнивает имя хинта с `readHints`/`deleteHints`/`updateHints`, где FORCESEEK нет (review_rules.go:4162-4177). Probe: на строках HT_PrepareGrid.sql:693-696 формируется `tableHintIsRight` «Таблица pHumanTaskID имеет неправильный хинт m_forceseek_index для операции select». На реальном файле через `checkTableHintIsRight` — 0 findings (строчный сканер этого правила не выделяет данный оператор). То есть в 12 findings правила нет не потому, что «хинт корректно парсится и сравнивается по индексу», а из-за сканера.
- Правка design Non-Goals: `tableHintIsRight` на FORCESEEK — родственная FP-семья (словари хинтов по типам операций не содержат FORCESEEK), на spot-файлах не проявляется из-за сканера; кандидат-последователь. Часть про `indexWrong` — верна (для не-COL: IndexName сравнивается с метаданными).
- При выборе Варианта B из R1 — обязательно включить в скоуп, иначе новый FP.

### R3 — малое: риск «фиксация полного словаря в требовании спеки» не соответствует дельте

- Дельта перечисляет только 6 FORCESEEK-имён, остальные 14 макросов allowlist в требовании не зафиксированы. Либо дописать в требование полный словарь, либо переформулировать риск: «новые hint-макросы MACROS.H — только явными дельтами». Рекомендую второе (короче, соответствует дельте).

### R4 — малое: зафиксировать границы ветки `/*` в Non-Goals

- Design Decisions 2 добавляет `/*` только в skip-цикл после макросов. Комментарий между именем таблицы и макросом (`insert t /* c */ M_WITH_ROWLOCK (a, b)`) и между `insert` и `INTO` остаётся вне покрытия. Для цели change достаточно, но стоит записать как осознанное ограничение, чтобы 0-дельту `columnInsert` в 3.3 не трактовали как полноту покрытия.

## Что корректно (замечаний нет)

- Proposal Why п.2 и Decision 2: строки и механизм `columnInsert` подтверждены; fail-safe на незакрытый `/*` корректен относительно кода 2314-2341 (j → конец текста → ветка 2339); отказ от вырезания комментариев обоснован — номера строк считаются по позиции в исходном тексте (review_rules.go:4824).
- Decision 1: точное case-insensitive сравнение имён (`isHintAllowed`, review_helpers.go:1016-1024); PG-блок MACROS.H:422-428 разворачивает те же имена.
- Tasks: арифметика baseline 12 = 3+1+3+4+1; имена `-run TestTableHintExists` / `TestFindInsertWithoutColumns` соответствуют существующим тестам (review_rules_test.go:15, 3697).

## Итог

| № | Приоритет | Действие |
|---|---|---|
| R1 | блокирующее | Выбрать A (рекомендуется) или B; синхронно править proposal/design/tasks/дельту |
| R2 | существенное | Переформулировать Non-Goal `tableHintIsRight` в design.md |
| R3 | малое | Переформулировать риск в design.md |
| R4 | малое | Добавить ограничение в Non-Goals design.md |

Часть `columnInsert` (tasks 1.2, 2.2, соответствующие сценарии дельты) может реализовываться независимо от решения по R1.
