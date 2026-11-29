# Code-review: forceseek-hints-insert-comment-fp-fixes

Дата: 2026-11-28. Build 1730 (1729 — baseline). База сравнения: рабочий лес против HEAD (изменения не закоммичены).

## Вердикт

Код соответствует артефактам (вариант A из change-review: 3 не-COL макроса + skip блочных комментариев). Регресса нет: независимо пересчитанный дифф корпуса — ровно −1 FP, появившихся 0; пакетные тесты, `gofmt`, `go vet` чисты. Блокирующих замечаний нет; одно документальное (N1).

## Состав изменений (git diff)

| Файл | Изменение |
|---|---|
| internal/review/types.go:125-127 | +3 имени в `allowedTableHints`: `M_FORCESEEK_INDEX`, `M_ROWLOCK_FORCESEEK_INDEX`, `M_UPDLOCK_FORCESEEK_INDEX` |
| internal/review/review_parser.go:2314-2339 | в skip-цикл `findInsertWithoutColumns` добавлена ветка `/* … */` (скан до `*/` через границы строк, `continue` на повторную итерацию); комментарий к циклу обновлён |
| internal/review/review_rules_test.go:3717-3720 | +4 кейса `TestFindInsertWithoutColumns`: однострочный `/*` перед `(a, b)` → 0; `/*` перед `select` → 1; многострочный `/*` перед `(` → 0; незакрытый `/*` → 1 (fail-safe; сверх плана) |
| internal/review/review_rule_coverage_test.go:221-232 | +`TestCheckTableHintExists_Coverage` (6 кейсов): нет хинта → 1; три FORCESEEK → 0; неизвестный `M_UNKNOWN_SEEK_INDEX` → 1; известный `M_NOLOCK_INDEX` → 0 |
| cmd/root.go:29 | buildNumber 1729 → 1730; `CodeBase.exe` пересобран (баннер `build 1730`), старый сохранён как `CodeBase_1729.exe` |

Других изменений в коде нет.

## Анализ кода

- **Allowlist.** Изменение аддитивное. `isHintAllowed` (review_helpers.go:1016-1024) — точное case-insensitive сравнение, единственный потребитель списка — `analyzeStatementForTableHintExists` (review_rules.go:2730). Словари `readHints`/`deleteHints`/`updateHints` не тронуты → `tableHintIsRight` не затронут (в корпусе 62 → 62). `_COL`-имена намеренно не добавлены — иначе согласно change-review R1 они не работали бы, а маска по `M_*_INDEX*` скрыла бы опечатки.
- **Skip-ветка `/*`.** Условие `j+1 < len(lower) && lower[j]=='/' && lower[j+1]=='*'` защищает от выхода за границу; внутренний скан до первого `*/` без учёта строк и вложенности — согласовано с i-сканом функции (review_parser.go:2192-2204). После `*/` — `continue`, т.е. повторно пропускаются whitespace/`--`/следующий `/*`. Незакрытый `/*`: j доходит до `len(lower)`, проверки `(` и ключевых слов не проходят, управление попадает в безусловный finding (теперь review_parser.go:2352-2353) — fail-safe подтверждён тестом. Ветвь достижима только в позиции «после имени таблицы и макросов, перед `(`/`values`/`select`/`exec`/`default`», где строковые литералы и деление невозможны — пропуска FN нет: `(` в этой позиции всегда открывает список столбцов.
- **Оставшиеся ограничения** (зафиксированы в design Non-Goals, в корпусе 0 вхождений): комментарий между именем таблицы и макросом, между двумя макросами, между `insert` и `INTO`.

## Отсутствие регресса (проверено независимо)

- `gofmt -l internal/review` — пусто; `go vet ./internal/review/` — exit 0; `go test ./internal/review/ -count=1` — ok.
- Корпус `FA\fa-contracts\Consumer\SERVER` (3783 .sql): пересчитано из `Tests\Temp\corpus-{baseline,after}-json.txt` как мультимножество ключей `(file, rule, line, object)`:
  - 17291 → 17290; removed = 1: `Cons_MainGridSelect.sql | tableHintExists | 55 | tpayschedule`; added = 0;
  - files_with_findings 1702 → 1702; tableHintExists 945 → 944; columnInsert 347 → 347; tableHintIsRight 62 → 62; остальные 55 правил — равны.
- Верификация ушедшего finding как FP: Cons_MainGridSelect.sql:55 — `insert pConsDateTmp M_WITH_ROWLOCK (SPID, ContractID, …)`; в FROM этого оператора tPaySchedule (line 86) с не-COL `M_FORCESEEK_INDEX(XIE2tPaySchedule)` — и список столбцов, и хинт присутствуют.
- Spot-прогоны финальным `CodeBase.exe` (build 1730), выполнены при ревью; строки findings сравнены с `spot-final-*.txt` — diff=0 по всем 4 файлам:

| Файл | Findings | tableHintExists / columnInsert |
|---|---|---|
| HT_PrepareGrid.sql | 12 → 8 | ушли columnInsert 389/396/402 и tableHintExists 693; оставшиеся 8 (procParamDefValue×3, indexWrong×4, tooManyJoins 755) идентичны baseline |
| HT_DeleteTask.sql | 2 | tableHintExists 71 остался — `*_INDEX_COL`, вне скоупа |
| API_Counter_SaveRangeByBrief.sql | 2 | tableHintExists 73 остался — `*_INDEX_COL`, вне скоупа |
| Cons_MainGridSelect.sql | 5 → 4 | tableHintExists 55 ушёл |

## Соответствие артефактам

| tasks.md | План | Факт |
|---|---|---|
| 1.1 | baseline 4 spot-файлов, COL-файлы помечены как остающиеся | `spot-baseline-*.txt`; HT_PrepareGrid 12, HT_DeleteTask 2, API_Counter 2, Cons_MainGridSelect 5 — совпадает |
| 1.2 | красные тесты `findInsertWithoutColumns` (3 кейса) | 4 кейса, включая fail-safe — выполнено |
| 1.3 | coverage-тесты на 3 не-COL макроса + неизвестный макрос | 6 кейсов — выполнено |
| 1.4 | baseline корпуса 17291 / 1702 / 945 / 347 | подтверждено пересчётом из JSON |
| 2.1 / 2.2 | правки types.go / review_parser.go | выполнено в точности по design Decisions 1-2 |
| 2.3 | gofmt / vet / test | подтверждено |
| 3.1 | build 1730 | баннер подтверждён |
| 3.2 | spot 12→8, COL-файлы без изменений | подтверждено (таблица выше) |
| 3.3 | корпус −1, 0 появившихся, FP верифицирован | подтверждено независимым пересчётом |
| 3.4 | повтор spot после прогона корпуса | подтверждено (diff=0) |
| spec-дельта | 3 не-COL имени; `_COL`-сценарий удалён; 4 сценария columnInsert | код и тесты покрывают все сценарии дельты |

proposal/design/tasks согласованы между собой и с реализацией; замечания R1-R4 change-review отработаны (R1 — вариант A, R2-R4 — правки Non-Goals/Risks).

## Замечания

- **N1 (документальное, proposal.md Impact).** Указано «тесты в `review_parser_test.go` / `review_rule_coverage_test.go`», но кейсы `findInsertWithoutColumns` добавлены в `review_rules_test.go` (`TestFindInsertWithoutColumns`, review_rules_test.go:3697). Поправить путь. Не блокирует.
- **N2 (опционально, design.md).** Номера строк в Context/Decisions — до-правочные (`2182-2345`, `2314-2326`); после правки функция `2182-2358`, skip-цикл `2314-2339`. Допустимо: design описывает состояние build 1729.

## Итог

Готов к архивации (Sync now). Кандидаты-последователи зафиксированы в design Non-Goals: `*_INDEX_COL`-подсемья (regex извлечения хинта + словари `tableHintIsRight` + побочный эффект в `indexWrong`/`indexExistsInDB`), `tableHintIsRight` на FORCESEEK, курсорная семья matching.sql 243/244.
