# Change review: cursor-block-fp-fixes

- **Объект ревью:** `openspec/changes/cursor-block-fp-fixes/`
- **Тип:** ревью планируемого изменения (proposal / design / tasks / delta + анализ кода под правку)
- **Дата:** 2026-11-28
- **Статус:** APPROVED WITH REMARKS — постановка верна, подход реализуем; R1–R2 (противоречия артефактов)
  и R3–R5 (полнота словаря/охвата) внести до начала реализации, остальные non-blocking.

## Вердикт

Семейство FP подтверждено на реальном файле (build 1727) и объяснено верно: cursor-select без WHERE не закрывает
FROM-часть, буфер оператора рвётся только на `while`, comma-список `fetch ... into` парсится как список таблиц.
Починки A/B/C бьют в корень и локальны. Дефект формулировки `procParamDefValue` подтверждён кодом и данными.
Замечания — противоречие proposal↔design по RENAMED, сценарий дельты, который запланированное сообщение не
удовлетворяет, неполный словарь макро-форм курсора и регрессионная поверхность `@Close`-переменных вне набора замера.

## Что проверено

- Артефакты: `proposal.md`, `design.md`, `tasks.md`, дельта `specs/review/deploy-stoppers/spec.md`, `.openspec.yaml`.
- `openspec validate cursor-block-fp-fixes --strict` → **valid**. Заголовки четырёх `MODIFIED` совпадают с основной
  спекой (`deploy-stoppers/spec.md:73, 103, 201, 242`); полный текст трёх требований воспроизведён, сценарии добавлены.
- Код под правку:
  - `reParserStmtBoundary` (`review_parser.go:36`), `hasStatementEnded` (`:1401`) — буфер: строка добавляется,
    затем проверяется граница (`review_rules.go:325-328`), т.е. строка-граница уходит в закрываемый буфер.
  - Потребители `hasStatementEnded` — ровно 8 машин: `checkIndexWrong`, `checkUpdateOnlyVar`, `checkPTableSpid`,
    `checkForceOrder2Tbl`, `checkIndexExistsInDB`, `checkTableFullScan`, `checkTableHintExists`, `checkUseFuncInIndCol`.
  - `hasFromClauseEnded` (`review_parser.go:1341`) — подстрочный матчинг `" kw "`/HasPrefix/HasSuffix, без границ слова;
    машина `checkAnsiInJoin` (`review_rules.go:2951`) маскирует только блок-комментарии (`:2960`), литералы не маскируются;
    `commaLine` перезаписывается каждой запятой → finding указывает на *последнюю* запятую перед терминатором.
  - `extractTablesFromFromClause` (`review_lookup.go:1362`): терминаторы ветки UPDATE…FROM — `:1395-1398`;
    терминаторы общего пути — в `findTopLevelFromClauseBounds` (`:1186-1192`, `keywordMatchAt` + пропуск литералов).
    Списки уже расходятся: в UPDATE-ветке нет `union/except/intersect`. 12 вызовов — подтверждено.
  - `parseTableWithAlias` (`:1303`), единственный вызов — `:1267`; гарда на `@` нет; `c into @a` даёт алиас `into` (после C безопасно).
  - Уже существующие полные словари курсорного блока: `isCursorDeclarationBoundary` (`review_parser.go:614`) и
    `reVuacNewOperator` (`review_rules.go:5197`) — оба содержат `__fetch_next__` и `__deallocate_cursor__`.
  - `procParamDefValue`: сообщение `review_rules.go:2256`, описание `catalog.go:77`, `needsDefaultAssignment` —
    `DefaultValue == "null"` (`:2273`); по старой строке сообщения в тестах ассертов нет (grep → 0).
- Корпус FA (rg): `__DECLARE_CURSOR__` — 1062 файла fa-contracts ✓; `__DEALLOCATE_CURSOR__` — 1057;
  `__FETCH_NEXT__` — 397; `__FETCH_STATUS__` — 1060; `__OPEN_CURSOR__`/`__CLOSE_CURSOR__` — 0.
  Переменные `@Close` — 15 файлов, `@Open` — 1, `@Fetch` — 2 (все вне fa-contracts).

## Подтверждение на реальных данных

```
CodeBase.exe review D:\GITHUB\GolandProjects\FA\fa-contracts\LoanBureau\Server\LoanBureau\bch_cls.sql --json
```

`count=21`. Три FP (эталон для приёмки 6.1):

| rule | line | object |
|---|---|---|
| `tableFullScan` | 232 | `@classifier` |
| `forceOrder2Tbl` | 246 | `#classes, @classifier, @rubrika, @instrbrief, @dsmoduleid` |
| `ansiInJoin` | 264 | `#Classes` |

Механика совпала с design: первый курсор (`:75-121`) имеет `where` → FP нет; второй (`:245-261`) без `where` → все три.
`procParamDefValue`: единственный finding — `@CommentClass DSCOMMENT = NULL` (`:10`); параметры без default (`:6-9`)
finding не дают — сценарий «Параметр без default» основной спеки действительно противоречит реализации.

## Замечания

### R1 (High, принять) — proposal противоречит design D4 и дельте по RENAMED

`proposal.md:16` «требование переименовывается» и `:27` «переименовывается в «Параметр со значением по умолчанию NULL»» —
остаток отклонённого решения. Дельта и D4: `MODIFIED` с прежним заголовком «Параметр без значения по умолчанию».
После archive заголовок в спеке не изменится — заявление proposal станет ложным (валидатор это не ловит).
**Решение:** в обоих местах — «требование … получает уточнённое тело и сценарии (заголовок сохраняется)».

### R2 (High, принять) — сценарий дельты не удовлетворяется запланированным сообщением

Дельта, сценарий «Параметр с default NULL без присвоения»: «сообщение finding'а называет параметр и значение по
умолчанию `NULL`». Сообщение из D4/таска 4.1 («Параметр со значением по умолчанию NULL требует присвоения…») имя
параметра не содержит — имя несёт `Object` (конвенция правила). Спека после archive нарушена собственной реализацией.
**Решение:** «**AND** объект finding'а — имя параметра; сообщение упоминает значение по умолчанию `NULL` и не содержит
формулировки «без значения по умолчанию»».

### R3 (Medium, принять) — словарь D1/D2 неполон: макро-формы `fetch`/`deallocate`

`\bfetch\b`/`\bdeallocate\b` не матчат `__FETCH_NEXT__` (397 файлов) и `__DEALLOCATE_CURSOR__` (1057 файлов) —
`_` есть word-char, тот же аргумент, по которому D1 добавляет литерал `__DECLARE_CURSOR__`. Оба макроса уже входят
в существующие словари (`review_parser.go:614`, `review_rules.go:5197`). Последствие: оператор перед
`__FETCH_NEXT__ C into @a, @b` в конце тела цикла поглощает fetch-список — та же утечка; для трёх правил её маскирует
починка C, для остальных пяти потребителей `hasStatementEnded` — нет.
**Решение:** добавить оба литерала в D1/D2, таски 1.1/2.1/2.2 и перечни в дельте (additive); негативный/позитивный тест в 1.1.

### R4 (Medium, принять) — регрессионная поверхность `@Close`/`@Open`/`@Fetch` вне набора замера

`\bclose\b` матчит `@Close` (`@` — не word-char). В FA 17 файлов с `@Close = 0,`-строками внутри многострочных
операторов (например `fa-payments/.../Proc_ReconsFil.sql:94`), все вне fa-contracts → набор замера 6.2 их не покрывает.
Для 8 машин это разрыв буфера посреди оператора.
**Решение:** маскировать `@`-идентификаторы в `hasStatementEnded` перед матчем (`reParserAtVar`, `review_parser.go:52`,
одна строка; тот же принцип, что C — «имя переменной не ключевое слово») + негативный тест в 1.2; либо дополнить
набор 6.2 этими 17 файлами.

### R5 (Medium, принять) — `catalog.go:77` не включён

`Description: "Параметр процедуры без значения по умолчанию"` — третья точка с инвертированной формулировкой, в Impact
и тасках отсутствует. **Решение:** добавить в Impact и в 4.1 («…и Description в каталоге»).

### R6 (Medium, принять) — в `hasFromClauseEnded` матчинг не `\b`, как заявлено в Risks

Risks ссылается на `keywordMatchAt`/`\b`, но функция (`:1341`) — подстрочная `" kw "`, а `checkAnsiInJoin` не маскирует
литералы. Новые слова `open`/`close`/`fetch` в литералах (`'... open ...'`) закроют FROM → FN по comma join; крайние
случаи `(open`/`open(` — не матчатся, рассинхрон с D1. **Решение:** в 2.1 матчить через `findKeywordPosition`
(`review_lookup.go:1612`, уже используется этим правилом для `from`) или зафиксировать компромисс в design.

### R7 (Low, принять) — таск 2.2 неточен по функции

Терминаторы общего пути — в `findTopLevelFromClauseBounds` (`:1186-1192`), не в `extractTablesFromFromClause`
(там только UPDATE-ветка). **Решение:** назвать функцию в 2.2; опционально — общий срез терминаторов для обеих веток.

### R8 (Low, принять) — D2 «те же ключевые слова» ≠ таск 2.1/дельта

Таск 2.1 и дельта ansiInJoin добавляют `while|begin|declare|exec`, D2 — только список D1; `if|return|go|execute`
из `reParserStmtBoundary` не включены ни там, ни там. **Решение:** зафиксировать в D2 точный словарь и принцип
(зеркало `reParserStmtBoundary` или подмножество — с основанием).

### R9 (Low, принять) — трассируемость сценария «Параметр без default»

В `TestCheckProcParamDefValue_Coverage` нет кейса `DefaultValue: ""`; 4.1 — только «прогнать». **Решение:** добавить
кейс (wantCount 0) и ассерт на формулировку сообщения; отметить, что grep по тестам на старую строку уже даёт 0.

### R10 (Low, принять) — порядок базового замера

База «до» в 6.2 нужна от старого бинарника → снимать до правки 1.1. **Решение:** перенести снятие базы в начало (0.x)
или указать «до любых правок кода».

### R11 (Info) — ссылки и эталон

Ссылка design на `review_rules_test.go:3982` — тест закрепляет `parseCursorDeclarations`, а не
`hasStatementEnded`/`hasFromClauseEnded`; негативный кейс по `M_ISOLAT` в 2.1 есть — уточнить формулировку.
В 6.1 зафиксировать эталон трёх FP (rule/line/object — таблица выше).

## Подтверждено корректным

- D4 (`MODIFIED` вместо `RENAMED`) — согласен; аргумент про неexercise-путь слияния принят.
- `\b`-коллизии: `__FETCH_STATUS__`/`@@FETCH_STATUS`/`openrowset` действительно не матчатся; литерал
  `__DECLARE_CURSOR__` нужен. `maskSingleQuotedStringContent` в `hasStatementEnded` применяется (`:1405`).
- D3: `from @t` в FA — только литералы лог-макросов; место гарда единственно верное (`:1339`, рядом с reserved-гардом).
- Масштабы в proposal/design (`~8` машин, `~12` вызовов, 1062 файла) — подтверждены подсчётом.
- Набор 6.2 (`rg -l "__DECLARE_CURSOR__" FA\fa-contracts -g "*.sql" -g "*.h"`) — даёт 1062 файла.
