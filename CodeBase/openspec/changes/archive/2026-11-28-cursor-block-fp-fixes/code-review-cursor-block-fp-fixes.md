# Code review: cursor-block-fp-fixes

Ревью реализации change `cursor-block-fp-fixes` (build 1727 → 1728, правки по independent review — 1729). Изменённые файлы: `internal/review/review_parser.go`, `internal/review/review_lookup.go`, `internal/review/review_rules.go`, `internal/review/catalog.go`, `cmd/root.go` (buildNumber) + 3 тестовых файла. Дифф: 669 вставок / 61 удаление, из них ~430 строк — тесты.

**Вердикт: блокирующих замечаний нет.** Три наблюдения уровня L — все закрыты (два задокументированы в design.md как компромиссы D2/D5, одно — кандидат-последователь).

## 1. Ревью правок

### review_parser.go (D1 + D2)

- `reParserStmtBoundary` расширен `open|fetch|close|deallocate` + макро-литералы `\b__DECLARE_CURSOR__\b|\b__FETCH_NEXT__\b|\b__DEALLOCATE_CURSOR__\b`. Макро-формы перечислены явно: `_` — word-char, `\b` сам по себе их не накрывает. Коллизии проверены: `@@FETCH_STATUS`/`__FETCH_STATUS__` (FETCH окружён word-символами), `openrowset|openquery|openxml` (слитно с продолжением) — не матчатся. ОК.
- `hasStatementEnded`: маскирование `@`-переменных `reParserAtVar` **после** `maskSingleQuotedStringContent` — порядок корректен (литерал гасится раньше, `@x` внутри литерала уже невиден). `\bclose\b` больше не рвёт оператор на `@Close = 0,`. ОК.
- `hasFromClauseEnded`: перевод с подстрочного матча на `findKeywordPosition` по словарю `fromClauseTerminators` (22 слова, зеркало D1). `;` — через `Contains`, @-маскировка — `reParserAtVar`. Словарь и `@`-маскировка закрывают `@Close`-класс для FROM-терминаторов. ОК.

### review_lookup.go (D2 + D3)

- `maskAtVarsPreservingLen`: NUL с сохранением длины — индексы masked-копии совпадают с `fullText`, позиционный скан корректен. Быстрый путь `!strings.Contains(s, "@")`. ОК.
- `findTopLevelFromClauseBounds` и UPDATE-ветка `extractTablesFromFromClause`: детекция `from` и терминаторы идут по `scan` (@-маска), UPDATE-ветка дополнена `union|except|intersect` и зеркалом D1. Границы слов — `keywordMatchAt` (защита `openrowset`-класса). ОК.
- `parseTableWithAlias`: гард `@`-префикса перед `sqlReservedTableNames` — зеркально `#`-скипу; литералы лог-макросов больше не порождают фантомных таблиц. ОК.

### review_rules.go (D5 + wording)

- `checkAnsiInJoin`: `closeFromClause` — единственная точка emit/reset (старый inline-блок удалён, дублирования нет). Гард `if !inFromClause { continue }` перед подсчётом запятых сохранён — запятые вне региона не считаются.
- `ansiJoinLineStartsStatement` (HasPrefix + следующий символ не word-char, макросы отделяются скобкой) закрывает регион на начале оператора при `parenDepth <= 0` — подзапросы (глубина ≥ 1) защищены, desync −1 tolerируется.
- `cursorOpPrecedesFrom` — гард `fetch next from C into @a, @b`; `declare` сознательно не в гарде (реальные comma-join в declare-cursor select, кейс tag05_IB_Reg:54 — проверен по исходнику).
- Подсчёт запятых: `scanFrom = fromIdx+4` только на строке открытия (запятые SELECT-списка до `from` не считаются); стоп на терминаторе нулевой глубины `ansiJoinTerminatorAt`. Удалён двойной подсчёт скобок на строке открытия (чинит FN outer comma-join после многострочного подзапроса). Индексация `line[j]` синхронна с `maskedScan` (длина сохранена). ОК.
- `procParamDefValue`: сообщение «Параметр со значением по умолчанию NULL требует присвоения в начале процедуры» — соответствует детекту (`needsDefaultAssignment`: `DefaultValue == "null"`). ОК.

### catalog.go, cmd/root.go

Description правила синхронизирован с сообщением; buildNumber 1728. ОК.

### Наблюдения (L, без правок)

- **L1**. `ansiJoinTerminatorAt`-break и подсчёт запятых требуют `parenDepth == 0` строго; при desync −1 регион не терминируется break'ом (закрывается только `hasFromClauseEnded` по строке). Пре-существующий класс desync, не регресс. Кандидат-последователь.
- **L2**. Строковые литералы в `checkAnsiInJoin` не маскируются (`maskedScan` — только @-маска): `open`/`where` внутри литерала закроет скан раньше. Пре-существующий класс, зафиксирован компромиссом D2 (design.md).
- **L3**. Словарь `fromClauseTerminators` физически размножен: общий slice + два inline-цепочки `keywordMatchAt` в `findTopLevelFromClauseBounds` и UPDATE-ветке. Унификация отклонена в ревью артефактов (R7, вне FP-семьи). Кандидат-последователь.

## 2. Приёмка на реальном корпусе

Корпус: 1062 файла fa-contracts (`__DECLARE_CURSOR__`), полный набор правил, `--json`. Прогоны: BASE (0.1, старый бинарник 1727), AFTER1 (D1–D4), AFTER2 (D1–D5, финальный).

| Прогон | count | files_with_findings | bch_cls.sql |
|---|---|---|---|
| BASE | 18948 | 940 | 21 |
| AFTER1 | 18888 | — | 18 |
| AFTER2 | 18853 | 941 | 18 |

### Дифф BASE → AFTER2

Исчезло **152**, появилось **57** (мультимножество, ключ file/rule/line/object):

| Правило | BASE | AFTER2 | Δ | Ушло | Пришло |
|---|---|---|---|---|---|
| ansiInJoin | 2564 | 2510 | −54 | 57 | 3 |
| forceOrder2Tbl | 412 | 389 | −23 | 41 | 18 |
| tableFullScan | 197 | 161 | −36 | 38 | 2 |
| tableHintExists | 825 | 819 | −6 | 9 | 3 |
| indexWrong | 1219 | 1234 | +15 | 4 | 19 |
| useFuncInIndCol | 681 | 688 | +7 | 3 | 10 |
| indexExistsInDB | 58 | 59 | +1 | 0 | 1 |
| pTableSpid | 69 | 70 | +1 | 0 | 1 |
| остальные 47 правил | — | — | 0 | 0 | 0 |

- **Ушедшие 152 = FP-семья**: 130 сняты D1–D4 (сигнатура: `@`-префиксные объекты, fetch-списки `#dropindex, @indexname`, курсоры как «таблицы», макро-DSL `_mdl_/_dst_`, склеенные регионы) + 22 пре-существующих ansiInJoin-FP сняты D5 (регионы, «протёкшие» через начало следующего оператора; спот-верификация tag05_IB_Reg.sql:265 — insert с одиночной таблицей, запятые insert-колонок из соседнего select).
- **Пришедшие 57** (все присутствовали и в AFTER1, классифицированы при разборе 70): **40 TP, ранее скрытых склейкой** (declare-cursor select'ы стали видны как операторы; спот-верификация: cons_InsertGlobalPointer.sql:144 — `select ... from tODTree t M_NOLOCK_INDEX(XIE0tODTree)`; Cons_PayScheduleLoad.sql:852–875 — `isnull(n.ContractID,0)=0` вwhere курсорного select'а; tag01_openaccount:33 — 6 таблиц; tag05_IB_Reg:54 — self-join `_DST_(tDepartment`), **12 сдвигов строк** (тот же finding, line сместился к корректному началу оператора: api_ln_loan 728→723, mass_payschedule 2673→2678, cons_rep 805→815, loan_nvpi 3753→3755, l_schemeexecutor 1698→1730 и др.), **5 исправленной атрибуции** (firstTable от «прилипшего» региона → реальная первая таблица: icf:190 `#Contract`→`tConsInstrumentSync`, icf:502→`tInstrument`, teg13:229→`TARGET..tPaySchedule`, tag201_person:721 и patch_dml10_1_179:66 — объект потерял `@`-хвост).
- files_with_findings 940→941: ровно один файл получил findings (tag01_schemerepaymentbind.sql — TP forceOrder2Tbl+pTableSpid:35), ни один не потерял.

### Промежуточный прогон AFTER1 (регресс D1–D4 и эффект D5)

AFTER1 вскрыл остаточный класс: 70 появившихся включали 13 регрессионных FP (запятые не-FROM в «прилипшем» регионе: patch_dml7_2_382:91, 1976:132, 1882:76/85, matching 239×2/240×2, patch_dml10_1_179:59, reb:389, icf:173, api_tag05:197, tag00.h:51). Закрыты решением D5. Контроль AFTER2:

- все 13 регрессионных ключей — **отсутствуют** (прямая проверка по json);
- дельта D5 (AFTER1 → AFTER2): **−35 ansiInJoin, +0 новых** (13 регрессионных + 22 пре-существующих FP);
- ansiInJoin-объекты-курсоры (`grp_cursor`, `w_cur`, `q2cursor`, `sum_cursor` у ansiInJoin) — 0 в AFTER2.

### bch_cls.sql (исходный кейс 6.1)

21 → 18 в обоих after-прогонах: ушли ровно три FP семьи (tableFullScan:232 `@classifier`; forceOrder2Tbl:246 `#classes, @classifier, ...`; ansiInJoin:264 `#classes`); остальные 18 (datatype 149×4/289×2, diffTypesComparison:275, foreignProcedureUsing ×3, foreignTablesUsing ×7, procParamDefValue:5) идентичны базе.

### Тесты

`go test ./internal/review/... ./cmd/... -count=1` — ok. Добавлены: `TestHasStatementEnded_CursorKeywords_EndStatement`, `TestHasStatementEnded_CursorKeywordCollisions_DoesNotEnd` (вкл. пары-ассерты `while @@fetch_status = 0` ≡ `while 1 = 0`), `TestHasFromClauseEnded_CursorBlock` (20 кейсов), `TestExtractTablesFromFromClause_CursorBlock` / `_AtVarGuard` / `_BusinessLogLiteral_NoPhantomTables`, `TestCursorBlockRules_NoFalsePositives` / `_PositiveControl`, `TestAnsiInJoin_CommaClasses` (8 корпусных кейсов + кейс `;`-однострочника I3), `TestAnsiJoinLineStartsStatement_EndExcluded` (I2), кейс `DefaultValue: ""` + ассерт формулировки в `TestCheckProcParamDefValue_Coverage`.

## 3. Кандидаты-последователи

- `matching.sql` tableFullScan 243/244 `sum_cursor1/sum_cursor2` — пре-существующий FP (declare-машина, объект=имя курсора), присутствует во всех трёх прогонах, НЕ регресс.
- `_DST_`/`_MDL_`-макроимена в объектах `forceOrder2Tbl` (I4 independent review: `_dst_(tdepartment, _dst_(tdepartment`; в BASE 43, +8 скрытых TP) — `parseTableWithAlias` не фильтрует DSL-макросы.
- `'+@tablename+'` в объектах `forceOrder2Tbl` (I5, API_Estimation_Mass*Value.sql) — литерал динамического SQL; был и в BASE.
- Унификация `fromClauseTerminators` в одну точку потребления (L3, I6, R7-отклонение).
- `parenDepth` desync (L1): терминатор-break и подсчёт запятых требуют строго 0.
- Строковые литералы в ansiInJoin-скане (L2, компромисс D2).
- Динамический SQL (`exec(@sql)`) — вне словарей терминаторов, осознанное ограничение.
- INSERT-полевой мусор `continuedTableRe` (унаследован от table-existence-source-fixes).
- REVOKE-скрипты (`REVOKE INSERT ON object::X from public;`) порождают мусорные findings INSERT-машин (`columnInsert`/`insertRowLock`/`pTableSpid`/`tableFullScan`/`tableHintExists`, объекты `on`/`public;`) — пре-существующий класс, вне corpus-листа.

## 4. Правки по independent review (I1–I7, build 1729)

Приняты и внесены I1–I3, I7; I4/I5/I6 — отклонены с обоснованием (см. §3).

- **I1 (принято)** — комментарий `hasStatementEnded` утверждал, что `\bfetch\b` матчит `@@FETCH_STATUS`; фактически за `FETCH` идёт word-символ `_`, `\b` не проходит (синхронизировано с D1). Комментарий переписан: маска нужна для `@Close`-класса, `@@FETCH_STATUS` поглощается маской целиком.
- **I2 (принято)** — `end` исключён из `ansiJoinStatementStartKeywords`: CASE…`end` может стоять отдельной строкой внутри `JOIN … ON` (API_LN_Callback_RP.sql:225, ~7 файлов) — токен уровня выражения, закрытие FROM-региона на нём — FN-риск без защитной ценности (блочный `end` недостижим: `begin`/`while`/`if` закрывают регион раньше). Перечисление в дельта-спеке дополнено `goto`/`commit`/`rollback` — точное соответствие спека↔код. Тест `TestAnsiJoinLineStartsStatement_EndExcluded`.
- **I3 (принято)** — `;` добавлен в `ansiJoinTerminatorAt` (терминатор подсчёта запятых независимо от предыдущего символа): однострочник `from tA t; select @x = 1, @y = 2` больше не даёт FP. Приведение кода к спеке (`;` заявлен терминатором). Кейс в `TestAnsiInJoin_CommaClasses`. Корпус: все 23 хита `from…;` — `REVOKE … from public;` и `delete from X;` без запятых после `;` → дельты на корпусе нет.
- **I7 (принято)** — proposal Impact: влияние на `checkAnsiInJoin` (D5) вынесено явно.
- **I4/I5 (отклонены)** — пре-существующие классы (макро-DSL в объектах; литералы динамического SQL), присутствуют в BASE, вне FP-семьи change. Кандидаты-последователи (§3).
- **I6 (отклонено)** — свернуть три копии словаря терминаторов в цикл по общему slice: то же замечание bin-закрыто в change-review как R7 (вне FP-семьи, рефакторинг archive-ready кода потребовал бы повторной корпусной верификации эквивалентности); кандидат-последователь.

**Верификация 1729**: `gofmt`/`go vet` чистые, `go test ./internal/review/... ./cmd/...` — ok; спот-прогон на 4 файлах (bch_cls, API_LN_Callback_RP, Consumer/SERVER/PaySchedule/matching.sql, Ins_Revoke_Permissions_tTable) — три корпусных файла побайтово идентичны AFTER2 (18/1/16 findings), ansiInJoin на REVOKE-файле (`from public;`) — 0. Изменения I1–I3 механически доказуемо no-op на корпусе: I1 — комментарий; I2 влияет только на закрытие региона на `end`-строках (CASE-`end` встречается только внутри JOIN-операторов, где finding не формируется в обоих вариантах — проверено на API_LN_Callback_RP); удаление close-on-`end` не может добавить findings; I3 останавливает подсчёт запятых на `;` — в корпусе нет запятых после `;` при открытом FROM-регионе.

## 5. Грабли

- `Add-Content` в PS 5.1 пишет ANSI → «illegal UTF-8 encoding» в Go-тесте; лечится байтово-точным откатом python-скриптом и дописыванием Edit-инструментом (корректный UTF-8).
- PS `>` на выводе native exe перекодирует в UTF-16LE — читать `encoding='utf-16'`, raw-байты только через `Start-Process -RedirectStandardOutput`.
- PS-консоль CP866-mojibake на кириллице (файлы целы, проверять Read-инструментом).
- Полный batch-review 1062 файлов — ~50–70 мин wall (последовательный, БД-lookups), вывод буферизуется до конца; процесс живёт дольше tool-timeout (ChildProcess.kill — шум).
