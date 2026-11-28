# Independent review: cursor-block-fp-fixes

- **Объект ревью:** реализация `openspec/changes/cursor-block-fp-fixes` (рабочее дерево, build 1727 → 1728)
- **Тип:** независимое ревью кода — соответствие plan'у (design D1–D5 / tasks), отсутствие регресса, приёмка на реальных данных
- **Дата:** 2026-11-28
- **Статус:** APPROVED — блокирующих замечаний нет; I1–I3 (low) можно внести до archive, остальные — кандидаты-последователи.

## Вердикт

Реализация соответствует плану во всех пяти решениях (D1–D5) и закрытым задачам; `gofmt`/`go vet` чистые,
`go test ./internal/review/... ./cmd/...` зелёные. Независимый дифф базы и «после» на корпусе 1062 файла
подтверждает числа приёмки (18948 → 18853, ушло 152 / пришло 57), все 45 новых (file, rule, object)-детектов
проверены по исходникам — это курсорные SELECT'ы, ранее поглощавшиеся буфером предыдущего оператора (скрытые TP),
регрессионных FP не найдено. На `bch_cls.sql` ушёл ровно эталонный набор из трёх FP, остальные 18 идентичны.

## Что проверено

- Дифф `git diff` по боевому коду: `review_parser.go` (+43/−9), `review_lookup.go` (+94/−12), `review_rules.go` (+146/−20),
  `catalog.go` (1 строка), `cmd/root.go` (buildNumber 1728); тесты +443 строки в трёх файлах.
- `gofmt -l`, `go vet ./internal/review/ ./cmd/`, `go test ./internal/review/... ./cmd/...` → ok.
- Бинарник `CodeBase.exe` (15:24:05) новее всех изменённых исходников (последний — 15:19:17) → build 1728
  соответствует итоговому коду; `openspec validate --strict` → valid.
- Собственный дифф-инструмент (`Tests\Temp\cursor_indep_diff.py`): ключ с line и без line — разделяет
  «ушло/пришло», «сдвиг строки», «атрибуция»; контексты исходников для всех новых и выборки ушедших
  (`cursor_indep_ctx_after2.txt`, `cursor_indep_gone_ctx.txt`).
- Корпусные проверки: строк с курсорным ключевым словом до `from` не в начале строки (fa-contracts) — 0;
  CASE-`end` отдельной строкой в JOIN…ON — ~7 файлов (все с `inner join` → `hasJoin`, детекта не дают).

## Соответствие плану

| План | Код | Тесты |
|---|---|---|
| D1 границы оператора + макро-литералы + `@`-маска | `reParserStmtBoundary` (parser.go:43), `hasStatementEnded` маскирует `reParserAtVar` после маски литералов | `TestHasStatementEnded_CursorKeywords_EndStatement`, `_CursorKeywordCollisions_DoesNotEnd` (`@close = 0,`, `openrowset`, литерал) |
| D2 терминаторы FROM, `\b`-матчинг, `@`-маска | `fromClauseTerminators` (22 слова), `hasFromClauseEnded` → `findKeywordPosition`; `findTopLevelFromClauseBounds` + UPDATE-ветка через `maskAtVarsPreservingLen` | `TestHasFromClauseEnded_CursorBlock`, `TestExtractTablesFromFromClause_CursorBlock` (однострочно, `__FETCH_NEXT__`) |
| D3 `@`-имена не таблицы | `parseTableWithAlias` гард `@` перед reserved-гардом | `_AtVarGuard`, `_BusinessLogLiteral_NoPhantomTables` |
| D4 wording + catalog | `review_rules.go:2256`, `catalog.go:77` | кейс `DefaultValue: ""` + ассерт сообщения в `_Coverage` |
| D5 (по замеру) ansiInJoin: close на начале оператора, запятые от `from` до терминатора, гард `fetch … from C`, без двойного подсчёта скобок | `checkAnsiInJoin`: `closeFromClause`, `ansiJoinLineStartsStatement`, `ansiJoinTerminatorAt`, `cursorOpPrecedesFrom` | `TestAnsiInJoin_CommaClasses` (8 кейсов корпуса), `TestCursorBlockRules_*` |

Дельта-спека синхронизирована с кодом (R2 change-review закрыт: «объект finding'а — имя параметра»; перечни
терминаторов включают макро-формы и `@`-маску; поведение D5 описано в требовании ansiInJoin).

## Регресс

### Юнит-уровень
Все тесты зелёные; существующие позитивные кейсы трёх правил закреплены `TestCursorBlockRules_PositiveControl`.

### Реальный корпус (независимый дифф BASE → AFTER2)

| Показатель | Значение |
|---|---|
| count | 18948 → 18853 (−95) |
| по line: ушло / пришло | 152 / 57 |
| по (file, rule, object): ушло полностью / пришло новое / сдвиги строк | 140 / 45 / 12 |

- **Ушло (140):** 74 — объекты с `@` (FP-семья по определению; `tableFullScan` с `@`: 36 → 0,
  `forceOrder2Tbl` с `@`: 40 → 2); остальные — артефакты утечки: объекты `exec`/`checkpoint`
  (`tableHintExists`, `forceOrder2Tbl`), имена курсоров как «таблица» FROM (`fetch … from C`: `q2cursor`,
  `grp_cursor1`, `dateselectcursor`…), `#`/`middle..`-объекты с запятой в SELECT-списке, присваивании,
  `exec`-аргументах или `fetch … into` — выборка 11 кейсов проверена по исходникам, все FP
  (VU_Generator_avto205:191/1367, patch_dml7_2_1321:55, tag00_UserUpdateBefore.h:51/175, delete_self.h:18,
  tag05_IB_Reg:265, patch7_2_206:408, Consumer_HM:3439, patch_dml7_2_1882:122, teg13:229 — заменён на
  корректный `TARGET..tPaySchedule` на той же строке).
- **Пришло (45):** все — `__DECLARE_CURSOR__` + SELECT, ранее слитые с буфером предыдущего `insert`/`update`
  и не анализировавшиеся отдельно: `forceOrder2Tbl` на курсорных SELECT с 2+ таблицами без `M_FORCEORDER`
  (tag01_OpenAccount:33 — 6 таблиц, teg13:1722/1431 — реальные comma-join, `_DST_`/`_MDL_`-таблицы),
  `ansiInJoin` на реальных comma-join (ICF_Cetelem:190/502, teg13:229), `indexWrong`/`useFuncInIndCol` на
  курсорных SELECT, `pTableSpid` на `pCtrBPRelation` без SPID, `indexExistsInDB` `XPKcpObjSync`
  (объявления индекса в FA нет). Регрессионных FP — 0.
- **bch_cls.sql:** 21 → 18; по (rule, line, object) разница ровно три эталонных FP: `tableFullScan 232 @classifier`,
  `forceOrder2Tbl 246`, `ansiInJoin 264 #Classes`; `procParamDefValue` — новая формулировка сообщения.
- **Производительность:** батч 1062 файлов — BASE ~57.5 мин (12:37→13:35), AFTER2 ~52 мин (15:26→16:18):
  деградации нет (22 терминатора вместо 7 в скане FROM незаметны на DB-bound прогоне).

## Замечания

### I1 (Low, принять) — неточный комментарий в `hasStatementEnded`

`review_parser.go` (комментарий перед матчем): «`\bclose\b`/`\bfetch\b` матчат `@Close`/`@@FETCH_STATUS`» —
про `@@FETCH_STATUS` неверно: после `FETCH` идёт `_` (word-char), `\b` не проходит; сам же design (D1) это
утверждает. Маскировка нужна для `@Close`-класса. **Решение:** убрать `@@FETCH_STATUS` из комментария.

### I2 (Low, принять) — `end` в `ansiJoinStatementStartKeywords`

Строка, начинающаяся с `end` на нулевой глубине, закрывает FROM-регион. В корпусе есть CASE-`end` отдельной
строкой внутри `JOIN … ON` (API_LN_Callback_RP.sql:222–225, ~7 файлов) — регион закрывается раньше времени.
Практический FN нулевой (в таких операторах есть `JOIN` → `hasJoin`, детекта нет; comma-join не имеет `ON`),
но пользы от `end` в списке тоже нет (блочный `end` внутри FROM невозможен, курсорная утечка закрывается на
`open`/`fetch`/`while`/`begin`). Спека перечисляет «`select`, `insert`, `update`, `delete` и ключевые слова выше» —
`end`/`goto`/`commit`/`rollback` туда не входят (мелкий дрейф спека↔код). **Решение:** убрать `end` из списка
(минимально) или дополнить перечисление в спеке.

### I3 (Low, пре-существующий) — `;` не останавливает подсчёт запятых

`ansiJoinTerminatorAt` не считает `;` терминатором (конец региона по `;` делает только `hasFromClauseEnded`
в конце строки): `from tA t; select @x = 1, @y = 2` одной строкой → запятая присваивания попадёт в FROM → FP.
Старый код вёл себя так же. **Решение (по желанию):** в `ansiJoinTerminatorAt` добавить `masked[pos] == ';'`.

### I4 (Info) — артефакты `_DST_`/`_MDL_` в объектах `forceOrder2Tbl`

Объекты вида `_dst_(tdepartment, _dst_(tdepartment` — пре-существующий класс (`parseTableWithAlias` не фильтрует
макро-имена; в BASE 43 таких), с изменением стало видно ещё 8 (скрытые TP). Кандидат-последователь.

### I5 (Info) — остаточные `@` в `forceOrder2Tbl`

2 finding'а с объектом `'+@tablename+'` (API_Estimation_Mass*Value.sql) — литерал динамического SQL,
вне семьи change; были и в BASE.

### I6 (Low, кандидат) — три копии словаря терминаторов

`fromClauseTerminators` + две inline-цепочки `keywordMatchAt` в `findTopLevelFromClauseBounds` и UPDATE-ветке
(22 × 3). Сейчас идентичны; свернуть в цикл по общему slice — одна строка на ветку (совпадает с L3 code-review).

### I7 (Info) — proposal Impact

`Impact → Код` для `review_rules.go` упоминает только сообщение `procParamDefValue`; переработка машины
`checkAnsiInJoin` (D5) в Impact не вынесена (есть в design/tasks). Стоит дополнить одну строку.

## Подтверждено корректным

- Порядок маскирования в `hasStatementEnded`: литералы → `@`-идентификаторы → regex.
- `maskAtVarsPreservingLen`: NUL сохраняет длину, `isWordChar(NUL)=false`, индексы `scan`/`fullText` совпадают;
  побочно устраняет ложный `from` внутри переменных вида `@From`.
- Удаление двойного подсчёта скобок на строке открытия — чинит пре-существующий FN outer comma-join после
  многострочного подзапроса; подсчёт запятых от `from` — чинит FP однострочных SELECT с SELECT-списком.
- `cursorOpPrecedesFrom`: `declare`/`__DECLARE_CURSOR__` в гард не включены (за ними следует реальный SELECT);
  FN-риск «ключевое слово до `from` не в начале строки» — 0 вхождений в fa-contracts.
- Объём изменений минимальный и аддитивный относительно существующей структуры машин; buildNumber и бинарник
  консистентны с исходниками.
