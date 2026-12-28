# Code review: add-sql-cte-support

**Дата:** 28.12.2026
**Объект:** рабочее дерево `CodeBase` (незакоммиченные изменения относительно `5adf0a2`), build 1898, артефакты change (`proposal.md`, `design.md`, `tasks.md`, `specs/`, `change-review-add-sql-cte-support.md`), отчёт приёмки `acceptance-report-add-sql-cte-support.md`. Файл `implementation-report-add-sql-cte-support.md` в каталоге change **отсутствует** — анализ выполнен по отчёту приёмки (именно он описывает реализованную доработку).

**Изменённые файлы:**

- новые: `internal/parser/sql/cte_state.go`, `identifiers.go`, `insert_fields.go`, `sql_parser_cte_test.go`; `internal/review/review_cte.go`, `review_cte_test.go`, `review_identifiers.go` (пока untracked, `??`);
- изменённые: `internal/parser/sql/sql_parser.go`, `sql_parser_test.go`; `internal/review/review_helpers.go`, `review_lookup.go`, `review_parser.go`, `review_rules.go`, `types.go`, `table_exists_metadata_test.go`; `cmd/root.go`, `CodeBase.exe`.

## Вердикт

**Требует исправления до архивации.** Функционально доработка соответствует `design.md`/`tasks.md`, тесты и сборка зелёные, ранее замечания `change-review` (R1/R2/R3 и др.) закрыты. Однако на общий путь извлечения таблиц/колонок добавлен позиционный guard (`isInsideLiteralOrComment` → `isInsideBlockComment`), который на каждое совпадение заново разбивает весь текст файла (`strings.Split(content, "\n")`) и сканирует его целиком. Вкупе с расширением числа мест вызова это даёт квадратичную по размеру файла стоимость и многократный регресс скорости/аллокаций на реальных крупных SQL из FA.

## Проверки

| Проверка | Результат |
|---|---|
| `go test ./internal/parser/sql ./internal/parser/h ./internal/review -count=1` | ok (`0.555s` / `0.339s` / `1.554s`) |
| `go vet ./internal/parser/sql ./internal/parser/h ./internal/review ./cmd` | чисто |
| `gofmt -l` по изменённым файлам | чисто |
| `openspec validate add-sql-cte-support --strict` | `Change 'add-sql-cte-support' is valid` |
| `CodeBase.exe --version` | `CodeBase 0.9.7 build 1898` |

## Соответствие change

| Task / Decision | Где | Проверка |
|---|---|---|
| 1.1 / D1 — CTE-преамбула и CTE-scope оператора | `cte_state.go` (`cteScopeState`, `ProcessLine`, `tokenizeCTELine`); интеграция в `sql_parser.go:883, 1193-1206`; сбросы на `;`, `GO`, control-flow, границах процедур (`:1421, :1485, :1504`, `resetStatementState`) | `TestParseContent_CTEPreambleAndScope`, `TestParseContent_CTEMainDML`, `TestParseContent_CTELimitationsDocumented` |
| 1.2 — исключение CTE-имён/алиасов из `sql_tables`/`sql_columns` | `isCTEName` на путях `tableNameRe`/`continuedTableRe`/`columnNameRe`/`insert`/`update`/`delete`/`selectInto`/`createTable`; `cteAliasMarker` в `tableAliases` и `flushPendingColumns` | те же тесты; `TestParseContent_AliasColumnNamedAsTable` |
| 1.3 / D6 — квотированные идентификаторы, нормализация, schema-префиксы | `identifiers.go` (`IdentSegmentPattern`, `NormalizeIdentifier`, `SplitQualifiedIdentifier`, `IsQuotedIdentifier`, `IsInsideQuotedIdentifier`); regex-константы `sql_parser.go:21-64`; `isSystemSchemaQualified` через `lastIdentifierQualifier` | `TestParseContent_CTEQuotedIdentifiersAndGuards`, `TestParseContent_ReferenceSchemaPrefix`, `TestParseContent_CreateTableSchemaPrefix` |
| 2.1 / 6.2 — `INSERT ... WITH (hint) (cols)` и многострочные списки колонок | `insert_fields.go` (`insertFieldsState.begin/continueLine/feed/parseInsertColumnList`), вызовы `sql_parser.go:1776-1783` | `TestParseContent_InsertColumnsWithHints`, `TestParseContent_InsertColumnsWithHints` в `review_cte_test.go` (`TestReviewInsertHintsAndRowLockRules`) |
| 1.4 — многострочный `#define NAME(args)\` | `paramMacroDefineRe` (`sql_parser.go:51`), обработка в `ParseContent` (`:1328-1343`) | `TestParseContent_MultilineParamMacroDefine`, `TestParseContent_MultiLineDefineContinuations` |
| 3.x/4.x — общий разбор CTE-преамбулы в review, сегментация операторов | `review_cte.go` (`parseCTEPreamble`, `skipBalancedParens`, `isCTEPreambleStart/Header/InProgress`, `lineStartsNewStatement`, `findCTEStatementStart`, `stripCTEPreambleText`, `resolveCTEBaseTables/applyCTEToAliasMap`), `review_identifiers.go`; интеграция в `review_parser.go`, `review_helpers.go`, `review_lookup.go`, `review_rules.go` | `review_cte_test.go` (14 тестов, включая `TestReviewMultilineCTEHeaderStatementBoundaries`) |
| 5.x — квотированные идентификаторы в review | `review_identifiers.go` + regex-константы `review_parser.go:18-60`, `review_helpers.go:48-58`, `review_lookup.go:30-31`, `review_rules.go:27-28`, `types.go:181-184` | `TestReviewQuotedAndCTEParsingHelpers` и профильные CTE-тесты |
| 7.5 — build number | `cmd/root.go` → 1898, `CodeBase.exe` пересобран | `--version` → build 1898 |

Закрытие замечаний `change-review`: R1 — усилен `TestParseContent_ParsesRealTableWithStringAndCommentNoise` (проверяются отсутствующие `tString`/`tInlineComment`/`tBlockComment`/`tIgnored`); R2 — `insert_fields.go` + тесты; R3 — нормализация квалификатора через `lastIdentifierQualifier` в `isSystemSchemaQualified`, перечень `reParserUpdateSet`/`reParserInsertSelect` и выбор `skipBalancedParens` отражены в коде/design. Расхождений с запланированными в change изменениями не выявлено.

## Замечания

### B1 (блокер). Квадратичный позиционный guard строк/комментариев (`isInsideLiteralOrComment` → `isInsideBlockComment`)

**Код:** `internal/parser/sql/sql_parser.go:889-900` (`isInsideLiteralOrComment`) и `:2354-2399` (`isInsideBlockComment`). На каждый вызов `isInsideBlockComment` делает `strings.Split(content, "\n")` (выделение слайса на весь файл) и полный побайтовый проход по `content` до нужной позиции.

**Где вызывается (новые и усиленные call-sites):**

- `tableNameRe` (каждое `FROM/JOIN/INTO/UPDATE` на строке) — `:1932`;
- `collectAliases`/`tableAliasRe` (на каждый алиас на каждой строке) — `:1867`;
- `columnNameRe` (каждое `a.b` на строке) — `:2174`;
- `createTableRe` `:1691`, `selectIntoRe` `:1740`, `insertTableRe` `:1761`, `deleteTableRe` `:1788`, `continuedTableRe` `:2017`;
- прямые вызовы `p.isInsideBlockComment(content, ...)` для `pTableRe` `:2076` и `tempTableRe` `:2122`.

До изменения `isInsideBlockComment` вызывался только в 3 местах (`pTableRe`, `tempTableRe`, `columnNameRe`), но и тогда был O(размер файла) на совпадение. Задача 3.2 («позиционный guard … на общем пути извлечения таблиц») добавила вызовы на `tableNameRe`, `tableAliasRe`, DML-цели и т.д., то есть умножила число полных сканов файла на число табличных/алиасных/колоночных совпадений — суммарно O(размер файла × число совпадений), для файла с N строк и M ссылками это O(N·M) (O(N²) при росте файла).

**Замеры (пробник `Tests/Temp/cte_probe_review/filealloc`, один вызов `ParseContent`):**

| Файл FA | Размер | HEAD (`5adf0a2`) | Текущее дерево | Δ |
|---|---:|---:|---:|---:|
| `fa-administrator/.../RKO_tCntParams.sql` (19 530 таблиц, 37 758 колонок) | 1404 KB | 1.016 s, 95.6 MB alloc | **41.486 s, 17 274.6 MB alloc** | ×41 время, ×181 аллокации |
| `fa-payments/.../RKO_FlatXmlData.sql` | 13 454 KB | 10.213 s, 523.1 MB alloc | **74.274 s, 16 980.1 MB alloc** | ×7.3 время, ×32 аллокации |
| выборка 5000 файлов (`timeprobe`) | — | 15.0 s, 1183 MB alloc | 104.5 s, 39 356 MB alloc | ×7 время (два файла `RKO_tCntParams.sql` дают 82 из 104 с) |

В корпусе FA 107 284 SQL-файла, из них **184 файла ≥ 300 KB** (в т.ч. `PC_FlatXmlData.sql` 15.4 MB, `RKO_FlatXmlData.sql` 13.4 MB, `RKO_tCntParams.sql` 1.4 MB ×2, серии `*_FlatXmlData*.sql`). Прогон `codebase update --modified=false` (scan id=117) занял 18:07:57–19:36:08 (~89 минут) при пиковом потреблении 1,5–2,3 GB RAM; наблюдаемые 17 GB аллокаций на один крупный файл и `strings.Split` полного текста на каждый вызов объясняют и рост RSS/GC-давления при параллельной индексации, и замедление прогона. Регресс прямо влияет на штатную полную переиндексацию и на инкрементальный `update` больших файлов — блокирует архивацию.

**Почему не пойман тестами:** unit-тесты оперируют короткими строками (O(1) на вызов), бенчмарка/регресс-теста на стоимость guard'а и на крупный файл нет; в `design.md`/`tasks.md` (3.2, 7.x) нет требования к времени/аллокациям парсинга, а приёмка фиксировала только качество индекса и findings.

**Что исправить:**

1. Сделать проверку «позиция внутри блочного комментария» O(1)/O(длина строки) без `strings.Split(content)` и без скана файла на каждый вызов. Варианты:
   - поддерживать состояние блочного комментария по строкам в самом цикле `ParseContent` (индекс открывающего `/*` и список интервалов `/* */` на текущей строке, перенос незакрытого комментария на следующую строку) и отвечать по интервалам текущей строки — 0 лишних проходов по файлу;
   - либо один раз до/в начале цикла построить `lineStarts []int` и массив состояния «строка начинается внутри block comment», а `isInsideBlockComment` свести к проверке одного интервала строки.
2. Убрать `strings.Split(content, "\n")` из горячего пути; в `isInsideBlockComment` оставить только один проход на файл (или инкрементальное состояние).
3. Проверить/кэшировать guard на уровне строки (одна строка обычно даёт несколько совпадений `tableNameRe`/`columnNameRe`/алиасов) — либо вычислять интервалы комментариев/литералов строки один раз.
4. Добавить регрессионный тест/бенчмарк: синтетический файл ~1–2 MB с тысячами `FROM/JOIN` и `a.b`-ссылок, ограничение по времени/аллокациям (или тест, что число сканов текста не зависит от числа совпадений); перезамерить `RKO_tCntParams.sql` (1404 KB) и `RKO_FlatXmlData.sql` — цель не хуже HEAD (≈1 s / ≈10 s), и повторить прогон `update` (или замер `ParseContent` по корпусу) с фиксацией времени/памяти в отчёте.
5. Дополнить `tasks.md`/`design.md` (или отчёт приёмки) требованием замера производительности парсинга SQL после фикса guard'а.

### N1 (не блокер). `checkModifyOutProc`: DML на строке закрытия многострочного CTE

`internal/review/review_rules.go:4486-4494` разбирает CTE-преамбулу только в пределах одной строки (`parseCTEPreamble(trimmed)`). Для стиля

```sql
with c as (
    select 1
) update tTarget set ID = 1
```

строка `) update ...` не распознаётся (начинается с `)`), и `modifyOutProc` не сработает; тест `TestReviewModifyOutProcWithCTE` покрывает только однострочную преамбулу. Для многострочного стиля с отдельной строкой `update ...` правило работает. В FA такой стиль `) update/insert/delete` массово не подтверждён, поэтому не блокер; стоит либо добавить в тест многострочный кейс и обработать `Rest` по накопленному буферу, либо явно зафиксировать ограничение в `design.md`.

### N2 (не блокер, гигиена). Неиспользуемые/условно используемые regex-константы

- `reHelperFromClause` (`internal/review/review_helpers.go:58`) после переписывания `parseFirstFromTable` нигде не используется — удалить (или использовать).
- `reParserInsertSelect` (`internal/review/review_parser.go:19-21`) оставлен «для обратной совместимости тестов/диагностики», но по `rg` в пакете и тестах не используется; чтобы не плодить мёртвый код, лучше удалить и оставить в `design.md` ссылку на токенный `parseInsertSelectStatement`.

### N3 (nit). Испорченный doc-комментарий `skipStringLiteral`

`internal/review/review_parser.go:3036`: `Предусловие: s[i] == '\”.` — типографская кавычка вместо `'` (артефакт `gofmt` из прежней доработки, зафиксирован в архиве N2). Формулировку стоит переписать без `''` (например, «символ кавычки»), чтобы `gofmt` не портил её снова.

### N4 (observation/nit). Стоимость CTE-разбора в `hasStatementEnded` и ширина `parseInsertHead`

- `hasStatementEnded` (`internal/review/review_parser.go:1684-1700`) на каждой строке заново склеивает `stmtBuffer` и вызывает `parseCTEPreamble` дважды (`joined` и `prevJoined`); для многострочных CTE-операторов это O(длина оператора × число строк). На практике тела CTE невелики, но при желании можно кэшировать результат разбора по длине буфера.
- `parseInsertHead` (`review_parser.go:212-240`) любую пару `M_*(...)` после цели `INSERT` (кроме `*_INDEX` и `M_WITH_ROWLOCK`, разбираемого особо) трактует как хвост со списком колонок; в FA после `INSERT` встречаются `M_WITH_ROWLOCK(...)` и `M_NOLOCK_INDEX(...)`, так что поведение на реальных файлах корректно, но если появятся макросы-хинты с аргументами иной формы, их скобки будут приняты за список колонок — стоит держать в уме/покрыть тестом при появлении.

## Прочее

- Новые `.go`-файлы пока не в индексе git (`??`); перед коммитом/архивацией убедиться, что все они попадут в коммит вместе с изменениями `review_*` и `sql_parser*`.
- Артефакты `acceptance-report-add-sql-cte-support.md` и `tasks.md` внутренне согласованы с кодом; отчёт приёмки фиксирует миграцию индекса (scan 117) и точечные прогоны review, полный корпусной `review` осознанно не запускался (обосновано стоимостью).

## Статус отработки замечаний

| Замечание | Решение | Комментарий |
|---|---|---|
| B1 | принято, исправлено | guard переведён на `blockCommentIndex` (один проход по файлу для смещений строк и интервалов `/* */`, бинарный поиск) и маску литералов/inline-комментария, вычисляемую один раз на строку (`sql_parser.go:888-966`, `block_comment_index.go`); `strings.Split(content, "\n")` из горячего пути удалён. Добавлены `TestBlockCommentIndexPositions`, `TestParseContent_LargeGuardFileLinear` и `BenchmarkParseContent_LargeGuardFile`. Перезамер: `RKO_tCntParams.sql` — 1.336 s / 146.4 MB alloc (было 41.486 s / 17 274.6 MB), `RKO_FlatXmlData.sql` — 10.546 s / 287.5 MB (было 74.274 s / 16 980.1 MB); требование замера зафиксировано в `tasks.md` (7.7) и `acceptance-report-add-sql-cte-support.md`. |
| N1 | принято, исправлено | `checkModifyOutProc` накапливает многострочную CTE-преамбулу в `cteBuffer` и разбирает `Rest` на строке закрытия (`review_rules.go:4490-4520`); `TestReviewModifyOutProcWithCTE` расширен кейсом `) update [dbo].[tTarget2] ...` (проверяется объект и строка 6). |
| N2 | принято, исправлено | Удалены неиспользуемые `reHelperFromClause` (`review_helpers.go`) и `reParserInsertSelect` (`review_parser.go`); в `design.md` ссылка оставлена на токенный `parseInsertSelectStatement`/`parseFirstFromTable`. |
| N3 | принято, исправлено | Doc-комментарий `skipStringLiteral` переписан без конфликтующей типографской кавычки: «Предусловие: s[i] — символ одинарной кавычки» (`review_parser.go:3031-3033`). |
| N4 | принято как наблюдение, без обязательных правок | `hasStatementEnded`/`parseInsertHead` оставлены как есть: на практике тела CTE/хинты невелики, поведение на FA корректно; замечания зафиксированы как кандидаты на оптимизацию/тест при появлении новых макросов. |

Повторная проверка после исправлений: `go test ./internal/parser/sql ./internal/parser/h ./internal/review -count=1` — `ok` (2.135s / 1.104s / 2.804s); `go vet` и `gofmt` по изменённым файлам — чисто.

## Повторная проверка (28.12.2026)

Проверены рабочие файлы после отработки замечаний (`block_comment_index.go` + тест, `sql_parser.go`, `review_rules.go`, `review_helpers.go`, `review_parser.go`, `design.md`/`tasks.md`/`acceptance-report`). Результат по замечаниям:

| Замечание | Статус | Проверка |
|---|---|---|
| B1 | исправлено, подтверждено | `blockCommentIndex` строится один раз на `ParseContent` (`sql_parser.go:684`), `isInsideLiteralOrComment` считает маску строки один раз (`:888-966`), `strings.Split(content, "\n")` из guard-пути удалён; production-вызовов старого `isInsideBlockComment` нет (остался только тестовый helper `:2408-2413`). Замеры `filealloc` после исправления: `RKO_tCntParams.sql` — **1.178 s / 146.2 MB alloc** (HEAD 1.016 s / 95.6 MB; было 41.486 s / 17 274.6 MB), `RKO_FlatXmlData.sql` — **10.04 s / 287.4 MB** (HEAD 10.213 s / 523.1 MB; было 74.274 s / 16 980.1 MB) — регресс устранён, результаты на уровне/лучше HEAD. `TestBlockCommentIndexPositions` PASS, `TestParseContent_LargeGuardFileLinear` PASS (0.71 s), `BenchmarkParseContent_LargeGuardFile` — 701 ms/op, 165.8 MB/op для синтетики 5000 строк; задача 7.7 и раздел «Отработка code-review» в отчёте приёмки есть. |
| N1 | исправлено, подтверждено | `checkModifyOutProc` накапливает многострочную преамбулу в `cteBuffer` (`review_rules.go:4472-4520`); `TestReviewModifyOutProcWithCTE` расширен кейсом `) update [dbo].[tTarget2] ...` (строка 6) — PASS. |
| N2 | исправлено, подтверждено | `reHelperFromClause` и `reParserInsertSelect` в `internal/review` отсутствуют (`rg` — 0 совпадений), сборка/тесты зелёные. |
| N3 | исправлено, подтверждено | `review_parser.go:3033` — «Предусловие: s[i] — символ одинарной кавычки»; `gofmt -l` чисто. |
| N4 | принято как наблюдение | без изменений кода. |

Проверки после исправлений: `go test ./internal/parser/sql ./internal/parser/h ./internal/review -count=1` — `ok` (1.315s / 0.523s / 1.616s); `go vet ./internal/parser/sql ./internal/parser/h ./internal/review ./cmd` — чисто; `gofmt -l` по `internal/parser/sql`, `internal/review` — чисто; `openspec validate add-sql-cte-support --strict` — `Change 'add-sql-cte-support' is valid`.

### B2 (блокер перед архивацией). `CodeBase.exe` не пересобран после исправлений B1/N1

`CodeBase.exe` имеет mtime 21:23 (до исправлений 22:40–22:44) и `--version` → `CodeBase 0.9.7 build 1898`; в бинарнике отсутствуют символы/файлы нового кода (`rg -a` по `block_comment_index.go`, `newBlockCommentIndex`, `guardMask`, `cteBuffer` — 0 совпадений), то есть поставляемый exe всё ещё содержит квадратичный guard и не содержит фикса `checkModifyOutProc`. `cmd/root.go` (`buildNumber = "1898"`) и `tasks.md` 7.5/`acceptance-report` 7.5 также описывают сборку до этих исправлений; в разделе «Отработка code-review» отчёта приёмки пересборка не отражена.

**Что сделать:** `go build -o CodeBase.exe .` из текущего дерева; желательно поднять `buildNumber` (например, 1899) и синхронно обновить `tasks.md` 7.5, `acceptance-report-add-sql-cte-support.md` (Build, 7.5) и зафиксировать `--version`; после сборки повторить `go test ./...` (или затронутые пакеты) и убедиться, что exe соответствует дереву.

### N5 (не блокер, наблюдение). `checkModifyOutProc`: `inCTE` при незавершённой преамбуле

Если CTE-преамбула в `checkModifyOutProc` синтаксически не завершается (например, потеряна `)`), `parseCTEPreamble` всегда возвращает `HasCTE=false`, `inCTE` остаётся `true`, `cteBuffer` растёт до EOF, а все последующие строки файла пропускаются правилом. Для валидного SQL (и при штатном `maskBlockCommentsKeepLines`) не проявляется; на будущее стоит ограничить накопление (например, сбрасывать `inCTE`/буфер при отсутствии прогресса по глубине скобок или после N строк) и покрыть тестом с незавершённой преамбулой.

**Итог повторной проверки:** B1, N1, N2, N3 закрыты и подтверждены кодом и замерами; остаётся B2 (пересобрать `CodeBase.exe` и синхронизировать build/отчёты) — после его закрытия замечаний, блокирующих архивацию, не остаётся.

### Отработка замечаний повторной проверки (28.12.2026)

| Замечание | Решение | Комментарий |
|---|---|---|
| B2 | принято, исправлено | `buildNumber` в `cmd/root.go` поднят с `1898` до `1899`; `CodeBase.exe` пересобран из текущего дерева (`go build -o CodeBase.exe .`) — `--version` → `CodeBase 0.9.7 build 1899`, в бинарнике присутствуют символы нового guard/CTE-кода. Обновлены `tasks.md` 7.5 и `acceptance-report-add-sql-cte-support.md` (Build 1899, раздел 7.5, «Отработка code-review»). |
| N5 | принято, исправлено | Накопление CTE-преамбулы в `checkModifyOutProc` ограничено `maxModifyOutProcCTELines = 200`: при отсутствии прогресса буфер сбрасывается, текущая строка разбирается как обычная; добавлен `TestReviewModifyOutProcUnterminatedCTE`. |

Повторный прогон после B2/N5: `go test ./internal/parser/sql ./internal/parser/h ./internal/review -count=1` — `ok` (1.425s / 0.620s / 1.650s); `go vet ./internal/parser/sql ./internal/parser/h ./internal/review ./cmd` — чисто; `gofmt -l` — чисто.
