## Why

Архитектурный комитет Diasoft разрешил использовать CTE (Common Table
Expressions, `WITH ... AS (...)`), и в корпусе FA уже появились файлы с CTE
(`fa-reports/.../TC01_RTM_RestBS_ByTermType.sql`,
`fa-payments/Payments/SERVER/Patch/patch_dml8_3_394.sql`, PG-файлы
`fa-administrator`).

Текущий SQL-парсер не знает границ CTE и складывает имена CTE (`Expected`,
`DiscriminatingCases`, `x`) в `sql_tables` как обычные таблицы, а review-правила
на этом дают ложные deploy-stop findings (`tableExistsInMetadata`,
`tableHintExists`) и пропускают операторы, начинающиеся с `WITH`
(FN для фрагментных правил). Также вскрылись два побочных дефекта на том же
примере: колонки `INSERT ... WITH (hint) (cols)` и многострочный
`#define NAME(args)\` в SQL-файле.

## What Changes

- **SQL-парсер**: распознаёт CTE-преамбулу оператора
  (`[;] WITH [RECURSIVE] name [(cols)] AS (query) [, ...]`) и ведёт CTE-scope
  текущего оператора; имена CTE SHALL NOT попадать в `sql_tables`/`sql_columns`;
  тела CTE и основной оператор после преамбулы (`SELECT`/`INSERT`/`UPDATE`/
  `DELETE`/`MERGE`) разбираются как прежде (реальные таблицы индексируются),
  а основной DML получает корректный контекст и цели.
- **SQL-парсер и review — квотированные идентификаторы таблиц**: поддержка
  опциональных `[name]`/`[schema].[name]` (T-SQL, с экранированием `]]`) и
  `"name"` (PG) в ссылках на таблицы и квалифицированных ссылках на колонки
  (`FROM/JOIN/INTO/UPDATE/DELETE/CREATE/ALTER/CREATE INDEX/SELECT INTO`,
  алиасы и `alias.column`): имена нормализуются снятием скобок/кавычек,
  schema-сегменты не попадают в `sql_tables`, правила review видят
  нормализованные имена и работают с квотированной формой так же, как с
  неквотированной.
- **Review — общий разбор CTE-преамбулы**: сегментация операторов и `parse*`
  хелперы пропускают CTE-преамбулу (не разрывают оператор, распознают DML/курсор
  после `WITH`), а CTE-имена исключаются из таблиц в правилах
  (`tableExistsInMetadata`, `tableHintExists`, `tableHintIsRight`,
  `tableFullScan`, `forceOrder2Tbl`, `pTableSpid`, `foreignTablesUsing`,
  `viewUsageInServerCode`, `ansiInJoin`, `tooManyJoins` и др.).
- **Побочный фикс**: `INSERT INTO t WITH (hint) (cols) ...` — скобки хинта
  `WITH (...)` SHALL NOT приниматься за список колонок; список колонок
  извлекается и в многострочной форме (хинт и/или `(` списка на следующих
  строках), включая многострочные `INSERT` без хинта и с макро-хинтом. Группа
  скобок считается списком колонок по предшествующему токену (имя таблицы /
  `]` / макро-хинт / `)` хинта), а после ключевого слова `values` — кортежем
  значений (`with (rowlock) values (1, 2)` колонок не даёт,
  `with (rowlock) (A, B) values (1, 2)` даёт `A`, `B`).
- **Побочный фикс**: многострочный `#define NAME(args)\` (без пробела после
  `)` / без тела в строке заголовка) в SQL-парсере SHALL распознаваться, а
  continuation-строки — потребляться как тело макроса, а не парситься как SQL;
  значение define нормализуется к пустому. Оформляется как MODIFIED
  существующего требования main spec про `#define`.
- **PG-фрагменты**: review-правила остаются MSSQL-ориентированными; PG-код в
  dollar-quoted plpgsql-блоках по-прежнему маскируется до запуска правил
  (новое поведение review относится к MSSQL-веткам). SQL-парсер при этом
  применяет CTE-scope к обоим диалектам (синтаксис `WITH` совпадает), поэтому
  индекс чистится и для PG-файлов.

## Capabilities

### New Capabilities

(нет)

### Modified Capabilities

- `indexing/sql-parsing`: CTE-преамбула и CTE-scope при извлечении таблиц/колонок
  и фрагментов; квотированные идентификаторы таблиц и колонок
  `[name]`/`[schema].[name]`/`"name"`; разбор `INSERT ... WITH (hint) (cols)`
  (включая многострочный список); многострочный `#define NAME(args)\`
  (MODIFIED существующего требования «SQL `#define` и include-директивы внутри
  SQL»).
- `review/sql-preprocessing`: CTE-aware сегментация операторов и общий разбор
  CTE-преамбулы (не разрывать оператор с `WITH`, распознавать DML/курсор после
  преамбулы, отличать `WITH (hint)` / `WITH TIES` от CTE); общий разбор
  квотированных идентификаторов таблиц в текстовых парсерах review.
- `review/deploy-stoppers`: CTE-имена не считаются таблицами в
  `tableExistsInMetadata`, `tableHintExists`, `tableHintIsRight`,
  `tableFullScan`, `forceOrder2Tbl`, `pTableSpid`, `viewUsageInServerCode`,
  `ansiInJoin`, `insertRowLock`, `columnInsert`; операторы с CTE и
  квотированные ссылки на таблицы анализируются.
- `review/postgre-requirements`: правила, работающие по извлечённым фрагментам и
  строковым сканерам (`usageVarInSameSelect`, `varAssignInUpdate`,
  `modifyOutProc`, `tooManyJoins`, `statementsWithJoinsRequireAliases`,
  курсорные и типовые правила), распознают основной оператор после
  CTE-преамбулы и квотированные цели/алиасы.
- `review/fine-code`: правила `datatype` / `foreignTablesUsing` /
  `foreignPTablesUsing` не пропускают операторы с CTE-преамбулой, не считают
  CTE-имена таблицами и обрабатывают квотированные таблицы/колонки.

## Impact

- `internal/parser/sql/sql_parser.go` (+ тесты `sql_parser_test.go`) — CTE-scope,
  квотированные идентификаторы таблиц/колонок и общий нормализатор
  идентификаторов, `WITH (hint)` в INSERT, многострочный `#define`.
- `internal/review/review_parser.go`, `review_lookup.go`, `review_helpers.go`,
  `review_rules.go` — общий разбор CTE-преамбулы и квотированных
  идентификаторов таблиц в текстовых парсерах/сканерах, исключение CTE-имён из
  таблиц, CTE-aware разборы правил, `INSERT` с хинтом.
- Индекс (`sql_tables`, `sql_columns`) и все потребители `parsed.Tables`:
  CTE-имена исчезают из индекса и связанных отчётов покрытия; ранее
  пропущенные квотированные ссылки `[name]`/`[schema].[name]` появляются в
  индексе с нормализованными именами. Позиционный guard строк/комментариев на
  общем пути извлечения таблиц убирает ложные таблицы не только из
  квотированных, но и из неквотированных inline-комментариев/литералов в
  кодовых строках (`-- from tFake`, `'from tString'`). Побочные фиксы
  (многострочный `INSERT`/`WITH (hint)` и `#define NAME(args)\`) меняют индекс и
  в файлах без CTE — ожидаемо, с сопоставлением числа `sql_tables`/`sql_columns`
  до/после по корпусу FA.
- Тесты: unit-тесты парсера/review; проверка на реальных файлах FA
  (`TC01_RTM_RestBS_ByTermType.sql`, `patch_dml8_3_394.sql`, PG-файлы
  `fa-administrator`).
- Вне scope: вложенные CTE в подзапросах (PG), CTE внутри PL/pgSQL-функций в
  review (маскируются), идентификаторы в динамическом SQL внутри строковых
  литералов.
