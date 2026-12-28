## ADDED Requirements

### Requirement: CTE-преамбула и CTE-scope SQL-оператора

SQL-парсер SHALL распознавать CTE-преамбулу оператора в формах
`WITH name AS (...)`, `WITH name (col1, col2) AS (...)`, нескольких CTE через
запятую, `;WITH ...`, `WITH RECURSIVE ...` и с квотированными идентификаторами
(`"name"`, `[name]`) — как для имени CTE, так и для элементов списка колонок
CTE и идентификаторов внутри тела CTE; квадратные скобки/двойные кавычки
опциональны (форма `x ([Col1], [Col2]) AS (...)` равнозначна
`x (Col1, Col2) AS (...)`, нормализованное имя — без скобок). Также
поддерживается многострочная форма, где `(` тела CTE стоит на
следующей строке после `name AS`. CTE-scope SHALL быть межстрочным состоянием
текущего оператора и сбрасываться на `go`, новой процедуре/операторе и на
строке, оканчивающейся `;` при глубине скобок 0 (сброс только CTE-scope, без
изменения существующей сегментации фрагментов; внутристрочный `;` с двумя
операторами в одной строке — известное ограничение). Имена, объявленные в
CTE-преамбуле, SHALL NOT сохраняться в `sql_tables` и `sql_columns` как
таблицы/владельцы колонок; алиас, привязанный к CTE-имени, SHALL перекрывать
ранее зарегистрированную привязку того же алиаса к таблице, а колонки
`cte_alias.col` SHALL NOT записываться в `sql_columns`. Ссылки на реальные
таблицы внутри тел CTE и основного оператора после преамбулы SHALL
индексироваться как обычные ссылки с корректным контекстом; основной оператор
после преамбулы (`SELECT`, `INSERT`, `UPDATE`, `DELETE`, `MERGE`) SHALL
распознаваться как целевой оператор (включая контекст, цель DML, список колонок
и `SELECT ... INTO`), в том числе в однострочной форме
`;with c as (select ... from tSrc) select ... from c`. Текст query-фрагмента
SHALL сохранять CTE-преамбулу целиком (`with`/`;with` в начале текста).
Конструкции `WITH (hint)` (table hint) и `WITH TIES` SHALL NOT приниматься за
CTE-преамбулу.

#### Scenario: Имя CTE не попадает в таблицы

- **GIVEN** SQL-файл с `;with Expected as` / `(` на следующей строке / `select ... from pRpt_RTM_Liability2), DiscriminatingCases as` / `(` / `select ... from Expected e` / `) select ... from pRpt_F121_AccRelation ar join DiscriminatingCases e on ...`
- **WHEN** файл индексируется SQL-парсером
- **THEN** в `sql_tables` сохранены `pRpt_RTM_Liability2` и `pRpt_F121_AccRelation`
- **AND** `Expected` и `DiscriminatingCases` в `sql_tables` и `sql_columns` отсутствуют

#### Scenario: Многострочная форма `name AS` с `(` на следующей строке

- **GIVEN** SQL-файл с `with c as` на строке N и `(select ID from tSrc)` на строке N+1 и `select ID from c`
- **WHEN** файл индексируется
- **THEN** `c` распознана как CTE-имя и отсутствует в `sql_tables`
- **AND** `tSrc` сохранена в `sql_tables` с контекстом `select`

#### Scenario: CTE со списком колонок

- **GIVEN** SQL-файл с `with x (InterfaceFieldID, ObjectID, PKey) as (select ID, ParentID, 0 from tSrc) select InterfaceFieldID from x`
- **WHEN** файл индексируется
- **THEN** `x` распознана как CTE-имя и отсутствует в `sql_tables`/`sql_columns`
- **AND** список колонок CTE `(InterfaceFieldID, ObjectID, PKey)` не принят за список колонок таблицы или за тело CTE
- **AND** `tSrc` сохранена в `sql_tables` с контекстом `select`

#### Scenario: CTE со списком колонок в квадратных скобках

- **GIVEN** SQL-файл с `with x ([InterfaceFieldID], [ObjectID], [PKey]) as (select 49, [PayInstructID], [ResIntID0] from tPayInstruct where [Type] = 2) select [InterfaceFieldID] from x`
- **WHEN** файл индексируется
- **THEN** `x` распознана как CTE-имя и отсутствует в `sql_tables`/`sql_columns`
- **AND** список колонок в скобках `([InterfaceFieldID], [ObjectID], [PKey])` разобран и пропущен до `AS (`, а не принят за тело CTE или колонки таблицы
- **AND** `tPayInstruct` (неквотированная ссылка) сохранена в `sql_tables` с контекстом `select`

#### Scenario: CTE без списка колонок

- **GIVEN** SQL-файл с `with c as (select ID from tSrc) select ID from c`
- **WHEN** файл индексируется
- **THEN** `c` распознана как CTE-имя и отсутствует в `sql_tables`
- **AND** `tSrc` сохранена в `sql_tables` с контекстом `select`

#### Scenario: CTE в составе INSERT ... SELECT

- **GIVEN** SQL-файл с `with x ([InterfaceFieldID], [ObjectID], [PKey]) as (select 49, [PayInstructID], [ResIntID0] from [tPayInstruct] ...) insert into #key ... select ... from x where not exists (select 1 from [dbo].[tKey] k ...)`
- **WHEN** файл индексируется
- **THEN** `tPayInstruct` и `tKey` сохранены как таблицы с контекстами чтения (нормализованные имена без скобок)
- **AND** `x` НЕ сохранена как таблица
- **AND** `#key` сохранена с контекстом `insert`
- **AND** `dbo` НЕ сохранена как таблица

#### Scenario: CTE-преамбула UPDATE/DELETE

- **GIVEN** SQL-файл с `with c as (select ID from tSource) update tTarget set Col = 1 from tTarget t join c on c.ID = t.ID`
- **WHEN** файл индексируется
- **THEN** `tTarget` имеет контекст `update` и SET-колонка `Col` привязана к `tTarget`
- **AND** `tSource` сохранена как таблица
- **AND** `c` в `sql_tables` отсутствует

#### Scenario: WITH (hint) и WITH TIES не считаются CTE

- **GIVEN** SQL-файл со строками `select top 10 percent with ties Col from tA` и `from tB with (nolock)`
- **WHEN** файл индексируется
- **THEN** `tA` и `tB` сохранены как таблицы
- **AND** слова `ties` и `nolock` не интерпретируются как имена CTE

#### Scenario: WITH RECURSIVE и квотированное имя CTE

- **GIVEN** SQL-файл с `with "f" as (select ID from tSrc) select ID from "f"` и `with recursive r (n) as (select 1 union all select n + 1 from r where n < 5) select n from r`
- **WHEN** файл индексируется
- **THEN** `f` и `r` не присутствуют в `sql_tables`
- **AND** `tSrc` сохранена как таблица

#### Scenario: Однострочный `;with`

- **GIVEN** SQL-файл со строкой `;with c as (select ID from tSrc) select ID from c`
- **WHEN** файл индексируется
- **THEN** `tSrc` сохранена в `sql_tables` с контекстом `select`
- **AND** `c` в `sql_tables` отсутствует

#### Scenario: Перекрытие алиаса CTE-именем

- **GIVEN** SQL-файл с `with q as (select e.C2 from tOther e) select e.C1 from q e`
- **WHEN** файл индексируется
- **THEN** колонка `C2` привязана к `tOther` (алиас `e` в теле CTE)
- **AND** колонка `C1` из основного запроса НЕ привязана к `tOther` (алиас `e` перекрыт CTE-имением `q`)
- **AND** записи с владельцем `q` в `sql_columns` нет

#### Scenario: Цикл CTE ограничен оператором

- **GIVEN** SQL-файл, где в первом операторе объявлен CTE `c`, затем после `go` идёт `select ID from c`
- **WHEN** файл индексируется
- **THEN** `c` во втором операторе сохранена в `sql_tables` с контекстом `select`
- **AND** CTE-scope первого оператора на второй оператор не распространяется

#### Scenario: Фрагмент с CTE сохраняет преамбулу

- **GIVEN** SQL-файл с оператором `;with Expected as (...) select ... into #T from ...`
- **WHEN** файл индексируется
- **THEN** query-фрагмент начинается со строки с `with`/`;with`
- **AND** `QueryText` фрагмента содержит текст CTE-преамбулы

### Requirement: Разбор INSERT ... WITH (hint) (список колонок)

SQL-парсер SHALL распознавать список колонок `INSERT` после хинта таблицы,
включая многострочную форму, когда хинт и/или список колонок находятся на
отдельных строках (`insert into t with (hint)` ↵ `(Col1, Col2)` ↵ `select ...`).
В форме `insert into t with (hint) (Col1, Col2) ...` скобки хинта `WITH (...)`
SHALL NOT приниматься за список колонок, а колонки из следующей группы
`(Col1, Col2)` SHALL извлекаться с привязкой к целевой таблице. Признак списка
колонок SHALL определяться по предшествующему токену перед `(`: группа скобок
считается списком колонок, если перед ней стоит имя таблицы / `]` /
макро-хинт / `)` хинта `WITH (...)`, и SHALL NOT считаться списком колонок,
если перед ней стоит ключевое слово `values` (тогда это кортеж значений).
Многострочный список колонок `INSERT`
без хинта (`insert into t` ↵ `(Col1, Col2)` ↵ `select ...`) и с макро-хинтом
(`insert into t M_WITH_ROWLOCK` ↵ `(Col1, Col2)` ↵ ...) SHALL также извлекаться.

#### Scenario: INSERT с хинтом и списком колонок

- **GIVEN** SQL-файл с `insert into #key with (tablockx) (InterfaceFieldID, ObjectID, PKey) select ...`
- **WHEN** файл индексируется
- **THEN** в `sql_columns` для `#key` сохранены колонки `InterfaceFieldID`, `ObjectID`, `PKey`
- **AND** колонки `tablockx` нет

#### Scenario: Хинт на строке N, список колонок на N+1

- **GIVEN** SQL-файл со строками `insert into #key with (tablockx)` на строке N, `(InterfaceFieldID, ObjectID, PKey)` на строке N+1 и `select ...`
- **WHEN** файл индексируется
- **THEN** в `sql_columns` для `#key` сохранены колонки `InterfaceFieldID`, `ObjectID`, `PKey`
- **AND** колонки `tablockx` нет

#### Scenario: Многострочный INSERT без хинта

- **GIVEN** SQL-файл со строками `insert into tTarget` на строке N, `(Col1, Col2)` на строке N+1 и `select Col1, Col2 from tSource`
- **WHEN** файл индексируется
- **THEN** в `sql_columns` для `tTarget` сохранены колонки `Col1` и `Col2`

#### Scenario: INSERT с хинтом без списка колонок

- **GIVEN** SQL-файл с `insert into tTable with (rowlock) values (1, 2)`
- **WHEN** файл индексируется
- **THEN** для `tTable` не сохраняется ни одной колонки (ни `rowlock`, ни `1`, ни `2`)
- **AND** таблица `tTable` с контекстом `insert` сохранена

#### Scenario: INSERT с хинтом, списком колонок и VALUES

- **GIVEN** SQL-файл с `insert into tTable with (rowlock) (ColA, ColB) values (1, 2)`
- **WHEN** файл индексируется
- **THEN** в `sql_columns` для `tTable` сохранены колонки `ColA` и `ColB`
- **AND** колонки `rowlock`, `1`, `2` отсутствуют
- **AND** таблица `tTable` с контекстом `insert` сохранена

#### Scenario: Регресс — INSERT без хинта со списком колонок и VALUES

- **GIVEN** SQL-файл с `insert into tTable (ColA, ColB) values (1, 2)`
- **WHEN** файл индексируется
- **THEN** в `sql_columns` для `tTable` сохранены колонки `ColA` и `ColB`
- **AND** колонки `1`, `2` отсутствуют

### Requirement: Квотированные идентификаторы таблиц и колонок

SQL-парсер SHALL распознавать квотированные идентификаторы таблиц и колонок в
T-SQL-форме `[name]` (с экранированием `]]` → `]`) и PG-форме `"name"` (с
экранированием `""` → `"`) в ролях: имя таблицы в `FROM`, `JOIN`, `INTO`,
`UPDATE`, `DELETE`, `CREATE TABLE`, `ALTER TABLE`, `CREATE INDEX`, `SELECT ...
INTO`, цель `INSERT`/`UPDATE`, цель `UPDATE ... SET`, алиас таблицы и
квалифицированная ссылка `alias.column`/`table.column` (квотирован может быть
любой сегмент: `[tKey].[Col]`, `k.[Col]`, `[k].Col`). В нормализованное имя
таблицы/колонки скобки/кавычки MUST сниматься, экранирование — раскрываться;
для schema/db-квалифицированного имени (`[dbo].[tKey]`, `dbo.[tKey]`,
`[db].[dbo].[tKey]`) именем таблицы SHALL считаться последний сегмент, а
schema/db-сегменты SHALL NOT попадать в `sql_tables`. Квотированный
идентификатор SHALL NOT отбрасываться как SQL-ключевое слово (например,
`[Order]`, `[Select]` — легитимные имена таблиц/колонок). Ссылки внутри
строковых литералов и комментариев (включая `-- from [tFake]`, а также
неквотированные `-- from tFake`, `'from tString'`, `/* from tBlock */`)
SHALL NOT извлекаться; позиционный guard действует на общем пути извлечения
таблиц, поэтому поведение для неквотированных ссылок MUST оставаться неизменным
вне строковых литералов и комментариев. Квалификатор системной схемы
(`sys`, `information_schema`) MUST нормализоваться (снятие `[...]`/`"..."`
и раскрытие экранирования) до сравнения: `from [sys].[objects]` и
`from [information_schema].[tables]` SHALL NOT индексироваться (список
системных схем не расширяется). Алиас-карта и контексты таблиц MUST работать с
нормализованными именами, поэтому квалифицированные колонки квотированной
таблицы привязываются к её реальному имени.

#### Scenario: FROM с квотированной таблицей и schema-префиксом

- **GIVEN** SQL-файл с `select k.[ObjectID], k.[Name] from [dbo].[tKey] k where k.[ObjectID] = 1`
- **WHEN** файл индексируется
- **THEN** в `sql_tables` сохранена `tKey` с контекстом `select`
- **AND** имя `dbo` в `sql_tables` отсутствует
- **AND** колонки `ObjectID` и `Name` привязаны к `tKey` (алиас `k` разрешён)

#### Scenario: Квотированные JOIN/INSERT/UPDATE/DELETE

- **GIVEN** SQL-файл с `join [dbo].[tPayInstruct] [pi] on [pi].[ID] = [t].[PayInstructID]`, `insert into [dbo].[tTarget] ([Col]) values (1)`, `update [dbo].[tTarget] set [Col] = 1` и `delete from [dbo].[tTarget] where [ID] = 1`
- **WHEN** файл индексируется
- **THEN** сохранены таблицы `tPayInstruct` (context=select), `tTarget` (context=insert/update/delete) с нормализованными именами
- **AND** колонка `Col` привязана к `tTarget` в INSERT и UPDATE
- **AND** `dbo` в `sql_tables` отсутствует

#### Scenario: Квотированный идентификатор, совпадающий с ключевым словом

- **GIVEN** SQL-файл с `select [Order].[ID] from [Order] join [Select] on ...`
- **WHEN** файл индексируется
- **THEN** таблицы `Order` и `Select` сохранены в `sql_tables`
- **AND** они не отброшены проверкой SQL-ключевых слов

#### Scenario: Квотированные имена в строковых литералах и комментариях не извлекаются

- **GIVEN** SQL-файл с `-- from [tFake]`, строкой `select 'from [tString]' as TextValue` и реальным запросом `select ID from [tReal]`
- **WHEN** файл индексируется
- **THEN** в `sql_tables` сохранена только `tReal`
- **AND** `tFake` и `tString` в `sql_tables` отсутствуют

#### Scenario: Неквотированные имена в литералах и inline-комментариях не извлекаются

- **GIVEN** SQL-файл со строкой `select ID from tReal -- from tFake` и строкой `select 'from tString' as TextValue from tReal`
- **WHEN** файл индексируется
- **THEN** в `sql_tables` сохранены `tReal` (с дедупликацией), `tFake` и `tString` отсутствуют
- **AND** `tReal` сохранена с контекстом `select`

#### Scenario: Квотированная системная схема не индексируется

- **GIVEN** SQL-файл с `select object_id from [sys].[objects]` и `select table_name from [information_schema].[tables]`
- **WHEN** файл индексируется
- **THEN** `objects`, `tables`, `sys`, `information_schema` в `sql_tables` отсутствуют

#### Scenario: Регресс — неквотированные ссылки не изменились

- **GIVEN** SQL-файл с `left join dbo.tConfigParam c on ...` и `select ... into #Temp from tContract`
- **WHEN** файл индексируется
- **THEN** сохранены `tConfigParam` (context=select) и `#Temp`/`tContract` как прежде
- **AND** `dbo` в `sql_tables` отсутствует

## MODIFIED Requirements

### Requirement: SQL `#define` и include-директивы внутри SQL

Система SHALL извлекать SQL `#define`-макросы из SQL-файлов и сохранять их в `h_files_defines` через `BatchInsertHDefines` (переиспользование той же таблицы, что и для H-файлов). Include-директивы внутри SQL-файлов (`#include "..."` или аналогичные) обрабатываются и сохраняются через `saveIncludeDirective` в `include_directives` транзакционно вместе с другими сущностями файла (доработка «fix-include-directive-tx»). Define-ветки парсера SHALL потреблять continuation-строки многострочных макросов целиком: строки, следующие за `#define` и завершающиеся `\`, не попадают в основной цикл парсинга и не порождают процедур, таблиц, фрагментов и других сущностей. Это правило MUST применяться и к параметризованной форме `#define NAME(args)\`, где после `)` параметров нет пробела и/или тела в строке заголовка, а строка оканчивается `\`: такой define SHALL распознаваться, его continuation-строки SHALL потребляться как тело макроса до строки без `\`, а значение define SHALL нормализоваться к пустой строке (для форм `NAME(args)\` и `NAME(args) \`).

#### Scenario: SQL #define

- **GIVEN** SQL-файл с `#define MAX_ROWS 1000`
- **WHEN** выполняется индексация
- **THEN** define `MAX_ROWS` сохранён в `h_files_defines` со значением `1000`

#### Scenario: Include-директива в SQL — транзакционное сохранение

- **GIVEN** SQL-файл с include-директивой
- **WHEN** индексация файла завершается (или откатывается из-за ошибки парсинга)
- **THEN** include-директива сохраняется в `include_directives` только если файл сохранён целиком (атомарность с остальными сущностями файла)

#### Scenario: Многострочный #define потребляется целиком

- **GIVEN** SQL-файл с многострочным макросом `#define DIAG_PROCNAME \`, за которым следуют continuation-строки, оканчивающиеся на `\`, и тело содержит маркер `DCL_PROC_BEGIN(`
- **WHEN** файл парсится SQL-парсером
- **THEN** continuation-строки не попадают в основной цикл парсинга
- **AND** из тела макроса не извлекаются процедуры и query-фрагменты

#### Scenario: Многострочный макрос без тела в заголовке

- **GIVEN** SQL-файл с `#define M_CHECK_NEXTID(mTable, mKey)\`, за которым следуют continuation-строки с `select @ID = @MaxID + 1` и `from mTable ...`
- **WHEN** файл парсится SQL-парсером
- **THEN** define `M_CHECK_NEXTID` сохранён в `h_files_defines` с пустым значением
- **AND** continuation-строки не попадают в основной цикл парсинга: в `sql_tables` нет `mTable`, в `query_fragments` нет фрагментов из тела макроса

#### Scenario: Макрос с пробелом после параметров нормализует значение

- **GIVEN** SQL-файл с `#define M_Y(a) \` и continuation-строкой `select a`
- **WHEN** файл парсится SQL-парсером
- **THEN** define `M_Y` сохранён в `h_files_defines` с пустым значением (без `\`)
- **AND** continuation-строка не парсится как SQL

#### Scenario: Однострочный #define не затрагивается

- **GIVEN** SQL-файл с однострочными `#define` (без `\` в конце)
- **WHEN** файл парсится SQL-парсером
- **THEN** поведение не меняется: define извлекается, последующие строки парсятся как обычно
