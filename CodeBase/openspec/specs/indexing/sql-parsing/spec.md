# SQL Parsing

## Purpose

Парсинг SQL-файлов (.sql) и SQL-like файлов (.t01): извлечение процедур, таблиц, колонок, индексов, schema patches, query fragments и SQL statements с сохранением в БД.

## Requirements

### Requirement: Извлечение SQL-процедур

Система SHALL извлекать из SQL-файлов определения хранимых процедур (`CREATE PROCEDURE`, `CREATE PROC`) с их именем, телом, номерами строк и параметрами. Имя процедуры MAY быть квалифицировано schema-префиксом (`create procedure dbo.MyProc`): именем процедуры SHALL считаться последний сегмент dotted-имени, сам префикс SHALL NOT попадать в индекс как имя процедуры.

#### Scenario: Простая процедура

- **GIVEN** SQL-файл с `CREATE PROCEDURE MyProc AS BEGIN ... END`
- **WHEN** выполняется индексация файла
- **THEN** процедура `MyProc` сохранена в `sql_procedures` с указанием файла и строк
- **AND** тело процедуры сохранено целиком

#### Scenario: Процедура с параметрами

- **GIVEN** SQL-файл с `CREATE PROCEDURE MyProc @Param1 int, @Param2 varchar(50) AS ...`
- **WHEN** выполняется индексация файла
- **THEN** процедура сохранена с извлечёнными параметрами и их типами

#### Scenario: Процедура с schema-префиксом

- **GIVEN** SQL-файл с `CREATE PROCEDURE dbo.MyProc @Param1 int AS ...`
- **WHEN** выполняется индексация файла
- **THEN** процедура `MyProc` сохранена в `sql_procedures`
- **AND** процедуры с именем `dbo` нет

### Requirement: Границы SQL-процедур

SQL-парсер SHALL определять конец процедуры по маркерам завершения Diasoft `__END_PROCEDURE__(<имя>)` и `X_ANYMODE(<имя>)`; первым встреченным распознанным маркером, следующим за декларацией процедуры. Имя внутри скобок MAY быть отделено от скобок пробелами: формы `X_ANYMODE( Proc )` и `__END_PROCEDURE__( Proc )` SHALL распознаваться так же, как формы без пробелов. Декларация `create proc`/`create procedure <имя>`, встреченная при незакрытой предыдущей процедуре, SHALL трактоваться как начало новой процедуры: предыдущая процедура SHALL быть закрыта неявно строкой, предшествующей декларации (line_end = номер строки декларации − 1), включая расчёт хеша тела, и обе процедуры SHALL быть сохранены в индексе. Процедура без распознанного терминатора, остающаяся открытой до конца файла, SHALL закрываться по концу файла. Разделитель пакетов `go` SHALL NOT являться терминатором процедуры.

#### Scenario: Терминатор с пробелами внутри скобок

- **GIVEN** SQL-файл с процедурой `create proc P`, телом, разделителем `go` и завершающей строкой `X_ANYMODE( P )`
- **WHEN** файл индексируется
- **THEN** процедура `P` сохранена в `sql_procedures` с `line_end`, равным строке маркера `X_ANYMODE( P )`
- **AND** строки после маркера (например `grant execute`) не входят в тело процедуры

#### Scenario: Поглощение следующей процедуры исключено

- **GIVEN** мультипроцедурный файл: `create proc First` с единственным терминатором в «пробельной» форме `X_ANYMODE( First )`, затем `create proc Second` со своим заголовком-комментарием и терминатором `__END_PROCEDURE__(Second)` (кейс `fa-gaap/GAAP/SERVER/RuleDoc/MassDocumentInsert.SQL`)
- **WHEN** файл индексируется
- **THEN** сохранены обе процедуры `First` и `Second`
- **AND** `Second` имеет собственные параметры и `line_start` со строки своей декларации
- **AND** `line_end` процедуры `First` не включает тело и маркеры процедуры `Second`

#### Scenario: Неявное закрытие на следующей декларации

- **GIVEN** SQL-файл: `create proc First` без каких-либо маркеров завершения, далее `create proc Second` с корректным терминатором
- **WHEN** файл индексируется
- **THEN** обе процедуры сохранены в индексе
- **AND** `First` закрыта строкой, предшествующей декларации `Second` (`line_end` = `line_start(Second)` − 1)

#### Scenario: Регресс — парные макросы BEGIN/END

- **GIVEN** SQL-файл с `create proc P`, внутри тела `__BEGIN_PROCEDURE__(P)` … `__END_PROCEDURE__(P)` и последующей строкой `X_ANYMODE(P)`
- **WHEN** файл индексируется
- **THEN** процедура `P` закрывается на строке `__END_PROCEDURE__(P)` — первом распознанном терминаторе
- **AND** второй маркер `X_ANYMODE(P)` после закрытия не порождает дубликат процедуры

#### Scenario: Регресс — единственная процедура без терминаторов

- **GIVEN** SQL-файл с единственной `create proc P`, после которой нет ни одного маркера завершения
- **WHEN** файл индексируется
- **THEN** процедура `P` сохранена с `line_end` по последней строке файла (закрытие по концу файла)

#### Scenario: Регресс — разделитель go не закрывает процедуру

- **GIVEN** SQL-файл с процедурой `create proc P`, за телом которой идут разделитель `go` и код без маркеров завершения (например, `grant execute on P to public`)
- **WHEN** файл индексируется
- **THEN** процедура `P` закрывается по концу файла, а не по строке `go`

### Requirement: Извлечение SQL-таблиц и колонок

Система SHALL извлекать из SQL-файлов определения таблиц (`CREATE TABLE`) с колонками, их типами и nullability. Имя таблицы в `CREATE TABLE` MAY быть квалифицировано schema/db-префиксом (`dbo.tReplTables`, `MIDDLE..dcSubcontoConnect`) и модификатором создания (`UNLOGGED`, `TEMP`, `TEMPORARY`, `GLOBAL TEMPORARY`). Парсер SHALL распознавать такие формы: именем таблицы SHALL считаться последний непустой сегмент dotted-имени (без учета регистра), сам префикс SHALL NOT попадать в индекс как имя таблицы; модификаторы SHALL не мешать распознаванию. То же правило последнего сегмента SHALL применяться при извлечении ссылок на таблицы после DML-ключевых слов (`FROM`, `JOIN`, `INTO`, `UPDATE`, `INSERT INTO`, `DELETE`, `SELECT … INTO`): `left join dbo.tConfigParam` даёт ссылку на `tConfigParam`; а также к таблице UPDATE-SET-аккумулятора: `update dbo.tX set a = 1` привязывает SET-колонки к `tX`. Ссылки, квалифицированные системной схемой (`sys.*`, `information_schema.*` — каталоги SQL Server/PostgreSQL, не таблицы продукта), SHALL NOT извлекаться как ссылки на таблицы. Строка-продолжение списка FROM, начинающаяся с пары `x.y`, где `x` — зарегистрированный алиас таблицы, SHALL NOT давать ссылку на таблицу (продолжение условия ON/WHERE); если `x` не алиас, пара трактуется как `schema.table` и даёт ссылку на `y`.

Парсер SHALL корректно обрабатывать блочные комментарии `/* ... */`: строка, открывающая блочный комментарий (содержащая `/*` без `*/`), SHALL полностью пропуститься — она не должна сопоставляться с `createTableRe`, `selectIntoRe` или любым другим паттерном. Флаг `inCreateTableDefinition` SHALL НЕ устанавливаться для таблиц, упоминаемых внутри блочных комментариев.

Парсер SHALL распознавать `ELSE` как SQL-ключевое слово в `isKeyword`, чтобы строки `else` внутри CASE-выражений не обрабатывались как определения колонок.

При разборе `UPDATE`-статементов парсер SHALL НЕ включать режим продолжения списка таблиц после строки, начинающейся с `UPDATE`, и SHALL завершать этот режим на строках с префиксами `set ` и `values `. Идентификаторы левых частей `SET`-присваиваний SHALL НЕ попадать в `sql_tables` как имена таблиц.

Парсер SHALL игнорировать как кандидатов в имена таблиц идентификаторы хинт-макросов Diasoft с префиксом `M_` и `#M_` (например `M_FORCEORDER`, `M_KEEPPLAN`, `M_ISOLAT`, `M_NOLOCK_INDEX`, `M_UPDLOCK_INDEX`) — во всех контекстах извлечения таблиц (select, insert, update, delete).

Парсер SHALL НЕ сохранять в `sql_tables` идентификаторы макро-плейсхолдеров подстановки имени таблицы в шаблонах DDL — имена, начинающиеся с `##` (например `##M_TABNAME##`, `##_TABLENAME_##`, `##OUT_COMMIS_TABLE`).

Парсер SHALL извлекать колонки из `SET`-присваиваний `UPDATE`-статемента — в том числе когда `UPDATE`, `SET` и присваивания расположены на разных строках — и сохранять их в `sql_columns` с привязкой к таблице `UPDATE`-статемента.

#### Scenario: Создание таблицы

- **GIVEN** SQL-файл с `CREATE TABLE tContract (ID int NOT NULL, Name varchar(100) NULL)`
- **WHEN** выполняется индексация файла
- **THEN** таблица `tContract` сохранена в `sql_tables`
- **AND** колонки `ID` (int, NOT NULL) и `Name` (varchar(100), NULL) сохранены в `sql_columns`

#### Scenario: CREATE TABLE с schema-префиксом

- **GIVEN** SQL-файл со строкой `create table dbo.tReplTables (Tbl varchar(30) NOT NULL)`
- **WHEN** выполняется индексация файла
- **THEN** в `sql_tables` сохранена таблица `tReplTables` с context=`create`
- **AND** имя `dbo` НЕ сохранено как таблица

#### Scenario: CREATE TABLE с формой db..table

- **GIVEN** SQL-файл со строкой `create table MIDDLE..dcSubcontoConnect (ID DSIDENTIFIER)`
- **WHEN** выполняется индексация файла
- **THEN** в `sql_tables` сохранена таблица `dcSubcontoConnect` с context=`create`
- **AND** имя `MIDDLE` НЕ сохранено как таблица

#### Scenario: CREATE UNLOGGED TABLE

- **GIVEN** SQL-файл со строкой `CREATE UNLOGGED TABLE pAPI_ExpProperty_Type (spid DSSPID)`
- **WHEN** выполняется индексация файла
- **THEN** в `sql_tables` сохранена таблица `pAPI_ExpProperty_Type` с context=`create`

#### Scenario: Колонки таблицы с префиксом привязаны к реальному имени

- **GIVEN** SQL-файл с `create table dbo.pSeed (SPID DSIDENTIFIER, Type char(25))` и продолжением списка колонок на следующих строках
- **WHEN** выполняется индексация файла
- **THEN** определения колонок сохранены в `sql_column_definitions` с `table_name = pSeed`
- **AND** записей с `table_name = dbo` нет

#### Scenario: Ссылка FROM/JOIN с schema-префиксом

- **GIVEN** SQL-файл со стейтментом `left join dbo.tConfigParam c on ...`
- **WHEN** выполняется индексация файла
- **THEN** в `sql_tables` сохранена ссылка на `tConfigParam` (context select)
- **AND** имя `dbo` НЕ сохранено как таблица

#### Scenario: Ссылка на системный каталог sys.* не извлекается

- **GIVEN** SQL-файл со стейтментом `from sys.indexes ind inner join sys.tables t ...`
- **WHEN** выполняется индексация файла
- **THEN** ссылок на `indexes` и `tables` в `sql_tables` нет (системные каталоги не индексируются)
- **AND** ссылка на таблицу продукта с префиксом `dbo.` из того же стейтмента извлекается

#### Scenario: Продолжение условия alias.column не является таблицей

- **GIVEN** SQL-файл с многострочным UPDATE-стейтментом `... inner join pContractCredit c ...` и строкой-продолжением условия `c.InterfaceObjectID not in (…)`
- **WHEN** выполняется индексация файла
- **THEN** `InterfaceObjectID` НЕ сохранена в `sql_tables` (квалификатор `c` — зарегистрированный алиас)
- **AND** строка-продолжение `dbo.tConfigParam c,` списка FROM даёт ссылку на `tConfigParam`

#### Scenario: UPDATE с schema-префиксом — SET-колонки на реальном имени

- **GIVEN** SQL-файл со стейтментом `update dbo.tX set a = 1, b = 2`
- **WHEN** выполняется индексация файла
- **THEN** SET-колонки `a` и `b` сохранены в `sql_columns` с привязкой к таблице `tX`
- **AND** записей с `table_name = dbo` нет

#### Scenario: CREATE TABLE внутри блочного комментария

- **GIVEN** SQL-файл со строкой `/* create table tConsRuleAccSync` (открытие блочного комментария), за которым следует закрывающий `*/`, а затем `SELECT ... INTO tConsRuleAccSync`
- **WHEN** выполняется индексация файла
- **THEN** таблица `tConsRuleAccSync` НЕ добавляется как `create_table` из закомментированного блока
- **AND** флаг `inCreateTableDefinition` НЕ остаётся активным после закомментированного блока
- **AND** колонки SELECT-проекции парсятся с `definition_kind = select_into`, а не `create_table`

#### Scenario: ELSE внутри CASE-выражения

- **GIVEN** SQL-файл с CASE-выражением, содержащим строку `else ""` как ветку CASE
- **WHEN** выполняется индексация файла
- **THEN** `else` НЕ извлекается как columnName (определение колонки)
- **AND** `isKeyword("else")` возвращает `true`

#### Scenario: Многострочный UPDATE SET — колонки не становятся таблицами

- **GIVEN** SQL-файл с многострочным стейтментом: строка `update pCreditDocument`, далее строки `set OperationType = f.Condition,` и `TemplateSysName = f.UserTag`, далее `from pCreditDocument inner join pAPI_FO_Template ...` и `where ...`
- **WHEN** выполняется индексация файла
- **THEN** в `sql_tables` сохранены `pCreditDocument` (context=update) и `pAPI_FO_Template` (из `JOIN`)
- **AND** `TemplateSysName` и `OperationType` НЕ сохранены в `sql_tables`

#### Scenario: UPDATE и SET в одной строке

- **GIVEN** SQL-файл со строкой `update t set a = 1,` и следующей строкой `b = 2`
- **WHEN** выполняется индексация файла
- **THEN** в `sql_tables` сохранена только таблица `t`
- **AND** идентификаторы `a` и `b` НЕ сохранены в `sql_tables`

#### Scenario: Хинт-макрос после списка JOIN

- **GIVEN** SQL-файл со стейтментом `UPDATE t ... INNER JOIN x ...`, где между последним `JOIN` и концом стейтмента нет `WHERE`, за которым следует отдельная строка `M_FORCEORDER` (или `#M_FORCEORDER`)
- **WHEN** выполняется индексация файла
- **THEN** идентификатор хинт-макроса НЕ сохранён в `sql_tables`

#### Scenario: Хинт-макрос в SELECT

- **GIVEN** SQL-файл со стейтментом `SELECT ... FROM t ...`, за которым следует отдельная строка `M_ISOLAT(2)` (или `#M_ISOLAT(...)`)
- **WHEN** выполняется индексация файла
- **THEN** идентификатор `M_ISOLAT` НЕ сохранён в `sql_tables`
- **AND** таблицы из `FROM`/`JOIN` сохранены как прежде

#### Scenario: Макро-плейсхолдер в шаблоне DDL

- **GIVEN** SQL-файл со строкой `create table ##M_TABNAME## (ID int NULL)` (имя таблицы — плейсхолдер макроподстановки)
- **WHEN** выполняется индексация файла
- **THEN** `##M_TABNAME##` НЕ сохранена в `sql_tables`
- **AND** колонки такого шаблона (`ID`) не привязаны к фиктивной таблице

#### Scenario: Локальная временная таблица сохраняется

- **GIVEN** SQL-файл с `SELECT Col1, Col2 INTO #Temp FROM tContract`
- **WHEN** выполняется индексация файла
- **THEN** таблица `#Temp` сохранена в `sql_tables` с `is_temporary = true` (одно `#` — временная таблица, фильтр `##`-плейсхолдеров её не задевает)

#### Scenario: Колонки многострочного SET сохраняются в sql_columns

- **GIVEN** SQL-файл с многострочным стейтментом `UPDATE t SET a = 1,` и `b = 2 FROM ...` (присваивания на разных строках)
- **WHEN** выполняется индексация файла
- **THEN** колонки `a` и `b` сохранены в `sql_columns` с привязкой к таблице `t`

#### Scenario: Регресс — список FROM через запятую

- **GIVEN** SQL-файл со строкой `FROM t1,` и продолжением `t2,` / `t3` на следующих строках
- **WHEN** выполняется индексация файла
- **THEN** все три таблицы `t1`, `t2`, `t3` извлечены в `sql_tables`

#### Scenario: Регресс — INSERT INTO с VALUES на следующей строке

- **GIVEN** SQL-файл со строкой `INSERT INTO t (a, b)` и следующей строкой `VALUES (@a, @b)`
- **WHEN** выполняется индексация файла
- **THEN** в `sql_tables` сохранена только таблица `t`
- **AND** `VALUES` и элементы списка значений НЕ сохранены как таблицы

### Requirement: Schema patches

Система SHALL индексировать schema patches для обычных SQL-таблиц из Consumer patch-файлов: `ALTER TABLE ... ADD`, `M_ADD_FIELD`, `CREATE INDEX`, `M_CRT_INDEX`, с сохранением в `sql_column_definitions` и `sql_index_definitions`. Имя таблицы в `ALTER TABLE <таблица>` и `CREATE INDEX ... ON <таблица>` MAY быть квалифицировано schema/db-префиксом (`alter table dbo.tContract`, `create index ... on MIDDLE..dcSubcontoConnect`): именем SHALL считаться последний сегмент dotted-имени. Определение в `ALTER TABLE ... ADD` SHALL записываться как колонка только если начинается с имени колонки; constraint-определения — определение, начинающееся с ключевого слова `CONSTRAINT`, `PRIMARY KEY`, `FOREIGN KEY`, `UNIQUE`, `CHECK` или `DEFAULT` (без учёта регистра) — SHALL NOT записываться в `sql_column_definitions` (это не колонка). Ведущее слово `COLUMN` (PostgreSQL-форма `ADD COLUMN x int`) SHALL срезаться перед разбором: определение трактуется как колонка.

#### Scenario: ALTER TABLE ADD

- **GIVEN** SQL-файл с `ALTER TABLE tContract ADD NewColumn numeric(15,2) NULL`
- **WHEN** выполняется индексация файла
- **THEN** колонка `NewColumn` сохранена в `sql_column_definitions` с `definition_kind = alter_add`

#### Scenario: ALTER TABLE с schema-префиксом

- **GIVEN** SQL-файл с `ALTER TABLE dbo.tContract ADD NewColumn numeric(15,2) NULL`
- **WHEN** выполняется индексация файла
- **THEN** колонка `NewColumn` сохранена в `sql_column_definitions` с `table_name = tContract` и `definition_kind = alter_add`

#### Scenario: ALTER TABLE ADD CONSTRAINT не записывается как колонка

- **GIVEN** SQL-файл с `ALTER TABLE pAPI_ExpProperty_Type ADD CONSTRAINT XPK UNIQUE (SPID, ExpPropertyType) DEFERRABLE`
- **WHEN** выполняется индексация файла
- **THEN** запись с `column_name = CONSTRAINT` НЕ сохранена в `sql_column_definitions`

#### Scenario: ALTER TABLE ADD PRIMARY KEY без слова CONSTRAINT не записывается

- **GIVEN** SQL-файл с `ALTER TABLE tContract ADD PRIMARY KEY (ContractID)`
- **WHEN** выполняется индексация файла
- **THEN** запись с `column_name = PRIMARY` НЕ сохранена в `sql_column_definitions`

#### Scenario: ALTER TABLE ADD COLUMN — колонка сохраняется

- **GIVEN** SQL-файл с `ALTER TABLE tContract ADD COLUMN NewCol int NULL`
- **WHEN** выполняется индексация файла
- **THEN** колонка `NewCol` сохранена в `sql_column_definitions` с `definition_kind = alter_add`
- **AND** записи с `column_name = COLUMN` нет

#### Scenario: CREATE INDEX на таблицу с префиксом

- **GIVEN** SQL-файл с `CREATE INDEX IX_Conn ON MIDDLE..dcSubcontoConnect(F1)`
- **WHEN** выполняется индексация файла
- **THEN** индекс `IX_Conn` сохранён в `sql_index_definitions` с `table_name = dcSubcontoConnect`

#### Scenario: M_ADD_FIELD макрос

- **GIVEN** SQL-файл с `M_ADD_FIELD('tContract', 'Status int NULL')`
- **WHEN** выполняется индексация файла
- **THEN** колонка `Status` сохранена в `sql_column_definitions` с `definition_kind = macro_add_field`

#### Scenario: CREATE INDEX

- **GIVEN** SQL-файл с `CREATE INDEX IX_Contract ON tContract(Name)`
- **WHEN** выполняется индексация файла
- **THEN** индекс `IX_Contract` сохранён в `sql_index_definitions` с полями в `sql_index_definition_fields`

### Requirement: Query fragments

Система SHALL извлекать SQL-фрагменты (query fragments) из тел процедур и скриптов, включая отдельные SQL statements, и сохранять их в `query_fragments` с полнотекстовым поиском через GIN-индекс `pg_trgm`.

#### Scenario: Поиск фрагмента по тексту

- **GIVEN** проиндексированная процедура, содержащая `SELECT * FROM tContract WHERE ID = @ID`
- **WHEN** выполняется `query sql-fragment --text "from tContract"`
- **THEN** фрагмент найден по триграммному поиску
- **AND** результат содержит имя процедуры, файл и строку

### Requirement: Извлечение вызовов процедур

Система SHALL извлекать вызовы хранимых процедур (`EXEC`, `EXECUTE`) из тел процедур и query fragments для построения графа вызовов.

#### Scenario: Вызов процедуры

- **GIVEN** процедура `ProcA`, содержащая `EXEC ProcB @Param = 1`
- **WHEN** выполняется индексация
- **THEN** в графе связей создана relation `calls_procedure` от `ProcA` к `ProcB`

### Requirement: SELECT INTO — вывод типов колонок

Система SHALL для определений колонок с `definition_kind = select_into` разрешать тип данных через lookup из БД: сопоставлять проекцию SELECT с выходными колонками, разрешать алиасы таблиц, запрашивать тип исходной колонки через `FindLatestSQLColumnDefinitionType` и заменять `DSUNKNOWN` найденным типом.

#### Scenario: SELECT INTO с DSUNKNOWN

- **GIVEN** SQL-файл с `SELECT Col1, Col2 INTO #Temp FROM tContract` и определениями колонок `#Temp.Col1` с типом `DSUNKNOWN`
- **WHEN** выполняется индексация и `enrichSelectIntoDataTypes`
- **THEN** тип `DSUNKNOWN` заменён на фактический тип колонки `Col1` из `tContract` (например `int`)

#### Scenario: SELECT INTO с алиасом таблицы

- **GIVEN** SQL-файл с `SELECT t.Col1 INTO #Temp FROM tContract t` и определением колонки с `DSUNKNOWN`
- **WHEN** выполняется `enrichSelectIntoDataTypes`
- **THEN** алиас `t` разрешён к `tContract` и тип колонки `Col1` получен из `tContract`

#### Scenario: SELECT INTO с явным типом — без замены

- **GIVEN** SQL-файл с `SELECT CAST(Col1 AS int) INTO #Temp FROM tContract` и определением колонки с типом `int`
- **WHEN** выполняется `enrichSelectIntoDataTypes`
- **THEN** тип не заменяется (только `DSUNKNOWN` подлежит разрешению)

### Requirement: SELECT INTO — извлечение имён колонок

Система SHALL извлекать имена колонок из проекции `SELECT ... INTO` путём разделения проекции по запятым верхнего уровня. Функция `splitSQLByTopLevelComma` SHALL удалять `--` комментарии из текста перед разделением по запятым, чтобы запятые внутри комментариев не создавали лишние сегменты.

#### Scenario: SELECT INTO с запятой в -- комментарии

- **GIVEN** SQL-файл с `SELECT tal.NodeID, --- Идентификатор Узла или Идентификатор счёта, общего для ФО` (запятая внутри `--` комментария)
- **WHEN** выполняется `splitSQLByTopLevelComma` для проекции
- **THEN** `--` комментарий удалён перед разделением
- **AND** запятая внутри комментария НЕ создаёт лишний сегмент
- **AND** `tal.NodeID` извлечён как одно имя колонки

#### Scenario: SELECT INTO с многострочным CASE и алиасами

- **GIVEN** SQL-файл с `SELECT ... CASE rn.ResourceType WHEN 0 THEN ... WHEN 1 THEN ... ELSE "" END as NodeNumber, tal.FundID as CurrencyID ... INTO tConsRuleAccSync`
- **WHEN** выполняется индексация файла
- **THEN** `NodeNumber` извлечён как имя колонки (из алиаса `as NodeNumber`)
- **AND** `CurrencyID` извлечён как имя колонки (из алиаса `as CurrencyID`)
- **AND** фрагменты CASE-выражения (`trim(rn.Brief)),`, `else`, `replicate(...)`) НЕ извлекаются как имена колонок

### Requirement: Извлечение return-кодов из SQL

Система SHALL извлекать из SQL-файлов return-коды через `internal/parser/retcode`: вызовы `ReturnCode_Insert`, макросы `_ADD_RETCODE_*` и `__Notification_Save`, и сохранять их в `ds_return_codes` для последующего разрешения `LOC_RETCODE_*` констант в постобработке (см. `relations-postprocessing`).

#### Scenario: ReturnCode_Insert

- **GIVEN** SQL-файл с `ReturnCode_Insert(1001, 'MyProc', 'Not found', 5)`
- **WHEN** выполняется индексация файла
- **THEN** запись сохранена в `ds_return_codes` с `ret_code = 1001`, `proc_name = 'MyProc'`, сообщением и `module_id`

#### Scenario: Макрос _ADD_RETCODE_*

- **GIVEN** SQL-файл с `_ADD_RETCODE_ERROR('MyProc', 'Bad input')`
- **WHEN** выполняется индексация
- **THEN** return-code извлечён через макрос и сохранён в `ds_return_codes`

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

### Requirement: Извлечение header-описаний SQL-процедур

SQL-парсер SHALL извлекать описание процедуры: первый блок-комментарий
`/* ... */`, встреченный в окне между строкой декларации процедуры и первой
кодовой строкой тела. Окно открывается на декларации любого из трёх стилей —
`DCL_PROC_BEGIN(Name)`, `create proc|procedure Name`, `API_CREATE_PROC(Name)` —
и не закрывается параметрами сигнатуры и ключевым словом `as`. Извлечённый
текст SHALL очищаться: удаляется первая строка, если она является именем файла
(`Name.sql`/`Name.h`), удаляются декоративные линии из символов `-` и `=`;
текст обрезается до 8 КБ с конца. Если блок-комментарий в окне отсутствует,
описание SHALL быть пустой строкой. Комментарии, начинающиеся с `--`, описанием
не считаются. Окно принадлежит только своей процедуре: комментарий-разделитель
между процедурами и хвост незарегистрированной декларации в чужое описание
не утекают.

#### Scenario: Типовой header после as

- **GIVEN** SQL-файл с процедурой `DCL_PROC_BEGIN(P)`, параметрами, `as`
  и блок-комментарием с описанием до тела
- **WHEN** файл парсится
- **THEN** процедура `P` имеет непустое описание с текстом комментария

#### Scenario: API-стиль без as

- **GIVEN** SQL-файл с `API_CREATE_PROC(API_X)`, за которым следует
  блок-комментарий, затем `__BEGIN_PROCEDURE__(API_X)`
- **WHEN** файл парсится
- **THEN** процедура `API_X` имеет описание из блок-комментария

#### Scenario: Очистка имени файла и декоративных линий

- **GIVEN** блок-комментарий, первая строка которого `OldSource.sql`,
  ограниченный линиями из символов `-`
- **WHEN** описание извлекается
- **THEN** строка `OldSource.sql` и декоративные линии в описании отсутствуют

#### Scenario: Описание отсутствует

- **GIVEN** SQL-файл с процедурой без блок-комментария между декларацией и телом
- **WHEN** файл парсится
- **THEN** описание процедуры равно пустой строке

#### Scenario: Обрезка по лимиту

- **GIVEN** блок-комментарий длиннее 8 КБ
- **WHEN** описание извлекается
- **THEN** длина описания не превышает 8 КБ

#### Scenario: Межпроцедурная утечка

- **GIVEN** скрипт с двумя процедурами, между которыми комментарий-разделитель
- **WHEN** файл парсится
- **THEN** разделитель не становится описанием второй процедуры

### Requirement: Извлечение реестра таблиц продукта

Система SHALL извлекать из SQL-файлов регистрации таблиц продукта — вызовы макроса `__REG_TABLE_NAME__(<имя таблицы>)` (имя MAY быть заключено в квадратные скобки: `__REG_TABLE_NAME__([tPoolAccountLimitTable])`; реестр `DB/ProductTable.sql`: перечень таблиц, принадлежащих продукту, под маркером `__MASS_DELETE_TABLE_NAME__`) — и сохранять их в таблицу индекса `reg_table_name` с привязкой к файлу и строке вызова. Маркер `__MASS_DELETE_TABLE_NAME__` сам по себе SHALL NOT порождать записей. При переиндексации файла записи реестра этого файла SHALL обновляться атомарно: после индексации в `reg_table_name` присутствуют в точности регистрации текущего содержимого файла, регистрации удалённых строк исчезают.

#### Scenario: Реестр ProductTable.sql

- **GIVEN** SQL-файл `ProductTable.sql` с блоком `__MASS_DELETE_TABLE_NAME__` и строками `__REG_TABLE_NAME__(hDocument)` и `__REG_TABLE_NAME__(tKey)`
- **WHEN** выполняется индексация файла
- **THEN** в `reg_table_name` сохранены имена `hDocument` и `tKey` с file_id и line_number соответствующих строк
- **AND** запись для `__MASS_DELETE_TABLE_NAME__` отсутствует

#### Scenario: Скобочное имя регистрации

- **GIVEN** SQL-файл `ProductTable.sql` со строкой `__REG_TABLE_NAME__([tPoolAccountLimitTable])`
- **WHEN** выполняется индексация файла
- **THEN** в `reg_table_name` сохранено имя `tPoolAccountLimitTable` (без квадратных скобок)

#### Scenario: Переиндексация изменённого реестра

- **GIVEN** проиндексированный `ProductTable.sql` с регистрациями `hDocument` и `tKey`, файл изменён: `tKey` удалён, добавлен `tNovosibNumbers`
- **WHEN** файл переиндексируется
- **THEN** в `reg_table_name` для этого файла присутствуют `hDocument` и `tNovosibNumbers`
- **AND** регистрация `tKey` для этого файла отсутствует (дублей от старого содержимого нет)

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

## Related code

- `internal/parser/sql/sql_parser.go` — `Parse`, извлечение процедур, таблиц, колонок, query fragments
- `internal/parser/retcode/retcode.go` — `ReturnCode_Insert`, `_ADD_RETCODE_*`, `__Notification_Save`, `HasReturnCodes`, `Parse` (retcode-прескрининг)
- `internal/indexer/indexer_sql_pas.go` — `parseSQLFile`, `parseSQLLikeFile`, `enrichSelectIntoDataTypes`, batch insert, `BatchInsertHDefines`, `saveIncludeDirective`, retcode extraction
- `internal/store/db_insert_sql.go` — `BatchInsertSQLProcedures`, `BatchInsertSQLTables`, `BatchInsertSQLColumns`, `BatchInsertRegTables`
- `internal/store/db_lookup_sql.go` — lookup для SQL entities, `FindLatestSQLColumnDefinitionType`
- `internal/indexer/indexer_postprocess_fragments.go` — извлечение query fragments

## Notes

- SQL-файлы читаются в кодировке CP866
- Schema patches индексируются отдельно от CREATE TABLE — в `sql_column_definitions` с полем `definition_kind`
- Query fragments используются для полнотекстового поиска и построения графа связей
- SQL `#define` сохраняются в `h_files_defines` (общая таблица с H-файлами) — это позволяет использовать `query symbol --type define` единообразно
- Include-директивы внутри SQL сохраняются транзакционно с другими сущностями файла (атомарность через `WithBatchTxCtx`, доработка «fix-include-directive-tx»)
- Реестр таблиц продукта (`__REG_TABLE_NAME__` из `DB/ProductTable.sql`) хранится в `reg_table_name` и служит свидетельством существования таблицы в review (см. `review/deploy-stoppers`, «Существование таблицы в метаданных»); регистрации не попадают в контексты DML и `tables_referenced` фрагментов
