## ADDED Requirements

### Requirement: CTE-aware сегментация SQL-операторов review

Система SHALL распознавать CTE-преамбулу (`[;] WITH [RECURSIVE] name [(cols)] AS (query) [, ...]`)
внутри раскрытого содержимого до запуска правил и сегментировать оператор
вместе с его CTE-преамбулой: разбиение на операторы SHALL NOT отрывать
CTE-преамбулу от основного оператора (`SELECT`/`INSERT`/`UPDATE`/`DELETE`/`MERGE`),
а строковые сканеры начала оператора SHALL считать `WITH` началом оператора
(только в форме CTE, отличимой от table hint `WITH (...)` и модификатора
`WITH TIES`). Разбор операторов для правил (`UPDATE ... SET`, `INSERT ... SELECT`,
`SELECT @var = ...`, `SELECT`-источник курсора) SHALL пропускать CTE-преамбулу и
распознавать основной оператор после неё. Имена CTE, объявленные в пределах
оператора, SHALL быть доступны правилам как CTE-имена (не таблицы).

#### Scenario: CTE-оператор не разрывается на части

- **GIVEN** SQL-файл с многострочным оператором `;with Expected as (select ... from tA), DiscriminatingCases as (select ... from Expected e) select ... from tB ar join DiscriminatingCases e on ... into #T`
- **WHEN** review сегментирует содержимое
- **THEN** оператор с CTE анализируется как один оператор начиная со строки `with`/`;with`
- **AND** `Expected` и `DiscriminatingCases` классифицируются как CTE-имена

#### Scenario: Основной DML после CTE распознаётся

- **GIVEN** SQL-файл с оператором `with c as (select ID from tSource) update tTarget set Col = c.ID from tTarget t join c on c.ID = t.ID`
- **WHEN** выполняются правила review
- **THEN** `update tTarget set ...` распознан как целевой UPDATE (цель, SET-присваивания)
- **AND** CTE-имя `c` не считается таблицей

#### Scenario: Курсор по запросу с CTE

- **GIVEN** SQL-файл с `declare MyCur cursor for with c as (select ID, Amount from tX) select ID, Amount from c`
- **WHEN** разбираются декларации курсоров
- **THEN** выражения SELECT курсора извлечены (`ID`, `Amount`)
- **AND** `c` не считается таблицей FROM курсора

#### Scenario: WITH (hint) и WITH TIES не открывают CTE

- **GIVEN** SQL-файл с `select top 5 with ties Col from tA` и `from tB with (rowlock)`
- **WHEN** сегментируются операторы
- **THEN** `ties` и `rowlock` не распознаются как CTE-имена
- **AND** разбиение операторов такое же, как без CTE-правил

### Requirement: Квотированные идентификаторы таблиц в разборе review

Текстовые парсеры и извлекатели review (разбор FROM/JOIN, алиасов, целей
`INSERT/UPDATE/DELETE`, квалифицированных ссылок `alias.column`, `parse*`-хелперы
правил и курсорные/алиасные карты) SHALL распознавать квотированные
идентификаторы `[name]` (T-SQL, экранирование `]]`) и `"name"` (PG, экранирование
`""`) наравне с неквотированными. Нормализованное имя MUST получаться снятием
скобок/кавычек и раскрытием экранирования; schema/db-сегменты
(`[dbo].[tKey]`, `[db].[dbo].[tKey]`) MUST NOT считаться таблицами — таблицей
считается последний сегмент. Квотированный идентификатор MUST NOT отбрасываться
как SQL-ключевое слово; хинты (`M_*_INDEX`, `WITH (...)`), алиасы (`FROM
[table] [alias]` / `FROM [table] AS [alias]`) и `table.column`-ссылки (включая
`[alias].[col]`) MUST разбираться и нормализоваться, а ссылки внутри строковых
литералов и комментариев — игнорироваться. Правила, получающие таблицы из
результата SQL-парсера, работают с уже нормализованными именами; текстовые
сканеры правил используют тот же разбор идентификаторов.

#### Scenario: FROM с квотированной таблицей, алиасом и хинтом

- **GIVEN** SQL-файл с `from [dbo].[tPayInstruct] pi M_NOLOCK_INDEX(XIE4tPayInstruct) where pi.[Type] = 2`
- **WHEN** оператор разбирается текстовыми парсерами review
- **THEN** таблица определена как `tPayInstruct` (без `dbo`), алиас `pi` привязан к `tPayInstruct`
- **AND** хинт `M_NOLOCK_INDEX` и индекс `XIE4tPayInstruct` распознаны
- **AND** условие `pi.[Type] = 2` распознано как фильтр по алиасу `pi`

#### Scenario: Квалифицированная ссылка с квотированными сегментами

- **GIVEN** SQL-файл с `select k.[ObjectID] from [dbo].[tKey] k where k.[ObjectID] = x.[ObjectID]`
- **WHEN** извлекаются ссылки на колонки/алиасы
- **THEN** `k.[ObjectID]` нормализована в `k.ObjectID`
- **AND** `[ObjectID]` распознана как колонка, а не как имя таблицы

#### Scenario: Квотированные имена в литералах и комментариях игнорируются

- **GIVEN** SQL-файл с `-- from [tFake]`, `select 'from [tString]'` и реальным `from [tReal]`
- **WHEN** выполняется разбор таблиц
- **THEN** извлечена только таблица `tReal`
- **AND** `tFake` и `tString` не считаются таблицами

### Requirement: PG plpgsql-блоки по-прежнему маскируются

Маскирование dollar-quoted plpgsql-областей SHALL выполняться до сегментации
операторов и распознавания CTE, как и до изменения; CTE внутри
замаскированных PL/pgSQL-блоков SHALL NOT влиять на findings review.

#### Scenario: PG-функция с CTE в теле

- **GIVEN** SQL-файл с `create or replace function f() returns void language plpgsql as $$ begin with c as (select ...) insert into t ...; end $$;`
- **WHEN** выполняется review
- **THEN** содержимое тела функции по-прежнему маскируется
- **AND** findings из строк тела функции не формируются
