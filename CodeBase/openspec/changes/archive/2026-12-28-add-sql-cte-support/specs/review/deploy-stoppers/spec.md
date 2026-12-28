## ADDED Requirements

### Requirement: CTE-имена не считаются таблицами в deploy-stopper правилах

Правила review, проверяющие таблицы (`tableExistsInMetadata`,
`viewUsageInServerCode`, `pTableSpid`, `tableHintExists`,
`tableHintIsRight`, `tableFullScan`, `forceOrder2Tbl`), SHALL исключать из
проверяемых таблиц имена CTE, объявленные в пределах анализируемого оператора.
Правило `tableExistsInMetadata` SHALL NOT формировать finding для CTE-имени.
Правила хинтов и полного сканирования SHALL NOT требовать хинт для CTE-имени и
SHALL NOT формировать по нему finding. Скан операторов этих правил SHALL
распознавать оператор, начинающийся с `WITH ... AS (...)` (CTE-преамбула не
отрывается от основного оператора).

#### Scenario: CTE-имя без таблицы в метаданных

- **GIVEN** SQL-файл с `;with Expected as (select ... from pRpt_RTM_Liability2), DiscriminatingCases as (...) select ... from pRpt_F121_AccRelation ar join DiscriminatingCases e on ...`
- **WHEN** выполняется review с правилом `tableExistsInMetadata`
- **THEN** findings по `Expected` и `DiscriminatingCases` не формируются

#### Scenario: CTE в JOIN не требует индексного хинта

- **GIVEN** SQL-файл с CTE `DiscriminatingCases` и основным запросом `... from pRpt_F121_AccRelation ar M_NOLOCK_INDEX(XPK) join DiscriminatingCases e on e.DealID = ar.ObjectID`
- **WHEN** выполняется review с правилом `tableHintExists`
- **THEN** finding по таблице `DiscriminatingCases` не формируется
- **AND** проверка реальной таблицы `pRpt_F121_AccRelation` работает как прежде

#### Scenario: CTE не считается full scan таблицей

- **GIVEN** SQL-файл с `with c as (select ID from tSource where SPID = @@spid) select ID from c`
- **WHEN** выполняется review с правилом `tableFullScan`
- **THEN** finding по объекту `c` не формируется

#### Scenario: Comma join и JOIN-лимит с учётом CTE

- **GIVEN** SQL-файл с CTE-преамбулой и основным запросом без comma joins, содержащим `JOIN` CTE и реальной таблицы
- **WHEN** выполняются правила `ansiInJoin` и `forceOrder2Tbl`
- **THEN** CTE-имя не считается таблицей FROM/JOIN при подсчёте
- **AND** ложных findings из-за CTE-преамбулы не формируется

#### Scenario: INSERT без ROWLOCK/колонок после CTE

- **GIVEN** SQL-файл с `with c as (select ID from tSource) insert into tTarget M_WITH_ROWLOCK (ID) select ID from c`
- **WHEN** выполняются `insertRowLock` и `columnInsert`
- **THEN** findings по `tTarget` не формируются

### Requirement: INSERT WITH (hint) не считается списком колонок

В правилах, определяющих наличие списка колонок и пары «колонка → выражение»
(`columnInsert`, `datatype` INSERT...SELECT), форма
`insert into t with (hint) (Col1, Col2) select ...` SHALL трактовать скобки
хинта `WITH (...)` как хинт, а не как список колонок; список колонок SHALL
браться из следующей группы скобок, если она есть и перед ней стоит имя
таблицы / `]` / макро-хинт / `)` хинта `WITH (...)`, а группа после ключевого
слова `values` (`with (hint) values (1, 2)`) SHALL считаться кортежем значений,
а не списком колонок; отсутствие группы-списка колонок SHALL трактоваться как
INSERT без явного списка колонок.

#### Scenario: INSERT с хинтом и колонками не даёт columnInsert

- **GIVEN** SQL-файл с `insert into tTarget with (rowlock) (ID, Name) select ID, Name from tSource`
- **WHEN** выполняется review с правилом `columnInsert`
- **THEN** finding не формируется

#### Scenario: INSERT с хинтом, колонками и VALUES не даёт columnInsert

- **GIVEN** SQL-файл с `insert into tTarget with (rowlock) (ID, Name) values (1, 'x')`
- **WHEN** выполняется review с правилом `columnInsert`
- **THEN** finding не формируется

#### Scenario: INSERT с хинтом без списка колонок даёт columnInsert

- **GIVEN** SQL-файл с `insert into tTarget with (rowlock) select ID, Name from tSource`
- **WHEN** выполняется review с правилом `columnInsert`
- **THEN** сформирован finding с rule `columnInsert`

#### Scenario: INSERT с хинтом и VALUES без списка колонок даёт columnInsert

- **GIVEN** SQL-файл с `insert into tTarget with (rowlock) values (1, 2)`
- **WHEN** выполняется review с правилом `columnInsert`
- **THEN** сформирован finding с rule `columnInsert`

### Requirement: Квотированные таблицы в deploy-stopper правилах

Deploy-stopper правила SHALL обрабатывать квотированные ссылки на таблицы
(`[name]`, `[schema].[name]`, `[db].[schema].[name]`, `"name"`) так же, как
неквотированные: имена нормализуются снятием скобок/кавычек (schema-сегменты не
считаются таблицами), квотированный идентификатор не отбрасывается как
ключевое слово. В finding'ах (`tableExistsInMetadata`, `tableHintExists`,
`tableHintIsRight`, `tableFullScan`, `forceOrder2Tbl`, `pTableSpid`,
`ansiInJoin`, `insertRowLock`, `columnInsert`, `viewUsageInServerCode`) поле
`Object` и сообщение MUST содержать нормализованное имя таблицы. Хинты
(`M_*_INDEX`, `WITH (...)`), алиасы и условия фильтрации при квотированной
таблице MUST распознаваться; квотированная цель `INSERT/UPDATE/DELETE`
проверяется наравне с неквотированной.

#### Scenario: tableExistsInMetadata для квотированной несуществующей таблицы

- **GIVEN** SQL-файл с `select ID from [dbo].[tFakeQuote]` без создающего источника в индексе
- **WHEN** выполняется review с правилом `tableExistsInMetadata`
- **THEN** сформирован finding с rule `tableExistsInMetadata`
- **AND** `Object` finding'а равен `tFakeQuote` (без скобок и `dbo`)

#### Scenario: Хинт и фильтр квотированной таблицы распознаются

- **GIVEN** SQL-файл с `select pi.ID from [dbo].[tPayInstruct] pi M_NOLOCK_INDEX(XIE4tPayInstruct) where pi.[Type] = 2`
- **WHEN** выполняются правила `tableHintExists`, `tableHintIsRight`, `tableFullScan`
- **THEN** finding'и по `tPayInstruct` не формируются (хинт и фильтр распознаны)

#### Scenario: Квотированная цель INSERT проверяется insertRowLock/columnInsert

- **GIVEN** SQL-файл с `insert into [dbo].[tTarget] (ID) values (1)` и `insert into [dbo].[tTarget] values (1)`
- **WHEN** выполняются правила `insertRowLock` и `columnInsert`
- **THEN** `insertRowLock` сформирован для `tTarget` (нормализованное имя)
- **AND** `columnInsert` не сформирован для INSERT со списком `(ID)`
- **AND** `columnInsert` сформирован для INSERT без списка колонок

#### Scenario: Comma join и full scan с квотированными таблицами

- **GIVEN** SQL-файл с `select [a].[ID] from [tA] [a], [tB] [b] where [a].[ID] = [b].[ID]` и `select [a].[ID] from [tA] [a]`
- **WHEN** выполняются правила `ansiInJoin` и `tableFullScan`
- **THEN** `ansiInJoin` сформирован (comma join)
- **AND** `tableFullScan` сформирован с объектом `tA` для запроса без фильтрации
- **AND** объекты не содержат квадратных скобок
