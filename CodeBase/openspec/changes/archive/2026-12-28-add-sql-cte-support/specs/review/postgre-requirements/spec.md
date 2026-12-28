## ADDED Requirements

### Requirement: Правила postgre-requirements распознают оператор после CTE-преамбулы

Правила postgre-requirements, анализирующие операторы по фрагментам и
построчным сканерам (`usageVarInSameSelect`, `varAssignInUpdate`,
`modifyOutProc`, `tooManyJoins`, `dateIntoString`, `emptyStringDate`,
`floatToStringConvert`, `selectAfterSetRowcount`, `isNullSameTypes`,
`diffTypesComparison`, `aliasWhenUsingUnion`, `varUseAfterCursor`,
`useOnlyDeclaredCursors`, `cursorFetchArguments`,
`statementsWithJoinsRequireAliases`), SHALL распознавать основной оператор после CTE-преамбулы (`WITH ... AS (...)`):
оператор с ведущей CTE-преамбулой SHALL обрабатываться так же, как оператор,
начинающийся с основного ключевого слова, и SHALL NOT пропускаться как
нераспознанный. Имена CTE SHALL NOT считаться таблицами в подсчётах этих правил.

#### Scenario: UPDATE с CTE не пропускается правилом varAssignInUpdate

- **GIVEN** SQL-файл с `with c as (select ID from tSource) update tTarget set @Var = Col from tTarget where ID in (select ID from c)`
- **WHEN** выполняется review с правилом `varAssignInUpdate`
- **THEN** присвоение `@Var` в UPDATE распознано и finding сформирован

#### Scenario: SELECT @var = ... с CTE анализируется

- **GIVEN** SQL-файл с `with c as (select ID from tSource) select @Var = ID from c`
- **WHEN** выполняются правила `usageVarInSameSelect` и типовые правила по SELECT-присваиваниям
- **THEN** оператор распознан как SELECT с присваиванием
- **AND** CTE-имя `c` не считается таблицей

#### Scenario: DML вне процедуры после CTE ловится modifyOutProc

- **GIVEN** SQL-файл с оператором `with c as (select ID from tSource) delete from tTarget where ID in (select ID from c)` вне тела процедуры
- **WHEN** выполняется review с правилом `modifyOutProc`
- **THEN** сформирован finding с rule `modifyOutProc` для `tTarget`

#### Scenario: Курсор с CTE не ломает проверку аргументов FETCH

- **GIVEN** SQL-файл с `declare c cursor for with q as (select ID, Name from tX) select ID, Name from q` и `fetch next from c into @ID, @Name`
- **WHEN** выполняется review с правилом `cursorFetchArguments`
- **THEN** арность SELECT курсора распознана как 2 выражения
- **AND** несовпадения арности не формируется

#### Scenario: CTE-имя не считается таблицей в лимитах и JOIN-алиасах

- **GIVEN** SQL-файл с `with c as (select ID from tSource) select a.ID from tA a join c on c.ID = a.ID`
- **WHEN** выполняются правила `tooManyJoins` и `statementsWithJoinsRequireAliases`
- **THEN** CTE-имя `c` не увеличивает счёт таблиц/join-ов как таблица
- **AND** ложных findings из-за CTE-преамбулы не формируется

#### Scenario: Квотированные таблицы в postgre-requirements правилах

- **GIVEN** SQL-файл с `update [dbo].[tTarget] set @Var = Col from [dbo].[tTarget] where ID in (select ID from [tSource])` вне тела процедуры
- **WHEN** выполняются правила `varAssignInUpdate`, `modifyOutProc`, `statementsWithJoinsRequireAliases`
- **THEN** UPDATE распознан (присвоение `@Var`, цель `tTarget` без `dbo`/скобок)
- **AND** `modifyOutProc` формирует finding с объектом `tTarget` (нормализованное имя)
