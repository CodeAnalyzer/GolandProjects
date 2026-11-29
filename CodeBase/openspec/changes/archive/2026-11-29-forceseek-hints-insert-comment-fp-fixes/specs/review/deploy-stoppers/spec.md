## MODIFIED Requirements

### Requirement: Отсутствие required table hints

Система SHALL обнаруживать отсутствие required table hints (M_UPDLOCK_INDEX, M_FORCEORDER, и др.) и формировать finding `tableHintExists`. Допустимыми хинтами индекса считаются индексные макросы общей библиотеки MACROS.H, включая не-COL-макросы FORCESEEK-семейства: `M_FORCESEEK_INDEX`, `M_ROWLOCK_FORCESEEK_INDEX`, `M_UPDLOCK_FORCESEEK_INDEX`. Таблица, помеченная любым из этих макросов, finding не формирует; таблица без хинта или с нераспознанным макросом — формирует.

#### Scenario: Отсутствие hint

- **GIVEN** SQL-файл с `UPDATE tContract SET Name = 'test'` без required hint
- **WHEN** выполняется review
- **THEN** сформирован finding с rule `tableHintExists`, severity 1

#### Scenario: FORCESEEK-хинт допустим

- **GIVEN** SQL-файл с запросом `select @ID = t.ID from tTable t M_FORCESEEK_INDEX(XPKtTable) where t.ID = 1`
- **WHEN** выполняется review
- **THEN** finding `tableHintExists` не формируется

#### Scenario: Комбинированный rowlock/updlock FORCESEEK-хинт допустим

- **GIVEN** SQL-файл с запросом, в котором таблица помечена макросом `M_ROWLOCK_FORCESEEK_INDEX(XPKtTable)` или `M_UPDLOCK_FORCESEEK_INDEX(XPKtTable)`
- **WHEN** выполняется review
- **THEN** finding `tableHintExists` не формируется

### Requirement: INSERT без явного указания колонок

Система SHALL обнаруживать `INSERT` без явного перечисления столбцов и формировать finding `columnInsert`. Блочный комментарий `/* ... */` между именем таблицы (вместе с макросами `M_*`) и списком столбцов не отменяет перечисление: finding формируется только при фактическом отсутствии списка столбцов.

#### Scenario: INSERT без колонок

- **GIVEN** SQL-файл с `INSERT INTO tContract VALUES (1, 'test')`
- **WHEN** выполняется review
- **THEN** сформирован finding с rule `columnInsert`, severity 1

#### Scenario: INSERT со списком колонок после блочного комментария

- **GIVEN** SQL-файл с оператором `insert pTable M_WITH_ROWLOCK /* комментарий */ (SPID, ID) select @@spid, 1`
- **WHEN** выполняется review
- **THEN** finding `columnInsert` не формируется

#### Scenario: INSERT со списком колонок после многострочного блочного комментария

- **GIVEN** SQL-файл с оператором `insert pTable M_WITH_ROWLOCK`, за которым следует многострочный блочный комментарий `/* ... \n ... */`, а затем `(SPID, ID) select @@spid, 1`
- **WHEN** выполняется review
- **THEN** finding `columnInsert` не формируется

#### Scenario: INSERT без колонок после блочного комментария

- **GIVEN** SQL-файл с оператором `insert pTable M_WITH_ROWLOCK /* комментарий */ select @@spid, 1`
- **WHEN** выполняется review
- **THEN** сформирован finding с rule `columnInsert`, severity 1
