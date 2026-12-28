## ADDED Requirements

### Requirement: Fine-code правила с CTE-преамбулой

Правила `datatype`, `foreignTablesUsing`, `foreignPTablesUsing` SHALL
обрабатывать операторы с ведущей CTE-преамбулой: `datatype` SHALL распознавать
основной SELECT/INSERT/UPDATE после CTE-преамбулы и не пропускать оператор
целиком; `foreignTablesUsing` и `foreignPTablesUsing` SHALL NOT считать
CTE-имя таблицей чужого продукта (даже если в индексе есть таблица с тем же
именем в другом продукте). `datatype` INSERT...SELECT с `WITH (hint)` SHALL
брать список колонок из скобок после хинта, а не из скобок хинта.

#### Scenario: Потеря точности в SELECT @var с CTE

- **GIVEN** SQL-файл с `with c as (select Amount from tSource) select @DateVar = Amount from c`, где `Amount` типа `DSDATETIME`, а `@DateVar` — `DSOPERDAY`
- **WHEN** выполняется review с правилом `datatype`
- **THEN** сформирован finding с rule `datatype` о потере точности

#### Scenario: CTE-имя не даёт foreignTablesUsing

- **GIVEN** SQL-файл продукта `fa-reports` с CTE `tShared` и основным запросом `select ... from tShared`, при этом в индексе есть таблица `tShared` другого продукта
- **WHEN** выполняется review с правилом `foreignTablesUsing`
- **THEN** finding по `tShared` не формируется

#### Scenario: INSERT...SELECT с хинтом и CTE проверяется на потерю точности

- **GIVEN** SQL-файл с `with c as (select DateTimeCol from tSource) insert into tTarget with (rowlock) (DateCol) select DateTimeCol from c`, где `DateCol` — `DSOPERDAY`, `DateTimeCol` — `DSDATETIME`
- **WHEN** выполняется review с правилом `datatype`
- **THEN** сформирован finding с rule `datatype` о потере точности для `tTarget.DateCol`

#### Scenario: Квотированные таблицы и колонки в fine-code правилах

- **GIVEN** SQL-файл продукта `fa-reports` с `with c as (select [DateTimeCol] from [tSource]) insert into [dbo].[tTarget] with (rowlock) ([DateCol]) select [DateTimeCol] from c`, где `tTarget.DateCol` — `DSOPERDAY`, `tSource.DateTimeCol` — `DSDATETIME`
- **WHEN** выполняется review с правилом `datatype`
- **THEN** сформирован finding с rule `datatype` о потере точности для `tTarget.DateCol` (имена нормализованы)
- **AND** `foreignTablesUsing` не формирует finding для квотированного CTE-имени `c`
