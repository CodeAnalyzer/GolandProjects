## MODIFIED Requirements

### Requirement: Сравнение выражений разных типов

Система SHALL обнаруживать сравнение выражений разных типов в `WHERE`/`ON`/`IF`/`CASE WHEN` и формировать finding `diffTypesComparison`. Якорь finding'а (line) MUST указывать на строку фактического сравнения внутри оператора, а не на первую строку query-фрагмента; строки standalone-макросов (`M_DELETE_PTABLE(...)`, `M_LOG_TABLE(...)` и т.п.), склеенные парсером с оператором, не смещают якорь. Границы операндов сравнения MUST определяться по балансу скобок: закрывающая скобка, не имеющая парной открывающей внутри текста операнда, завершает операнд, а текст за ней принадлежит объемлющему выражению и операндом не является. Сравнение, в котором такая непарная закрывающая скобка встречается в левом операнде либо усечённый правый операнд пуст, является артефактом нарезки query-фрагмента, и finding по нему MUST NOT формироваться. Сканирование баланса скобок MUST пропускать содержимое строковых литералов.

#### Scenario: Сравнение datetime и date

- **GIVEN** SQL-файл с `WHERE tA.DSDATETIME = tB.DSOPERDAY`
- **WHEN** выполняется review
- **THEN** сформирован finding с rule `diffTypesComparison`, severity 2
- **AND** line finding'а указывает на строку сравнения в WHERE

#### Scenario: Якорь при макросе, склеенном с INSERT…SELECT

- **GIVEN** SQL-файл, где строке с `M_DELETE_PTABLE(pX)` непосредственно следует `INSERT INTO pX ... SELECT ... INNER JOIN ... ON a.Col1 = b.Col2` с несовпадающими типами колонок
- **AND** макрос и INSERT…SELECT попадают в один query-фрагмент со стартовой строкой макроса
- **WHEN** выполняется review
- **THEN** сформирован finding с rule `diffTypesComparison`, severity 2
- **AND** line finding'а указывает на строку сравнения `a.Col1 = b.Col2` в ON, а не на строку макроса

#### Scenario: Операнд, захвативший хвост огрызка оператора

- **GIVEN** SQL-файл с UPDATE, SET-выражение которого содержит `isNull((select ... where Cond <= @DateCurrent), 0) + case when @V = 1 then 0 else 1 end`
- **AND** пустые строки внутри оператора разрезали его на query-фрагменты так, что WHERE-часть последнего фрагмента заканчивается склеенным текстом `Cond <= @DateCurrent), 0) + case when @V = 1 then 0 else 1 end` (хвост SET-выражения, присоединённый к последнему условию подзапроса)
- **AND** тип `Cond` эквивалентен типу `@DateCurrent`
- **WHEN** выполняется review
- **THEN** finding с rule `diffTypesComparison` для этого сравнения не формируется: правый операнд ограничен первой непарной закрывающей скобкой и равен `@DateCurrent`, текст `), 0) + case ... end` операндом не является

#### Scenario: Усечение операнда сохраняет обнаружение реального различия типов

- **GIVEN** SQL-файл и нарезка query-фрагментов как в сценарии «Операнд, захвативший хвост огрызка оператора»
- **AND** тип `Cond` не эквивалентен типу `@DateCurrent`
- **WHEN** выполняется review
- **THEN** сформирован finding с rule `diffTypesComparison`, severity 2
- **AND** объект сравнения содержит усечённый правый операнд `@DateCurrent` без хвоста `), 0) + case ... end`

#### Scenario: Операнд с парными скобками анализируется целиком

- **GIVEN** SQL-файл с `WHERE tA.DSDATETIME = isnull(tB.DSOPERDAY, @DateVar)` с несовпадающими типами операндов
- **WHEN** выполняется review
- **THEN** сформирован finding с rule `diffTypesComparison`, severity 2
- **AND** правый операнд `isnull(tB.DSOPERDAY, @DateVar)` в объекте сравнения сохранён целиком — усечение на закрывающих скобках не применяется к парным скобкам
