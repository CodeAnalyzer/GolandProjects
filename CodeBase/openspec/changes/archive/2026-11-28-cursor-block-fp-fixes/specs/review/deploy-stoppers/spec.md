# Дельта: review/deploy-stoppers

## MODIFIED Requirements

### Requirement: Параметр без значения по умолчанию

Система SHALL обнаруживать параметры процедуры со значением по умолчанию `NULL`, у которых в теле процедуры нет присвоения до первого использования, и формировать finding `procParamDefValue`. Сообщение finding'а MUST явно указывать, что параметр имеет значение по умолчанию `NULL` (формулировка «без значения по умолчанию» запрещена как искажающая семантику). Параметры без значения по умолчанию (обязательные) и параметры с иным значением по умолчанию (например, `= 0`) finding'ом не помечаются.

#### Scenario: Параметр с default NULL без присвоения

- **GIVEN** SQL-файл с параметром процедуры `@x int = NULL`, в теле параметр используется без предварительного присвоения
- **WHEN** выполняется review
- **THEN** сформирован finding с rule `procParamDefValue`, severity 1
- **AND** объект finding'а — имя параметра (`@x`)
- **AND** сообщение упоминает значение по умолчанию `NULL` и не содержит формулировки «без значения по умолчанию»

#### Scenario: Параметр с иным default

- **GIVEN** SQL-файл с параметром процедуры `@x int = 0`, в теле параметр используется без присвоения
- **WHEN** выполняется review
- **THEN** finding `procParamDefValue` не формируется

#### Scenario: Параметр с default NULL присвоен до использования

- **GIVEN** SQL-файл с параметром процедуры `@x int = NULL` и присвоением `@x` в теле до первого использования
- **WHEN** выполняется review
- **THEN** finding `procParamDefValue` не формируется

#### Scenario: Параметр без default

- **GIVEN** SQL-файл с обязательным параметром процедуры `@x int` без значения по умолчанию
- **WHEN** выполняется review
- **THEN** finding `procParamDefValue` не формируется

### Requirement: ANSI-89 join syntax

Система SHALL обнаруживать использование comma joins (ANSI-89 join syntax) и формировать finding `ansiInJoin`. Скан FROM-части одного оператора SHALL завершаться на ключевых словах конца оператора и курсорного блока (`open`, `fetch`, `close`, `deallocate`, макро-формы `__DECLARE_CURSOR__`, `__FETCH_NEXT__`, `__DEALLOCATE_CURSOR__`, а также `while`, `begin`, `if`, `return`, `go`, `declare`, `exec`, `execute` — зеркало словаря границ оператора) наряду с `WHERE`/`GROUP BY`/`HAVING`/`ORDER BY`/`UNION`/`EXCEPT`/`INTERSECT`/`;`. Начало нового оператора (`select`, `insert`, `update`, `delete`, ключевые слова выше, а также `goto`, `commit`, `rollback`) на нулевой глубине скобок SHALL закрывать FROM-часть предыдущего оператора; `end` началом оператора не считается (CASE…`end` — токен уровня выражения, может стоять отдельной строкой внутри `JOIN … ON`). `@`-префиксные идентификаторы (например, `@Close`) вхождением терминатора не считаются. Подсчёт запятых MUST вестись в границах FROM-части: от ключевого слова `from` до терминатора нулевой глубины. Запятые, встреченные после SELECT-а курсора — в списке `fetch ... into @a, @b, ...` или в присваивании `select @a = 0, @b = 0` — а также запятые SELECT-списков, SET/DECLARE-списков соседних операторов и хвостов `GROUP BY`/`ORDER BY` comma join'ом не считаются, и finding `ansiInJoin` на них не формируется. FROM после курсорной операции (`fetch next from C into ...`) ссылается на курсор, а не на таблицы, и подсчёт запятых в нём не ведётся.

#### Scenario: Comma join

- **GIVEN** SQL-файл с `FROM tA, tB WHERE tA.id = tB.id`
- **WHEN** выполняется review
- **THEN** сформирован finding с rule `ansiInJoin`, severity 1

#### Scenario: Курсорный блок без WHERE не даёт comma join

- **GIVEN** SQL-файл с курсорным блоком: `__DECLARE_CURSOR__(C)` + `select a, b, c from #T` + `M_ISOLAT` + `open C` + `fetch C into @a, @b, @c` + `while` и присваиванием `select @x = 0, @y = 0` в теле цикла
- **WHEN** выполняется review
- **THEN** finding `ansiInJoin` не формируется

#### Scenario: Запятые соседних операторов и fetch-from курсора не дают comma join

- **GIVEN** SQL-файл с SELECT без WHERE (`select @ID = min(ID) from #T`), за которым следуют `select @ID = isNull(@ID, 0), @MaxID = isNull(@MaxID, 0)`, `declare @a int, @b int` и `fetch next from C into @x, @y`
- **WHEN** выполняется review
- **THEN** finding `ansiInJoin` не формируется

### Requirement: Full scan условия

Система SHALL обнаруживать условия в WHERE/JOIN, приводящие к full scan (отсутствие SARGable предикатов), и формировать finding `tableFullScan`. При анализе FROM-части система MUST корректно обрабатывать derived tables (подзапросы в скобках с алиасом): таблицы внутри подзапроса анализируются по WHERE/ON этого подзапроса, а finding MUST ссылаться на реальную таблицу — объект finding'а не может быть SQL-ключевым словом. Для INSERT…SELECT finding MUST быть привязан к строке начала оператора (`insert`), анализу подлежит только SELECT-часть. Границы оператора MUST распознавать ключевые слова курсорного блока (`open`, `fetch`, `close`, `deallocate`, `__DECLARE_CURSOR__`, `__FETCH_NEXT__`, `__DEALLOCATE_CURSOR__`): SELECT курсора анализируется как отдельный оператор и не поглощает последующие операторы курсора; comma-список `fetch ... into` не попадает в FROM-часть; `@`-префиксные идентификаторы (например, `@Close`) вхождением ключевого слова границы не считаются. Имена переменных (`@`-префикс) MUST NOT считаться таблицами FROM: объект finding'а `tableFullScan` не может быть `@`-переменной.

#### Scenario: Non-SARGable условие

- **GIVEN** SQL-файл с `WHERE SUBSTRING(Name, 1, 3) = 'abc'`
- **WHEN** выполняется review
- **THEN** сформирован finding с rule `tableFullScan`, severity 1

#### Scenario: Derived table с фильтром внутри — нет finding

- **GIVEN** SQL-файл с `select ... from (select ... from pSrc where k.SPID = @@spid group by k.K) t left join (select ... from pLnk where l.SPID = @@spid) g on ...`
- **WHEN** выполняется review
- **THEN** finding `tableFullScan` не формируется
- **AND** объект любого finding'а не равен `select`

#### Scenario: Derived table без фильтра внутри — finding по внутренней таблице

- **GIVEN** SQL-файл с `select ... from (select ... from pSrc) t` без условий фильтрации ни снаружи, ни внутри подзапроса
- **WHEN** выполняется review
- **THEN** сформирован finding с rule `tableFullScan`, severity 1
- **AND** объект finding'а — имя таблицы внутри подзапроса (`psrc`)

#### Scenario: INSERT…SELECT привязан к началу оператора

- **GIVEN** SQL-файл с `insert into pTarget (SPID, K)` на строке N и `select ...` на строке N+1, SELECT-часть без FROM-таблиц
- **WHEN** выполняется review
- **THEN** finding `tableFullScan` не формируется (цель INSERT не подлежит требованию фильтрации)
- **AND** при наличии нарушения в SELECT-части line finding'а указывает на строку начала оператора INSERT

#### Scenario: Курсорный блок не даёт фантомную таблицу из FETCH

- **GIVEN** SQL-файл с операторами INSERT в #-таблицу, курсорным блоком `__DECLARE_CURSOR__(C)` + `select ... from #T` без WHERE, `open C`, `fetch C into @a, @b, @c, @d` (или `__FETCH_NEXT__ C into @a, @b, @c, @d`) и `while`
- **WHEN** выполняется review
- **THEN** finding `tableFullScan` не формируется
- **AND** объект ни одного finding'а `tableFullScan` не начинается с `@`

### Requirement: Запрос с 2+ таблицами без M_FORCEORDER

Система SHALL обнаруживать запросы с 2 и более таблицами без `M_FORCEORDER` и формировать finding `forceOrder2Tbl`. Подсчёт таблиц MUST вестись в границах одного оператора: SELECT курсора не поглощает последующие операторы курсорного блока (`open`, `fetch`, `close`, `deallocate`, `__DECLARE_CURSOR__`, `__FETCH_NEXT__`, `__DEALLOCATE_CURSOR__`), имена переменных из списка `fetch ... into` не считаются таблицами FROM, а `@`-префиксные идентификаторы вхождением границы не считаются.

#### Scenario: JOIN без M_FORCEORDER

- **GIVEN** SQL-файл с `SELECT * FROM tA JOIN tB ON tA.id = tB.id` без `M_FORCEORDER`
- **WHEN** выполняется review
- **THEN** сформирован finding с rule `forceOrder2Tbl`, severity 1

#### Scenario: Курсорный блок не считается мульти-табличным запросом

- **GIVEN** SQL-файл с курсорным блоком: SELECT курсора читает одну таблицу (`from #T`) без WHERE, за ним следуют `M_ISOLAT`, `open C`, `fetch C into @a, @b, @c, @d`
- **WHEN** выполняется review
- **THEN** finding `forceOrder2Tbl` не формируется
- **AND** переменные `@a`, `@b`, `@c`, `@d` не попадают в список таблиц finding'а
