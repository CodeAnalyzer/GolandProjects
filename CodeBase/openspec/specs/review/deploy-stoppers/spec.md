# Deploy Stoppers

## Purpose

Статический анализ SQL-файлов для выявления критических проблем (severity=1), блокирующих деплой: правила каталога — несуществующие и дублированные процедуры, небезопасные конструкции, отсутствие required hints, неправильное использование индексов, запрещённые синтаксические паттерны.

## Requirements

### Requirement: Вызов несуществующих процедур

Система SHALL обнаруживать `EXEC`-вызовы процедур, отсутствующих в индексе
`sql_procedures` в разрешённой области видимости соответствующего продукта, и
формировать finding `execNotExistsProc`. Область поиска MUST определяться по
`review/review-scope`: для продукта проверяемого файла — область файла (ветка
файла; для EXT-продуктов — объединение `develop ∪ prj`), для чужого продукта —
область, разрешённая по профилю dsinfo или default-ветке. Процедура,
существующая только в ветке того же продукта вне разрешённой области, MUST NOT
считаться существующей.

#### Scenario: Вызов несуществующей процедуры

- **GIVEN** SQL-файл с `EXEC NonExistentProc @Param = 1` и проиндексированный проект, где `NonExistentProc` не существует
- **WHEN** выполняется `codebase review file.sql`
- **THEN** сформирован finding с rule `execNotExistsProc`, severity 1

#### Scenario: Процедура есть только в другой ветке своего продукта

- **GIVEN** процедура `Cons_Calc` создана только в ветке `develop` продукта `fa-contracts`, а проверяется файл ветки `fa-contracts-11-01-7` того же продукта
- **WHEN** выполняется review
- **THEN** сформирован finding с rule `execNotExistsProc`, severity 1

#### Scenario: Процедура есть в целевой ветке чужого продукта

- **GIVEN** процедура `Util_DateFmt` создана в разрешённой ветке продукта `fa-payments`, а проверяется файл продукта `fa-contracts`
- **WHEN** выполняется review
- **THEN** finding `execNotExistsProc` не формируется

#### Scenario: Процедура ext-develop в prj-файле

- **GIVEN** файл ветки `prj/novikom-persform` продукта `fa-contracts-ext` вызывает процедуру, созданную в ветке `develop` этого продукта
- **WHEN** выполняется review
- **THEN** finding `execNotExistsProc` не формируется: поставка банка включает develop

### Requirement: Дублирование процедур

Система SHALL обнаруживать дублирование имени процедуры в пределах
разрешённой области своего продукта (по `review/review-scope`; для файлов вне
EXT-веток это продукт и ветка проверяемого файла) и формировать finding
`procDuplicate` severity 1. Дублированием MUST считаться несколько
`CREATE PROCEDURE` с одним именем в одном файле и одинаковое имя в разных
файлах одной области. Копии того же имени вне разрешённой области — в других
ветках того же продукта, не входящих в область, и в других продуктах — MUST
NOT считаться дублированием. Источники `upload` и `.t01` MUST исключаться.

#### Scenario: Дублирование процедуры

- **GIVEN** SQL-файл с двумя определениями `CREATE PROCEDURE MyProc`
- **WHEN** выполняется review
- **THEN** сформирован finding с rule `procDuplicate`, severity 1

#### Scenario: Дублирование в разных файлах одной ветки

- **GIVEN** процедура `MyProc` создана в двух разных файлах одной ветки одного продукта
- **WHEN** проверяется файл этой ветки
- **THEN** сформирован finding с rule `procDuplicate`, severity 1

#### Scenario: Одна процедура в нескольких ветках

- **GIVEN** процедура `Cons_BlockLimitAuto_Check` создана в develop, `fa-contracts-11-01-6` и `fa-contracts-11-01-7` продукта `fa-contracts`
- **WHEN** проверяется файл ветки `fa-contracts-11-01-7`
- **THEN** finding `procDuplicate` не формируется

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

### Requirement: Использование SELECT *

Система SHALL обнаруживать использование `SELECT *` в SQL-процедурах и формировать finding `useSelectAll`.

#### Scenario: SELECT * в процедуре

- **GIVEN** SQL-файл с `SELECT * FROM tContract` в теле процедуры
- **WHEN** выполняется review
- **THEN** сформирован finding с rule `useSelectAll`, severity 1

### Requirement: Использование TRUNCATE TABLE

Система SHALL обнаруживать использование `TRUNCATE TABLE` и формировать finding `truncTbl`.

#### Scenario: TRUNCATE TABLE

- **GIVEN** SQL-файл с `TRUNCATE TABLE tTemp`
- **WHEN** выполняется review
- **THEN** сформирован finding с rule `truncTbl`, severity 1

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

### Requirement: INSERT без ROWLOCK

Система SHALL обнаруживать `INSERT` без указания `ROWLOCK` и формировать finding `insertRowLock`.

#### Scenario: INSERT без ROWLOCK

- **GIVEN** SQL-файл с `INSERT INTO tContract (ID) VALUES (1)`
- **WHEN** выполняется review
- **THEN** сформирован finding с rule `insertRowLock`, severity 1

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

### Requirement: Некорректные table hints

Система SHALL обнаруживать некорректное использование table hints (неправильный индекс, неправильный SPID для p-таблиц) и формировать finding `tableHintIsRight`.

#### Scenario: Неправильный hint

- **GIVEN** SQL-файл с `UPDATE tContract SET Name = 'test' FROM tContract WITH (M_UPDLOCK_INDEX(WrongIndex))`
- **WHEN** выполняется review
- **THEN** сформирован finding с rule `tableHintIsRight`, severity 1

### Requirement: Использование индексов, отсутствующих в БД

Система SHALL обнаруживать использование индексов, отсутствующих в БД в
разрешённой области продукта таблицы, и формировать finding `indexExistsInDB`.
Область поиска MUST определяться по `review/review-scope`: индекс должен
существовать в области, разрешённой для продукта таблицы (ветка; для
EXT-продуктов — объединение `develop ∪ prj`). Индекс, существующий только в
ветке того же продукта вне разрешённой области, MUST NOT считаться
существующим.

Если для таблицы в разрешённой области нет создающего источника (нет
`CREATE TABLE`, `SELECT ... INTO` или объявления DSArchitect), набор её
индексов в индексе неполон и проверка неверифицируема: система MUST NOT
формировать finding `indexExistsInDB` для индексов такой таблицы — ни по
index-хинтам, ни по индексам макросов `M_DELETE_PTABLE*` — независимо от
наличия свидетельств изменения её структуры. Отсутствие такой таблицы
атрибутируется правилу `tableExistsInMetadata`, а не `indexExistsInDB`.

#### Scenario: Несуществующий индекс

- **GIVEN** SQL-файл с `WITH (INDEX(NonExistentIndex))` и БД, где индекс не существует
- **AND** таблица под хинтом имеет в индексе создающий DDL
- **WHEN** выполняется review
- **THEN** сформирован finding с rule `indexExistsInDB`, severity 1

#### Scenario: Индекс есть только в другой ветке своего продукта

- **GIVEN** таблица `tContract` создана (`create table`) в ветках `develop` и `fa-contracts-11-01-7` продукта `fa-contracts`
- **AND** индекс `IX_Contract_Name` объявлен только в ветке `develop`, а проверяется файл ветки `fa-contracts-11-01-7`
- **WHEN** выполняется review
- **THEN** сформирован finding с rule `indexExistsInDB`, severity 1

#### Scenario: PK-индекс базовой таблицы без DDL

- **GIVEN** SQL-файл `ParticipantSB_Delete.sql` содержит `from tRequisitParticipantSB rsb M_NOLOCK_INDEX(XPKtRequisitParticipantSB)`
- **AND** в индексе нет `create table tRequisitParticipantSB` и индекса `XPKtRequisitParticipantSB`; единственный источник таблицы — патч добавления поля
- **WHEN** выполняется review
- **THEN** finding `indexExistsInDB` для `XPKtRequisitParticipantSB` не формируется

#### Scenario: Индекс таблицы без источников не дублирует finding

- **GIVEN** SQL-файл содержит `M_NOLOCK_INDEX(XPKtTypo)` на таблице `tTypo`, для которой в индексе нет ни создающего источника, ни свидетельств
- **WHEN** выполняется review
- **THEN** finding `indexExistsInDB` для `XPKtTypo` не формируется
- **AND** сформирован finding `tableExistsInMetadata` для `tTypo`

#### Scenario: Индекс таблицы, объявленной в DSArchitect, проверяется

- **GIVEN** таблица `pAPI_Acc_CreateAccount` объявлена в метаданных API-таблиц, а SQL-файл содержит хинт с индексом, отсутствующим в её индексах
- **WHEN** выполняется review
- **THEN** сформирован finding с rule `indexExistsInDB`, severity 1

#### Scenario: Индекс макроса M_DELETE_PTABLE_INDEX на базовой таблице без DDL

- **GIVEN** SQL-файл содержит `M_DELETE_PTABLE_INDEX(tRequisitParticipantSB, XPKtRequisitParticipantSB)`, а создающего источника таблицы в индексе нет
- **WHEN** выполняется review
- **THEN** finding `indexExistsInDB` для `XPKtRequisitParticipantSB` не формируется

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

### Requirement: Отсутствие SPID для p-таблиц

Система SHALL обнаруживать отсутствие условия по `SPID` для p-таблиц и формировать finding `pTableSpid`.

#### Scenario: p-таблица без SPID

- **GIVEN** SQL-файл с `SELECT * FROM pAPI_Accrual` без условия по `SPID`
- **WHEN** выполняется review
- **THEN** сформирован finding с rule `pTableSpid`, severity 1

### Requirement: Запрос с 2+ таблицами без M_FORCEORDER

Система SHALL обнаруживать запросы с 2 и более таблицами без `M_FORCEORDER` и формировать finding `forceOrder2Tbl`. Подсчёт таблиц MUST вестись в границах одного оператора: SELECT курсора не поглощает последующие операторы курсорного блока (`open`, `fetch`, `close`, `deallocate`, `__DECLARE_CURSOR__`, `__FETCH_NEXT__`, `__DEALLOCATE_CURSOR__`), имена переменных из списка `fetch ... into` не считаются таблицами FROM, а `@`-префиксные идентификаторы вхождением границы не считаются. Запрос MUST NOT формировать finding, если в тексте оператора (включая UNION) присутствует любой из макросов `M_FORCEORDER`, `M_FORCEORDER_NOSPOOL`, `M_FORCEORDER_FAST`, `M_FORCEORDER_WO_LOOPJOIN`, `M_FORCEORDER_WO_LOOPJOIN_NOSPOOL` (регистронезависимо).

#### Scenario: JOIN без M_FORCEORDER

- **GIVEN** SQL-файл с `SELECT * FROM tA JOIN tB ON tA.id = tB.id` без `M_FORCEORDER`
- **WHEN** выполняется review
- **THEN** сформирован finding с rule `forceOrder2Tbl`, severity 1

#### Scenario: Курсорный блок не считается мульти-табличным запросом

- **GIVEN** SQL-файл с курсорным блоком: SELECT курсора читает одну таблицу (`from #T`) без WHERE, за ним следуют `M_ISOLAT`, `open C`, `fetch C into @a, @b, @c, @d`
- **WHEN** выполняется review
- **THEN** finding `forceOrder2Tbl` не формируется
- **AND** переменные `@a`, `@b`, `@c`, `@d` не попадают в список таблиц finding'а

#### Scenario: Макрос M_FORCEORDER_WO_LOOPJOIN_NOSPOOL подавляет finding

- **GIVEN** SQL-файл с `SELECT * FROM tA JOIN tB ON tA.id = tB.id M_FORCEORDER_WO_LOOPJOIN_NOSPOOL`
- **WHEN** выполняется review
- **THEN** finding `forceOrder2Tbl` не формируется

### Requirement: Использование SAVE TRAN

Система SHALL обнаруживать использование `SAVE TRAN`/`SAVE TRANSACTION` в коде вне строковых литералов и формировать finding `saveTran`. Вхождения `SAVE TRAN`/`SAVE TRANSACTION` внутри строкового литерала в одинарных кавычках (в том числе в литералах-аргументах макросов, например `PROFILE_TIME_EX('...')`) MUST игнорироваться; удвоенный апостроф `''` внутри литерала не закрывает его.

#### Scenario: SAVE TRAN

- **GIVEN** SQL-файл с `SAVE TRAN MySavePoint`
- **WHEN** выполняется review
- **THEN** сформирован finding с rule `saveTran`, severity 1

#### Scenario: SAVE TRAN в строковом литерале

- **GIVEN** SQL-файл со строкой `PROFILE_TIME_EX('BEGIN tran and SAVE tran trnCardAccRelation_MassLoad...')` без настоящего оператора `SAVE TRAN`
- **WHEN** выполняется review
- **THEN** finding с rule `saveTran` не сформирован

#### Scenario: Экранированный апостроф в литерале и настоящий SAVE TRAN

- **GIVEN** SQL-файл со строкой `select @s = 'save tran ''quoted'' text'` и отдельной строкой `SAVE TRAN MySavePoint`
- **WHEN** выполняется review
- **THEN** сформирован ровно один finding с rule `saveTran`, severity 1
- **AND** finding указывает на строку с настоящим `SAVE TRAN MySavePoint`

### Requirement: Использование DROP в теле процедуры

Система SHALL обнаруживать использование `DROP`/`DROP_CREATE` в теле процедуры и формировать finding `useDrop`.

#### Scenario: DROP в процедуре

- **GIVEN** SQL-файл с `DROP TABLE tTemp` в теле процедуры
- **WHEN** выполняется review
- **THEN** сформирован finding с rule `useDrop`, severity 1

### Requirement: Математические операции в BETWEEN и сравнениях

Система SHALL обнаруживать математические операции в `BETWEEN` и сравнениях (риск overflow) и формировать finding `mathOperations`.

#### Scenario: Математика в BETWEEN

- **GIVEN** SQL-файл с `WHERE Amount BETWEEN @Start + 1 AND @End - 1`
- **WHEN** выполняется review
- **THEN** сформирован finding с rule `mathOperations`, severity 1

### Requirement: IF с запросом к таблицам и AND

Система SHALL обнаруживать `IF` с запросом к таблицам и `AND` (нет гарантии short-circuit) и формировать finding `existsWithAndInIf`.

#### Scenario: IF EXISTS с AND

- **GIVEN** SQL-файл с `IF EXISTS (SELECT 1 FROM tA) AND EXISTS (SELECT 1 FROM tB) BEGIN ... END`
- **WHEN** выполняется review
- **THEN** сформирован finding с rule `existsWithAndInIf`, severity 1

### Requirement: CASE без ветки ELSE

Система SHALL обнаруживать оператор `CASE` без ветки `ELSE` и формировать finding `procElseCase`.

#### Scenario: CASE без ELSE

- **GIVEN** SQL-файл с `CASE WHEN @Status = 1 THEN 1 WHEN @Status = 2 THEN 2 END` без ветки `ELSE`
- **WHEN** выполняется review
- **THEN** сформирован finding с rule `procElseCase`, severity 1

### Requirement: Сравнение столбца с самим собой

Система SHALL обнаруживать в условиях (`WHERE`/`ON`/`HAVING`) заведомо истинные сравнения: колонку с самой собой и переменную с самой собой (`@X = @X`, регистронезависимо). Такие сравнения формируют finding `useEqColumn` severity 1. Для самосравнения переменной сообщение finding SHALL иметь вид `Заведомо истинное сравнение: @X = @X`, а поле `Object` SHALL содержать имя переменной с `@` в нижнем регистре (например, `@bankproductid`); для самосравнения колонки сохраняется сообщение `Нельзя сравнивать столбец с самим собой`.

Система SHALL NOT формировать finding для сравнений разных переменных (`@A = @B`), сравнений переменной с колонкой или литералом (`@var = column`, `@var = 1`), числовых литералов (`1 = 1`), битовых операций (`&`, `|`, `^`), а также для одинаковых имён в аргументах `EXEC`, в списках `SET`/`SELECT`-алиасах и в закомментированном коде.

Условие MUST завершаться на строке с любым из макросов `M_FORCEORDER`, `M_FORCEORDER_NOSPOOL`, `M_FORCEORDER_FAST`, `M_FORCEORDER_WO_LOOPJOIN`, `M_FORCEORDER_WO_LOOPJOIN_NOSPOOL`, `M_KEEPPLAN` или `M_ISOLAT`, на строке `go`, на строке, начинающей новый DML-оператор (`select`/`update`/`delete`/`insert`), на блочных макросах `__END_PROCEDURE__`/`$_END`, а также на `group by`/`order by`/`union`/`except`/`intersect`/`;`: строки после такого завершителя не считаются продолжением условия. Прочие операторы (`exec`, `if`, `while`, `begin`, `declare`, `set`, DDL) завершителями условия не являются.

#### Scenario: Столбец равен себе

- **GIVEN** SQL-файл с `WHERE tA.ID = tA.ID`
- **WHEN** выполняется review
- **THEN** сформирован finding с rule `useEqColumn`, severity 1

#### Scenario: Переменная равна самой себе в WHERE

- **GIVEN** SQL-файл с `delete pBPConsCoolingOff ... where SPID = @@spid and @BankProductID = @BankProductID`
- **WHEN** выполняется review
- **THEN** сформирован finding с rule `useEqColumn`, severity 1
- **AND** сообщение finding содержит `Заведомо истинное сравнение: @BankProductID = @BankProductID`
- **AND** поле `Object` finding равно `@bankproductid`

#### Scenario: Разные переменные не считаются самосравнением

- **GIVEN** SQL-файл с `WHERE @LastPrcnt = @Prcnt and @LastParentID = @ParentID`
- **WHEN** выполняется review
- **THEN** finding `useEqColumn` не сформирован

#### Scenario: Named-args EXEC не считаются самосравнением

- **GIVEN** SQL-файл с `exec BPConsCoolingOff_Transfer @BankProductID = @BankProductID, @Mode = 1`
- **WHEN** выполняется review
- **THEN** finding `useEqColumn` не сформирован

#### Scenario: Битовая маска не считается сравнением с собой

- **GIVEN** SQL-файл с `WHERE Flags & Mask = Mask`
- **WHEN** выполняется review
- **THEN** finding `useEqColumn` не сформирован

#### Scenario: Условие завершается на строке с M_FORCEORDER_WO_LOOPJOIN_NOSPOOL

- **GIVEN** SQL-файл с условием `WHERE tA.ID = tA.ID`, строкой `M_FORCEORDER_WO_LOOPJOIN_NOSPOOL`, строкой-хвостом `and tB.ID = tB.ID` и следующим оператором `exec SomeProc @X = @X`
- **WHEN** выполняется review
- **THEN** сформирован ровно один finding с rule `useEqColumn` на строке условия (`tA.ID = tA.ID`)
- **AND** сравнения `tB.ID = tB.ID` (строка-хвост) и `@X = @X` из `exec` не формируют finding — строки после макроса не считаются продолжением условия

### Requirement: UPDATE только переменных

Система SHALL обнаруживать `UPDATE`, изменяющий только переменные без обновления полей таблицы, и формировать finding `updateOnlyVar`.

#### Scenario: UPDATE переменных

- **GIVEN** SQL-файл с `UPDATE @TableVar SET Col = 1` без обновления реальных таблиц
- **WHEN** выполняется review
- **THEN** сформирован finding с rule `updateOnlyVar`, severity 1

### Requirement: Неправильное использование индекса для p-таблиц

Система SHALL обнаруживать неправильное использование индекса (проверка SPID для p-таблиц) и формировать finding `indexWrong`. При оценке пригодности индекса система SHALL учитывать только реальные ссылки на колонки в условиях `WHERE`/`ON`; идентификаторы внутри переменных `@name` и системных переменных `@@name` колонками не считаются.

#### Scenario: Неправильный индекс для p-таблицы

- **GIVEN** SQL-файл с использованием индекса без учёта SPID для p-таблицы
- **WHEN** выполняется review
- **THEN** сформирован finding с rule `indexWrong`, severity 1

#### Scenario: Переменная в условии не подменяет колонку

- **GIVEN** SQL-файл с `delete pBPConsCoolingOff from pBPConsCoolingOff M_ROWLOCK_INDEX(XPKpBPConsCoolingOff) where SPID = @@spid and @BankProductID = @BankProductID`
- **AND** у таблицы есть индексы `XPKpBPConsCoolingOff (SPID, AutoID)` и `XIE1pBPConsCoolingOff (SPID, BankProductID, AmountMin)`
- **WHEN** выполняется review
- **THEN** finding `indexWrong` не сформирован
- **AND** `@BankProductID` не учитывается как предикат по колонке `BankProductID`

### Requirement: Отложенное обновление индексированной колонки

Система SHALL обнаруживать `UPDATE`, который изменяет колонку, входящую в индекс из table hint того же оператора (эффект deferred update), и формировать finding `deferredUpdate`.

#### Scenario: UPDATE колонки из хинтового индекса

- **GIVEN** SQL-файл с `UPDATE tContract SET Name = @Name FROM tContract t WITH (M_UPDLOCK_INDEX(IX_Contract_Name))` где `Name` входит в индекс `IX_Contract_Name`
- **WHEN** выполняется review
- **THEN** сформирован finding с rule `deferredUpdate`, severity 1

### Requirement: IN с подзапросом

Система SHALL обнаруживать использование `IN`/`NOT IN` с подзапросом (рекомендуется `EXISTS`) и формировать finding `inSubQuery`.

#### Scenario: IN с подзапросом

- **GIVEN** SQL-файл с `WHERE ID IN (SELECT ID FROM tOther)`
- **WHEN** выполняется review
- **THEN** сформирован finding с rule `inSubQuery`, severity 1

### Requirement: VARCHAR без размера

Система SHALL обнаруживать `VARCHAR`/`NVARCHAR` без указания размера в параметрах процедур и в `DECLARE` и формировать finding `varcharSize`.

#### Scenario: VARCHAR без размера

- **GIVEN** SQL-файл с `DECLARE @Var VARCHAR`
- **WHEN** выполняется review
- **THEN** сформирован finding с rule `varcharSize`, severity 1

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

### Requirement: Изменение полей уникального индекса таблицы в памяти

Система SHALL обнаруживать `UPDATE`, целевая таблица которого объявлена «таблицей в памяти» (есть запись в признаке in-memory по имени таблицы, без привязки к продукту), и в секции `SET` которого изменяется колонка, входящая в состав уникального индекса этой таблицы, и формировать finding `memoryUniqueIndexUpdate` severity 1. Уникальными считаются только индексы, отмеченные признаком уникальности в индексе: уникальный индекс обычной p-таблицы либо уникальный индекс API-таблицы `pAPI_*` (признак уникален для обоих физических видов: 2 и 3). Индекс без признака уникальности — в том числе первичный ключ — уникальным не считается: имя индекса конвенцией уникальности не является. Сопоставление целевой таблицы с признаком in-memory выполняется по имени таблицы.

#### Scenario: UPDATE колонки уникального индекса in-memory p-таблицы

- **GIVEN** SQL-файл с `UPDATE pRuleDoc_QtyStack SET Brief = @Brief WHERE ...`, таблица `pRuleDoc_QtyStack` объявлена в памяти, колонка `Brief` входит в её уникальный индекс `XPKpRuleDoc_QtyStack` (объявлен `M_CRT_INDEX('UNIQUE', ...)`)
- **WHEN** выполняется review
- **THEN** сформирован finding с rule `memoryUniqueIndexUpdate`, severity 1

#### Scenario: UPDATE колонки уникального индекса pAPI-таблицы

- **GIVEN** SQL-файл с `UPDATE pAPI_LstTpl SET TemplateID = @TemplateID ...`, таблица `pAPI_LstTpl` объявлена в памяти, колонка `TemplateID` входит в её индекс `XPKpAPI_LstTpl` с признаком уникальности вида 2 или 3
- **WHEN** выполняется review
- **THEN** сформирован finding с rule `memoryUniqueIndexUpdate`, severity 1

#### Scenario: UPDATE неуникальной колонки in-memory таблицы

- **GIVEN** SQL-файл с `UPDATE pRuleDoc_QtyStack SET Qty = @Qty ...`, колонка `Qty` не входит ни в один уникальный индекс таблицы
- **WHEN** выполняется review
- **THEN** finding `memoryUniqueIndexUpdate` не сформирован

#### Scenario: UPDATE уникальной колонки обычной таблицы

- **GIVEN** SQL-файл с `UPDATE tContract SET ContractID = @ID ...`, колонка `ContractID` входит в уникальный индекс `XPKtContract`, но таблица `tContract` НЕ объявлена в памяти
- **WHEN** выполняется review
- **THEN** finding `memoryUniqueIndexUpdate` не сформирован

#### Scenario: Индекс без признака уникальности

- **GIVEN** SQL-файл с `UPDATE pObjectForRight SET ObjectID = @ID ...`, таблица `pObjectForRight` объявлена в памяти, колонка `ObjectID` входит только в индекс `XPKpObjectForRight`, объявленный без признака уникальности (`M_CRT_INDEX('', ...)`)
- **WHEN** выполняется review
- **THEN** finding `memoryUniqueIndexUpdate` не сформирован

#### Scenario: UPDATE через алиас целевой таблицы

- **GIVEN** SQL-файл с `UPDATE x SET Brief = @Brief FROM pRuleDoc_QtyStack x WHERE ...`, таблица `pRuleDoc_QtyStack` объявлена в памяти, колонка `Brief` входит в её уникальный индекс
- **WHEN** выполняется review
- **THEN** сформирован finding с rule `memoryUniqueIndexUpdate`, severity 1

#### Scenario: Декларация in-memory в другом продукте

- **GIVEN** SQL-файл любого продукта с `UPDATE pAPI_LstTpl SET TemplateID = @TemplateID ...`, признак in-memory для `pAPI_LstTpl` объявлен декларацией extension-репозитория установки (файл `ModuleTableInMemory.lst` вне продуктов кодовой базы)
- **WHEN** выполняется review
- **THEN** сформирован finding с rule `memoryUniqueIndexUpdate`, severity 1 (сопоставление по имени таблицы, без product-scope)

### Requirement: Существование таблицы в метаданных

Система SHALL проверять, что для каждой таблицы, к которой SQL-скрипт
обращается в DML-контексте, в индексе существует источник, подтверждающий
существование этой таблицы в разрешённой области продукта таблицы, и
формировать finding `tableExistsInMetadata` (severity 1), если такого источника
нет. Область поиска MUST определяться по `review/review-scope`: для продукта
проверяемого файла — область файла (ветка файла; для EXT-продуктов —
объединение `develop ∪ prj`), для чужого продукта — разрешённая область
профиля или default-ветки. Источник, существующий только в ветке того же
продукта вне разрешённой области, MUST NOT подтверждать существование таблицы.

Создающим источником таблицы считается любое из:
- DDL-скрипт с `CREATE TABLE` (патч постоянной t-таблицы или TmpTbl-скрипт p-таблицы), включая форму с schema/db-префиксом имени (`dbo.tSeed`, `MIDDLE..dcSubcontoConnect`) и модификаторы (`UNLOGGED`, `TEMP`, `TEMPORARY`, `GLOBAL TEMPORARY`);
- таблица, объявленная в метаданных DSArchitect как таблица API-контракта или таблица бизнес-объекта;
- создание через `SELECT ... INTO`;
- `CREATE TABLE` в самом анализируемом файле.

Если создающего источника нет, существование таблицы подтверждает свидетельство
изменения её структуры скриптом индекса (базовые таблицы, DDL которых
поставляется вне исходников): изменение существующей таблицы не выполняется на
несуществующей. Свидетельством считается любое из:
- добавление колонки — `ALTER TABLE … ADD` или `M_ADD_FIELD` с именем таблицы;
- создание индекса — `CREATE INDEX … ON <таблица>` или `M_CRT_INDEX` с именем таблицы;
- регистрация таблицы в реестре продукта — `__REG_TABLE_NAME__` в `DB/ProductTable.sql` (таблицы, принадлежащие продукту, чей DDL поставляется вне исходников).

Свидетельства берутся из индекса, а не из текста анализируемого файла:
свидетельство, появившееся в файле после индексации, учитывается только после
обновления индекса; свидетельство, записанное в индексе для самого
анализируемого файла, существование таблицы подтверждает. Свидетельства
подчиняются той же областной привязке, что и создающие источники. Таблица с
найденным свидетельством finding `tableExistsInMetadata` не даёт.

Обращение к имени, распознанному как представление (view) в индексе (фрагмент
`create [or replace] view <имя>`), MUST NOT формировать finding
`tableExistsInMetadata`: такое обращение атрибутируется правилу
`viewUsageInServerCode`.

Проверка MUST рассматривать только реальные обращения к таблицам (SELECT/INSERT/UPDATE/DELETE/LOG) и MUST игнорировать:
- временные таблицы с префиксом `#` (включая `##`);
- имена, извлечённые в неопределённом контексте (например, аргументы `DROP_IF`);
- курсоры, объявленные в самом анализируемом файле, включая их использование как источника чтения (`FETCH ... FROM`) и цели позиционного обновления (`WHERE CURRENT OF`);
- триггерные pseudo-таблицы `inserted`/`deleted` и системные каталоги (`sys*`, `master`, `information_schema`);
- placeholder-токены генераторов (имена из подчёркиваний, содержащие `##` или начинающиеся с `__`);
- имена, встречающиеся на строке обращения только внутри строковых литералов (например, профилировочные сообщения вида `PROFILE_TIME_EX('update contract')`).

Сравнение имён таблиц MUST быть регистронезависимым. Finding MUST указывать имя таблицы, файл и строку обращения; сообщение finding MUST перечислять проверенные виды источников (создающий DDL, изменение структуры патчем, реестр таблиц продукта, SELECT INTO, объявление DSArchitect).

#### Scenario: t-таблица создана патчем

- **GIVEN** SQL-скрипт использует `tConsRestructingDetail` в `SELECT`
- **AND** в индексе есть патч с `create table tConsRestructingDetail`
- **WHEN** выполняется review
- **THEN** finding `tableExistsInMetadata` не формируется

#### Scenario: p-таблица создана TmpTbl-скриптом

- **GIVEN** SQL-скрипт использует `pCons_ObjectID` в `INSERT`
- **AND** в индексе есть скрипт `pCons_ObjectID_TmpTbl.sql` с `create table pCons_ObjectID`
- **WHEN** выполняется review
- **THEN** finding `tableExistsInMetadata` не формируется

#### Scenario: p-таблица объявлена в DSArchitect

- **GIVEN** SQL-скрипт использует `pAPI_Acc_CreateAccount` в `SELECT`
- **AND** таблица `pAPI_Acc_CreateAccount` объявлена в метаданных API-таблиц
- **WHEN** выполняется review
- **THEN** finding `tableExistsInMetadata` не формируется

#### Scenario: Таблица создана через SELECT INTO

- **GIVEN** SQL-скрипт создаёт `tReportData` через `SELECT ... INTO` и затем читает её
- **WHEN** выполняется review
- **THEN** finding `tableExistsInMetadata` не формируется

#### Scenario: Таблица создана с schema-префиксом

- **GIVEN** SQL-скрипт использует `tReplTables` в DML
- **AND** в индексе есть скрипт `DB/eis_5nt.sql` со строкой `create table dbo.tReplTables (...)`
- **WHEN** выполняется review
- **THEN** finding `tableExistsInMetadata` для `tReplTables` не формируется

#### Scenario: Таблица создана CREATE UNLOGGED TABLE

- **GIVEN** SQL-скрипт использует `pAPI_ExpProperty_Type` в DML
- **AND** в индексе есть скрипт с `CREATE UNLOGGED TABLE pAPI_ExpProperty_Type (...)`
- **WHEN** выполняется review
- **THEN** finding `tableExistsInMetadata` для `pAPI_ExpProperty_Type` не формируется

#### Scenario: Базовая таблица без DDL с патчем добавления поля

- **GIVEN** SQL-скрипт `ParticipantSB_Delete.sql` читает `tRequisitParticipantSB` в `SELECT`
- **AND** в индексе нет `create table tRequisitParticipantSB`, но есть запись добавления колонки `M_ADD_FIELD('tRequisitParticipantSB', 'InstitutionID …')` из патча продукта
- **WHEN** выполняется review
- **THEN** finding `tableExistsInMetadata` для `tRequisitParticipantSB` не формируется

#### Scenario: Базовая таблица без DDL с ALTER TABLE ADD

- **GIVEN** SQL-скрипт использует `tLegacyRef` в `UPDATE`
- **AND** в индексе нет `create table tLegacyRef`, но есть `alter table tLegacyRef add …`
- **WHEN** выполняется review
- **THEN** finding `tableExistsInMetadata` для `tLegacyRef` не формируется

#### Scenario: Базовая таблица без DDL с индексным патчем

- **GIVEN** SQL-скрипт использует `tWebUser` в `DELETE`
- **AND** в индексе нет `create table tWebUser` и записей добавления колонок, но есть `M_CRT_INDEX(…, 'XIE1tWebUser', 'tWebUser', …)` или `create index … on tWebUser`
- **WHEN** выполняется review
- **THEN** finding `tableExistsInMetadata` для `tWebUser` не формируется

#### Scenario: Системная таблица зарегистрирована в реестре продукта

- **GIVEN** SQL-скрипт продукта `fa-payments` использует `tKey` в `UPDATE`
- **AND** в индексе нет `create table tKey` и патчей изменения структуры, но в `reg_table_name` есть регистрация `tKey` из `Payments/SERVER/DB/ProductTable.sql` продукта `fa-payments`
- **WHEN** выполняется review
- **THEN** finding `tableExistsInMetadata` для `tKey` не формируется

#### Scenario: Реестр чужого продукта вне разрешённой области

- **GIVEN** SQL-скрипт продукта `fa-contracts` использует `tKey` в DML
- **AND** регистрация `tKey` в `reg_table_name` есть только в продукте `fa-payments` вне разрешённой области для проверяемого файла
- **WHEN** выполняется review
- **THEN** сформирован finding с rule `tableExistsInMetadata`, severity 1

#### Scenario: Свидетельство патча есть только в другой ветке своего продукта

- **GIVEN** таблица `tLegacyRef` не имеет создающего источника, а `M_ADD_FIELD('tLegacyRef', …)` встречается только в ветке `develop` продукта `fa-contracts`; проверяется файл ветки `fa-contracts-11-01-7`
- **WHEN** выполняется review
- **THEN** сформирован finding с rule `tableExistsInMetadata`, severity 1

#### Scenario: Файл сам добавляет колонку используемой таблице

- **GIVEN** SQL-файл содержит `M_ADD_FIELD('tLegacyRef', 'NewCol …')` и `UPDATE tLegacyRef`
- **AND** файл проиндексирован, создающего источника `tLegacyRef` в индексе нет
- **WHEN** выполняется review
- **THEN** finding `tableExistsInMetadata` для `tLegacyRef` не формируется: свидетельство есть в индексе

#### Scenario: Устаревший индекс не видит свидетельство из файла

- **GIVEN** SQL-файл содержит `M_ADD_FIELD('tLegacyRef', 'NewCol …')` и `UPDATE tLegacyRef`
- **AND** индекс не обновлялся после добавления `M_ADD_FIELD`, записей `tLegacyRef` в индексе нет
- **WHEN** выполняется review
- **THEN** сформирован finding с rule `tableExistsInMetadata` для `tLegacyRef`, severity 1

#### Scenario: Использование несуществующей таблицы

- **GIVEN** SQL-скрипт использует `pAPI_Account_MassClose` в `INSERT`
- **AND** ни один DDL-скрипт, патч изменения структуры, реестр продукта, API-контракт или бизнес-объект в разрешённой области не создаёт, не изменяет, не регистрирует и не объявляет `pAPI_Account_MassClose`
- **WHEN** выполняется review
- **THEN** сформирован finding с rule `tableExistsInMetadata`, severity 1
- **AND** в finding указаны имя `pAPI_Account_MassClose`, файл и строка `INSERT`

#### Scenario: Создатель таблицы есть только в другой ветке своего продукта

- **GIVEN** таблица `tContract` создана в продукте `fa-contracts` только в ветке `develop`, а проверяется файл ветки `fa-contracts-11-01-7`
- **WHEN** выполняется review
- **THEN** сформирован finding с rule `tableExistsInMetadata`, severity 1

#### Scenario: Таблица ext-develop в prj-файле

- **GIVEN** файл ветки `prj/novikom-persform` продукта `fa-contracts-ext` использует в DML таблицу, созданную только в ветке `develop` этого продукта
- **WHEN** выполняется review
- **THEN** finding `tableExistsInMetadata` не формируется: поставка банка включает develop

#### Scenario: Обращение к view не даёт tableExistsInMetadata

- **GIVEN** SQL-файл использует `batch` в `SELECT`, и в индексе `batch` определена фрагментом `create view Batch` (создателя-таблицы нет)
- **WHEN** выполняется review
- **THEN** finding `tableExistsInMetadata` для `batch` не формируется
- **AND** сформирован finding `viewUsageInServerCode` для `batch`

#### Scenario: Ошибка БД не отключает проверку существования

- **GIVEN** запрос множества имён представлений к БД завершается ошибкой
- **AND** SQL-файл использует view-имя без создателя-таблицы (например, `batch` в `SELECT`)
- **WHEN** выполняется review
- **THEN** имя не распознано как представление
- **AND** finding `tableExistsInMetadata` для `batch` формируется, как до изменения

#### Scenario: Временная #-таблица не проверяется

- **GIVEN** SQL-скрипт использует `#Rest` без создания в индексе
- **WHEN** выполняется review
- **THEN** finding `tableExistsInMetadata` для `#Rest` не формируется

#### Scenario: Курсор не считается таблицей

- **GIVEN** SQL-скрипт объявляет и открывает курсор `pAPI_ContractKind`, но не использует его как таблицу в DML
- **WHEN** выполняется review
- **THEN** finding `tableExistsInMetadata` для `pAPI_ContractKind` не формируется

#### Scenario: Чтение и позиционное обновление курсора не дают finding

- **GIVEN** SQL-скрипт объявляет курсор `dateselectcursor`, читает его через `FETCH NEXT FROM dateselectcursor` и обновляет через `UPDATE ... WHERE CURRENT OF dateselectcursor`
- **AND** ни один источник индекса не создаёт таблицу с таким именем
- **WHEN** выполняется review
- **THEN** finding `tableExistsInMetadata` для `dateselectcursor` не формируется

#### Scenario: Pseudo-таблицы триггеров и системные каталоги не проверяются

- **GIVEN** SQL-скрипт (триггер) читает `inserted` и `deleted`, а также системный каталог `sysobjects`
- **WHEN** выполняется review
- **THEN** findings `tableExistsInMetadata` для `inserted`, `deleted` и `sysobjects` не формируются

#### Scenario: Placeholder-токен генератора не проверяется

- **GIVEN** SQL-шаблон генератора содержит обращение к таблице `__table__`
- **WHEN** выполняется review
- **THEN** finding `tableExistsInMetadata` для `__table__` не формируется

#### Scenario: Имя из строкового литерала не проверяется

- **GIVEN** SQL-скрипт содержит профилировочный вызов `PROFILE_TIME_EX('update contract')` и не обращается к таблице `contract` вне строковых литералов
- **WHEN** выполняется review
- **THEN** finding `tableExistsInMetadata` для `contract` не формируется

### Requirement: Прямой вызов API-процедуры чужого продукта

Система SHALL обнаруживать прямые `EXEC`-вызовы процедур с префиксом `API_` (проверка префикса без учёта регистра), владелец которых — другой продукт Diasoft (определяется по индексу процедур), и формировать finding `apiProcDirectCall` severity 1. Принадлежность API-процедуры MUST определяться на уровне продукта, а не каталога: прямой вызов API-процедуры собственного продукта проверяемого файла легален независимо от расположения её определения в подкаталогах. Макрос `API_EXEC(...)` не является exec-вызовом и данным правилом не рассматривается (см. требование «API_EXEC вне фасадного скрипта»). Finding MUST формироваться не более одного раза на уникальное имя вызванной процедуры в пределах файла (без учёта регистра), на строке первого вхождения. Если вызванная процедура отсутствует в индексе, finding `apiProcDirectCall` MUST NOT формироваться (отсутствие процедуры покрывается правилом `execNotExistsProc`). Одновременное формирование для того же вызова finding `execNotExistsProc` (процедура есть в индексе, но отсутствует в разрешённой области владельца) допустимо: семантики правил разные.

#### Scenario: Прямой exec чужой API-процедуры

- **GIVEN** SQL-файл продукта `fa-contracts` с `EXEC @RetVal = API_FinOper_FindLstByID @ID = 1`, где владелец `API_FinOper_FindLstByID` по индексу — продукт `fa-administrator`
- **WHEN** выполняется review
- **THEN** сформирован finding с rule `apiProcDirectCall`, severity 1

#### Scenario: Прямой exec своей API-процедуры

- **GIVEN** SQL-файл продукта `fa-contracts` с `EXEC API_Loan_GetLstTurnDebtByDate @Date = '20260101'`, где владелец `API_Loan_GetLstTurnDebtByDate` по индексу — сам продукт `fa-contracts`
- **WHEN** выполняется review
- **THEN** finding `apiProcDirectCall` не формируется

#### Scenario: Вызов через фасад

- **GIVEN** SQL-файл продукта `fa-contracts` с `EXEC FCD_Con_FO_FindLstByID @ID = 1`, а фасад `FCD_Con_FO_FindLstByID` внутри использует `API_EXEC(API_FinOper_FindLstByID, ...)`
- **WHEN** выполняется review фасада и потребителя
- **THEN** finding `apiProcDirectCall` не формируется ни для фасада, ни для потребителя

#### Scenario: Процедура отсутствует в индексе

- **GIVEN** SQL-файл с `EXEC API_Unknown_Proc @Param = 1`, где `API_Unknown_Proc` не найден в индексе
- **WHEN** выполняется review
- **THEN** finding `apiProcDirectCall` не формируется

#### Scenario: Повторные вызовы одной процедуры

- **GIVEN** SQL-файл с тремя `EXEC API_Foreign_Proc ...` одного и того же имени чужого владельца на разных строках
- **WHEN** выполняется review
- **THEN** сформирован ровно один finding с rule `apiProcDirectCall` для этого имени, на строке первого вхождения

#### Scenario: Вызов в нижнем регистре

- **GIVEN** SQL-файл с `EXEC api_FinOper_FindLstByID @ID = 1`, где владелец по индексу — другой продукт
- **WHEN** выполняется review
- **THEN** сформирован finding с rule `apiProcDirectCall`, severity 1

### Requirement: API_EXEC вне фасадного скрипта

Система SHALL обнаруживать использование макроса `API_EXEC` в скриптах, имя файла которых (без учёта регистра) не начинается с префикса `FCD_`, `Facade_`, `API_` или `_fcd_`, и формировать finding `apiExecOutsideFacade` severity 1. Обоснование: препроцессор Diasoft раскрывает `API_EXEC` только в скриптах с этими префиксами (регистронезависимо — боевые фасады поставки используют lowercase `fcd_*.sql`); в остальных скриптах макрос остаётся нераскрытым и вызов не выполняется. Вхождения макроса в комментариях и строковых литералах не учитываются. Префикс `_fcd_` включён для seed-шаблонов генерации фасадов (`_fcd_tpl_seed.sql`). Файл целиком либо является фасадным скриптом, либо нет, поэтому finding MUST формироваться не более одного раза на файл — на строке первого вхождения макроса.

#### Scenario: API_EXEC в обычном скрипте

- **GIVEN** SQL-файл `CON_STP_SaveObject.sql` (префикс не `FCD_`/`Facade_`/`API_`) с вызовом `API_EXEC(API_FinOper_FindLstByID, @RetVal, ...)`
- **WHEN** выполняется review
- **THEN** сформирован finding с rule `apiExecOutsideFacade`, severity 1

#### Scenario: API_EXEC в фасаде

- **GIVEN** SQL-файл `FCD_Con_FO_FindLstByID.sql` с вызовом `API_EXEC(API_FinOper_FindLstByID, @RetVal, ...)`
- **WHEN** выполняется review
- **THEN** finding `apiExecOutsideFacade` не формируется

#### Scenario: API_EXEC в lowercase-фасаде

- **GIVEN** SQL-файл `fcd_Log.sql` (lowercase) с вызовом `API_EXEC(...)`
- **WHEN** выполняется review
- **THEN** finding `apiExecOutsideFacade` не формируется

#### Scenario: API_EXEC в Facade-скрипте

- **GIVEN** SQL-файл `Facade_Con_LoanData.sql` с вызовом `API_EXEC(...)`
- **WHEN** выполняется review
- **THEN** finding `apiExecOutsideFacade` не формируется

#### Scenario: API_EXEC в seed-шаблоне фасада

- **GIVEN** SQL-файл `_fcd_tpl_seed.sql` с вызовом `API_EXEC(...)`
- **WHEN** выполняется review
- **THEN** finding `apiExecOutsideFacade` не формируется

#### Scenario: API_EXEC в API-скрипте

- **GIVEN** SQL-файл `API_Credit_InitEvent.sql` с вызовом `API_EXEC(...)`
- **WHEN** выполняется review
- **THEN** finding `apiExecOutsideFacade` не формируется

#### Scenario: API_EXEC в комментарии

- **GIVEN** SQL-файл `CON_STP_SaveObject.sql` (не фасад), где `API_EXEC` встречается только внутри комментария `-- API_EXEC(...)` или блока `/* API_EXEC(...) */`
- **WHEN** выполняется review
- **THEN** finding `apiExecOutsideFacade` не формируется

#### Scenario: Несколько вхождений в одном файле

- **GIVEN** SQL-файл `CON_STP_SaveObject.sql` (не фасад) с тремя вызовами `API_EXEC(...)` на разных строках
- **WHEN** выполняется review
- **THEN** сформирован ровно один finding с rule `apiExecOutsideFacade`, на строке первого вхождения

### Requirement: Включённое отладочное профилирование

Система SHALL обнаруживать в проверяемом файле активную препроцессорную директиву `#define PROFILE` (директиву, не находящуюся в комментарии — строчном `--` или блочном `/* */` — и не входящую в строковый литерал), совместно с которой в файле присутствует хотя бы одна точка профилирования, и формировать finding `debugProfileEnabled` severity 1. Точка профилирования — это прямой вызов макроса `PROFILE_BEGIN`, `PROFILE_BEGIN_EX`, `PROFILE_TIME`, `PROFILE_TIME_EX`, `PROFILE_TIME_VAR1`, `PROFILE_TIME_VAR2`, `PROFILE_TIME_VAR3`, `PROFILE_END` или `PROFILE_END_EX`, либо каркасный макрос-носитель, тело которого в общем заголовке `MACROS.H` разворачивается в профилировочные вызовы: `RETURN_PROFILE`, `RETURN_PROFILE_EX`, `DCL_PROC_BODY`, `DCL_PROC_END`, `COMMIT_TRAN`, `__END_TRAN__`, `__BEGIN_PROCEDURE__`, `__END_PROCEDURE__`, `__CHECK_ERROR__`, `M_TRACE_DCL_PROC_END_START`. Если файл содержит активный `#define PROFILE`, но точек профилирования в нём нет, finding MUST NOT формироваться: без точек макросам нечего разворачивать, профилирования не будет. Если файл содержит директиву `#include <macros.h>` (без учёта регистра), а первый активный `#define PROFILE` расположен в файле после неё, finding MUST NOT формироваться: препроцессор обрабатывает заголовок линейно, и к моменту обработки `MACROS.H` макрос `PROFILE` ещё не определён — профилировочные макросы уже развернуты в пустые строки, поздний define ничего не включает. Директива `#define PROFILE_AVAILABLE` и директива `#undef PROFILE` данным правилом не рассматриваются (первая отличается именем макроса, вторая безопасна). Finding MUST формироваться не более одного раза на файл — на строке первого активного `#define PROFILE` в координатах исходного файла. Правило применяется к файлам с расширением `.sql` или `.h` (сравнение без учёта регистра); на файлах с другими расширениями finding MUST NOT формироваться.

#### Scenario: Активный define с явным профилировочным вызовом

- **GIVEN** SQL-файл с директивой `#define PROFILE` в первой строке и вызовами `PROFILE_BEGIN_EX('Cons_MassOverdraft - start')` / `PROFILE_END_EX(...)` в теле
- **WHEN** выполняется review
- **THEN** сформирован finding с rule `debugProfileEnabled`, severity 1, на строке первого `#define PROFILE`

#### Scenario: Активный define с каркасным макросом-носителем без явных вызовов

- **GIVEN** SQL-файл с директивой `#define PROFILE`, `#include <macros.h>` и обвязкой процедуры через `DCL_PROC_BEGIN(Имя)` + `DCL_PROC_BODY`/`DCL_PROC_END`, без явных `PROFILE_*` вызовов в исходнике
- **WHEN** выполняется review
- **THEN** сформирован finding с rule `debugProfileEnabled`, severity 1 — `DCL_PROC_BODY`/`DCL_PROC_END` разворачиваются в `PROFILE_BEGIN_EX`/`PROFILE_END_EX`

#### Scenario: Закомментированный define

- **GIVEN** SQL-файл с закомментированной директивой `-- #define PROFILE` и вызовами `PROFILE_BEGIN_EX(...)`/`PROFILE_END_EX(...)`
- **WHEN** выполняется review
- **THEN** finding `debugProfileEnabled` не формируется — макросы разворачиваются в пустую строку

#### Scenario: Define отсутствует

- **GIVEN** SQL-файл с `#include <macros.h>` и вызовами `PROFILE_BEGIN_EX('Cons_AimCnt_Delete - start')`/`PROFILE_END_EX(...)`, без директивы `#define PROFILE`
- **WHEN** выполняется review
- **THEN** finding `debugProfileEnabled` не формируется

#### Scenario: Активный define без точек профилирования

- **GIVEN** SQL-файл с активной директивой `#define PROFILE` и `#include <macros.h>`, но без прямых `PROFILE_*` вызовов и без каркасных макросов-носителей
- **WHEN** выполняется review
- **THEN** finding `debugProfileEnabled` не формируется — профилирования в этом файле не будет

#### Scenario: Define в блочном комментарии

- **GIVEN** SQL-файл, где `#define PROFILE` находится внутри блочного комментария `/* ... */`, и с вызовом `PROFILE_TIME(...)`
- **WHEN** выполняется review
- **THEN** finding `debugProfileEnabled` не формируется

#### Scenario: Define в строковом литерале

- **GIVEN** SQL-файл со строкочным литералом `select '#define PROFILE'` и с активной директивой `#define PROFILE` выше по тексту
- **AND** файл содержит вызов `PROFILE_END_EX(...)`
- **WHEN** выполняется review
- **THEN** сформирован ровно один finding — на строке активной директивы, вхождение внутри литерала не учитывается

#### Scenario: Определение PROFILE_AVAILABLE не является нарушением

- **GIVEN** SQL-файл с директивой `#define PROFILE_AVAILABLE` и вызовами `PROFILE_BEGIN_EX(...)`
- **WHEN** выполняется review
- **THEN** finding `debugProfileEnabled` не формируется — правило проверяет только `#define PROFILE`

#### Scenario: Несколько активных define в одном файле

- **GIVEN** SQL-файл с тремя активными директивами `#define PROFILE` на строках 1, 40 и 120 и с точками профилирования
- **WHEN** выполняется review
- **THEN** сформирован ровно один finding `debugProfileEnabled` — на строке 1 (первое вхождение)

#### Scenario: Include-заголовок с активным define

- **GIVEN** `.h`-файл с активной директивой `#define PROFILE`, вызовами `PROFILE_BEGIN_EX(...)`/`PROFILE_END_EX(...)` в теле включаемых макросов
- **WHEN** выполняется review этого файла
- **THEN** сформирован finding с rule `debugProfileEnabled`, severity 1

#### Scenario: Директива undef PROFILE безопасна

- **GIVEN** SQL-файл с директивой `#undef PROFILE` и вызовами `PROFILE_BEGIN(...)`
- **WHEN** выполняется review
- **THEN** finding `debugProfileEnabled` не формируется

#### Scenario: Define после включения macros.h

- **GIVEN** SQL-файл с `#include <macros.h>` в строке 2, активным `#define PROFILE` в строке 5 и вызовом `PROFILE_TIME_EX(...)` в строке 105
- **WHEN** выполняется review
- **THEN** finding `debugProfileEnabled` не формируется — заголовок раскрыл профилировочные макросы в пустые строки до срабатывания define

#### Scenario: Расширение SQL в верхнем регистре

- **GIVEN** файл `LastDateCalc_New.SQL` (расширение в верхнем регистре) с активным `#define PROFILE` и точками профилирования
- **WHEN** выполняется review
- **THEN** сформирован finding с rule `debugProfileEnabled`, severity 1

#### Scenario: Файл с другим расширением

- **GIVEN** файл `script.inc` с активным `#define PROFILE` и точкой профилирования
- **WHEN** выполняется review
- **THEN** finding `debugProfileEnabled` не формируется — правило применяется только к `.sql`/`.h`

### Requirement: Запрет представлений в серверном коде

Система SHALL формировать finding `viewUsageInServerCode` (severity 1) для
каждого обращения SQL-файла к представлению (VIEW) в DML-контексте
(SELECT/INSERT/UPDATE/DELETE/LOG). Finding MUST указывать имя представления,
файл и строку обращения. Правило применяется ко всем SQL-файлам, принимаемым
review (`.sql`, `.h`).

Представлением считается имя, для которого в индексе существует фрагмент
`create [or replace] view <имя>` (SQL-скрипт любого продукта или ветки:
представления живут в общем namespace БД, сопоставление по имени без
product-scope). Схемный префикс в определении (`public.`) MUST
отбрасываться. В обращении SQL-парсер извлекает последний сегмент
dotted-имени (`from dbo.X` даёт ссылку на `X`), поэтому квалифицированные
обращения к view распознаются и дают finding (прежде — известный FN
срезания до первого токена). Если парсер сохранил префикс в извлечённом
имени, префикс (`dbo.`) MUST отбрасываться при сопоставлении. Сравнение
имён MUST быть регистронезависимым. Findings дедуплицируются по имени и
строке обращения (как у `tableExistsInMetadata`).

Проверка MUST применять те же исключения ложных ссылок, что и
`tableExistsInMetadata`: временные таблицы `#`/`##`, курсоры файла,
триггерные pseudo-таблицы, системные каталоги, placeholder-токены, имена
внутри строковых литералов.

Ошибка получения множества имён представлений из БД MUST приводить к
пропуску проверки без падения review (fail-open: бан-правило при сбое не
формирует ложных findings).

#### Scenario: SELECT из представления в серверной процедуре

- **GIVEN** SQL-файл содержит `select ... from tfund`, и в индексе есть фрагмент `create view tfund`
- **WHEN** выполняется review
- **THEN** сформирован finding с rule `viewUsageInServerCode`, severity 1
- **AND** в finding указаны имя `tfund`, файл и строка обращения

#### Scenario: Квалифицированное обращение к view

- **GIVEN** SQL-файл содержит `select ... from dbo.tfund`, и в индексе есть фрагмент `create view tfund`
- **WHEN** выполняется review
- **THEN** сформирован finding с rule `viewUsageInServerCode` для `tfund`
- **AND** префикс `dbo` не попадает в findings

#### Scenario: UPDATE представления

- **GIVEN** SQL-файл содержит `update Batch set ...`, и в индексе есть фрагмент `create view Batch`
- **WHEN** выполняется review
- **THEN** сформирован finding с rule `viewUsageInServerCode`, severity 1

#### Scenario: Определение представления не является нарушением

- **GIVEN** SQL-файл содержит `create view Batch as select ... from tPropertyUsr, tUserResSel`
- **AND** тела view обращаются к обычным таблицам (не view)
- **WHEN** выполняется review
- **THEN** finding `viewUsageInServerCode` по факту определения view и по обращениям к обычным таблицам не формируется

#### Scenario: View поверх view

- **GIVEN** SQL-файл содержит `create view vA as select ... from vB`, и `vB` определена как view в индексе
- **WHEN** выполняется review
- **THEN** сформирован finding `viewUsageInServerCode` для обращения к `vB`

#### Scenario: Схемный префикс отбрасывается

- **GIVEN** в индексе view определена фрагментом `create or replace view public.tinstracclink`
- **AND** SQL-файл обращается к `tinstracclink` в `SELECT`
- **WHEN** выполняется review
- **THEN** сформирован finding `viewUsageInServerCode` для `tinstracclink`

#### Scenario: Обычная таблица не даёт finding

- **GIVEN** SQL-файл обращается к `tContract` в `SELECT`, и `tContract` — таблица (не view)
- **WHEN** выполняется review
- **THEN** finding `viewUsageInServerCode` не формируется

#### Scenario: Ошибка БД не валит review

- **GIVEN** запрос множества имён представлений к БД завершается ошибкой
- **WHEN** выполняется review
- **THEN** review завершается успешно
- **AND** findings `viewUsageInServerCode` не формируются

### Requirement: Закрытие блочного комментария шапки в построчных сканерах

Система SHALL в построчных сканерах deploy-stoppers `indexWrong`, `updateOnlyVar`, `pTableSpid`, `forceOrder2Tbl`, `saveTran`, `useDrop`, `mathOperations`, `existsWithAndInIf`, `indexExistsInDB`, `varcharSize` обрабатывать закрытие активного блочного комментария (`*/`) раньше проверки строчного комментария (`--`). Если строка закрывает блочный комментарий и после `TrimSpace` начинается с `--` (например, `-------------------------------------------------------------------*/`), она MUST закрывать блочный комментарий, а не считаться строчным комментарием; оставшийся после `*/` текст строки и последующие строки SHALL анализироваться правилом обычным образом. Блочный комментарий без `*/` до конца файла MUST по-прежнему скрывать последующий код. Строчный комментарий `--` вне блочного комментария MUST по-прежнему игнорироваться.

#### Scenario: Строка закрытия на дефисах не скрывает DELETE от indexWrong

- **GIVEN** SQL-файл, где шапка открыта `/*---`, а закрыта строкой `-------------------------------------------------------------------*/`, после чего идёт `delete pBPConsCoolingOff from pBPConsCoolingOff M_ROWLOCK_INDEX(XPKpBPConsCoolingOff) where SPID = @@spid and BankProductID = @BankProductID`
- **AND** у таблицы есть индексы `XPKpBPConsCoolingOff (SPID, AutoID)` и `XIE1pBPConsCoolingOff (SPID, BankProductID, AmountMin)`
- **WHEN** выполняется review
- **THEN** сформирован finding `indexWrong`, severity 1, на строке `delete`
- **AND** сообщение указывает `XIE1pBPConsCoolingOff` как более подходящий индекс
- **AND** `Object` finding равен `pbpconscoolingoff.xpkpbpconscoolingoff`

#### Scenario: Код после шапки виден остальным сканерам deploy-stoppers

- **GIVEN** SQL-файл с шапкой, закрытой строкой на `--`, после чего идёт `create procedure MyProc`, а в теле процедуры — `SAVE TRAN MySavePoint`, `DROP TABLE tTemp` и `DECLARE @Var VARCHAR`
- **WHEN** выполняется review
- **THEN** сформированы findings `saveTran`, `useDrop` и `varcharSize`, severity 1

#### Scenario: Незакрытый блочный комментарий по-прежнему скрывает код

- **GIVEN** SQL-файл с `/*` без закрывающего `*/` перед `SAVE TRAN MySavePoint`
- **WHEN** выполняется review
- **THEN** finding `saveTran` не сформирован

#### Scenario: Строчный комментарий вне блока по-прежнему игнорируется

- **GIVEN** SQL-файл с `-- SAVE TRAN MySavePoint`
- **WHEN** выполняется review
- **THEN** finding `saveTran` не сформирован

### Requirement: Маскировка блочных комментариев в сканерах insertRowLock, useSelectAll, truncTbl, deferredUpdate, memoryUniqueIndexUpdate и inSubQuery

Система SHALL игнорировать текст внутри блочных комментариев `/* ... */` при анализе правилами `insertRowLock`, `useSelectAll`, `truncTbl`, `deferredUpdate`, `memoryUniqueIndexUpdate`, `inSubQuery` — в том числе когда комментарий открывается на предыдущей строке, закрывается на последующей или вложен в середину оператора. Текст после хвостового строчного комментария (`-- ...`) в строке с кодом MUST также игнорироваться этими правилами. Код вне комментариев SHALL анализироваться этими правилами без изменения поведения: finding по оператору с комментарием внутри (например, `INSERT ... /* comment */ SELECT ...`) формируется по кодовым частям оператора. Блочный комментарий без закрывающего `*/` до конца файла MUST скрывать весь последующий код от этих правил.

#### Scenario: INSERT внутри многострочного блочного комментария не даёт insertRowLock

- **GIVEN** SQL-файл, где на отдельной строке открывается `/*`, ниже идёт `insert pGL_ReportFieldValues (SPID, ObjectID) select SPID = 666, ObjectID = 1 union all select SPID = 666, ObjectID = 2` без `M_WITH_ROWLOCK`, и блок закрывается `*/`
- **WHEN** выполняется review
- **THEN** finding `insertRowLock` не сформирован

#### Scenario: Закомментированный UPDATE индексированной p-таблицы не даёт deferredUpdate

- **GIVEN** SQL-файл, где внутри `/* ... */` расположен `update pContract set Note = Note + 'x' from pContract M_ROWLOCK_INDEX(XIE1pContract) where SPID = @@spid`, а колонка `Note` входит в индекс `XIE1pContract`
- **WHEN** выполняется review
- **THEN** finding `deferredUpdate` не сформирован

#### Scenario: Закомментированный SELECT с подзапросом IN не даёт inSubQuery

- **GIVEN** SQL-файл, где внутри `/* ... */` расположен `select 1 where ID in (select ID from tContract)`
- **WHEN** выполняется review
- **THEN** finding `inSubQuery` не сформирован

#### Scenario: Хвостовой строчный комментарий на строке кода игнорируется

- **GIVEN** SQL-файл со строкой `select A, B from tContract -- старый вариант: select * from tContract`
- **WHEN** выполняется review
- **THEN** finding `useSelectAll` не сформирован

#### Scenario: Комментарий внутри оператора не мешает анализу кодовых частей

- **GIVEN** SQL-файл с реальным оператором `insert pContract (SPID, ID) /* колонки и значения */ select SPID = @@spid, ID = 1` без `M_WITH_ROWLOCK`
- **WHEN** выполняется review
- **THEN** finding `insertRowLock` сформирован на строке оператора, `Object` равен `pContract`

#### Scenario: TRUNCATE TABLE внутри блочного комментария не даёт truncTbl

- **GIVEN** SQL-файл, где внутри `/* ... */` расположен `truncate table tContract`
- **WHEN** выполняется review
- **THEN** finding `truncTbl` не сформирован

#### Scenario: Закомментированный UPDATE полей уникального индекса in-memory таблицы не даёт memoryUniqueIndexUpdate

- **GIVEN** SQL-файл, где внутри `/* ... */` расположен `update pTmpObject set SPID = 1`, таблица `pTmpObject` объявлена таблицей в памяти, а колонка `SPID` входит в её уникальный индекс
- **WHEN** выполняется review
- **THEN** finding `memoryUniqueIndexUpdate` не сформирован

#### Scenario: Незакрытый блочный комментарий скрывает последующий код

- **GIVEN** SQL-файл, где `/*` открывается и не закрывается до конца файла, а после него расположены `insert pContract (SPID) select SPID = @@spid` без `M_WITH_ROWLOCK` и `select * from tContract`
- **WHEN** выполняется review
- **THEN** findings `insertRowLock` и `useSelectAll` не сформированы

#### Scenario: Код вне комментариев по-прежнему даёт findings

- **GIVEN** SQL-файл, где после закрытия блочного комментария `*/` идут `select * from tContract` и `truncate table tContract`
- **WHEN** выполняется review
- **THEN** сформированы findings `useSelectAll` и `truncTbl` на соответствующих строках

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

## Related code

- `internal/review/types.go` — типы `Finding`, `RuleID`, `Severity`, константы правил
- `internal/review/catalog.go` — каталог правил (ruleCatalog), единый источник rule metadata
- `internal/review/review_rules.go` — реализация проверок (deploy stoppers)
- `internal/review/runner.go` — review runner и execution pipeline
- `internal/review/review_parser.go` — SQL-парсер для review (split statements, CASE tracking)
- `internal/review/review_helpers.go` — вспомогательные функции
- `internal/review/review_lookup.go` — lookup-функции для типов данных и макросов
- `cmd/review.go` — CLI command `review`

## Notes

- Deploy stoppers имеют severity=1 — критические ошибки, блокирующие деплой
- По умолчанию `codebase review` проверяет все deploy stoppers
- Флаг `--rules` позволяет указать конкретные правила для проверки
- Флаг `--min-severity` позволяет понизить порог до severity 2 или 3
- Правило `execNotExistsProc` требует подключения к БД для проверки существования процедур
- Execution-слой `internal/reviewsvc/runtime.go` — общая точка входа для CLI (`cmd/review.go`) и MCP-инструмента `codebase_review_sql`; устраняет дублирование оркестрации. Поведение review-команд специфицировано здесь на уровне правил; транспорт MCP — в `mcp-server/mcp-transport-tools`.
