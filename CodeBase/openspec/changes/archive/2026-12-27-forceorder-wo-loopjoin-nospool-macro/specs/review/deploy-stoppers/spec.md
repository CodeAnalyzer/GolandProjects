## MODIFIED Requirements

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
