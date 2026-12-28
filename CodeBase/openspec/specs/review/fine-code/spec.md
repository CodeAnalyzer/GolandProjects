# Fine Code

## Purpose

Статический анализ SQL-файлов для выявления рекомендаций по качеству кода (severity=3): 4 правила — использование таблиц/p-таблиц/процедур из других продуктов и потенциальная потеря точности при assignment/conversion.

## Requirements

### Requirement: Использование таблиц из других продуктов

Система SHALL обнаруживать использование таблиц из других продуктов Diasoft и формировать finding `foreignTablesUsing`.

#### Scenario: Таблица из другого продукта

- **GIVEN** SQL-файл с `SELECT * FROM OtherProduct.tTable` где `OtherProduct` отличается от текущего продукта
- **WHEN** выполняется review с `--min-severity 3`
- **THEN** сформирован finding с rule `foreignTablesUsing`, severity 3, с указанием имени таблицы

### Requirement: Использование p-таблиц из других продуктов

Система SHALL обнаруживать использование p-таблиц (препроцессированных таблиц) из других продуктов и формировать finding `foreignPTablesUsing`.

#### Scenario: p-таблица из другого продукта

- **GIVEN** SQL-файл с `SELECT * FROM pOtherProduct_tTable` где префикс указывает на другой продукт
- **WHEN** выполняется review
- **THEN** сформирован finding с rule `foreignPTablesUsing`, severity 3

### Requirement: Вызов процедур из других продуктов

Система SHALL обнаруживать вызов процедур из других продуктов Diasoft и формировать finding `foreignProcedureUsing`. Имена вызываемых процедур с префиксом `API_` (без учёта регистра) MUST исключаться из этого правила: прямой вызов чужой API-процедуры покрывается deploy-stopper правилом `apiProcDirectCall` (см. `review/deploy-stoppers`), чтобы на один вызов не формировались два finding'а разной severity.

#### Scenario: Вызов внешней процедуры

- **GIVEN** SQL-файл с `EXEC OtherProduct_ProcName @Param = 1` где `OtherProduct_ProcName` принадлежит другому продукту
- **WHEN** выполняется review
- **THEN** сформирован finding с rule `foreignProcedureUsing`, severity 3

#### Scenario: Прямой вызов чужой API-процедуры не дублируется

- **GIVEN** SQL-файл продукта `fa-contracts` с `EXEC API_FinOper_FindLstByID @ID = 1`, где владелец по индексу — продукт `fa-administrator`
- **WHEN** выполняется review
- **THEN** сформирован finding с rule `apiProcDirectCall`, severity 1
- **AND** finding `foreignProcedureUsing` для этого вызова не формируется

### Requirement: Потенциальная потеря точности

Система SHALL обнаруживать потенциальную потерю точности при assignment (SELECT @var =, INSERT...SELECT) и conversion (convert/cast) между типами данных, и формировать finding `datatype`. При анализе `FETCH INTO` спаривание переменных FETCH с выражениями SELECT курсора MUST выполняться по ближайшей декларации курсора, расположенной выше по файлу; выражения деклараций других жизней переобъявлённого курсора в спаривании не участвуют. Список переменных FETCH MUST формироваться без учёта комментариев: переменная с хвостовым однострочным комментарием (`--`) или блочным комментарием (`/* */`) на своей строке участвует в спаривании наравне с остальными; пустые строки (в том числе ставшие пустыми после удаления комментариев, например закомментированная переменная) список переменных не прерывают. Список переменных FETCH MUST завершаться на первой непустой (после удаления комментариев) строке, которая не начинается с `@` или запятой — в том числе standalone-вызов макроса Diasoft (`M_*`), вызов профайлера (`PROFILE_TIME_*`) или функции, — склеенный парсером с FETCH в один фрагмент или нет: переменные до неё участвуют в спаривании полностью. При UNION в SELECT декларации спаривание MUST выполняться с выражениями первой ветки: выражения веток после первого top-level `union` в спаривании не участвуют. При разрешении типа колонки-приёмника из индекса система MUST выбирать определение колонки по приоритету: определение из анализируемого файла, затем определение из продукта и ветки анализируемого файла, затем определение из разрешённой области продукта-кандидата (по профилю dsinfo или default-ветке; для EXT-продуктов — объединение `develop ∪ prj` по `review/review-scope`), затем определение из продукта анализируемого файла, затем из default-ветки продукта-кандидата, затем самое свежее глобальное определение. Определение из ветки того же продукта вне разрешённой области MUST NOT иметь приоритет над определением из разрешённой области. Finding `datatype` MUST формироваться только по определению, выбранному согласно этому приоритету.

При анализе параметров exec-вызовов система MUST учитывать направление передачи данных: для аргумента, переданного с маркером `output` или сопоставленного параметру с направлением out, данные текут от параметра к аргументу вызывающего — проверка выполняется по направлению тип параметра → тип аргумента, и сообщение фиксирует получение значения из параметра; для остальных аргументов проверка выполняется по направлению тип аргумента → тип параметра. При сравнении числовых типов, для которых известны точность и масштаб (включая DS-псевдонимы dsint_key, dssmallint, dstinyint, dsbigint, dsidentifier, dsidentifier19), система MUST сравнивать точность и масштаб до отнесения типов к семантическим группам: сужение числового типа формирует finding о потере точности, а не о несовместимости; расширение числового типа finding не формирует; пары разных семейств (например, строка против числа) и числовые типы без известной точности и масштаба продолжают сравниваться по группам. Оба типа в сообщении exec-проверки MUST печататься в едином нормализованном виде.

Для переменной input-аргумента exec-вызова система MUST собирать все точки записи переменной в области процедуры, содержащей этот exec-вызов (в файле из одной процедуры — все точки записи файла): присваивания SET и SELECT (включая составные формы `set @x += expr`), инициализаторы declare, передача через output-параметры exec-вызовов, возвращаемое значение `exec @var = P`, FETCH INTO, UPDATE SET @var, входные параметры этой процедуры (начальная точка записи с декларированным типом); закомментированные присваивания (внутри однострочных и блочных комментариев) точками записи не являются. Точка записи, принадлежащая другой процедуре того же файла (например, её входной параметр), в проверке не участвует: сбор по всему файлу давал бы ложное подавление из-за одноимённых переменных соседних процедур. Инициализатор declare MUST распознаваться и при переносе знака `=` на следующую строку. Для писателя-литерала тип MUST проверяться по фактическому значению (помещается ли литерал в тип параметра) и по семейству типов (строковый литерал совместим только со строковым параметром, числовой — с числовым или строковым), а не только по номиналу типа; NULL-инициализатор считается совместимым с любым параметром. Если найдена хотя бы одна точка записи и каждая из них типизирована (или является NULL-инициализатором) и совместима с типом параметра без потери точности, finding не формируется; если хотя бы одна точка записи не резолвится по типу или несовместима с параметром, проверка выполняется по декларированному типу переменной. Для output-аргументов провенанс не применяется — их поведение определяется направлением передачи.

#### Scenario: Сужение datetime к date

- **GIVEN** SQL-файл с `SELECT @DateVar = CONVERT(DSOPERDAY, @DateTimeVar)` где `@DateVar` имеет тип `DSOPERDAY`, а `@DateTimeVar` — `DSDATETIME`
- **WHEN** выполняется review
- **THEN** сформирован finding с rule `datatype`, severity 3, с сообщением о потере точности

#### Scenario: INSERT SELECT с потерей точности

- **GIVEN** SQL-файл с `INSERT INTO tTarget (DateCol) SELECT DateTimeCol FROM tSource` где `DateCol` имеет тип `DSOPERDAY`, а `DateTimeCol` — `DSDATETIME`
- **WHEN** выполняется review
- **THEN** сформирован finding с rule `datatype`, severity 3

#### Scenario: FETCH INTO с потерей точности

- **GIVEN** SQL-файл с `FETCH NEXT FROM MyCursor INTO @DateVar` где тип курсора шире типа `@DateVar`
- **WHEN** выполняется review
- **THEN** сформирован finding с rule `datatype`, severity 3

#### Scenario: FETCH INTO переобъявлённого курсора спаривается со своей декларацией

- **GIVEN** SQL-файл с первой жизнью курсора `c`: `DECLARE c CURSOR FOR SELECT ID, Amount FROM tX` и `FETCH c INTO @ID, @Amount`, где `Amount` имеет тип `DSIDENTIFIER`, а `@Amount` — `DSINT_KEY`, затем `DEALLOCATE c`; вторая жизнь: `DECLARE c CURSOR FOR SELECT ID FROM tX` и `FETCH c INTO @ID2`
- **WHEN** выполняется review
- **THEN** для `@Amount` формируется finding с rule `datatype`, severity 3, по паре выражение `Amount` → переменная `@Amount` из ближайшей декларации (первой жизни), а не пропускается из-за смещённого индексного спаривания с декларацией последней жизни

#### Scenario: Переменная с хвостовым комментарием проходит проверку типа

- **GIVEN** SQL-файл с `DECLARE c CURSOR FOR SELECT ID, Amount FROM tX` и многострочным `FETCH c INTO @ID,` / `@Amount -- комментарий после переменной`, где `Amount` имеет тип `DSIDENTIFIER`, а `@Amount` — `DSINT_KEY`
- **WHEN** выполняется review
- **THEN** для `@Amount` формируется finding с rule `datatype`, severity 3, по паре `Amount` → `@Amount`, а не пропускается из-за комментария после переменной

#### Scenario: Закомментированная переменная внутри списка не прерывает спаривание

- **GIVEN** SQL-файл с `DECLARE c CURSOR FOR SELECT ID, Amount FROM tX` и многострочным `FETCH c INTO @ID,` / `--@CommentedVar,` / `@Amount`, где средняя строка — чисто комментарий, `Amount` имеет тип `DSIDENTIFIER`, а `@Amount` — `DSINT_KEY`
- **WHEN** выполняется review
- **THEN** для `@Amount` формируется finding с rule `datatype`, severity 3, по паре `Amount` → `@Amount`: закомментированная строка стала пустой после удаления комментариев и не прервала список

#### Scenario: Последняя переменная перед макровызовом проходит проверку типа

- **GIVEN** SQL-файл с `DECLARE c CURSOR FOR SELECT ID, Amount FROM tX` и `FETCH c INTO @ID, @Amount`, за которым в том же фрагменте следует standalone-вызов макроса `M_BUSINESSLOG_BLOCK_END('>>> Итерация курсора <<<')`, где `Amount` имеет тип `DSIDENTIFIER`, а `@Amount` — `DSINT_KEY`
- **WHEN** выполняется review
- **THEN** для `@Amount` формируется finding с rule `datatype`, severity 3, по паре `Amount` → `@Amount`, а не пропускается из-за макровызова после списка переменных

#### Scenario: Последняя переменная перед вызовом профайлера проходит проверку типа

- **GIVEN** SQL-файл с `DECLARE c CURSOR FOR SELECT ID, Amount FROM tX` и `FETCH c INTO @ID, @Amount`, за которым в том же фрагменте следует standalone-вызов профайлера `PROFILE_TIME_EX('...')`, где `Amount` имеет тип `DSIDENTIFIER`, а `@Amount` — `DSINT_KEY`
- **WHEN** выполняется review
- **THEN** для `@Amount` формируется finding с rule `datatype`, severity 3, по паре `Amount` → `@Amount`, а не пропускается из-за вызова профайлера после списка переменных

#### Scenario: UNION в декларации — спаривание по первой ветке

- **GIVEN** SQL-файл с `DECLARE c CURSOR FOR SELECT ID, Amount UNION SELECT X, Y FROM tX` (from только во второй ветке; колонка `Amount` таблицы `tX` имеет тип `DSIDENTIFIER`) и `FETCH c INTO @ID, @Amount`, где `@Amount` — `DSINT_KEY`
- **WHEN** выполняется review
- **THEN** для `@Amount` формируется finding с rule `datatype`, severity 3, по паре `Amount` → `@Amount`: выражение второй позиции берётся из первой ветки (`Amount`, резолвится через таблицу `tX` из FromClause), а не смещённое спаривание с выражениями второй ветки

#### Scenario: Отсутствие ложного срабатывания на кросс-продуктовом дубликате DDL

- **GIVEN** p-таблица `pList` объявлена в продукте `fa-contracts` с колонкой `QtyType DSIDENTIFIER` и в продукте `fa-reports` с колонкой `QtyType DSINT_KEY`, при этом DDL из `fa-reports` проиндексирован позже
- **AND** анализируемый файл принадлежит `fa-contracts` и содержит `INSERT INTO pList (QtyType) SELECT ConsID FROM tSource` где `ConsID` имеет тип `DSIDENTIFIER`
- **WHEN** выполняется review
- **THEN** finding с rule `datatype` по колонке `pList.QtyType` не формируется, поскольку тип приёмника разрешён из продукта `fa-contracts`

#### Scenario: Отсутствие ложного срабатывания на дубликате DDL из другой ветки

- **GIVEN** колонка `pList.QtyType` объявлена в ветке `fa-contracts-11-01-7` продукта `fa-contracts` как `DSIDENTIFIER`, а в ветке `develop` того же продукта — как `DSINT_KEY`
- **AND** анализируемый файл принадлежит ветке `fa-contracts-11-01-7` и содержит `INSERT INTO pList (QtyType) SELECT ConsID FROM tSource` где `ConsID` имеет тип `DSIDENTIFIER`
- **WHEN** выполняется review
- **THEN** finding с rule `datatype` по колонке `pList.QtyType` не формируется, поскольку тип приёмника разрешён из целевой ветки

#### Scenario: Temp-таблица, объявленная в анализируемом файле

- **GIVEN** анализируемый файл содержит `SELECT ... INTO #Rest (RestCol)` с типом `DSBIGMONEY` и далее `INSERT INTO #Rest (RestCol) SELECT ...`
- **AND** колонка `RestCol` таблицы `#Rest` объявлена в других файлах и продуктах с иным типом
- **WHEN** выполняется review
- **THEN** тип приёмника `#Rest.RestCol` разрешается из определения в анализируемом файле

#### Scenario: Fallback на глобальное определение

- **GIVEN** анализируемый файл из продукта `fa-reports` содержит `INSERT INTO tTarget (Col) SELECT ...`, таблица `tTarget` объявлена только в продукте `fa-contracts`
- **WHEN** выполняется review
- **THEN** тип приёмника `tTarget.Col` разрешается из единственного доступного глобального определения, и проверка потери точности выполняется по нему

#### Scenario: Output-параметр exec-вызова с расширением не формирует finding

- **GIVEN** SQL-файл с `declare @ProcessID DSIDENTIFIER` и `exec ConsGetAPIProcessID @ProcessID output`, где параметр `@ProcessID` процедуры имеет тип `DSINT_KEY` и направление out
- **WHEN** выполняется review с правилом `datatype`
- **THEN** finding не формируется: данные текут от параметра (numeric 10,0) к переменной (numeric 15,0), это расширение без потери точности, а не сужение в обратную сторону

#### Scenario: Output-параметр с реальным сужением формирует finding по фактическому направлению

- **GIVEN** SQL-файл с `declare @Var DSINT_KEY` и `exec P @Var output`, где параметр `@Var` процедуры имеет тип `DSIDENTIFIER`
- **WHEN** выполняется review
- **THEN** сформирован finding с rule `datatype`, severity 3, о потере точности, с сообщением о получении значения из параметра (`Потеря точности при получении из параметра @Var: dsidentifier -> dsint_key`)

#### Scenario: Числовые псевдонимы сравниваются по точности, а не по группам

- **GIVEN** exec-вызов с input-аргументом-переменной типа `DSIDENTIFIER` и параметром типа `DSINT_KEY`, при этом провенанс переменной неполный (есть нерезолвленная точка записи)
- **WHEN** выполняется review
- **THEN** сформирован finding с rule `datatype`, severity 3, о потере точности (а не о несовместимости типов), и обе стороны в сообщении указаны в нормализованном виде (`dsidentifier -> dsint_key`)

#### Scenario: Провенанс из out-параметра подавляет finding

- **GIVEN** SQL-файл с `declare @ProtocolNumber DSIDENTIFIER`, единственная точка записи — `exec Cons_Get_ProtocolNumber @ProtocolNumber = @ProtocolNumber out` с параметром типа `DSINT_KEY`, и далее `exec P @Number = @ProtocolNumber`, где параметр `@Number` имеет тип `DSINT_KEY`
- **WHEN** выполняется review
- **THEN** finding по параметру `@Number` не формируется: все точки записи переменной типизированы и совместимы с типом параметра без потери точности (значение не может превысить точность 10,0)

#### Scenario: Неполный провенанс сохраняет проверку по декларированному типу

- **GIVEN** SQL-файл, где переменная типа `DSIDENTIFIER` передаётся в параметр типа `DSINT_KEY`, и в файле есть точка записи переменной, тип которой не резолвится
- **WHEN** выполняется review
- **THEN** сформирован finding с rule `datatype`, severity 3, по декларированному типу переменной (о потере точности)

#### Scenario: Несовместимость разных семейств сохраняется

- **GIVEN** exec-вызов с аргументом-переменной типа `varchar(20)` и параметром типа `DSINT_KEY`
- **WHEN** выполняется review
- **THEN** сформирован finding с rule `datatype`, severity 3, о несовместимых типах

#### Scenario: FETCH INTO из широкой колонки блокирует подавление провенансом

- **GIVEN** SQL-файл с `declare @X DSIDENTIFIER`, `exec P @X out` с параметром типа `DSINT_KEY`, далее `FETCH NEXT FROM c INTO @X`, где колонка курсора `c` имеет тип `DSIDENTIFIER`, и далее `exec Q @N = @X` с параметром `@N` типа `DSINT_KEY`
- **WHEN** выполняется review
- **THEN** finding по параметру `@N` формируется: точка записи FETCH INTO из широкой колонки несовместима с типом параметра, подавление провенансом невозможно

#### Scenario: NULL-инициализатор не блокирует подавление

- **GIVEN** SQL-файл с `declare @X DSIDENTIFIER = null`, единственная другая точка записи `@X` — output-параметр exec-вызова типа `DSINT_KEY`, и далее передача `@X` в параметр типа `DSINT_KEY`
- **WHEN** выполняется review
- **THEN** finding не формируется: NULL-инициализатор совместим с любым параметром и не блокирует подавление провенансом

#### Scenario: Числовое расширение на input не формирует finding

- **GIVEN** exec-вызов с input-аргументом-переменной типа `DSINT_KEY` и параметром типа `DSIDENTIFIER`
- **WHEN** выполняется review
- **THEN** finding не формируется: numeric(10,0) → numeric(15,0) — расширение без потери точности

#### Scenario: Несколько совместимых писателей подавляют finding

- **GIVEN** SQL-файл с `declare @X DSIDENTIFIER`, точками записи `set @X = @Y` (где `@Y` — `DSINT_KEY`) и `select @X = KeyCol from tX` (колонка `KeyCol` — `DSINT_KEY`), и передачей `@X` в параметр типа `DSINT_KEY`
- **WHEN** выполняется review
- **THEN** finding не формируется: все точки записи переменной типизированы и совместимы с типом параметра без потери точности

#### Scenario: Параметр другой процедуры не подавляет finding

- **GIVEN** SQL-файл с двумя процедурами: в первой — входной параметр `@X` типа `DSINT_KEY`, во второй — `declare @X DSIDENTIFIER` без других точек записи и передача `@X` в параметр типа `DSINT_KEY`
- **WHEN** выполняется review
- **THEN** для exec-вызова во второй процедуре сформирован finding по декларированному типу `@X` (потеря точности): параметр первой процедуры находится вне области процедуры вызова и подавления не даёт

### Requirement: Встроенные типы сервисных переменных нераскрытых макросов

При разрешении типов переменных для правил статического анализа система SHALL распознавать в анализируемом контенте нераскрытые макросы Diasoft, декларирующие сервисные переменные, и назначать этим переменным встроенные типы:

- нераскрытый `__BEGIN_PROCEDURE__(...)` → `@RetVal int`, `@trancount int`;
- нераскрытый `DCL_PROC_BODY(...)` (PG-стиль) → `@tran_count int`, `@err_code int`, `@msg varchar(255)`.

Встроенные типы MUST применяться только к переменным, тип которых не определён более сильными источниками: параметрами сигнатуры процедуры и явными `declare`-блоками анализируемого файла. Макрос MUST считаться нераскрытым, если его вызов присутствует в контенте текстуально (после подстановки макросов, определённых в самом файле).

#### Scenario: Потеря точности в @RetVal из нераскрытого __BEGIN_PROCEDURE__

- **GIVEN** SQL-файл с сигнатурой `DCL_PROC_BEGIN(MyProc) @Param DSIDENTIFIER as`, нераскрытым `__BEGIN_PROCEDURE__(MyProc)` и оператором `select @RetVal = max(NTFID) from pTable where SPID = @@spid`, где колонка `pTable.NTFID` имеет тип `DSIDENTIFIER`, а `declare @RetVal` в файле отсутствует
- **WHEN** выполняется review
- **THEN** формируется finding с rule `datatype`, severity 3, с сообщением о потере точности `DSIDENTIFIER -> int` для `@RetVal`

#### Scenario: Явная конвертация подавляет finding для @RetVal

- **GIVEN** SQL-файл с нераскрытым `__BEGIN_PROCEDURE__(MyProc)` и оператором `select @RetVal = convert(int, NTFID) from pTable`, где `pTable.NTFID` имеет тип `DSIDENTIFIER`
- **WHEN** выполняется review
- **THEN** finding с rule `datatype` по этому оператору не формируется

#### Scenario: Явный declare в файле переопределяет встроенный тип

- **GIVEN** SQL-файл с нераскрытым `DCL_PROC_BODY(MyProc)` и явным `declare @msg varchar(1000)` в теле процедуры
- **WHEN** выполняется review
- **THEN** тип `@msg` разрешается из declare-блока файла (`varchar(1000)`), а не из встроенного набора сервисных переменных

#### Scenario: Сервисные переменные PG-стиля получают встроенные типы

- **GIVEN** SQL-файл с нераскрытым `DCL_PROC_BODY(MyProc)` и оператором `select @err_code = max(ErrID) from pTable`, где `pTable.ErrID` имеет тип `DSBIGINT`, а `declare @err_code` в файле отсутствует
- **WHEN** выполняется review
- **THEN** формируется finding с rule `datatype`, severity 3, по паре `DSBIGINT -> int`

#### Scenario: Без макросов встроенные типы не назначаются

- **GIVEN** SQL-файл без `__BEGIN_PROCEDURE__` и без `DCL_PROC_BODY` (например, самодостаточный patch-скрипт), использующий `@RetVal` без декларации
- **WHEN** выполняется review
- **THEN** встроенные типы сервисных переменных не применяются: поведение не меняется по сравнению с прежним (тип `@RetVal` неизвестен, finding по нему не формируется)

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

## Related code

- `internal/review/review_rules.go` — реализация проверок (fine code rules)
- `internal/review/types.go` — константы правил severity 3
- `internal/review/catalog.go` — каталог правил
- `internal/review/review_helpers.go` — `collectVariableTypes`, `enrichVariableTypesFromAPI`, `hasExplicitConversion`
- `internal/review/review_lookup.go` — `FindLatestSQLColumnDefinitionType`, `lookupProcedureParams`

## Notes

- Fine code rules имеют severity=3 — рекомендации, не блокирующие деплой
- Правило `datatype` поддерживает анализ `INSERT...SELECT`, `FETCH INTO`, `EXEC @param =` и `SELECT @var =`
- Правило `datatype` учитывает параметры API_CREATE_PROC через `enrichVariableTypesFromAPI`
- Явное преобразование (convert/cast к целевому типу) подавляет finding, если нет потери точности
- Продукты Diasoft определяются через каталог продуктов в БД (`db_products.go`)
- Execution-слой `internal/reviewsvc/runtime.go` — общая точка входа для CLI (`cmd/review.go`) и MCP-инструмента `codebase_review_sql`; устраняет дублирование оркестрации. Поведение review-команд специфицировано здесь на уровне правил; транспорт MCP — в `mcp-server/mcp-transport-tools`.
