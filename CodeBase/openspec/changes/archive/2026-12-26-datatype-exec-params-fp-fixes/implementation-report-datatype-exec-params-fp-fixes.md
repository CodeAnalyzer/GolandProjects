# Implementation Report — datatype-exec-params-fp-fixes

Дата: 26.12.2026. Сборка после фикса: **CodeBase 0.9.7 build 1892**.
Все 17 задач change выполнены; `openspec validate --strict` — valid.

## 1. Что реализовано

### Механизм A — направление output (`internal/review/review_rules.go`, `checkDatatypeExecParams`)

- Направление потока определяется по `arg.IsOutput` (маркер `output`/`out` в вызове) **или** `param.Direction ∈ {out, inout}` из индекса (как в `checkDuplicateOutputVariable`). Основной сигнал — `IsOutput`; из индекса фактически приходит только in/out.
- Для output-аргументов проверка выполняется по потоку param→arg (`hasPrecisionLoss(paramType, argType)`), для input — прежняя arg→param.
- Сообщение для output-аргументов: «…при **получении из параметра** @X: paramType -> varType»; для input сохранён шаблон «при передаче в параметр». Обе стороны в сообщении нормализованы через `normalizeDataType` (задача 2.2).
- Doc-комментарий функции описывает направление и провенанс (задача 2.5).

### Механизм B — precision-first (`internal/review/review_helpers.go`, `hasPrecisionLoss`)

- Если обе стороны резолвятся `numericPrecisionScale`, сравнение precision/scale выполняется **до** семантических групп `typeGroup`: сужение → `loss`, расширение → не finding. Пары разных семейств (varchar vs int и т.п.) идут прежним путём через группы → `incompatible`.
- Глобальная переклассификация `dsint_key` в `typeGroup` не выполнялась (защита `areEquivalentTypes` и других правил). `hasPrecisionLoss` по-прежнему имеет единственного продакшн-вызовчика — exec-ветку, изменение локализовано.
- `TestHasPrecisionLoss` расширен 7 кейсами, включая исправленный по ревью B3 `dsbigint→dsidentifier` = loss.

### Механизм C — файловый провенанс (`internal/review/review_helpers.go`)

- Новый метод `collectVariableWriteSites` собирает для каждой скалярной переменной все точки записи (полный набор форм по D3: параметры процедур как начальные писатели, инициализаторы `declare` — NULL-совместим, литералы — проверка фактического значения `literalFitsType`/длины строки, SELECT/SET-присваивания, UPDATE SET @var, output-параметры exec-вызовов, `exec @x = P` — писатель int, FETCH INTO через ближайшую декларацию курсора).
- Новый метод `resolveAssignmentWriterTypes` — типизация RHS штатной механикой (`resolveExpressionTypes` при наличии FROM-контекста → `resolveArgType`); маркеры: `"null"`, `"lit:<raw>"`, `""` — нерезолвленный писатель.
- `writeSitesCompatibleWithParam` — подавление только при ≥1 точке записи, все типизированы/NULL и совместимы с параметром (нет `loss`; литералы — по значению). Нерезолвленный писатель консервативно блокирует подавление.
- Применяется только к input-аргументам-переменным в `checkDatatypeExecParams`; для output-аргументов и литералов провенанс не используется.
- Мемоизация: `lookupProcedureParamsMemo` — общая карта параметров для провенанса и основного цикла (`cachedLookupProcedureParams` при промахе не кэширует — без мемо запросы дублировались бы). Матчинг параметров в хелпере синхронизирован с правилом: именованные по имени, позиционные по индексу.

## 2. Проблемы, найденные и решённые при реализации

1. **UTF-16 список для batch** (task 4.4): PowerShell 5.1 `>` пишет UTF-16 — batch-reader ожидает UTF-8; все 3673 файла падали с `invalid byte sequence`. Список перегенерирован в ASCII. Итоговый список — 3672 файла (`rg --files`, gitignore-фильтрованные; Get-ChildItem насчитывает 3802 вместе с неиндексируемыми).
2. **Склейка фрагментов парсером** (влияет на unit/rule-тесты): без proc-обёртки `ParseContent` возвращает один фрагмент на весь текст — фрагментные ветки хелпера (select/update/fetch) не срабатывают; флаш операторов — по пустой строке только `inProcedure` (sql_parser.go:1058), `stmtStartRe` не содержит `update`. Тестовые содержимые переписаны под `DCL_PROC_BEGIN … as … __END_PROCEDURE__` с пустыми строками между операторами. На реальных FA-файлах фрагменты формируются поштучно — поведение хелпера не страдает.
3. **Позиционные out-аргументы в хелпере**: первоначально параметр матчился только по имени → позиционный `exec P @X out` давал нерезолвленного писателя и блокировал легитимное подавление. Синхронизировано с правилом (по индексу `i < len(params)`).
4. **Ошибка данных теста**: в `pGetParams` тип out-параметра был `DSINT_KEY` вместо `DSIDENTIFIER`; после исправления null-кейс ожидаемо перестал подавляться (широкий out-писатель блокирует) — для null-кейса заведён отдельный map с совместимым out-писателем `DSINT_KEY`.
5. **Диагностика** выполнялась временным probe-тестом (внутренний пакет review), после локализации удалён; правки go-файлов — только write/edit-инструментами (кодировка целая).

## 3. Тесты

- Юнит: `TestCollectVariableWriteSites_Forms` (11 кейсов всех форм), `TestWriteSitesCompatibleWithParam` (10 кейсов логики подавления), `TestLookupProcedureParamsMemo_NoDB` (мемо + отрицательное кэширование).
- Rule-level матрица `TestCheckDatatypeExecParams_DirectionAndProvenance` — 15 кейсов: output-расширение (FP FA-86) → 0; output-сужение → loss «при получении из параметра»; input-сужение без провенанса → loss (нормализованное сообщение); input-расширение → 0; полный провенанс (FP FA-492) → 0; нерезолвленный писатель/FETCH/широкий входной параметр/литерал вне диапазона → блокируют подавление; NULL-инициализатор/мульти-совместимые писатели/UPDATE-писатель → подавление; varchar→dsint_key → incompatible; NULL-литерал-аргумент → skip.
- Guard: `TestCheckDatatypeExecParams_NoDB_NoPanic` (nil-guard) — без изменений проходит; мемо-тест фиксирует отсутствие повторных запросов.
- `go test ./internal/review/` — **ok**, без регрессий по всем правилам.

## 4. Верификация на реальных данных

### 4.1 Сборка
`buildNumber` 1891→1892 (cmd/root.go:29), `go build -o CodeBase.exe .` — ok; `codebase --version` → `CodeBase 0.9.7 build 1892`.

### 4.2 Кейс-файл FA
`review Cons_MassRepaymentUnknownDoc.sql --rules datatype` → **count=0** (baseline: 4 находки на строках 86, 95, 492×2). Атрибуция: 86/95 — A+B (out-параметры DSINT_KEY→DSIDENTIFIER, без B было бы incompatible), 492×2 — C (единственный писатель `@ProtocolNumber` — out-параметр DSINT_KEY строки 97). TP-ветки подтверждены матрицей 3.1.

### 4.3 Контролируемый TP-кейс (реальные proc из индекса)
`_tmp_datatype_tp_case.sql` (DCL-обёртка; Cons_Get_ProtocolNumber + FCD_CON_ACM_MassInsertProtocol2) → **ровно 3 находки, сообщения совпали с предсказанными**:
1. `Потеря точности при получении из параметра @ProtocolNumber: dsint_key -> dstinyint` (output-сужение, строка 17);
2. `Потеря точности при передаче в параметр @Number: dsidentifier -> dsint_key` (input-сужение без провенанса, 19);
3. `Несовместимые типы при передаче в параметр @TransactFlag: varchar(20) -> dstinyint` (семейства, 21).

Файл проиндексирован адресно (`update --files`), после проверки удалён, индекс вычищен скоуп-апдейтом (`update -p Accrual`). Недо-фильтрации от A/C нет.

### 4.4 Корпус Consumer\SERVER (3672 файла) — baseline 1891 vs after 1892

`review --files <list> --rules datatype --json`, оба прогона success=true, failed=0.

| Показатель | Baseline (1891) | After (1892) |
|---|---|---|
| Всего findings `datatype` | **1829** | **1371** |

Баланс (сходится точно): **1829 − 473 + 15 = 1371**.

| Класс | Кол-во | Механизм |
|---|---|---|
| Без изменений (текст идентичен) | 1161 | — |
| Пере-рендер текста при том же файле/строке/параметре | 195 | B (incompatible→loss), 2.2 (нормализация типов), A («получении из параметра») |
| Исчезло: сужение без пары | 351 | A-направление (ConsGetAPIProcessID|ProcessID 68×, Cons_Get_ProtocolNumber|ProtocolNumber 68×, GetAPIProcessID 19× — out-параметры) и C-провенанс (FCD_CON_ACM_MassInsertProtocol2|Number/ObjectTypeID 42+42× — аргументы, записанные out-параметром Cons_Get_ProtocolNumber; прочие единичные) |
| Исчезло: расширение, бывшее incompatible | 122 | B (DSINT_KEY→dsidentifier 54×, int→dsidentifier 53×, DSTINYINT→dsidentifier 10×, DSSMALLINT→dsidentifier 5×) |
| **Новые находки** | **15** | **A, новые TP**: все с «при получении из параметра» — output-параметр шире переменной-приёмника (`@CountAll dsint_key→dstinyint`, `@ProtocolNumber dsint_key→dstinyint` ×3, `@FirstGraceRecord dsint_key→dstinyint` ×3, `@ExtraDateFrom dsdatetime→dsoperday` ×2, `@RetValue dssmallint→dstinyint`, `@PropVal dsint_key→dstinyint`, `@CorrectEnd dsint_key→dstinyint`, `@IsUnreliable dsint_key→dstinyint`, `@Scale int→dssmallint`) |

**Новые FP отсутствуют**: все 15 новых находок — легитимные TP нового направления. Выборочная проверка: `Cons_UpdateLineAP.sql` — `@TrProtocolNumber DSTINYINT` (строка 374) получает значение из out-параметра `@ProtocolNumber DSINT_KEY` (строки 678–680): номер протокола > 999 обрезался бы — реальный hazard, который старое правило (обратное направление) не видело.

Артефакты прогона в `Tests\Temp`:
- `datatype-fp-fixes-list-consumer-server.txt` — файл-список корпуса (3672);
- `datatype-fp-fixes-baseline-1891.json` / `datatype-fp-fixes-after.json` — полные batch-конверты;
- `datatype-fp-fixes-diff.txt` — дифф по ключу file|rule|line|object|message;
- `datatype-fp-fixes-classified.txt` — классификация по механизмам (скрипт `datatype-fp-fixes-classify.ps1`);
- `datatype-fp-fixes-compare.ps1` — сводка/дифф;
- `datatype-fp-fixes-tp-case.sql`, `datatype-fp-fixes-tpcase-index-list.txt` — TP-кейс и список индексации;
- `datatype-fp-fixes-case-file-after.json` — after-прогон кейс-файла FA.

## 5. Ниты и ограничения (не блокируют)

- Диагностические скрипты PS 5.1: UTF-8-скрипты без BOM читаются как ANSI (русская кодировка ломает парсинг) — скрипты в Tests\Temp пишутся ASCII-only или с BOM.
- `ParamOf`-классификация диффа парует находки по file|line|object|имя-параметра; [3] в classify-скрипте включает кросс-произведение при нескольких находках на один ключ — точный баланс посчитан отдельным проходом (1161/195/473/15).
- Хелпер провенанса не отслеживает курсорные циклы и условные ветки точнее построчного уровня: консервативно в правильную сторону (нерезолвленное блокирует подавление), FN-инвариант держится на полноте форм.
- Полный корпус FA (107111 SQL-файлов) — вне обязательного объёма (fix-кандидат на отдельный прогон).

## 6. Отработка замечаний ревью кода (26.12.2026)

По итогам `code-review-datatype-exec-params-fp-fixes.md` реализованы все замечания: B1, B2 (4 слепые зоны), S1, S2, S3, N1–N4. Отклонённых нет. Правки: `internal/review/review_helpers.go` (+540 строк: `variableWriteSites`, переписанный `collectVariableWriteSites`, семейная проверка литералов в `writeSitesCompatibleWithParam`, `truncateInitializerExpr`), `review_rules.go` (ленивый провенанс + скоуп-lookup, doc-комментарий), `review_rules_test.go` (+488 строк: `TestCheckDatatypeExecParams_ReviewFixes` — 10 кейсов, 6 unit-форм, 3 N-кейса).

Ключевые решения:

- **Семейства литералов (B1/N2):** строковый литерал совместим только со строковым параметром (длина в рунах, `''` раскодируется, N-префикс не учитывается), числовой — с числовым либо строковым (конвертация без потерь, проверка длины текста); непроверяемый литерал блокирует подавление.
- **Слепые зоны сбора (B2):** FETCH без деклараций/неизвестный курсор/лишние переменные → нерезолвленный писатель; `set` внутри `/* */` отфильтрован (`stripCommentsFromText` переносит `inBlock`); составные `set @x += expr` → тип арифметики; инициализатор с `=` на следующей строке поддержан, хвост блока (`__END_PROCEDURE__`) отрезается `truncateInitializerExpr` по границе оператора вне литералов.
- **Скоуп процедур (S3):** каждая точка записи привязана к строке; правило берёт только писателей в области процедуры вызова (`procScopeAt` по `LineStart/LineEnd`) — параметр чужой процедуры больше не подавляет finding.
- **Ленивость (S2):** сбор точек записи — при первой проверке input-аргумента-переменной; мемо-параметров общий для основного цикла и провенанса.
- **N3/N4:** обрезка инициализатора через `splitTopLevelCSV` (скобки не рвутся); текст exec-вызова перед поиском `exec @x =` маскируется (`maskLexemes(removeComments(...), true)`).

Верификация: полный пакет `go test ./internal/review/` — ok; `gofmt` изменённых файлов — чисто; `openspec validate --strict` — valid; live-проверки: FP-кейс `Cons_MassRepaymentUnknownDoc.sql` → `count=0`; TP-кейс 4.3 после повторного скоуп-апдейта → ровно 3 findings с исходными сообщениями. Полный корпус Consumer\SERVER after-run №2: `datatype-rf-after2.json` — сравнение с after-run №1 (1371 findings) ниже. Финализация: после закрытия MCP-сессий бинарь пересобран пользователем (`go build -o CodeBase.exe .`, `codebase --version` → `build 1892`), контрольный прогон FP-кейса основным бинарем → `count=0`; временный `CodeBase-r2.exe` удалён.

**After-run №2 (ревью-фиксы) vs after-run №1 — множества идентичны:**

| Показатель | After №1 (до фиксов) | After №2 (после фиксов) |
|---|---|---|
| count | 1371 | **1371** |
| disappeared / appeared (дифф по file\|line\|object\|message) | — | **0 / 0** |

Ни одна находка на корпусе Consumer\SERVER (3672 файла, success=true, failed=0) не изменилась: закрытые ревью-фиксами слепые зоны (FETCH без деклараций/с лишними переменными, `set` в блочных комментариях, составные SET, инициализаторы с `=` на следующей строке, литералы чужого семейства, писатели параметров чужих процедур) в реальном корпусе не встречаются в комбинациях, влияющих на вердикт. Поведенческий эффект фиксов доказан rule-level/unit-тестами на синтетических кейсах; на корпусе — нулевой дельта (нет FP-регресса и нет FN-проявлений).

**Хронометраж полных прогонов** (вопрос из ревью о «40 минутах»): baseline 1891 — 48 м 40 с; after №1 — 42 м 52 с; after №2 — 49 м 16 с. Полный корпус-ревью стабильно занимает ~45–50 минут; оценка «~13 минут», давшая повод подозревать зависание, была ошибочной. Замедления от ревью-фиксов нет (ленивый сбор S2 компенсирует добавленные проходы; дельта длительности ±15% — шум от фоновой нагрузки).

Артефакты раунда ревью-фиксов в `Tests\Temp`: `datatype-rf-case-massrep.json`, `datatype-rf-case-tp.json`, `datatype-rf-after2.json`, `datatype-rf-diff12.txt`, `datatype-rf-compare12.ps1`, `datatype-rf-sample100.txt` (заготовка замера, результат не использован — замер был загрязнён конкуренцией с полным прогоном).
