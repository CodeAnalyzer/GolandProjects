# cursor-block-fp-fixes

## Why

Review реального файла `FA/fa-contracts/LoanBureau/Server/LoanBureau/bch_cls.sql` (build 1727) даёт 21 finding, из которых 3 — ложные срабатывания одной семьи: `tableFullScan` на `@classifier` (скалярная переменная объявлена `DSVARFULLNAME`), `forceOrder2Tbl` «запрос с 5 таблицами» (реальный `from` содержит одну `#Classes`), `ansiInJoin` «comma join» на строке `select @InstrumentID = 0, @ClassifierID = 0` (в файле нет ни одного comma-join).

Общий корень: стейт-машины границ оператора и границ FROM-части в правилах не знают ключевых слов курсорного блока Diasoft (`__DECLARE_CURSOR__`, `open`, `fetch`, `close`, `deallocate`). Cursor-select без WHERE не закрывает FROM-часть, она «течёт» через `M_ISOLAT`/`open`/`fetch`, и comma-список `fetch CUR into @a, @b, ...` на нулевой глубине скобок парсится как comma-separated список таблиц FROM. Масштаб: `__DECLARE_CURSOR__` встречается в 1062 файлах одного fa-contracts — семья FP потенциально затрагивает каждый файл с курсором.

Попутно найден дефект формулировки `procParamDefValue`: сообщение («Параметр без значения по умолчанию...») и текст требования спеки описывают семантику наоборот — реализация и тесты ловят только параметры **со** значением `= NULL` без guard-присвоения в теле; сценарий в спеке («параметр без default → finding») прямо противоречит реализации.

## What Changes

- Границы оператора: `reParserStmtBoundary` расширяется ключевыми словами `open`, `fetch`, `close`, `deallocate` и макро-литералами `__DECLARE_CURSOR__`, `__FETCH_NEXT__`, `__DEALLOCATE_CURSOR__`; перед матчем маскируются `@`-идентификаторы (имя переменной — не ключевое слово: `@Close` не рвёт оператор) — буферы операторов правил (`tableFullScan`, `forceOrder2Tbl` и остальные потребители `hasStatementEnded`) перестают поглощать `fetch ... into`.
- Границы FROM: зеркало словаря границ оператора добавляется в `hasFromClauseEnded` (ansiInJoin, матчинг по границам слова) и в терминаторы конца FROM-части (`findTopLevelFromClauseBounds` и UPDATE-ветка `extractTablesFromFromClause`).
- Семантический предохранитель: `@`-префиксные имена не считаются таблицами FROM (бланкет-скип, зеркально существующему скипу `#`-таблиц); в корпусе FA реальных таблиц-переменных в FROM нет (текстовые хиты `from @` — строковые литералы лог-макросов).
- Формулировка `procParamDefValue`: сообщение finding'а, Description правила в каталоге и тело требования спеки приводятся к фактической семантике (`= NULL`-параметры без присвоения до первого использования); заголовок требования сохраняется (MODIFIED без переименования).
- Регрессионный контроль: замер до/после на реальном корпусе fa-contracts полным набором правил (границы операторов делят ~8 правил, `extractTablesFromFromClause` — ~12 вызовов).

## Capabilities

### New Capabilities

(нет)

### Modified Capabilities

- `review/deploy-stoppers`: требования «Full scan условия», «Запрос с 2+ таблицами без M_FORCEORDER» и «ANSI-89 join syntax» получают иммунитет к курсорному блоку (терминаторы границ, включая макро-формы `__FETCH_NEXT__`/`__DEALLOCATE_CURSOR__`, + `@`-имена не таблицы); требование «Параметр без значения по умолчанию» получает уточнённое тело и сценарии по фактической семантике (заголовок сохраняется).

## Impact

- Код: `internal/review/review_parser.go` (`reParserStmtBoundary`, `hasFromClauseEnded`), `internal/review/review_lookup.go` (`findTopLevelFromClauseBounds`, UPDATE-ветка `extractTablesFromFromClause`, `parseTableWithAlias`), `internal/review/review_rules.go` (сообщение `procParamDefValue`; переработка машины `checkAnsiInJoin` — закрытие FROM на начале оператора, подсчёт запятых в границах FROM-части, курсорный гард `fetch … from C`, см. D5), `internal/review/catalog.go` (Description правила `procParamDefValue`).
- Тесты: `internal/review` — юнит-тесты на курсорные кейсы (по мотивам bch_cls.sql), экванирование строковых литералов, отсутствие коллизий (`@@FETCH_STATUS`, `openrowset`), обновление тестов сообщения.
- Поведение: правила на `hasStatementEnded` (~8 циклов) и потребители `extractTablesFromFromClause` (~12 вызовов) получают более ранние разрывы буферов — возможны новые корректные findings, скрытые ранее слиянием буферов; каждый дифф до/после разбирается вручную.
- Вне области: нативный `DECLARE ... CURSOR FOR` без макроса, изменение severity правил, `M_ISOLAT` как терминатор (макрос — часть SELECT, поведение закреплено тестом).
