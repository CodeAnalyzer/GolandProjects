# Отчёт приёмки: add-sql-cte-support

**Дата:** 2026-12-28
**Change:** `add-sql-cte-support`
**Build:** 1899

## Что реализовано

- **SQL-парсер (`internal/parser/sql`)**: CTE-преамбула и CTE-scope оператора
  (`cte_state.go`), исключение CTE-имён из `sql_tables`/`sql_columns`,
  перекрытие алиасов CTE, разбор основного DML после преамбулы; грамматика и
  нормализация квотированных идентификаторов (`identifiers.go`), guard от строк
  и комментариев на общем пути извлечения таблиц; фикс `INSERT ... WITH (hint)`
  и многострочных списков колонок (`insert_fields.go`); многострочный
  `#define NAME(args)\`.
- **Review (`internal/review`)**: общий разбор CTE-преамбулы и сегментация
  операторов (`review_cte.go`, `review_parser.go`), CTE-aware правила
  deploy-stoppers / postgre-requirements / fine-code, общий разбор квотированных
  идентификаторов (`review_identifiers.go`, `review_helpers.go`, `review_lookup.go`,
  `review_rules.go`), фикс `INSERT ... WITH (hint) (cols)`.
- **Тесты**: `internal/parser/sql/sql_parser_cte_test.go`,
  `internal/review/review_cte_test.go`, усилен существующий
  `TestParseContent_ParsesRealTableWithStringAndCommentNoise`.

## 7.1 Unit-тесты

Команда:

```
go test ./internal/parser/sql ./internal/parser/h ./internal/review -count=1
```

Результат:

```
ok  github.com/codebase/internal/parser/sql  0.611s
ok  github.com/codebase/internal/parser/h    0.477s
ok  github.com/codebase/internal/review      1.518s
```

Дополнительно после фикса review на многолинейном CTE-заголовке:
`go vet ./internal/parser/sql ./internal/parser/h ./internal/review ./cmd` —
чисто; `openspec validate add-sql-cte-support --strict` — valid.

## 7.2 Проверка на реальных файлах FA

### `TC01_RTM_RestBS_ByTermType.sql`

Пробник SQL-парсера: CTE-имён `Expected`, `DiscriminatingCases`, `x` в
`tables`/`columns` нет; реальные таблицы `pRpt_RTM_Liability2`,
`pRpt_F121_AccRelation`, `#F121RTMRestBS` присутствуют. Фрагменты с CTE
сохраняют преамбулу (`contains with=true`).

После миграции файл проиндексирован, review запущен. Первый прогон выявил
регресс: на многострочном заголовке `;with Expected as` с `(` на следующей
строке `tableFullScan`/`tableHintExists` видели CTE-имена `Expected` и
`DiscriminatingCases`. Причина — сканеры операторов не начинали оператор на
незавершённой строке CTE-заголовка и преждевременно заканчивали его на
внутреннем `select`. Исправлено (`startsWithCTEPreambleHeader`/
`isCTEPreambleInProgress`, старт/продолжение оператора для многострочной
преамбулы), добавлен регресс-тест
`TestReviewMultilineCTEHeaderStatementBoundaries`.

Итоговый review после фикса: 7 findings, CTE-имён среди них нет:
`emptyReturn` (L18), `tableHintExists` на реальной таблице
`prpt_f121_accrelation` (L21), 4×`procElseCase` (L24/28/29/56),
`diffTypesComparison` (L52).

### `patch_dml8_3_394.sql`

Пробник SQL-парсера:

- `#key`-колонки `InterfaceFieldID`, `ObjectID`, `PKey` извлечены (L215–216),
  `tablockx` отсутствует в таблицах и колонках;
- `M_CHECK_NEXTID_FROM_TSOURCE` извлечён как define `type=macro`, таблицы
  `mTable` и SQL-фрагментов из тела макроса нет;
- квотированные `[tPayInstruct]` / `[dbo].[tKey]` нормализованы в
  `tPayInstruct` / `tKey`, колонки `tKey.ObjectID`/`tKey.InterfaceFieldID`/
  `tKey.PKey` присутствуют, schema `dbo` в таблицах отсутствует;
- многострочные `INSERT` дают реальные колонки: L125/L168 (`insert tKey
  M_WITH_ROWLOCK` — `InterfaceFieldID`, `ObjectID`, `PKey`), L215–216 (`#key`),
  L231/L239 (`tKey` — `InterfaceFieldID`, `ObjectID`, `PKey`).

Review после миграции (JSON): 13 findings (без изменений относительно прогона
до миграции) — 6 `execNotExistsProc` (`M_PRINT_MES`), 2 `tableFullScan` и
5 `tableHintExists` (`stats`/`stats_columns` из динамического SQL, `tKey` без
допустимого хинта на L220). Findings по CTE-имени `x` и по
`tablockx`/`dbo` отсутствуют; квотированная таблица `tKey` дала нормализованный
`Object: tkey` (имя нормализовано к нижнему регистру rule-слоем).

## 7.3 PG-файлы `fa-administrator`

Проверены все 7 файлов из задачи (пробник SQL-парсера):
`GetRights.sql`, `dsxp_async_call.sql`, `dsxp_async_call_sp.sql`,
`MS_webcall.sql`, `dsxp_messagebroker_enqueue.sql`,
`dsxp_bonline_load_query_params.sql`, `SysComm.sql`.

CTE-имена (`roles`, `t`, `x`, `f_pairs`, `f_fields`, `f_params`, `f_json`,
`headers` и др.) в `sql_tables` не эмитятся. Review-маскирование PL/pgSQL не
изменено: регресс-тесты `review_plpgsql_mask_test.go` зелёные (включая
`TestPipelineMask_PurePgFileNoFindings` и смешанные MSSQL/PG сценарии).

Дополнительно проверены найденные по паттерну CTE файлы `fa-reports`:
`DSArchitectData/CONFIG_NEW/test.sql` и
`DSArchitectData/Form0409120/Check/Check_F120_ProcVersion_PG.sql` — CTE-имена
(`pre`, `pairs` и др.) в таблицы/колонки не попали.

Наблюдение вне scope: PG-парсер по-прежнему извлекает некоторые не-табличные
идентификаторы как таблицы/колонки (`SELECT ... INTO var_json`, `lateral`,
`print`, `1.field` и т.п.) — это не CTE-имена и не регресс данного change;
кандидат на отдельную доработку.

## 7.4/7.6 Корпусное сопоставление и миграция индекса

Миграция индекса выполнена пользователем вручную: `codebase update
--modified=false`, `scan_runs` id=117, 2026-12-28 18:07:57–19:36:08,
`status=completed`, `errors=0`.

| Метрика | Baseline (скан 2026-12-26) | После миграции (2026-12-28) | Δ |
|---|---:|---:|---:|
| files | 209 140 | 209 903 | +763 |
| sql-файлов | 107 112 | 107 293 | +181 |
| sql_tables | 1 608 124 | 1 602 322 | −5 802 (−0,36%) |
| sql_columns | 4 041 632 | 5 814 533 | +1 772 901 (+43,9%) |
| query_fragments | 2 445 011 | 2 453 063 | +8 052 (+0,33%) |

Примечание: часть изменения `files`/`sql`-файлов связана с новыми файлами
корпуса между сканами; рост `sql_columns` — ожидаемый эффект фикса
многострочных `INSERT` и списков колонок после `WITH (hint)`.

### Проверка качества индекса после миграции

Выполнены SQL-проверки по БД (скрипты `Tests/Temp/cte_verify_apply/qa*`):

- CTE-имени в таблицах/колонках файлов приёмки нет: `Expected`,
  `DiscriminatingCases`, `x` (`TC01`, `patch`), `roles` (`GetRights`), `t`
  (`dsxp_async_call`), `x` (`dsxp_async_call_sp`), `columns` (`MS_webcall`,
  `SysComm`), `f_pairs`/`f_params`/`f_fields`/`f_matches`/`f_json`
  (`dsxp_messagebroker_enqueue`), `headers` (`dsxp_bonline_load_query_params`),
  `pre`/`pairs` (`test.sql`), `cfg` (`Check_F120_ProcVersion_PG.sql`).
- `patch_dml8_3_394.sql`: `#key.InterfaceFieldID`/`#key.ObjectID`/`#key.PKey`
  (L215–216), `tKey.InterfaceFieldID`/`ObjectID`/`PKey` (L125/L168/L231/L239),
  `[tPayInstruct]`/`[dbo].[tKey]` нормализованы в `tPayInstruct`/`tKey`;
  `tablockx`/`dbo`/`mTable` в таблицах и колонках отсутствуют; системных
  `objects`/`tables` из qualified-ссылок нет.
- Нормализация не оставила мусора: нет таблиц/колонок с `[`/`]`/`"` в именах,
  нет колонок с чисто цифровыми именами, нет колонок `tablockx`/`rowlock`/
  `nolock`; квотированные таблицы и колонки `patch` присутствуют в
  нормализованном виде.
- Дубли: в `sql_tables` 109 совпадающих строк — все в `pas_embedded` (старый
  фон, не SQL-нормализация); в `sql_columns` 3 совпадающие строки в SQL-файлах
  (точечные повторы существующего извлечения). Новых дублей от нормализации
  не выявлено.
- Остаточные не-табличные имена вне scope: `print`/`lateral`/`sys`/
  `INFORMATION_SCHEMA` в `pas_embedded`/динамическом SQL и `dbo` как
  column-name у неквотированных трёхчастных имён — это не CTE-имена и не
  результат новой нормализации; кандидат на отдельную доработку.

### Findings review

Полный корпусной `review` по FA не запускался: даже один продукт `fa-contracts`
(~3 500 SQL-файлов) занимает ~45–50 минут, полный корпус (~107 тыс. SQL-файлов)
несоразмерен для приёмки; baseline findings до миграции не сохранялся.
Сопоставление findings выполнено точечно на файлах приёмки после миграции:
`TC01` — 7 findings без CTE-имён (после исправления регресса), `patch` — 13
findings без CTE/`tablockx`/`dbo`, состав совпадает с прогоном до миграции.
Unit/regression-набор review зелёный (`go test ./internal/review`).

## 7.5 Сборка

`buildNumber` в `cmd/root.go` поднят с `1893` до `1898`, выполнено
`go build -o CodeBase.exe .` (включая фикс многострочного CTE-заголовка),
проверка:

```
CodeBase 0.9.7 build 1898
codebase version 0.9.7
```

После code-review (фиксы B1/N1/N2/N3) `buildNumber` поднят с `1898` до
`1899`, `CodeBase.exe` пересобран из текущего дерева (`go build -o
CodeBase.exe .`), проверка:

```
CodeBase 0.9.7 build 1899
codebase version 0.9.7
```

## Артефакты прогонов

- `Tests/Temp/cte_verify_apply/main.go` — пробник SQL-парсера;
- `Tests/Temp/cte_verify_apply/out9.txt` — вывод по 7 PG-файлам,
  `patch_dml8_3_394.sql`, `TC01_RTM_RestBS_ByTermType.sql`;
- `Tests/Temp/cte_verify_apply/out_extra.txt` — доп. CTE-файлы `fa-reports`;
- `Tests/Temp/cte_verify_apply/review_tc01_after.json` — review JSON по
  `TC01_RTM_RestBS_ByTermType.sql` после миграции и фикса;
- `Tests/Temp/cte_verify_apply/review_patch_after.json` — review JSON по
  `patch_dml8_3_394.sql` после миграции;
- `Tests/Temp/cte_verify_apply/stats_after.json` — `stats --json` после
  миграции;
- `Tests/Temp/cte_verify_apply/qa_out.txt`, `qa2_out.txt`, `qa3_out.txt` —
  результаты SQL-проверок качества индекса;
- `Tests/Temp/cte_verify_apply/snippet.sql` — проверка сброса CTE-scope на `;`.

## Отработка code-review

Замечания `code-review-add-sql-cte-support.md` отработаны:

- **B1** — квадратичный guard заменён на `blockCommentIndex` + построчную
  маску; перезамер `RKO_tCntParams.sql` (1404 KB): 1.336 s / 146.4 MB alloc
  против 41.486 s / 17 274.6 MB до фикса; `RKO_FlatXmlData.sql` (13 454 KB):
  10.546 s / 287.5 MB против 74.274 s / 16 980.1 MB. Добавлены
  `TestBlockCommentIndexPositions`,
  `TestParseContent_LargeGuardFileLinear`, `BenchmarkParseContent_LargeGuardFile`;
  замер закреплён задачей 7.7.
- **N1** — `checkModifyOutProc` поддерживает многострочную CTE-преамбулу и
  `) update/insert/delete/truncate` на строке закрытия; тест расширен.
- **N2** — удалены неиспользуемые `reHelperFromClause`/`reParserInsertSelect`.
- **N3** — исправлен doc-комментарий `skipStringLiteral`.
- **N4** — оставлено наблюдением без обязательных правок.
- **B2** (повторная проверка) — `buildNumber` поднят до `1899`, `CodeBase.exe`
  пересобран из текущего дерева, `--version` → `CodeBase 0.9.7 build 1899`;
  `tasks.md` 7.5 и отчёт приёмки синхронизированы.
- **N5** (повторная проверка) — накопление CTE-преамбулы в `checkModifyOutProc`
  ограничено 200 строками, добавлен `TestReviewModifyOutProcUnterminatedCTE`.
- Повторный прогон `go test ./internal/parser/sql ./internal/parser/h
  ./internal/review -count=1` — `ok` (1.425s / 0.620s / 1.650s).
