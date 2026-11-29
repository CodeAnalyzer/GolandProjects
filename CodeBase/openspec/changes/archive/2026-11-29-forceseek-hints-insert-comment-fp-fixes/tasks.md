# Tasks

## 1. Baseline и красные тесты

- [x] 1.1 Зафиксировать baseline spot-файлов (`CodeBase.exe review <file>`): HT_PrepareGrid.sql = 12 findings (columnInsert 389/396/402, tableHintExists 693, procParamDefValue×3, indexWrong×4, tooManyJoins 755); Cons_MainGridSelect.sql — tableHintExists line=55 tpayschedule (не-COL — уйдёт); API_Counter_SaveRangeByBrief.sql — tableHintExists line=73 taudit и HT_DeleteTask.sql — tableHintExists line=71 thumantask (`*_INDEX_COL`-подсемья, вне скоупа — findings остаются)
- [x] 1.2 Добавить красные юнит-тесты `findInsertWithoutColumns`: блочный комментарий между макросом и `(SPID, ID)` → позиция НЕ возвращается; комментарий перед `select` без списка → возвращается; многострочный комментарий перед `(` → НЕ возвращается — до правки падают
- [x] 1.3 Добавить красные coverage-тесты `tableHintExists` для 3 не-COL FORCESEEK-макросов (M_FORCESEEK_INDEX, M_ROWLOCK_FORCESEEK_INDEX, M_UPDLOCK_FORCESEEK_INDEX) — finding не формируется; неизвестный макрос — формируется — до правки падают
- [x] 1.4 Зафиксировать baseline корпуса `FA\fa-contracts\Consumer\SERVER` (3783 .sql, список файлов в `--files`, full-rules, build 1729 до правок): **17291 findings, 1702 files_with_findings** (tableHintExists=945, columnInsert=347); выгрузка `Tests\Temp\corpus-baseline-json.txt`

## 2. Правки

- [x] 2.1 `internal/review/types.go`: добавить 3 не-COL FORCESEEK-макроса (M_FORCESEEK_INDEX, M_ROWLOCK_FORCESEEK_INDEX, M_UPDLOCK_FORCESEEK_INDEX) в `allowedTableHints`; `go test ./internal/review/ -run TestTableHintExists` зелёный
- [x] 2.2 `internal/review/review_parser.go`: расширить skip-цикл `findInsertWithoutColumns` (2314-2326) веткой `/* ... */` со сканом до парного `*/` через границы строк; `go test ./internal/review/ -run TestFindInsertWithoutColumns` зелёный
- [x] 2.3 Прогнать весь пакет: `gofmt -l internal/review`, `go vet ./internal/review/`, `go test ./internal/review/` — чисто

## 3. Верификация

- [x] 3.1 Бамп buildNumber в `cmd/root.go` (1729→1730), `go build` — баннер показывает 1730
- [x] 3.2 Spot-прогоны после пересборки: HT_PrepareGrid.sql 12→8 — ушли ровно 4 FP (columnInsert×3 + tableHintExists×1), остальные 8 побайтово идентичны baseline; API_Counter_SaveRangeByBrief.sql и HT_DeleteTask.sql — побайтово без изменений (их tableHintExists-FP — `*_INDEX_COL`-подсемья, вне скоупа)
- [x] 3.3 Прогон корпуса `FA\fa-contracts\Consumer\SERVER` после пересборки (тот же список `--files`, full-rules): **17291 → 17290 (−1)**, дифф по (file, rule, line, object): ушёл ровно 1 finding — Cons_MainGridSelect.sql:55 tableHintExists tpayschedule (не-COL M_FORCESEEK_INDEX(XIE2tPaySchedule), верифицирован как FP); появившихся — 0; columnInsert без изменений; matching.sql 243/244 (курсорная семья) — без изменений; files_with_findings 1702 → 1702; выгрузка `Tests\Temp\corpus-after-json.txt`
- [x] 3.4 Повторить контрольный набор 3.2 после полного прогона: 4 spot-файла через финальный `CodeBase.exe` (build 1730, свап `CodeBase_1729.exe` → `CodeBase.exe`) — побайтово идентичны `spot-after-*` (выгрузки `spot-final-*.txt`); регресса нет
