## 1. Общие хелперы в reviewsvc

- [x] 1.1 Перенести разбор списка в `internal/reviewsvc` как экспортируемый `ReadReviewFileList` (вспомогательный `trimPairedQuotes` — неэкспортируемым в том же пакете), CLI переключить на него; `go build ./...` проходит, поведение `review --files` не меняется (перенос тестов — 1.3)
- [x] 1.2 Перенести построение CLI batch-конверта (`newReviewBatchResponse` → `NewReviewBatchResponse` + response-типы) и конструктор опций `buildReviewOptions` (нормализация `min_severity <= 0 → SeverityFineCode`, валидация rules) в `internal/reviewsvc`, переключить `cmd/review.go`; вывод `review --files ... --json` побайтно не меняется (сравнение сохранённого вывода до/после или существующие тесты)
- [x] 1.3 Перенести затронутые cmd-тесты в `internal/reviewsvc` (`TestReadReviewFileList`, `TestReadReviewFileList_EmptyAndMissing`, `TestTrimPairedQuotes`, `TestNewReviewBatchResponse_PartialSuccess`, `TestNewReviewBatchResponse_NilSlicesBecomeEmptyArrays`, `TestWriteReviewBatchResponseSingleDocument`) на новые имена; добавить тест нормализации `min_severity` — `go test ./internal/reviewsvc/ ./cmd/` зелёные

## 2. MCP-инструмент codebase_review_sql_batch

- [x] 2.1 Зарегистрировать `codebase_review_sql_batch` в `buildToolRegistry` (`internal/mcp/registry.go`): inputSchema `files` (string, required), `output_path` (string, required), `rules` (string[]), `min_severity` (int), `dsinfo_id` (int); добавить в `reviewTools`; проверить, что `--profile=review` отдаёт оба review-инструмента и базовые (unit-тест registry)
- [x] 2.2 Реализовать handler: чтение списка общим хелпером, дедуп, `N = len(paths)`, проверка пустого/отсутствующего списка (tool-error), проверка существования родительского каталога `output_path` до запуска — unit-тесты на каждую ошибку вызова
- [x] 2.3 Реализовать динамический таймаут в handler: `review_timeout_sec × N` через `context.WithTimeout` после разбора списка, `0` — без ограничения; в `server.go` добавить явный `case "codebase_review_sql_batch": timeout = 0` (без явного case default-ветка даст `query_timeout_sec` = 30с и обрежет пакет) — unit-тест формулы (включая `0`) и pin-тест `TestTimeoutForTool_ReviewSQLBatch` (`timeoutForTool(...) == 0` при nil-полях таймаутов и при явных `review_timeout_sec`)
- [x] 2.4 Построить опции общим конструктором `reviewsvc` (нормализация `min_severity`, валидация `rules`), вызвать `reviewsvc.ExecuteBatchWithCtx` (shared `db`, фолбэк `ExecuteBatchCtx`), собрать batch-конверт общим построителем с `meta` (нормализованный `min_severity`, `rulesRaw` из аргумента), записать в `output_path` (UTF-8, `MarshalIndent` + `\n`, перезапись), вернуть инлайн-ответ `total/succeeded/failed/findings/by_rule/by_severity/output_file` — handler-тест: файл создан, поля конверта и `meta` корректны, findings в инлайн-ответе отсутствуют
- [x] 2.5 Дописать description инструмента (назначение, файловый ввод/вывод, ориентир по размеру пакета) — `tools/list` содержит осмысленное описание (unit-тест на наличие ключевых полей схемы)

## 3. Тесты поведения

- [x] 3.1 Handler-тесты: успешный пакет, частичный успех (`failed > 0` — нормальный ответ, `success=false` в файле), отсутствующий/пустой список, перезапись существующего output, отсутствие родительского каталога — `go test ./internal/mcp/` зелёный
- [x] 3.2 Интеграционный тест эквивалентности MCP↔CLI на тестовой БД: один список → `review --files list --json` и MCP-инструмент дают совпадающие `count/items/summary/files` (по образцу `internal/review/review_batch_integration_test.go`) — тест зелёный с `CODEBASE_TEST_DSN` (или скип без него)
- [x] 3.3 Профиль `review`: `tools/list` содержит `codebase_review_sql` и `codebase_review_sql_batch`; профили query/rti/trc их не содержат — unit-тест registry зелёный

## 4. Верификация на реальном корпусе

- [x] 4.1 Прогон MCP-пакета на списке файлов FA (артефакты и скрипты в `Tests/Temp`), сравнение output-файла с CLI `--json` (multiset `(file,rule,line,object)` identical) — дифф 0
- [x] 4.2 `go test ./...`, `go vet ./...` — без ошибок; `gofmt -l .` — без расхождений в файлах данного change (предсуществующие расхождения чужих файлов — dsinfosvc/encoding/query/rti/trc, копия `Tests/Temp/cb1716wt`, `review_parser.go` правки другого незакоммиченного change — вне скоупа)

## 5. Финализация

- [x] 5.1 `openspec validate mcp-review-batch --strict` — valid
- [x] 5.2 Bump `buildNumber` в `cmd/root.go` и пересборка `CodeBase.exe`; smoke-вызов `codebase_review_sql_batch` против реального MCP-сервера через stdio JSON-RPC (подпроцесс `mcp --profile review`, по образцу `profiles_integration_test.go`: initialize → tools/call) — инлайн-ответ и output-файл корректны; ручная проверка через opencode опциональна после рестарта MCP-сессии (новый бинарник подхватывается только рестартом сервера) — выполнена: после рестарта IDE инструмент виден в tools/list, живой вызов через IDE-сессию на 20 файлах `FA\fa-contracts\Consumer\SERVER\Accrual` (32 findings, 20/0/20) эквивалентен CLI (multiset `(file,rule,line,object)` дифф 0, items/summary/files/meta идентичны); время MCP 41.97с (duration_ms из лога сервера) vs CLI 44.27с — артефакты `Tests/Temp/mcp-review-batch/accrual-*`
- [x] 5.3 Обновить `README.md`: раздел MCP — новый инструмент, файловый ввод/вывод, формула таймаута ×N; убрать утверждение «пакетный режим `--files` доступен только в CLI» (проверка: упоминаний «только в CLI» для batch-review не осталось)
