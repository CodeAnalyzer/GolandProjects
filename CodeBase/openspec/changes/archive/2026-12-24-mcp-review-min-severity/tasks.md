## 1. Схема и хендлер codebase_review_sql

- [x] 1.1 В `internal/mcp/registry.go` обновить описание `min_severity` в input-схеме `codebase_review_sql`: явно указать верхний порог severity (`severity <= N`), нормализацию `<=0`/omitted → 3 и `1` = только deploy stoppers; проверка — тест на схему (`profile_schema_test.go` или новый тест) проходит.
- [x] 1.2 В хендлере `codebase_review_sql` заменить ручную сборку `review.Options` и вызов `review.ValidateRuleIDs` на `reviewsvc.BuildOptions(rulesRaw, minSeverity, int64(dsinfoID))` (второе возвращаемое значение `rawRules` игнорируется — контракт одиночного ответа не меняется); проверка — `go test ./internal/mcp/...` проходит.
- [x] 1.3 Выровнять описание `min_severity` в `internal/mcp/review_batch.go` (input-схема `codebase_review_sql_batch`) с формулировкой из 1.1 и уточнить help флага `--min-severity` в `cmd/review.go` (верхний порог severity, `<=0`/omitted → 3, `1` = deploy stoppers); проверка — `go test ./internal/mcp/... ./cmd/...` проходит.

## 2. Тесты и верификация

- [x] 2.1 Добавить unit-тест нормализации опций `codebase_review_sql`: `min_severity` omitted/0/-1 → `MinSeverity == 3`, `min_severity = 1` сохраняется, неизвестное правило возвращает ошибку; проверка — `go test ./internal/mcp/...` проходит.
- [x] 2.2 Проверить поведение на реальном файле FA: `codebase_review_sql` с `min_severity=1` возвращает только findings severity 1, а без параметра — все findings (как CLI `review` по умолчанию); проверка — `go test ./...` и ручной/интеграционный прогон.

## 3. Сборка

- [x] 3.1 Поднять `buildNumber` в `cmd/root.go` с `"1890"` до `"1891"`, пересобрать `go build -o CodeBase.exe .` и проверить `CodeBase.exe --version` (ожидается `build 1891`).
