## Why

Параметр `min_severity` у MCP-инструментов review фактически является верхним порогом severity (`finding.Severity <= minSeverity`, где 1 — только deploy stoppers, 3 — все findings), но в схеме `codebase_review_sql` он описан просто как «Minimum severity». Это вводит в заблуждение: агент/пользователь ожидает, что `min_severity=1` покажет больше правил, а получает только severity 1. Вдобавок одиночный хендлер `codebase_review_sql` не нормализует `min_severity` через общий `reviewsvc.BuildOptions` (в отличие от `codebase_review_sql_batch`), поэтому семантика опций продублирована в двух местах и может разойтись.

## What Changes

- Описание параметра `min_severity` в input-схемах обоих MCP-инструментов (`codebase_review_sql` и `codebase_review_sql_batch`) и help-текст CLI-флага `--min-severity` выравниваются и явно документируют семантику верхнего порога severity: возвращаются findings с `severity <= N`; `<=0` или отсутствие параметра нормализуются в 3 (fine code); 1 — только deploy stoppers.
- Обработчик `codebase_review_sql` переводится на общий `reviewsvc.BuildOptions` (валидация `rules` + нормализация `min_severity <= 0 → 3`), как в CLI `review` и `codebase_review_sql_batch`.
- Имя параметра `min_severity` не меняется (сохранение совместимости контракта MCP).

## Capabilities

### New Capabilities
(нет)

### Modified Capabilities
- `mcp-server/mcp-transport-tools`: требование «Review инструмент» дополняется явной семантикой `min_severity` (верхний порог severity, нормализация `<=0`/omitted → 3) и сценариями вызова.

## Impact

- `internal/mcp/registry.go` — схема и хендлер `codebase_review_sql`.
- `internal/mcp/review_batch.go` — описание `min_severity` в схеме batch.
- `cmd/review.go` — help-текст флага `--min-severity`.
- Тесты `internal/mcp/` (схема и нормализация опций).
- Поведение при `min_severity > 0` не меняется; меняются только формулировки описаний и путь нормализации опций.
