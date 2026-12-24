## Context

См. proposal.md — Why. Сейчас `codebase_review_sql` (`internal/mcp/registry.go`) валидирует `rules` напрямую через `review.ValidateRuleIDs`, не нормализует `min_severity` и передаёт `review.Options` в `reviewsvc.ExecuteWithCtx`/`Execute`. Фактическое ограничение findings (`severity <= minSeverity`, с нормализацией `<=0 → 3`) происходит в `internal/review/runner.go`, поэтому поведение при пустом `min_severity` совпадает с CLI, но описание схемы расходится с batch-версией (`review_batch.go`).

## Goals / Non-Goals

**Goals:**
- Единая точка нормализации `rules`/`min_severity` для `codebase_review_sql` и `codebase_review_sql_batch` — `reviewsvc.BuildOptions`.
- Однозначное описание `min_severity` в input-схемах обоих review-инструментов и help-тексте флага `--min-severity` как верхнего порога severity.

**Non-Goals:**
- Переименование параметра `min_severity` или флага CLI `--min-severity`.
- Изменение логики фильтрации findings в `internal/review/runner.go` и состава правил каталога.
- Изменение контракта ответа одиночного `codebase_review_sql`.

## Decisions

1. **Нормализация через `reviewsvc.BuildOptions` в одиночном MCP-хэндлере.**
   `BuildOptions(rulesRaw, minSeverity, int64(dsinfoID))` уже используется CLI и `codebase_review_sql_batch`: валидирует rule id, нормализует пустой список в `nil` и `min_severity <= 0` в `SeverityFineCode` (3). Альтернатива — оставить ручную сборку `Options` в хэндлере: отвергнута, так как дублирует нормализацию и расходится с batch.
2. **Описание схем и CLI-help выравниваются и явно называют верхний порог.**
   Единая формулировка для `codebase_review_sql`, `codebase_review_sql_batch` и help `--min-severity`: верхний порог severity (`severity <= N`), `<=0`/omitted → 3, `1` = только deploy stoppers. Альтернатива — поправить только одиночную схему: отвергнута, так как корневой дефект («Minimum severity») остался бы в batch-схеме и CLI-help и противоречил бы цели единого описания.
3. **Имя `min_severity` сохраняется.** Переименование ломает существующий MCP-контракт и вызовы агентов; уточнение делается описанием параметра.

## Risks / Trade-offs

- [Описание схемы — неформальный текст, клиенты могут его не читать] → Дополнительно закрепляется сценариями в дельта-спеке и unit-тестом на описание/нормализацию.
- [Двойная нормализация в runner и BuildOptions] → Безвредна (идемпотентна: 3 → 3), зато `Options` уже приходят нормализованными в сервисный слой, как в batch/CLI.
