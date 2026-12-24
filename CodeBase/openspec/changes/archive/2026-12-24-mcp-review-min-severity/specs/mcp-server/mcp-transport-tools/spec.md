## MODIFIED Requirements

### Requirement: Review инструмент

Система SHALL предоставлять MCP-инструмент `codebase_review_sql` для статического анализа SQL-файла с настраиваемым набором правил и необязательным контекстом профиля `dsinfo_id` для разрешения веток чужих продуктов по семантике `review/review-scope`.

Инструмент SHALL принимать необязательный параметр `min_severity`, задающий верхний порог severity findings: в ответ включаются findings с `severity <= min_severity`. Значение `min_severity` меньше или равное нулю либо отсутствие параметра SHALL нормализоваться в 3 (fine code) — возвращаются findings всех уровней severity; значение 1 MUST возвращать только findings severity 1 (deploy stoppers). Семантика нормализации `min_severity` (и валидации `rules`) MUST быть идентична CLI `review` и `codebase_review_sql_batch`. Описание параметра в input-схемах обоих MCP-инструментов review (`codebase_review_sql` и `codebase_review_sql_batch`) SHALL явно указывать, что это верхний порог severity, и что `<=0` или отсутствие параметра означают 3.

#### Scenario: Review через MCP

- **GIVEN** запущенный MCP-сервер и SQL-файл
- **WHEN** вызывается `codebase_review_sql` с `file_path` и опциональными `rules`
- **THEN** возвращены findings в формате доменных данных

#### Scenario: Review через MCP с профилем

- **GIVEN** запущенный MCP-сервер, SQL-файл продукта `fa-contracts` и профиль 3
- **WHEN** вызывается `codebase_review_sql` с `file_path` и `dsinfo_id = 3`
- **THEN** ветки чужих продуктов разрешаются по профилю 3
- **AND** ветка продукта проверяемого файла берётся из файла

#### Scenario: min_severity как верхний порог severity

- **GIVEN** SQL-файл, в котором правилами найдены findings severity 1, 2 и 3
- **WHEN** вызывается `codebase_review_sql` с `min_severity = 1`
- **THEN** ответ содержит только findings severity 1 (deploy stoppers)
- **AND** findings severity 2 и 3 отсутствуют

#### Scenario: Нормализация отсутствующего или неположительного min_severity

- **GIVEN** SQL-файл, в котором найдены findings severity 1, 2 и 3
- **WHEN** вызывается `codebase_review_sql` без `min_severity`, с `min_severity = 0` или с `min_severity = -1`
- **THEN** ответ содержит findings severity 1, 2 и 3, как CLI `review` без `--min-severity`
