## MODIFIED Requirements

### Requirement: Таймауты tool-вызовов

Система SHALL применять per-tool таймаут через `context.WithTimeout` поверх контекста запроса. Таймаут определяется по имени инструмента:

- `codebase_review_sql` — `review_timeout_sec` из секции `[mcp]` (по умолчанию 120с)
- `codebase_review_sql_batch` — `review_timeout_sec × N`, где N — число уникальных файлов после разбора списка; таймаут зависит от аргументов вызова, поэтому вычисляется и применяется внутри handler'а после чтения файла-списка (при `review_timeout_sec = 0` ограничение не применяется)
- `codebase_trc_parse` — `parse_timeout_sec` из секции `[trc]` (по умолчанию 300с)
- `codebase_rti_parse` — `parse_timeout_sec` из секции `[rti]` (по умолчанию 300с)
- `codebase_trc_delete`, `codebase_trc_prune` — `parse_timeout_sec × N` из секции `[trc]`, где N — число сессий, окончательно удаляемых вызовом (для `delete` по `session_id` — 1; для `delete` по имени и `prune` — число затрагиваемых сессий, включая помеченные как удаляемые); таймаут зависит от аргументов вызова и состояния БД, поэтому вычисляется и применяется внутри handler'а, статическая обёртка для этих инструментов не применяется (при `parse_timeout_sec = 0` ограничение не применяется)
- `codebase_rti_delete`, `codebase_rti_prune` — `parse_timeout_sec × N` из секции `[rti]` по тем же правилам
- Все остальные инструменты (включая `dsinfo_parse`) — `query_timeout_sec` из секции `[mcp]` (по умолчанию 30с)

Значения читаются из соответствующих секций конфигурации `codebase.toml` и SHALL различать отсутствие параметра (применяется значение по умолчанию) и явный `0` (таймаут не применяется — вызов выполняется без ограничения). Явное отрицательное значение любого параметра таймаута SHALL отклоняться при загрузке конфигурации ошибкой с указанием имени параметра. При истечении таймаута инструмент возвращает structured JSON-ошибку контекста отмены. Для write-инструментов хранилища сессий (`delete`/`prune`) отмена по таймауту SHALL оставлять сессию в возобновляемом состоянии «удаляется» (см. `trc-analysis/trc-storage`, `rti-analysis/rti-storage`) и возвращать ошибку, объясняющую, что удаление прервано и может быть продолжено повторным вызовом.

#### Scenario: Query-вызов укладывается в таймаут

- **GIVEN** запущенный MCP-сервер и `query_timeout_sec = 30`
- **WHEN** вызывается `codebase_query_symbol` и обработка занимает 2 секунды
- **THEN** инструмент возвращает успешный результат

#### Scenario: Превышение таймаута review

- **GIVEN** запущенный MCP-сервер и `review_timeout_sec = 120`
- **WHEN** вызывается `codebase_review_sql` и обработка занимает дольше 120 секунд
- **THEN** контекст отменён, инструмент возвращает structured JSON-ошибку

#### Scenario: Таймаут пакетного review растёт с числом файлов

- **GIVEN** запущенный MCP-сервер и `review_timeout_sec = 120`, файл-список из 10 файлов
- **WHEN** вызывается `codebase_review_sql_batch`
- **THEN** на вызов выделяется бюджет 1200 секунд
- **AND** при обработке дольше бюджета контекст отменён и инструмент возвращает structured JSON-ошибку

#### Scenario: Таймаут пакетного review отключён

- **GIVEN** конфигурация с `[mcp] review_timeout_sec = 0`
- **WHEN** вызывается `codebase_review_sql_batch` с любым списком
- **THEN** ограничение времени на вызов не применяется

#### Scenario: TRC parse укладывается в таймаут

- **GIVEN** запущенный MCP-сервер и `[trc] parse_timeout_sec = 300`
- **WHEN** вызывается `codebase_trc_parse` с файлом 1.4 ГБ и парсинг занимает 90 секунд
- **THEN** инструмент возвращает успешный результат с session_id и total_events

#### Scenario: RTI parse укладывается в таймаут

- **GIVEN** запущенный MCP-сервер и `[rti] parse_timeout_sec = 300`
- **WHEN** вызывается `codebase_rti_parse` с файлом 44 МБ и парсинг занимает 5 секунд
- **THEN** инструмент возвращает успешный результат с session_id и summary

#### Scenario: Превышение таймаута TRC parse

- **GIVEN** запущенный MCP-сервер и `[trc] parse_timeout_sec = 60`
- **WHEN** вызывается `codebase_trc_parse` с файлом 5 ГБ и парсинг занимает дольше 60 секунд
- **THEN** контекст отменён, инструмент возвращает structured JSON-ошибку

#### Scenario: Таймаут отключён

- **GIVEN** конфигурация с `[trc] parse_timeout_sec = 0`
- **WHEN** вызывается `codebase_trc_parse`
- **THEN** `context.WithTimeout` не создаётся, вызов выполняется без ограничения по времени

#### Scenario: Query-таймаут отключён

- **GIVEN** конфигурация с `[mcp] query_timeout_sec = 0`
- **WHEN** вызывается любой не-parse инструмент (например, `codebase_query_symbol`)
- **THEN** `context.WithTimeout` не создаётся, вызов выполняется без ограничения по времени

#### Scenario: Не-parse TRC инструмент использует query-таймаут

- **GIVEN** запущенный MCP-сервер и `query_timeout_sec = 30`, `[trc] parse_timeout_sec = 300`
- **WHEN** вызывается `codebase_trc_summary` с `session_id = 42`
- **THEN** применяется таймаут 30с (query_timeout_sec), не 300с (parse_timeout_sec)

#### Scenario: Write-инструменты TRC используют parse-таймаут своей секции

- **GIVEN** запущенный MCP-сервер и `query_timeout_sec = 30`, `[trc] parse_timeout_sec = 900`, `[rti] parse_timeout_sec = 450`
- **WHEN** вызывается `codebase_trc_delete` с `session_id = 42`, удаление занимает 100 секунд
- **THEN** вызов не прерывается query-таймаутом 30с: применяется бюджет 900с
- **AND** вызов `codebase_rti_prune` получает бюджет 450с, не 900с и не 30с

#### Scenario: Бюджет множественного удаления растёт с числом сессий

- **GIVEN** запущенный MCP-сервер и `[trc] parse_timeout_sec = 300`, под удаление подпадают 3 сессии (включая помеченную как удаляемую)
- **WHEN** вызывается `codebase_trc_prune` (или `codebase_trc_delete` по имени с тремя совпадениями)
- **THEN** на вызов выделяется бюджет 900 секунд
- **AND** при обработке дольше бюджета контекст отменён, инструмент возвращает structured JSON-ошибку о прерванном удалении

#### Scenario: Таймаут write-инструментов отключён

- **GIVEN** конфигурация с `[trc] parse_timeout_sec = 0` и `[rti] parse_timeout_sec = 0`
- **WHEN** вызываются `codebase_trc_delete`, `codebase_trc_prune`, `codebase_rti_delete`, `codebase_rti_prune`
- **THEN** ограничение времени на вызов не применяется

#### Scenario: Прерванное по таймауту удаление возобновляемо

- **GIVEN** запущенный MCP-сервер, `[trc] parse_timeout_sec = 1` и сессия с большим числом событий
- **WHEN** `codebase_trc_delete` с `hard = true` прерывается по таймауту
- **THEN** ответ содержит ошибку о прерванном удалении с указанием, что сессия помечена как удаляемая
- **AND** `codebase_trc_list` показывает сессию как удаляемую
- **AND** повторный `codebase_trc_delete` с увеличенным таймаутом (или `parse_timeout_sec = 0`) завершает удаление

#### Scenario: Отрицательное значение таймаута отклоняется при загрузке

- **GIVEN** конфигурация с `[rti] parse_timeout_sec = -10`
- **WHEN** загружается конфигурация
- **THEN** загрузка завершается ошибкой с упоминанием `parse_timeout_sec`
- **AND** вызовы инструментов не выполняются со значением по умолчанию вместо указанного
