## ADDED Requirements

### Requirement: Пакетный review через MCP

Система SHALL предоставлять MCP-инструмент `codebase_review_sql_batch` для пакетного статического review SQL-файлов (профиль `review`). Инструмент SHALL принимать обязательные параметры `files` (путь к файлу-списку путей SQL-файлов) и `output_path` (путь выходного файла) и необязательные `rules`, `min_severity`, `dsinfo_id` с семантикой, идентичной `codebase_review_sql`. Список файлов SHALL читаться по правилам CLI `--files` (см. `review/batch-review`): UTF-8, по одному пути на строку, пустые строки и `#`-комментарии игнорируются, парные кавычки снимаются, дубликаты схлопываются; отсутствующий или пустой список SHALL приводить к ошибке вызова.

Результат SHALL записываться в `output_path` как JSON-конверт CLI пакетного режима (UTF-8, pretty-print, завершающий перевод строки) со всеми полями пакетного ответа: `success`, `format_version`, `command="review"`, `mode="batch"`, `count`, `items`, `summary`, `files`, `meta`. Существующий файл по `output_path` MUST перезаписываться целиком; отсутствие родительского каталога SHALL приводить к ошибке вызова. Сам ответ инструмента SHALL быть малым и содержать только счётчики и агрегаты: `total`, `succeeded`, `failed`, `findings` (суммарное число), `by_rule`, `by_severity`, `output_file` — без массива findings и без применения пагинации.

Ошибки отдельных файлов (`failed > 0`) SHALL отражаться в счётчиках инлайн-ответа и в output-файле (`success=false`, `files.failed > 0`) и SHALL NOT приводить к ошибке tool-вызова. Ошибкой tool-вызова SHALL считаться только операционный сбой: отсутствие или пустота файла-списка, невозможность записи `output_path`, отмена по таймауту или контексту, недоступность БД. Таймаут вызова определяется по формуле `review_timeout_sec × N` (см. требование «Таймауты tool-вызовов»).

#### Scenario: Пакетный вызов через MCP

- **GIVEN** запущенный MCP-сервер, файл-список из двух проиндексированных SQL-файлов и путь `output_path`
- **WHEN** вызывается `codebase_review_sql_batch` с `files` и `output_path`
- **THEN** выходной файл содержит JSON-конверт с `mode="batch"`, `files.total=2` и findings обоих файлов
- **AND** ответ инструмента содержит `total`, `succeeded`, `failed`, `findings`, `by_rule`, `by_severity`, `output_file` и не содержит массива findings

#### Scenario: Частичный успех не ломает вызов

- **GIVEN** файл-список из двух файлов, один из которых не проиндексирован
- **WHEN** вызывается `codebase_review_sql_batch`
- **THEN** вызов завершается обычным ответом с `failed=1` и `succeeded=1`
- **AND** в выходном файле `success=false`, `files.results` содержит элемент со `status="error"` и `error.code`
- **AND** findings успешного файла включены в `items` выходного файла

#### Scenario: Пустой список — ошибка вызова

- **GIVEN** файл-список существует, но не содержит ни одного пути
- **WHEN** вызывается `codebase_review_sql_batch`
- **THEN** возвращена ошибка вызова об пустом списке
- **AND** выходной файл по `output_path` не создаётся

#### Scenario: Отсутствующий файл-список

- **GIVEN** путь в `files` не существует
- **WHEN** вызывается `codebase_review_sql_batch`
- **THEN** возвращена ошибка вызова с описанием отсутствия файла-списка

#### Scenario: Перезапись существующего output_path

- **GIVEN** по `output_path` уже существует файл со старым содержимым
- **WHEN** вызывается `codebase_review_sql_batch` с новым списком
- **THEN** файл перезаписан новым конвертом целиком
- **AND** старое содержимое не сохраняется

#### Scenario: Отсутствует родительский каталог output_path

- **GIVEN** родительский каталог пути `output_path` не существует
- **WHEN** вызывается `codebase_review_sql_batch`
- **THEN** возвращена ошибка вызова о невозможности записи
- **AND** проверка файлов не запускается

#### Scenario: Профиль review регистрирует оба review-инструмента

- **GIVEN** MCP-сервер запущен с `--profile=review`
- **WHEN** клиент запрашивает `tools/list`
- **THEN** в списке присутствуют `codebase_review_sql` и `codebase_review_sql_batch` плюс базовые инструменты
- **AND** query, rti, trc инструменты отсутствуют

#### Scenario: Пакетный review с dsinfo_id

- **GIVEN** профиль 3 и файл-список из SQL-файлов продукта `fa-contracts`
- **WHEN** вызывается `codebase_review_sql_batch` с `files`, `output_path` и `dsinfo_id = 3`
- **THEN** ветки чужих продуктов разрешаются по профилю 3 для всех файлов пакета
- **AND** ответ не содержит `warnings` о ветках

## MODIFIED Requirements

### Requirement: Таймауты tool-вызовов

Система SHALL применять per-tool таймаут через `context.WithTimeout` поверх контекста запроса. Таймаут определяется по имени инструмента:

- `codebase_review_sql` — `review_timeout_sec` из секции `[mcp]` (по умолчанию 120с)
- `codebase_review_sql_batch` — `review_timeout_sec × N`, где N — число уникальных файлов после разбора списка; таймаут зависит от аргументов вызова, поэтому вычисляется и применяется внутри handler'а после чтения файла-списка (при `review_timeout_sec = 0` ограничение не применяется)
- `codebase_trc_parse` — `parse_timeout_sec` из секции `[trc]` (по умолчанию 300с)
- `codebase_rti_parse` — `parse_timeout_sec` из секции `[rti]` (по умолчанию 300с)
- Все остальные инструменты — `query_timeout_sec` из секции `[mcp]` (по умолчанию 30с)

Значения читаются из соответствующих секций конфигурации `codebase.toml` и SHALL различать отсутствие параметра (применяется значение по умолчанию) и явный `0` (таймаут не применяется — вызов выполняется без ограничения). Явное отрицательное значение любого параметра таймаута SHALL отклоняться при загрузке конфигурации ошибкой с указанием имени параметра. При истечении таймаута инструмент возвращает structured JSON-ошибку контекста отмены.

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

#### Scenario: Отрицательное значение таймаута отклоняется при загрузке

- **GIVEN** конфигурация с `[rti] parse_timeout_sec = -10`
- **WHEN** загружается конфигурация
- **THEN** загрузка завершается ошибкой с упоминанием `parse_timeout_sec`
- **AND** вызовы инструментов не выполняются со значением по умолчанию вместо указанного

### Requirement: Параметр dsinfo_id у инструментов анализа

MCP-инструменты, выполняющие выбор копии сущности или enrichment из индекса,
SHALL принимать необязательный параметр `dsinfo_id` (целое число) — контекст
профиля развёртывания с семантикой `dsinfo-analysis/dsinfo-resolution`:
entity/API/retcode/desc/symbol query-инструменты, rti/trc-инструменты с
enrichment, `codebase_review_sql` и `codebase_review_sql_batch` (для
DB-lookup'ов чужих продуктов).
Инструменты, не выполняющие выбор копии
(`codebase_query_callers`, `codebase_query_relations`,
`codebase_query_inspect`, spec-инструменты), а также `dsinfo_*`
параметр `dsinfo_id` не SHALL принимать. Ответы с применённым профилем SHALL
содержать `branch_requested`/`branch_used` у выбранных элементов и список
`warnings` верхнего уровня, агрегированный по фактическим элементам ответа
(одна строка на (продукт, запрошенные линии, использованная линия));
инструменты вне границ профиля `warnings` не добавляют. Review SHALL NOT
добавлять `warnings` о ветках: ветка продукта проверяемого файла берётся из
файла, а профиль применяется только к чужим продуктам.

#### Scenario: Вызов с dsinfo_id

- **GIVEN** профиль 3 с линией `fa-contracts-11-01-7` и MCP-инструмент поиска процедуры
- **WHEN** вызывается инструмент с параметрами `name = MyProc`, `dsinfo_id = 3`
- **THEN** ответ содержит копию из линии профиля, `branch_requested` и `branch_used`

#### Scenario: Вызов без dsinfo_id

- **GIVEN** тот же индекс и инструмент
- **WHEN** вызывается инструмент без `dsinfo_id`
- **THEN** поведение идентично CLI без контекста профиля (default-ветка; активный профиль применяется по цепочке разрешения)

#### Scenario: Инструмент вне границ профиля

- **GIVEN** заданный профиль
- **WHEN** вызывается `codebase_query_callers` или `codebase_query_inspect`
- **THEN** схема инструмента не содержит `dsinfo_id`, результат не зависит от профиля
- **AND** `warnings` о ветках отсутствует

#### Scenario: Review с dsinfo_id

- **GIVEN** профиль 3 и SQL-файл продукта `fa-contracts`
- **WHEN** вызывается `codebase_review_sql` с `file_path`, `rules` и `dsinfo_id = 3`
- **THEN** схема инструмента принимает `dsinfo_id`
- **AND** ветки чужих продуктов разрешаются по профилю 3
- **AND** ответ не содержит `warnings` о ветках
