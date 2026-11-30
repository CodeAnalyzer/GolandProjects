## MODIFIED Requirements

### Requirement: Совместимость одиночного режима и MCP

Одиночный режим `review <sql-file-path>` и MCP-инструмент
`codebase_review_sql` MUST сохранять текущее поведение и контракт ответа. Поля
`mode` и `files` MUST появляться только в пакетном результате: в stdout-конверте
CLI (`review --files`) и в output-файле MCP-инструмента
`codebase_review_sql_batch` (контракт инструмента — см.
`mcp-server/mcp-transport-tools`). Пакетный режим доступен в CLI через флаг
`--files` и в MCP через `codebase_review_sql_batch`: список файлов передаётся
файлом-списком в обоих случаях, MCP-вызов дополнительно записывает результат в
файл `output_path`.

#### Scenario: Одиночный запуск не изменился

- **GIVEN** запуск `review A.sql --json`
- **WHEN** команда выполняется
- **THEN** ответ содержит `count`, `items`, `summary` и `meta` как раньше
- **AND** поля `mode` и `files` отсутствуют

#### Scenario: MCP-инструмент без изменений

- **GIVEN** MCP-вызов `codebase_review_sql` с одним `file_path`
- **WHEN** инструмент выполняется
- **THEN** возвращается результат одиночного review без пакетных полей
- **AND** контракт ответа идентичен состоянию до введения пакетного MCP-инструмента

## ADDED Requirements

### Requirement: Эквивалентность MCP-пакета CLI-пакету

MCP-инструмент `codebase_review_sql_batch` SHALL использовать ту же обработку
пакета, что и CLI `review --files`: единый сервисный запуск с одним соединением
к БД, однократной загрузкой scope-инвариантных данных и изоляцией ошибок по
файлам. Для одного и того же файла-списка и одинаковых `rules`,
`min_severity` и `dsinfo_id` при неизменном во время прогона состоянии индекса
и dsinfo-профиля содержимое output-файла SHALL совпадать с JSON-конвертом
пакетного CLI-запуска `review --files <list> --json` по полям `count`, `items`,
`summary`, `files` (включая `status`, `count` и `summary` каждого файла) и
`meta` (`rules` и нормализованный `min_severity`, как в CLI). При этом `items`
SHALL совпадать с CLI-конвертом как мультимножество при сохранении группировки
по файлам в порядке файла-списка: правила внутри одного файла выполняются
параллельно, поэтому порядок findings внутри файла не детерминирован и
побайтовая идентичность конвертов не гарантируется.
Инлайн-ответ инструмента SHALL быть согласован с output-файлом: `findings`
равно `count` конверта, `total`/`succeeded`/`failed` равны соответствующим
полям `files`, `by_rule`/`by_severity` равны агрегатам `summary`.

#### Scenario: Идентичный результат CLI-пакету

- **GIVEN** файл-список из трёх файлов с известными findings и одинаковые флаги
- **WHEN** выполняются `review --files list.txt --json` и `codebase_review_sql_batch` с тем же списком
- **THEN** поля `count`, `items`, `summary`, `files` и `meta` output-файла совпадают с CLI-конвертом (`items` — по содержимому, как мультимножество)
- **AND** группировка `items` по файлам соответствует порядку файлов в списке
- **AND** порядок findings внутри одного файла не детерминирован и не считается расхождением

#### Scenario: Инлайн-ответ согласован с output-файлом

- **GIVEN** завершённый пакетный MCP-вызов
- **WHEN** читается инлайн-ответ и output-файл
- **THEN** `findings` инлайн-ответа равно `count` конверта
- **AND** `total`, `succeeded`, `failed` равны полям `files` конверта
- **AND** `by_rule` и `by_severity` равны агрегатам `summary` конверта

#### Scenario: Изоляция ошибок как в CLI

- **GIVEN** файл-список из трёх файлов, где второй не проиндексирован
- **WHEN** выполняется `codebase_review_sql_batch`
- **THEN** первый и третий файлы проверяются, их findings включены в `items`
- **AND** в `files.results` второй файл имеет `status="error"` с `error.code`
- **AND** инлайн-ответ содержит `failed=1` и не является ошибкой вызова
