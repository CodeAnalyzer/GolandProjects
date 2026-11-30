## Why

Пакетный review (`review --files list.txt`) существует только в CLI: MCP-ветка умеет проверять один файл за вызов `codebase_review_sql`. Агенты, проверяющие набор SQL-файлов (например, затронутых change'ом), вынуждены делать N последовательных MCP-вызовов, каждый из которых заново строит Runner и загружает scope-инвариантные данные (продукты, ветки, dsinfo-контекст). Перенос пакетного режима в MCP даёт единый прогон с одним соединением и однократной загрузкой scope-кэшей при неизменных `rules`/`min_severity`/`dsinfo_id`.

## What Changes

- Новый MCP-инструмент `codebase_review_sql_batch` (профиль `review`):
  - список файлов — только файлом (параметр `files`, семантика как у CLI `--files`: UTF-8, `#`-комментарии, парные кавычки, дедупликация);
  - результат — всегда в файл (обязательный параметр `output_path`, формат — точный CLI batch JSON-конверт, UTF-8, pretty); существующий файл перезаписывается, отсутствие родительского каталога — ошибка;
  - малый инлайн-ответ: `total`, `succeeded`, `failed`, `findings`, `by_rule`, `by_severity`, `output_file`;
  - общий таймаут вызова — `review_timeout_sec × N` (N — число уникальных файлов после разбора списка; `0` — без таймаута).
- Ошибки отдельных файлов (`failed > 0`) — данные в output-файле и счётчиках, а не ошибка tool-вызова; tool-error только для операционных сбоев (нет/пуст список, не записался output, таймаут, БД).
- Хелперы разбора списка (`readReviewFileList`), построение batch JSON-конверта (`newReviewBatchResponse`) и конструктор опций (`buildReviewOptions`: нормализация `min_severity`, валидация rules) переносятся из `cmd` в `internal/reviewsvc` для переиспользования CLI и MCP (`trimPairedQuotes` остаётся неэкспортируемым). Контракт одиночного `codebase_review_sql` и CLI-флаги не меняются.
- MCP-сервер впервые получает инструмент, пишущий результат в файловую систему по пути, заданному агентом (осознанное расширение поверхности).

## Capabilities

### New Capabilities

(нет)

### Modified Capabilities

- `mcp-server/mcp-transport-tools`: новое требование «Пакетный review через MCP» (инструмент `codebase_review_sql_batch`, файловые `files`/`output_path`, контракт файла и инлайн-ответа); изменяется требование таймаутов — для пакетного инструмента таймаут вычисляется как `review_timeout_sec × N` и применяется внутри handler'а после разбора списка.
- `review/batch-review`: требование «Совместимость одиночного режима и MCP» перестаёт запрещать пакетный режим в MCP; добавляется требование об эквивалентности MCP-пакета CLI-пакету (файл-список, JSON-конверт в output-файле, изоляция ошибок).

## Impact

- Код: `internal/mcp/registry.go` (инструмент + handler, whitelist `reviewTools`), `internal/mcp/server.go` (таймаут пакетного инструмента), `internal/reviewsvc/` (перенос `readReviewFileList`/`trimPairedQuotes`/`newReviewBatchResponse`), `cmd/review.go` (переключение на общие хелперы), `internal/config/config.go` (переиспользуется существующий `review_timeout_sec`, новый параметр не нужен).
- Спеки: `mcp-server/mcp-transport-tools`, `review/batch-review`.
- Тесты: handler-тесты нового инструмента (контракт файла, формула таймаута, ошибки), эквивалентность MCP-batch ↔ CLI-batch.
- Внешние системы: файловая система (запись output-файла), БД (read-only), MCP-клиенты.
