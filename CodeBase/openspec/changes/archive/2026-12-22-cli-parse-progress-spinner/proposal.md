## Why

На больших файлах `codebase trc parse` / `codebase rti parse` между баннером и итогом 1–2 минуты (а с хешем файла — до 80 с) ничего не выводят в консоль — выглядит как зависание. После недавнего change `fix-session-delete-atomicity-and-timeouts` ту же проблему создают `codebase trc/rti delete` и `prune`: удаление большой сессии занимает минуты. В `codebase review` уже есть однострочный спинер со счётчиком в stderr, в `init`/`update` — построчный прогресс фаз в stdout (другая семантика); для разбора и удаления логов однострочного прогресса нет.

Первоисточник: `Modifications/cli-parse-progress-spinner.md`.

## What Changes

- **Однострочный прогресс в stderr для `trc parse` / `rti parse` / `trc/rti delete` / `trc/rti prune`** — только в интерактивном CLI: подавляется при `--json` и когда stderr не является терминалом (перенаправление в файл/пайп не получает `\r`-кадров). MCP и JSON-контракт не меняются.
- **TRC parse**: фазы `hash` (прочитано/размер файла), `load` (записано батчей и событий с оценкой общего числа `~` после первого батча; проценты — по записанным событиям), `prepare` (offline-режим: enrichment/родительские связи), `analyze`. Offline-ветка (`db == nil`, `trc.ParseFile`) тоже получает прогресс — новый `ParseFileProgress` поверх существующих callback-парсеров.
- **RTI parse**: фазы `hash`, `read` (чтение файла чанками), `decode` (только для не-UTF-8), `parse` (строки, % по байтам контента), `save` (стадия таблицы k/6), `analyze`.
- **Delete/prune**: фаза на уровне сервиса — `delete session <id> (k/N)`; для `prune` в store добавляются аддитивные `*Progress`-варианты с callback по сессиям (VACUUM ANALYZE остаётся внутри store, путь prune один для CLI и MCP; существующие сигнатуры не меняются), MCP-вызовы передают `Progress = nil`.
- **Домен — sink снимка**: потокобезопасный `ProgressSink` (мьютекс, nil-safe, обновления на границах батчей/стадий) в `internal/trc` и `internal/rti`, передаётся через `ParseOptions.Progress`; отрисовка — в `cmd/progress.go` по образцу `reviewProgress` (тикер 100 мс, ASCII-кадры, `\r\033[K`, `stop` затирает строку и идемпотентен). Байты форматируются ASCII-единицами `B/KB/MB/GB`; `humanBytes` из `store` не меняется.
- **`util.FileHashProgress`** — вариант `FileHash` с колбэком прочитанных байтов (шаг 1 МБ); `FileHash` — обёртка.
- **Документация, спеки, тесты**: README (разделы TRC/RTI и хранение сессий), дельты спек `trc-parsing`, `rti-parsing`, `trc-storage`, `rti-storage`; unit-тесты форматтеров/условий показа/остановки, паритета `ParseFileProgress`, прогресса RTI и сервисов; кейсы в `Tests/TEST_CASES_CLI.md`.

## Capabilities

### New Capabilities

(нет)

### Modified Capabilities

- `trc-analysis/trc-parsing`: новое требование «Прогресс разбора и загрузки в CLI» — фазы, счётчики, правила подавления, offline-ветка, MCP не затронут.
- `rti-analysis/rti-parsing`: новое требование «Прогресс разбора и сохранения в CLI» — фазы `hash/read/decode/parse/save/analyze`, счётчики, подавление.
- `trc-analysis/trc-storage`: новое требование «Прогресс удаления и очистки в CLI» — строка прогресса по сессиям/фазам удаления, подавление при `--json`/не-терминале, MCP без прогресса.
- `rti-analysis/rti-storage`: то же требование для RTI-сессий.

## Impact

- **Код:** `cmd/progress.go` (новый), `cmd/trc.go`, `cmd/rti.go`, `internal/trc/load_progress.go` (новый), `internal/trc/parse_to_db.go`, `internal/trc/parser.go`, `internal/trc/load_pipeline.go`, `internal/trc/xml_parser.go`, `internal/trc/xel_parser.go`, `internal/trc/store.go` (аддитивно: `PruneSessionsProgress`, `PruneSessionsOlderThanProgress`, существующие функции — обёртки), `internal/rti/parser.go`, `internal/rti/store.go` (аддитивно: `*Progress`-варианты prune/save), `internal/rti/load_progress.go` (новый), `internal/trcsvc/{runtime,types}.go`, `internal/rtisvc/{runtime,types}.go`, `internal/util/hash.go`, тесты.
- **Поведение:** аддитивное; новые поля `ParseOptions.Progress` и методы `*Progress` с прежними сигнатурами-обёртками; при `Progress == nil` накладных расходов нет. Схема БД, конфигурация (`codebase.toml`), MCP-контракт и формат JSON-конвертов не меняются. Новых зависимостей нет.
- **Документация/тесты:** `README.md`, `Tests/TEST_CASES_CLI.md`, `Tests/TEST_CASES_TRC.md`, `Tests/TEST_CASES_RTI.md` (кейсы прогресса), unit/integration/E2E-тесты.
