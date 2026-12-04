## Why

Стоимость индексации файла выросла с ~1.2 до ~3.9 c (корпус 200k → 700k+ файлов;
`Modifications/postgres-tuning-indexing.md`): тюнинг PostgreSQL дал 1.24x, разрыв
~2.4x остался необъяснённым. `ParseMs` сегодня — чёрный ящик: в нём смешаны
CPU-парсинг, batch-вставки (COPY), SELECT-back-резолвы и COMMIT. Решение о
батчинге транзакций (резерв №1 того же документа) зависит от того, где именно
живёт остаток: COMMIT-overhead батчинг лечит, холодные чтения SELECT-back'ов —
нет, CPU-парсинг — вообще не про БД. `pg_stat_statements` показывает только
серверную сторону (без Go-CPU и round-trip'ов) — нужна пофайловая раскладка на
стороне индексатора.

## What Changes

- Пофайловый тайминговый аккумулятор на клоне DB, который `WithBatchTxCtx` и так
  создаёт на каждый файл: бакеты `copy` (batch-вставки через COPY-протокол),
  `query` (SELECT-back'ы/резолвы), `exec` (мелкие INSERT/UPDATE в txn),
  `commit` (фиксация транзакции); residual = ParseMs − Σ бакетов ≈ CPU-парсинг
  + Go-клей.
- Новый метод-обёртка `WithBatchTxCtxProfiled` — сигнатура существующего
  `WithBatchTxCtx` не меняется, вызовы вне профилирования не затрагиваются.
- Сводка прогона в лог: min/median/max по бакетам + top-20 самых тяжёлых файлов
  с раскладкой.
- Настройка вкл/выкл в секции `[logging]` конфига: `per_file_profile_enabled`
  (по умолчанию `false` — opt-in; при включении замеры копеечные <0.1%),
  при `false` замеры не ведутся вовсе (нулевой overhead) и вывода нет.
- Опциональный пофайловый NDJSON-дамп: путь в конфиге
  (`[logging] per_file_profile_out`, пусто = нет дампа) с разовым override
  флагом CLI `--profile-out` у `init`/`update` — для корпусных дифф-скриптов
  (паттерн Tests/Temp).
- Контракт machine-readable не меняется: `ScanStats`, JSON-envelope CLI/MCP,
  схема БД — без изменений.

## Capabilities

### New Capabilities

- `indexing/per-file-profiling`: измерение и отчёт пофайловой раскладки времени
  индексации (бакеты COPY/query/exec/commit + residual CPU), сводка прогона
  (min/median/max, top-20 тяжёлых файлов) и опциональный NDJSON-дамп пофайловых
  записей.

### Modified Capabilities

(нет: агрегированная статистика прогона `ScanStats`, stats_snapshot и
публичные контракты CLI/MCP сознательно не изменяются)

## Impact

- `internal/store/db_tx.go` — аккумулятор + замеры в маршрутизирующих методах
  (`ExecContext`/`Query*`), в `withCopyInTxCtx` и новая обёртка
  `WithBatchTxCtxProfiled` (COMMIT).
- `internal/indexer/` — проводка аккумулятора в `processFileCtx`, пофайловый
  profile-collector (по образцу statsCollector), снимок профиля наружу для
  печати в cmd.
- `cmd/` / `internal/config/` — настройка `[logging]` (`per_file_profile_enabled`,
  `per_file_profile_out`, ключи вносятся в `codebase.toml`) и флаг
  `--profile-out` (разовый override пути дампа; печать сводки — в cmd после
  таймингов фаз, предупреждения — stderr).
- Тесты: unit (аккумулятор, бакеты) + integration (сходимость Σ бакетов ≤
  ParseMs, NDJSON-запись).
- Зависимостей нет; БД и публичные API не затрагиваются.
