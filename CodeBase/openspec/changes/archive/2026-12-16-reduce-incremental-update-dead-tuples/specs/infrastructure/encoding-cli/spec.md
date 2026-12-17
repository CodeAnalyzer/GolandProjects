## MODIFIED Requirements

### Requirement: Health checks

Система SHALL предоставлять команду `health` для проверки readiness: config (загрузка конфига), database (подключение к БД), schema (наличие таблиц), index readiness (completed scan run). Проверка `index readiness` выполняется через `db.HasCompletedInit(ctx)` (наличие `scan_runs.status = completed`). Реализация — `systemsvc.ExecuteHealth(db)` (общий execution-слой для CLI `cmd/health.go` и MCP-инструмента `codebase_health`).

Помимо readiness, `health` SHALL возвращать две информационные секции с фиксированными полями.

Секция `storage` — по churn-таблицам индексации (как минимум `relations`); для каждой таблицы: `table`, `n_live_tup`, `n_dead_tup`, `dead_pct` (доля мёртвых кортежей от общего числа кортежей в процентах: dead / (live + dead) × 100), `autovacuum_threshold` (эффективный порог autovacuum с учётом per-table reloptions и глобальных значений по умолчанию), `threshold_fill_pct` (заполнение порога в процентах: dead / порог × 100), `last_vacuum`, `last_autovacuum`, `last_analyze`. Если таблица ни разу не анализировалась (`reltuples < 0`), эффективный порог ≤ 0 либо autovacuum для таблицы отключён reloption-ом (`autovacuum_enabled = false`), поля `autovacuum_threshold` и `threshold_fill_pct` опускаются (значение не определено). Статус секции — `ok`, либо `warning`, если заполнение порога какой-либо таблицы ≥ 80 %.

Секция `stats_epoch`: `server_started_at` (время старта сервера PostgreSQL), `stats_reset` (время последнего сброса статистики: `pg_stat_checkpointer.stats_reset` при наличии представления — PostgreSQL 17+ — иначе `pg_stat_bgwriter.stats_reset`), `unclean_restart` (признак нечистого рестарта: сброс статистики совпадает по времени со стартом сервера).

Обе секции MUST NOT влиять на общий статус команды и exit code. Если представление или функция недоступны (PostgreSQL младше 17, отсутствие прав), соответствующие поля опускаются; при ошибке запроса секция заменяется объектом с единственным полем `error` (текст ошибки) — без фиктивных значений остальных полей — и команда не завершается ошибкой. Те же данные доступны в `--json` envelope и в MCP-инструменте `codebase_health`.

#### Scenario: Все проверки пройдены

- **GIVEN** сконфигурированный проект с БД и завершённым scan run
- **WHEN** выполняется `codebase health`
- **THEN** статус `ok` для всех проверок: config, database, schema, index
- **AND** общий статус и exit code не зависят от секций `storage` и `stats_epoch`

#### Scenario: БД недоступна

- **GIVEN** конфигурация с недоступной БД
- **WHEN** выполняется `codebase health`
- **THEN** статус `database: fail`, остальные проверки могут быть `ok` или `skip`

#### Scenario: БД есть, но инициализация не завершена

- **GIVEN** сконфигурированный проект с БД и схемой, но без завершённого `scan_runs`
- **WHEN** выполняется `codebase health` (через `systemsvc.ExecuteHealth`)
- **THEN** общий статус `degraded`, проверка `index: missing` с сообщением `"no completed scan run found"`

#### Scenario: Секция storage показывает мёртвые кортежи и заполнение порога

- **GIVEN** БД после нескольких прогонов с накопленными в `relations` мёртвыми кортежами
- **WHEN** выполняется `codebase health --json`
- **THEN** секция `storage` содержит для `relations` поля `n_live_tup`, `n_dead_tup`, `dead_pct` (dead / (live + dead) × 100), `autovacuum_threshold`, `threshold_fill_pct`, `last_vacuum`, `last_autovacuum`, `last_analyze`
- **AND** порог и заполнение вычислены с учётом per-table reloptions, если они заданы

#### Scenario: Предупреждение при заполнении порога

- **GIVEN** `relations`, в которой число мёртвых кортежей составляет не менее 80 % порога autovacuum
- **WHEN** выполняется `codebase health`
- **THEN** секция `storage` имеет статус `warning`
- **AND** общий статус readiness и exit code не изменены

#### Scenario: Порог не определён

- **GIVEN** `relations` ни разу не анализировалась (`reltuples < 0`), либо её эффективный порог autovacuum ≤ 0, либо autovacuum для неё отключён reloption-ом
- **WHEN** выполняется `codebase health --json`
- **THEN** поля `autovacuum_threshold` и `threshold_fill_pct` для таблицы опущены, остальные поля присутствуют
- **AND** команда завершается успешно

#### Scenario: Эпоха статистики после нечистого рестарта

- **GIVEN** сервер PostgreSQL был остановлен нечисто, и сброс статистики совпадает по времени со стартом сервера
- **WHEN** выполняется `codebase health`
- **THEN** секция `stats_epoch` содержит `server_started_at`, `stats_reset` и `unclean_restart = true`

#### Scenario: PostgreSQL без представления pg_stat_checkpointer

- **GIVEN** сервер PostgreSQL младше 17
- **WHEN** выполняется `codebase health`
- **THEN** `stats_reset` взят из `pg_stat_bgwriter.stats_reset`
- **AND** команда завершается успешно

#### Scenario: Ошибка запроса секции не ломает health

- **GIVEN** запрос статистики секции завершается ошибкой (например, отсутствие прав на представления `pg_stat_*`)
- **WHEN** выполняется `codebase health --json`
- **THEN** секция заменена объектом с единственным полем `error`, содержащим текст ошибки (без `status`, без фиктивных `server_started_at`/`unclean_restart`)
- **AND** статус readiness и exit code определены только проверками readiness
