# CodeBase

Локальный индексатор исходников Diasoft 5NT для семантической навигации по кодовой базе.

## Возможности

- **Индексация файлов**: SQL, H, PAS, INC, JS, SMF, DFM, TPR, RPT, XML, MD, YAML, LST; опционально `.t01`
- **Скоупированное обновление индекса**: `update -p <каталог>` — инкрементальный прогон только по поддереву; `update --files <список>` — пакетная индексация перечисленных файлов (формат списка един с `review --files`). В обоих режимах identity (rel_path, привязка продукт/ветка, git-discovery, `scan_runs.root_path`) остаётся от `root_path` конфигурации; `files.path` каноничен и един с полным прогоном (регистронезависимая канонизация) — дубликатов поколений по регистру нет
- **Извлечение сущностей**:
  - SQL: процедуры, таблицы, поля, определения колонок, определения индексов, отдельные SQL statements/query fragments, schema patches (ALTER TABLE ... ADD, M_ADD_FIELD, CREATE INDEX, M_CRT_INDEX)
  - H-файлы: константы, макросы, определения
  - PAS: юниты, классы, методы, поля, SQL-фрагменты, прямые ссылки на DFM forms/components
  - PAS/INC include-граф: из `.pas`/`.inc` извлекаются директивы `{$I ...}` / `{$INCLUDE ...}` (таблица `include_directives`); резолв выполняется в пост-обработке — кандидаты в том же каталоге, затем в сестринских `Intf/`, `Intf/Required/`, `Intf/Public/`, `Intf/Private/` (приоритет ближайшего предка). `.inc`-файлы индексируются PAS-пайплайном: их сущности попадают в unified `symbols` под псевдо-юнитом `pas_units`; в сводке прогона есть счётчик `INC files`
  - JS: функции, константы, вызовы процедур, SQL-запросы
  - SMF: модели Ф.О. (состояния, действия, счета), встроенный JavaScript; инструменты Ф.О. индексируются в unified `symbols` с `symbol_type = "smf_instrument"`
  - DFM: формы, компоненты, `Caption`, встроенные запросы
  - TPR: report forms (отчётные формы), report fields (поля отчёта), report params (параметры отчёта), SQL blocks (SQL-блоки), include directives (директивы include)
  - RPT: report forms (отчётные формы), report params (параметры формы), VB functions (VBScript-функции), embedded SQL (встроенный SQL)
  - DSArchitect XML и `.t01` поддерживаются парсерами и индексатором. `.t01` **не входит в дефолтные** `include_patterns` и для индексации требует явного добавления в конфиг; `*.xml` может уже присутствовать в вашем `codebase.toml`, но если его нет, добавьте явно
  - `.lst`: deployment-списки Diasoft. Файл с каноническим именем `ModuleTableInMemory.lst` (extension «таблицы в памяти»: секции `[<Продукт>]` + строки `<Таблица>;<Модуль>`) индексируется как признак «объявлена как таблица в памяти» — обогащает `query table` / `query api-table`; прочие `.lst` (например `ld_AfterApiReg.lst`) — файлы без сущностей. В конфигах существующих установок добавьте `"*.lst"` в `include_patterns` **до** первого `update` после обновления бинаря: иначе схема применится, но файл не попадёт в обход
  - DSArchitect XML: `service` (сервисные контракты), `event` (событийные контракты), `used_service` (используемые сервисы), `callback_event` (callback-события), `api_table` (табличные структуры), `api_table_index` (индексы standalone API-таблиц), `api_param` (параметры BObject)
  - API macros (макросы API) из SQL: `API_CREATE_PROC`, `API_INIT_EVENT`, `API_EXEC`
  - Header-описания SQL-процедур (блок-комментарий после декларации, до 8 КБ) — `query procedure` выводит `description`
  - Полнотекстовый и семантический (LSA) поиск по описаниям процедур и API-контрактов: `query desc-search` / MCP `codebase_query_desc_search`
  - `.t01`: препроцессированный SQL (процедуры, таблицы, поля, SQL statements/query fragments, вызовы процедур) и generated subscriber calls/dispatch-вызовы из раскрытых `API_INIT_EVENT`
  - OpenSpec-артефакты (markdown/yaml из `openspec/` директорий финпродуктов): capabilities, requirements, scenarios, usecases (+steps), changes (+delta), code mentions, профиль продукта. Usecase-слой поддерживает четыре формата: `scenarios/`, `usecases/`, `business-processes/` и `specs/usecases/` (внутри `specs/`); парсер извлекает inline-метаданные `**Ключ**: Значение`, шаги `**Шаг N**. текст`, табличные шаги, ветвления WHEN/ELSE (alternative flow), Confluence pageId (из строки и URL) и ссылки на capabilities из секции «Спеки-компоненты (запчасти)»
- **Граф связей**:
  - SQL procedure -> SQL procedure / SQL table
  - parent entity -> query fragment
  - query fragment -> SQL procedure / SQL table / report param
  - report form -> report field / report param
  - VB function -> query fragment
  - SQL procedure -> API contract (`implements_contract`)
  - SQL procedure -> event contract (`publishes_event`)
  - SQL procedure -> API contract (`executes_contract`)
  - SQL procedure -> SQL procedure (`dispatches_to_subscriber`) для generated subscriber calls из `.t01`
  - Spec entity -> code entity (`references_code`) — упоминания кода в текстах спек, разрешённые в пост-обработке
  - Capability -> Capability (`depends_on_capability`) — зависимости между спецификациями
  - Change -> Capability (`change_modifies`) — изменения, затрагивающие спецификации
  - Usecase -> Capability (`usecase_involves`) — usecase-сценарии и связанные capabilities
- **Поиск и запросы**:
  - Поиск сущностей по имени через unified symbols index
  - Поиск использований таблиц с точным совпадением по умолчанию и опциональным нечётким режимом
  - Поиск вызовов процедур
  - Детали SQL-процедуры (`query procedure`): файл, диапазон строк, параметры с типами и default-значениями, тело
  - Поиск кодов возврата (`query retcode`) по справочнику `ds_return_codes`: по числовому коду или тексту сообщения
  - Поиск PAS-методов по имени и методов, работающих с таблицей
  - Поиск SQL/query fragments по тексту SQL
  - Поиск schema таблиц (определений колонок из CREATE TABLE и schema patches)
  - Поиск индексов обычных SQL-таблиц (CREATE INDEX, M_CRT_INDEX)
  - Поиск DFM forms (форм) по имени, классу и `Caption`
  - Поиск DFM form components (компонентов формы) по имени, типу и `Caption`
  - Поиск JS-функций
  - Поиск SMF инструментов (Ф.О.)
  - Поиск report forms (отчётных форм)
  - Поиск report fields (полей отчёта)
  - Поиск report params (параметров отчёта)
  - Поиск VBScript functions (VBScript-функций)
  - Поиск API contracts (контрактов API), API tables (таблиц API), API table indexes (индексов API-таблиц), API params (параметров API), implementations (реализаций), publishers (публикаторов событий), consumers (потребителей контрактов)
  - Unified `query symbol` для SQL procedures/tables/indexes/column definitions, H defines, PAS units/classes/methods, JS functions/constants, DFM forms/components, report forms/params/VB functions, API business objects, SMF instruments, XML/API symbols и spec-сущностей (capabilities, requirements, scenarios, usecases, changes)
  - **Спеки**: полнотекстовый поиск по спецификациям (лексический tsvector + trgm по техименам, семантический LSA), спецификации по имени код-сущности, граф зависимостей capability, usecase-слой с involved capabilities, покрытие кода спеками, история изменения capability по changes
- **Review (проверка SQL перед деплоем)**: статический анализ SQL-файлов с детекцией deploy stoppers (использование внешних таблиц/процедур, небезопасные конструкции IF/EXISTS, отсутствие required hints, и т.д.); пакетный режим `review --files <list>` проверяет список файлов одним запуском — один процесс/соединение, изоляция ошибок по файлам, агрегированный JSON-конверт
- **RTI-анализатор** (`codebase rti`): парсинг и анализ RTI-трейс логов Diasoft 5NT; извлечение вызовов процедур, параметров, контрольных точек, кодов ошибок, бизнес-лог блоков (`M_BUSINESSLOG_BLOCK_BEGIN/END`), checkpoint-временных меток, дампов таблиц (`M_LOG_TABLE`/`M_LOG_TABLE_LISTID`), клиентских событий (thick client d5nt: SQL blocks, recordset open, connection, BPL load, errors, memory); enrichment из индекса (PAS-файлы, DFM-формы, SQL-фрагменты); сохранение в БД для повторного анализа
- **TRC-анализатор** (`codebase trc`): парсинг и анализ файлов SQL Server Profiler — бинарных `.trc`, XML-экспортов `.xml` и Extended Events `.xel`; декодирование событий (RPC:Completed, SQL:BatchCompleted, SP:StmtCompleted и др.), извлечение вызовов процедур и параметров из TextData, агрегация только завершённых вызовов `SP:Completed` (count/min/max/avg/total duration), список событий с раздельными matched/returned counts и limit, дерево вызовов по SPID с восстановлением вложенности через Starting/Completed пары и fallback по временной вложенности интервалов для Completed-only SPID (строго в рамках SPID), enrichment из индекса (путь к файлу и строки); сохранение в БД с вычисленными `parent_id`/`depth` (включая fixup Completed-only SPID) для повторного анализа
- **DiasoftSystemInfo** (`codebase dsinfo`): парсер CSV-выгрузок DiasoftSystemInfo (детект по содержимому, WIN-1251, имя файла не канонично) — манифест продуктов Digital Q с нормализацией (`product_name`/`branch_key`/`hotfix_name`), клиентские модули (BPL/EXE → пакеты/хотфиксы) и полная таблица объектов БД (объект → модуль/пакет/state, ~62k строк) — основа точного резолва «процедура → пакет»; профили идемпотентны по SHA-256, активный профиль — singleton в БД; команды parse/list/show/delete/use (CLI и MCP)
- **Кодировки**: детекция по содержимому для single-byte legacy-форматов (SQL, H, TPR, PAS, INC, JS, SMF, DFM, RPT) — CP866/WIN1251/UTF8: валидный/«почти валидный» UTF-8 определяется первым, иначе счёт маркерных диапазонов (включая артефакт-набор mojibake CP1251-кириллицы); карта расширений служит prior (ASCII-файлы и ничья счёта → prior). Детектированная кодировка сохраняется в `files.encoding`, число перекодировок печатается в сводке прогона (`Encoding refined: N`). `.t01` читается в CP866 по карте (генерируемые копии); MD — авто-детекция (UTF-8 приоритет, CP1251 fallback); XML — по declaration/валидности UTF-8; YAML — UTF-8
- **Видимость прогона `init`/`update`**: прогресс по фазам `preparing` → `indexing` → `post-processing` → `finalizing`, агрегатор под-стадий пост-обработки, отчёт `Stage timings` с `Total`/`Unaccounted` и строки памяти `Memory (indexing)`/`Memory (peak)` (живая куча и память процесса: к концу индексации и пик за прогон); опциональный per-file профиль индексации (`--profile-out`). Подробности — раздел «Вывод прогона init/update»
- **Фоновое переобучение LSA**: `init`/`update` выполняют оценку и ставят фоновую задачу (`lsa_retrain_jobs`), обучение и публикация поколения идут в отсоединённом процессе `lsa-retrain`, переживающем закрытие консоли; статус виден в `stats`/`health` (секция `lsa_retrain`), лог — `lsa_retrain_*.log` рядом с binary. Подробности — «Фоновое переобучение LSA-моделей (spec/desc)»

## Требования

- Go 1.25+
- PostgreSQL 14+ (порт 5435 по умолчанию)

## Установка

```bash
cd CodeBase
go mod tidy
go build -o codebase.exe
```

### Запуск в Docker (опционально)

В репозитории поставляются `Dockerfile`, `docker-compose.yml`, `codebase.docker.toml` и `.dockerignore`:

- `Dockerfile` — multi-stage: сборка в `golang:1.25-alpine` (`CGO_ENABLED=0 GOOS=linux GOARCH=amd64`), runtime `alpine:3.20`; `ENTRYPOINT ["codebase"]`, `codebase.docker.toml` кладётся рядом с бинарником как `/usr/local/bin/codebase.toml`;
- `docker-compose.yml` — сервис `postgres:16-alpine` (БД `codebase`, пользователь/пароль `postgres`, порт хоста **5436** → 5432, healthcheck `pg_isready`) и сервис `codebase` (`build: .`, стартует после готовности БД); монтирования: `../FA:/data/FA:ro` — исходники, `./docker-logs:/var/log/codebase` — логи;
- `codebase.docker.toml` — Linux-пути: `root_path = "/data/FA/fa-contracts"`, хост БД — имя сервиса `postgres`, порт 5432;
- `.dockerignore` — исключает из контекста сборки `*.exe`, логи, трейсы (`.rti`/`.trc`/`.xel`), `*.xml`, `docker-logs/`.

```bash
docker compose build
docker compose run --rm codebase --help                              # аргументы добавляются к ENTRYPOINT
docker compose run --rm codebase init /data/FA/fa-contracts
```

## Настройка

1. Создайте или отредактируйте `codebase.toml` в каталоге проекта:

```toml
# Путь к проекту Diasoft 5NT
root_path = "D:/GITHUB/FA/fa-contracts/Consumer"

# Настройки PostgreSQL
[database]
host = "localhost"
port = 5435
database = "codebase"
user = "postgres"
password = ""
sslmode = "disable"
connect_timeout = 10
max_open_conns = 25
max_idle_conns = 25
conn_max_lifetime = "5m"
```

Пример секции индексатора:

```toml
[indexer]
parallel = 12
batch_size = 500
batch_insert_size = 50000
progress_interval_ms = 250   # интервал кадра прогресса (мс)
default_branch = "develop"   # default-ветка продукта при discovery git-источников
include_patterns = ["*.sql", "*.h", "*.pas", "*.inc", "*.js", "*.smf", "*.dfm", "*.tpr", "*.rpt", "*.xml", "*.md", "*.yaml", "*.lst"]
exclude_patterns = ["*/.*", "*~", "*.bak", "*.old"]

[logging]
command_enabled = true
per_file_profile_enabled = false  # per-file профиль индексации (default: false — opt-in)
per_file_profile_out = ""         # путь NDJSON-дампа per-file профиля (пусто = дамп выключен; разовый override — флаг --profile-out)

# Лимиты для query/rti/trc вызовов
[query]
default_limit = 100
max_limit = 1000
# Потолок кандидатов поиска sql-fragment (защита от сверхшироких шаблонов;
# 0 = без ограничения)
sql_fragment_match_cap = 50000

# Настройки RTI-анализатора
[rti]
slow_threshold_ms = 100
top_slow_count = 10
parse_timeout_sec = 300  # Таймаут MCP codebase_rti_parse; для rti_delete/rti_prune — бюджет parse_timeout_sec × N (N — окончательно удаляемых сессий; 0 = без таймаута)

# Настройки TRC-анализатора
[trc]
slow_threshold_ms = 100
max_enrich_workers = 16
min_procs_for_parallel_enrich = 16
parse_timeout_sec = 300  # Таймаут MCP codebase_trc_parse; для trc_delete/trc_prune — бюджет parse_timeout_sec × N (N — окончательно удаляемых сессий; 0 = без таймаута)

# Настройки MCP-сервера
[mcp]
pagination_chunk_size = 8000
pagination_ttl = "15m"
query_timeout_sec = 30    # Таймаут для query-инструментов (0 = без таймаута)
review_timeout_sec = 120  # Таймаут для codebase_review_sql; для codebase_review_sql_batch — review_timeout_sec × N (0 = без таймаута)
warmup_enabled = true     # Фоновый прогрев кэшей при старте MCP (default: true)
warmup_timeout_sec = 60   # Общий таймаут пачки warm-up проб (0 = без таймаута)
regexp_cache_max_entries = 2048  # Лимит кэша скомпилированных регэкспов MCP (default: 2048)

# Полнотекстовый слой OpenSpec (LSA). Значения ниже — умолчания кода;
# в поставляемом codebase.toml пороги амортизации заданы явно (500 и 1500).
[spec]
lsa_enabled = true           # LSA-постпроцессинг спек
lsa_k = 512                  # размерность LSA
lsa_min_df = 3               # минимальная document frequency термина
lsa_max_df = 0.3             # максимальная доля документов
lsa_min_corpus = 100         # минимальный размер корпуса (иначе — skipped: small corpus)
lsa_retrain_threshold = 100  # порог накопленных изменений для переобучения (0 = при любом изменении fingerprint)
lsa_model_path = ""          # путь к модели (default: spec_lsa_model.bin рядом с codebase.toml)
lsa_min_cosine = 0.15        # минимальный cosine semantic-хита (0 = без абсолютного фильтра)
lsa_relative_cutoff = 0.5    # отсекать хиты < 0.5×maxRank (0 = отключён)
lsa_min_query_coverage = 0.6 # гейт semantic-слоя: доля распознанных слов запроса (0 = отключён)

# LSA-модель корпуса описаний (header-комментарии процедур + описания API-контрактов).
# Корпус независим от спекового: своя модель desc_lsa_model.bin рядом с codebase.toml.
[desc_lsa]
lsa_enabled = true           # отсутствие секции = включено
lsa_k = 512
lsa_min_df = 10              # умолчание для desc-корпуса — 10 (в [spec] — 3)
lsa_max_df = 0.3
lsa_min_corpus = 100
lsa_retrain_threshold = 100
# lsa_model_path = ""        # default: desc_lsa_model.bin рядом с codebase.toml
lsa_min_cosine = 0.15
lsa_relative_cutoff = 0.5
lsa_min_query_coverage = 0.6
```

Все параметры имеют значения по умолчанию и могут быть опущены — старый `codebase.toml` без новых секций работает без изменений.

**Примечание:** При первом запуске `codebase init` база данных и схема создаются автоматически.

Если вы хотите индексировать препроцессированные `.t01`, добавьте `*.t01` в `indexer.include_patterns`.

Если в вашем конфиге ещё нет поддержки DSArchitect XML, также добавьте `*.xml` в `indexer.include_patterns`.

`.md` и `.yaml` включены в дефолтные `include_patterns`. Если вы переопределили `include_patterns` в своём `codebase.toml`, добавьте их явно для индексации OpenSpec-артефактов.

`.sql` остаётся первичным дистрибутивным источником, а `.t01` рассматривается как опциональный временный артефакт препроцессора: он может отсутствовать и может лежать в отдельном рабочем каталоге препроцессора.

Если флаг `--config` не передан, CLI ищет `codebase.toml` **рядом с executable (исполняемым файлом)**. Файл в текущем рабочем каталоге автоматически не подхватывается, если это не каталог самого executable.

## Использование

### Инициализация индекса

Полное сканирование проекта:

```bash
codebase init <путь_к_проекту>
codebase init --path <путь_к_проекту>
```

Или с использованием пути из конфига:

```bash
codebase init
```

Опции:
- `-p, --path` - корневой путь для сканирования
- `-j, --parallel` - количество параллельных workers. Приоритет: явный флаг → `indexer.parallel` из конфига → 4
- `--yes` - пропуск подтверждений
- `--profile-out <path>` - разовый путь NDJSON-дампа per-file профиля (перекрывает `logging.per_file_profile_out`; требует `logging.per_file_profile_enabled = true`, иначе предупреждение в stderr и файл не создаётся)

### Обновление индекса

Инкрементальное обновление по изменённым файлам:

```bash
codebase update
```

Опции:
- `--modified` - сканировать только изменённые файлы (по умолчанию true; pre-filter по mtime+size, затем сравнение hash)
- `-p, --path` - каталог скоупа: инкрементальный прогон только по поддереву каталога (внутри `root_path`; каталог, равный `root_path`, — эквивалент полного прогона)
- `--files` - путь к списку файлов для пакетной индексации (формат един с `review --files`; подробности ниже)
- `-j, --parallel` - количество параллельных workers (приоритет как у `init`: флаг → `indexer.parallel` → 4)
- `--profile-out <path>` - разовый путь NDJSON-дампа per-file профиля (семантика как у `init`)

Скоуп прогона печатается в баннере: `walkScope=full`, `walkScope=dir:<каталог>` или `walkScope=files:<N>`; в `scan_runs` пишется корень конфигурации.

Полная пересборка индекса (например, после смены правил декодирования или парсинга):

```bash
codebase update --modified=false
```

`--modified=false` выполняет полную пересборку индекса кодовой базы: TRUNCATE таблиц кодовой базы → штатный init-пайплайн (walk без pre-filter → парсинг → batch insert → постобработка → постановка фоновой задачи переобучения LSA). RTI/TRC-сессии, история `scan_runs` и `schema_migrations` сохраняются; LSA-sidecar файлы удаляются, а обучение моделей выполняет фоновая задача (см. «Фоновое переобучение LSA-моделей (spec/desc)»), `update` его не ждёт. Прогресс выводится в общем формате фаз (см. «Вывод прогона init/update»); отличие от инкрементального прогона — строка `Full rebuild: reset N codebase tables` и набор под-стадий пост-обработки как у `init` (без `reconcile` и `stale-files`). Прерванная пересборка возобновляется повторным запуском той же команды (полный рестарт пересборки). Пересборка глобальна, поэтому `--modified=false` несовместим со скоуп-флагами `-p`/`--files` — ошибка валидации до начала прогона.

#### Скоупированное обновление каталога (`-p`)

Прогон по поддереву: обход и удаление отсутствующих файлов ограничены каталогом, остальной индекс не затрагивается. При этом identity остаётся от `root_path` конфигурации:

- `files.rel_path` и атрибуция продукт/ветка (`ds_products_branch`) вычисляются относительно `root_path`, как в полном прогоне — новые поколения записей не расходятся с существующими;
- git-discovery источников строится по детям `root_path` (полная карта, backfill привязок) — каталог скоупа не отключает детекцию, псевдопродукты по имени каталога не создаются;
- исторические строки с некорректным `rel_path` (деградировавшие старыми `-p`-прогонами) лечатся перезаписью без переиндексации содержимого (идемпотентно);
- `scan_runs.root_path` — корень конфигурации; скоуп виден только в баннере.

Валидация до начала прогона (индекс не трогается): каталог должен существовать и лежать внутри `root_path` (`-p` другим регистром `root_path` — это тот же каталог, а не ошибка; регистр каталога канонизируется к дисковому). Фильтрация include/exclude действует относительно каталога обхода — семантика якорных паттернов (`exe/*` исключает `<каталог>/exe/...`) сохраняется.

```bash
codebase update -p D:/GITHUB/GolandProjects/FA/fa-contracts
```

#### Пакетная индексация по списку файлов (`--files`)

Инкрементальный прогон точно по перечисленным файлам — секунды вместо полного обхода; типичный сценарий — индексация новых скриптов с последующим `review --files` того же списка (снимает гейт «file is not indexed» без полного update).

```bash
codebase update --files D:/path/list.txt
```

Формат списка един с пакетным review (`review --files`): UTF-8, один путь на строку; пустые строки и `#`-комментарии игнорируются, парные кавычки снимаются; относительные записи резолвятся от `root_path` конфигурации (`update`) — для review матчинг идёт по `path`/`rel_path` от CWD.

Поведение прогона:

- pre-filter (mtime+size) и hash-сравнение применяются к перечисленным путям как в полном прогоне: неизменённые файлы пропускаются, изменённые — новое поколение, новые — добавляются;
- регистр путей канонизируется к фактическому регистру диска ДО lookup (база — `root_path`), относительная и абсолютная записи одного файла схлопываются в один путь — дубликатов поколений по регистру и по форме записи нет;
- git-discovery и привязка продукт/ветка — по `root_path`: новые файлы получают корректную атрибуцию источника с длиннейшим префиксом;
- перечисленный путь, отсутствующий на диске, — ошибка этого файла (счётчик `Errors`), запись из индекса НЕ удаляется; удаление отсутствующих файлов в list-режиме не выполняется вообще — строки вне списка не затрагиваются;
- путь вне `root_path` — ошибка этого файла; путь неподдерживаемого расширения (вне include-паттернов) пропускается без ошибки (проверка расширения до проверки существования).

Ошибки валидации до начала прогона (индекс не трогается): `--files` вместе с `-p` — взаимоисключающие флаги; `--files` вместе с `--modified=false`; пустой список (только пустые строки и комментарии); несуществующий файл списка.

```bash
# типовый цикл проверки новых скриптов
codebase update --files list.txt
codebase review --files list.txt
```

#### Согласование графа связей (relations reconcile)

Инкрементальный `update` каждому изменённому файлу выдаёт новый `files.id`;
сущности старого поколения удаляются каскадом, и без отдельного этапа их рёбра
в `relations` оставались бы «висячими» (фантомные вызыватели `unknown` с пустым
файлом, потеря реальных вызывателей). Порядок фаз `update`:

```
walk + workers: INSERT новые files/сущности/per-file relations
   ↓
relations reconcile (до каскадного удаления старых поколений):
   1) purge — рёбра источников старых поколений (17 типов сущностей);
   2) remap  — межфайловые цели sql_procedure / sql_table / api_contract
      переносятся на новое поколение того же файла по identity-ключу
      (имя [+ kind], max id — семантика FindLatest...);
   3) delete_unresolved — рёбра с целями, не сопоставленными с новым
      поколением (сущность удалена, файл удалён/переименован);
   ↓
DeleteFilesByPathsExcept / DeleteFilesByPaths (каскад старых сущностей)
   ↓
пост-обработка (pending-резолвы текущего прогона)
```

Строка этапа в логе прогона (рядом — разбивка по типам):

```
Relations reconcile: old_file_generations=3 purged=10801 remapped=6017
deleted_unresolved=0 elapsed_ms=1041 purge_ms=139 remap_ms=868 unresolved_ms=32
  purge by source_type: query_fragment=3849, sql_procedure=6952
  remap by target_type: sql_procedure=67, sql_table=5950
```

Счётчики (`purged`/`remapped`/`deleted_unresolved`) описывают объём работы,
`purge_ms`/`remap_ms`/`unresolved_ms` — тайминги трёх под-шагов (свой форматтер
используют и обычный reconcile, и safety-net): медленный под-шаг локализуется по
логу без обращения к серверной статистике. Прогон без изменений сообщает нули.
Перенос целей (remap) — set-based запрос: строки сущностей изменённых файлов
предагрегируются по `(files.path, identity-ключ)`, стоимость линейна числу строк
изменённых файлов и не зависит от объёма таблицы `relations` (файлы-хабы с
тысячами `sql_tables`-строк переносятся за единицы секунд).

Safety-net в начале `update` закрывает аварийное окно «reconcile выполнен, но
старые поколения не удалены» (падение процесса между этапами): пути с
несколькими поколениями `files` досогласовываются и лишние поколения
удаляются. Инвариант: после успешного `init`/`update` в `relations` нет рёбер с
отсутствующим источником или целью. Схема БД не меняется; перенос/переименование
файла теряет входящие рёбра (сопоставление между путями не выполняется).

### Вывод прогона init/update

Прогресс — живая строка с кадром `|` `/` `-` `\` (интервал `indexer.progress_interval_ms`, по умолчанию 250 мс), только ASCII. Каждая фаза занимает собственную строку: при смене фазы предыдущая фиксируется переводом строки (закрывающим кадром с итоговыми счётчиками), поэтому в перенаправленном выводе остаётся по одной строке на фазу.

- **`preparing`** — `preparing <кадр> <деталь>`: до обхода файлов — `starting`, `git detection N/M`, `source registry upsert`; в `update` дополнительно `safety-net duplicates` и `load state files`.
- **`indexing`** — `indexing <кадр> scanned=N indexed=N unchanged=N errors=N`: обход, парсинг и запись файлов. `unchanged` — файлы, пропущенные по mtime+size, плюс файлы с совпавшим хешем содержимого.
- **`post-processing`** — `post-processing <кадр> done k/N | running: <имена[: деталь]> | errors=N`: агрегатор под-стадий пост-обработки.
- **`finalizing`** — `finalizing <кадр> <деталь>`: `scan run` — запись итогов в `scan_runs`; `analyze` — ANALYZE таблиц.

Пример — `update` без изменений (корпус FA):

```
preparing / load state files
indexing | scanned=206559 indexed=0 unchanged=206559 errors=0
post-processing - done 15/15 | errors=0
finalizing - analyze
```

Под-стадии пост-обработки в каноническом порядке: `reconcile`, `stale-files` (обе — только `update`: согласование графа связей и удаление устаревших поколений файлов), `fts-backfill`, `include-directives`, `pas-references`, `sql-calls`, `callback-events`, `retcodes`, `sql-fragments`, `spec-mentions`, `spec-deps`, `spec-profiles`, `spec-lsa`, `desc-lsa`, `cleanup-branches` — итого 15 для `update` и 13 для `init`/полной пересборки. `include-directives` выполняется синхронно, затем семь резолверов (`pas-references` … `spec-deps`) идут конкурентно — в строке бывает несколько имён; после них последовательно идут `spec-profiles`, `spec-lsa`, `desc-lsa`, `cleanup-branches`. Пример с деталью LSA: `post-processing | done 12/15 | running: spec-lsa: fingerprint | errors=0`. Бюджет строки — 120 символов: при переполнении список `running` сокращается с хвостом `+N`, затем усекается деталь (`...`); сегмент `errors=` присутствует всегда.

Деталь `spec-lsa`/`desc-lsa` — шаг оценки (`load corpus`, `fingerprint`); исход попадает в отчёт: `enqueued` (создана фоновая задача и запущен процесс обучения), `already-running` (активная задача на том же fingerprint уже выполняется); `skipped: disabled` / `empty corpus` / `small corpus` / `corpus unchanged`; `deferred: pending N% (M/T)` — накоплено меньше порога `lsa_retrain_threshold` изменений; `failed: enqueue` / `failed: save state` / `failed: spawn` / `failed: load corpus`. Шаги обучения (словарь, TF-IDF, SVD, эмбеддинги) в строке прогресса прогона не отображаются — они выполняются фоновым процессом. Под-стадия, не начатая из-за отмены прогона, — `skipped: not run`.

`spec-profiles` — детекция профиля продукта для каждой openspec-конфигурации (восемь признаков, от `usecase_layout` до `has_adr`): читает только файлы под openspec-корнем конфигурации (индексный диапазон по префиксу корня, ≤ 1 с на FA-масштабе для ~57 конфигураций), независимо от того, каким прогоном они проиндексированы; остаток под-стадии (≤ 10 с на FA) — шесть дешёвых детекторов по `spec_config_id` и запись профиля. До build 1771 детекция каталогов `audit`/`adr` читала все файлы прогона по `scan_run_id` строки `config.yaml` (184 с за под-стадию) и была неверна для файлов, добавленных позже.

#### Фоновое переобучение LSA-моделей (spec/desc)

Обучение LSA-моделей вынесено с критического пути `init`/`update` в фоновую задачу:

- Под-стадии `spec-lsa`/`desc-lsa` выполняют оценку (загрузка корпуса из БД, fingerprint, порог, `pending`) и при решении о переобучении создают запись в таблице `lsa_retrain_jobs` (частичный уникальный индекс — не более одной активной задачи на модель) и запускают отсоединённый дочерний процесс `codebase lsa-retrain --model <spec|desc> --job-id <N> [--config <абсолютный путь>]`. `init`/`update` завершаются, не дожидаясь обучения; исход виден в под-стадии (`enqueued` / `already-running` / `skipped` / `deferred` / `failed`).
- Процесс переживает завершение родителя и закрытие консоли (Windows: `DETACHED_PROCESS | CREATE_NEW_PROCESS_GROUP`, Unix: `Setsid`), пишет лог `lsa_retrain_YYYYMMDD_HHMMSS.log` рядом с binary (при коллизии — с суффиксом `_<model>`; при недоступном каталоге — в каталог временных файлов): `nDocs × nTerms`, оценку размера плотной матрицы, пик памяти, тайминги шагов (корпус, словарь, TF-IDF, SVD, эмбеддинги, публикация) и итог.
- Heartbeat задачи обновляется каждые ~10 с; задача с heartbeat старше ~60 с считается протухшей (stale) и при чтении отображается как `failed` (`stale heartbeat`) на лету без записи в БД; физически в `failed` она переводится при следующей постановке задачи (`reap`).
- Если при очередном `init`/`update` fingerprint корпуса изменился относительно активной задачи, задача отменяется (проверка статуса между шагами обучения и перед публикацией; строка задачи удерживается `SELECT ... FOR UPDATE` в транзакции публикации) и ставится новая. Отмена до входа в публикацию не публикует поколение; отмена после входа проигрывает публикации.
- Публикация поколения (словарь, эмбеддинги, `completed` в `lsa_retrain_jobs`) и переключение sidecar-файлов модели/state (`*_lsa_model.bin`, `*_lsa_state.json`) выполняются по завершении обучения; до публикации потребители используют предыдущее поколение, после публикации долгоживущие потребители (включая MCP-сервер) переключаются на новое поколение без рестарта. Сброс `pending`/`retry_fingerprint` выполняется только при успешной публикации.
- Статус задач виден в `codebase stats`/`stats --json` и `codebase health`/`health --json` (секция `lsa_retrain`: `state`, `started_at`, `elapsed_ms`, `generation`, `error`, `pid`; в MCP — `codebase_stats`/`codebase_health`). Чтение read-only: `stats` всегда читает статус из `lsa_retrain_jobs` (не из снапшота), секция информационная и не влияет на readiness `health`.
- `health` также показывает две информационные секции (build ≥ 1770): `storage` — по churn-таблицам (`relations`) число мёртвых кортежей и их доля в процентах (`dead_pct = dead / (live + dead) × 100`), эффективный порог autovacuum с учётом reloptions, заполнение порога (`threshold_fill_pct`; ≥ 80 % — `warning`), `last_vacuum`/`last_autovacuum`/`last_analyze`; `stats_epoch` — время старта сервера, время последнего сброса статистики и признак нечистого рестарта (`unclean_restart`: после нечистого останова PG 15+ счётчики `pg_stat_*` начинаются с нуля). Обе секции не влияют на статус readiness и exit code; при ошибке запроса секция сериализуется единственным полем `error`.

После строки завершения (`Indexing completed` / `Updating completed`) печатается отчёт `Stage timings` (тот же прогон):

```
Stage timings:
  Prep misc:        82 ms (db connect, schema check/migrations, scan run)
  Prep discovery:   4288 ms (git detection + registry + backfill)
  Prep rel-path:    160 ms (rel_path backfill; --files: list canonicalize)
  Prep safety-net:  173 ms
  Prep load state:  4986 ms
  Walk+save files: 60584 ms (wall-clock, только фаза walk)
  Post-processing: 36324 ms
    reconcile:                  0 ms
    stale-files:                0 ms
    fts-backfill:             184 ms
    include-directives:         1 ms
    pas-references:          1633 ms
    sql-calls:                  0 ms
    callback-events:          309 ms
    retcodes:                 559 ms
    sql-fragments:              0 ms
    spec-mentions:          14751 ms
    spec-deps:               9249 ms
    spec-profiles:          15661 ms
    spec-lsa:                2177 ms (skipped: corpus unchanged)
    desc-lsa:                3478 ms (skipped: corpus unchanged)
    cleanup-branches:           0 ms
  Finalizing:       48647 ms (scan run, ANALYZE, VACUUM 13403 ms)
  Total:            155246 ms
  Unaccounted:      2 ms
  Memory (indexing): heap 1102 MB, sys 1900 MB
  Memory (peak):     heap 1310 MB, sys 2140 MB (post-processing/fts-backfill, sql-fragments)
```

Строки подготовительных фаз с нулевым временем не печатаются (`Prep rel-path` — только `update`); при индексации файлов добавляются `Save (Σ workers)`, `Parse (Σ workers)`, `Parallel efficiency` (Σ / wall-clock) и `Parse+insert` (wall-clock post-walk, для `update`). Конкурентные под-стадии измеряются независимо, поэтому сумма строк с отступом может превышать `Post-processing`; в балансе времени участвует только само `Post-processing`. `Total` — от баннера прогона до конца финализации; `Unaccounted = Total − (подготовительные фазы + Walk+save + Parse+insert + Post-processing + Finalizing)` — в норме близко к нулю и служит индикатором неучтённого времени.

`Memory (indexing)` и `Memory (peak)` — пиковое потребление памяти процесса по фоновым сэмплам раз в секунду (`runtime.ReadMemStats`, независимо от `progress_interval_ms`): `heap` — живая куча Go (`HeapAlloc`), `sys` — память, полученная runtime у ОС (`Sys`, ближе всего к «памяти процесса» в диспетчере задач). `Memory (indexing)` — сэмпл на границе окончания индексации, непосредственно перед пост-обработкой: это та величина, которую удерживают отложенные ссылки (`pending*`) к моменту глобального резолва. `Memory (peak)` — максимум за прогон с меткой момента: фаза (`preparing`/`indexing`/`post-processing`/`finalizing`), а на пост-обработке — ещё и активные под-стадии через запятую. Пик `heap` по умолчанию до 2× больше живой кучи (GOGC=100 — запас GC); внешний RSS процесса показывает ту же картину. `n/a` — проба не запускалась.

В `Stats` прогона `update` есть строки `Pre-filtered` (пропуск по mtime+size) и `Hash unchanged` (совпавший хеш содержимого); их сумма равна `unchanged` строки `indexing`. Исход прогона по файлам (`files_added`, `files_updated`, `files_deleted`) фиксируется в записи `scan_runs` этого прогона — история прогонов читается прямо из БД без консольного вывода.

Фаза `finalizing` — три шага: фиксация `scan_runs`, `ANALYZE` таблиц кодовой базы и `VACUUM (ANALYZE) relations` (churn-таблица глобальных перевставок спек-рёбер; на FA-масштабе 12 с). Ошибка ANALYZE/VACUUM — предупреждение в лог, статус прогона не меняется; длительность VACUUM входит в `Finalizing` и печатается в его скобках: `Finalizing: 48647 ms (scan run, ANALYZE, VACUUM 13403 ms)`.

#### Per-file профиль индексации

Включается ключом `logging.per_file_profile_enabled = true` (по умолчанию выключен — замеров и накладных расходов нет). Для каждого обработанного файла измеряются `parse_ms` и его составляющие `copy_ms`, `query_ms`, `exec_ms`, `commit_ms`; остаток — `cpu_ms`. После `Stage timings` печатается сводка:

```
Per-file profile (N files, M failed):
  parse    min/median/max:  x / y / z ms (Σ total)      # далее copy, query, exec, commit, cpu
  files by language: <язык>=N, ...
  top 20 by parse_ms:
    <parse> ms (copy <c> | query <q> | exec <e> | commit <cm> | cpu <cpu>) <путь>
  legend: cpu = parse − Σ(copy+query+exec+commit); rollback time counts into cpu; entities = inserted rows
```

При заданном пути дампа (`logging.per_file_profile_out` или разовый флаг `--profile-out <path>` у `init`/`update`) дополнительно пишется NDJSON-файл — по записи на файл с ключами `path`, `language`, `size_bytes`, `parse_ms`, `copy_ms`, `query_ms`, `exec_ms`, `commit_ms`, `cpu_ms`, `failed`, `entities` (число вставленных строк сущностей). Если `--profile-out` задан при выключенном профилировании — предупреждение в stderr, файл не создаётся. Сводка не печатается при выключенном профиле или пустом наборе файлов.

### Мультиветочная индексация (релизные линии)

Индекс хранит несколько релизных линий продуктов FA: develop и SP-ветки из
отдельных git-checkout'ов в `root_path`. Продукт и линия определяются из
git-состояния каталога (basename remote `origin` + `git rev-parse`), а не из
имени каталога — имена вида `fa-contracts-11017` больше не порождают
псевдопродукты.

Раскладка каталогов (обычный clone или `git worktree` — оба варианта
поддерживаются, worktree-каталог содержит `.git`-файл):

```
FA/                            # root_path
├── fa-contracts/              # develop (default-ветка)
├── fa-contracts-11016/        # worktree: FA-Contracts-11-01-6-SP
└── fa-contracts-11017/        # worktree: FA-Contracts-11-01-7-SP
```

- Каждый непосредственный ребёнок `root_path` с `.git` при `init`/`update`
  регистрируется в `ds_products_branch` (ветка, commit, путь); файлы
  каталога привязываются к линии. Существующие строки чинятся backfill'ом
  без переиндексации содержимого — включая скоупированные прогоны
  (`-p`/`--files`): discovery всегда идёт по детям `root_path` конфигурации.
- Нормализация имени ветки общая с манифестом `DiasoftSystemInfo.csv`:
  `FA-Contracts-11-01-7-SP` и манифест `...-HF008` дают один ключ
  `fa-contracts-11-01-7` (сопоставление для анализа — профиль dsinfo).
- `indexer.default_branch` (по умолчанию `develop`) помечает default-ветку
  продукта: LSA-корпуса (spec и desc) обучаются на default-копиях,
  побайтовые дубли веток не раздувают корпус и не переобучают модель.
- **Один каталог — одна ветка**: для параллельного хранения линий нужны
  разные каталоги/worktree'ы; переключение каталога на другую ветку
  переиндексирует его, а прежняя линия теряет файлы.
- Каталоги без `.git`/remote обрабатываются прежней эвристикой по имени.

> **Какую копию показывают запросы.** Копии одной сущности из разных линий
> схлопываются: по умолчанию выбирается копия default-ветки (`branch_used` в
> результате), а `--dsinfo <id>` выбирает линию установленного профиля (см.
> «Профиль развёртывания в анализе» ниже). Set-запросы без выбора копии
> (`query callers`, `query relations`, `query inspect`) возвращают все копии.

### Запросы к индексу

#### Поиск сущности по имени

```bash
codebase query symbol --name MassAccrual_Start
codebase query symbol --name MassAccrual --like
codebase query symbol --name MassAccrual --type procedure --json
codebase query symbol --name TMyForm --type class
codebase query symbol --name Execute --type method --like
codebase query symbol --name SomeColumn --type column_definition
codebase query symbol --name XIE0SomeIndex --type index
codebase query symbol --name SomeComponent --type component
codebase query symbol --name SOME_CONST --type constant
codebase query symbol --name SomeBObject --type api_business_object
codebase query symbol --name MassAccrual_Start --type sql_procedure
codebase query symbol --name API --type api_contract --like
codebase query symbol --name OnClick --type js_function
codebase query symbol --name API --summary
codebase query symbol --name API --ndjson
```

`query symbol` по умолчанию выполняет **точный поиск** по `name`.

Для поиска по подстроке используйте флаг `--like`.

Фильтр `--type` использует канонический словарь `symbols.symbol_type`: `procedure`, `table`, `index`, `column_definition`, `define`, `unit`, `class`, `method`, `function`, `constant`, `form`, `component`, `report_form`, `report_param`, `vb_function`, `smf_instrument`, `api_business_object`, `api_table`, `api_table_index`, `api_param`, `spec_capability`, `spec_change`, `spec_requirement`, `spec_usecase`, kind-типы API-контрактов (`service`, `event`, `callback_event`, `used_service`) и fallback-тип `xml`. Сравнение регистронезависимо, пробелы обрезаются. Дополнительно принимаются алиасы relations-стиля: `sql_procedure`, `sql_table`, `pas_method`, `js_function`, `dfm_form`, `dfm_component`, `api_contract` — последний разворачивается во все четыре kind-типа контрактов. Неизвестное значение `--type` возвращает **ошибку со списком допустимых типов и алиасов**, а не пустой результат.

В `symbols` индексируются основные name-based сущности: SQL procedures/tables/indexes/column definitions, H defines, PAS units/classes/methods, JS functions/constants, DFM forms/components, report forms/params/VB functions, API business objects, SMF instruments и XML/API symbols. Сущности начинают появляться в `query symbol` после переиндексации соответствующих файлов.

При явном фильтре типа действуют fallback-поля: `--type form` ищет дополнительно по классу формы (`signature`), `--type report_form` — по имени и классу DFM-формы отчёта (`form_name`/`form_class` из `report_forms`; точный поиск регистронезависим, `--like` — по подстроке во всех полях). Без фильтра типа fallback-поля не используются.

#### Поиск информации о таблице

```bash
codebase query table --name tDocument
codebase query table --name tDocument --like
codebase query table --name tContract --json
codebase query table-schema --name tContract --json
```

`query table` по умолчанию выполняет **точный поиск** по имени таблицы.

Для старого режима поиска по подстроке используйте флаг `--like`.

`query table-schema` показывает определения колонок таблицы из `CREATE TABLE` и schema patches (`ALTER TABLE ... ADD`, `M_ADD_FIELD`).

Для name-based lookup команд ниже (`symbol`, `method`, `form`, `form-component`, `report-form`, `report-field`, `report-param`, `js-function`, `vb-function`, `smf-instrument`, `api-contract`, `api-table`, `api-param`, `api-table-index`) действует тот же принцип:

- без `--like` — точный поиск,
- с `--like` — поиск по подстроке.

#### Поиск вызовов процедуры

```bash
codebase query callers --procedure API_RuleDoc_MassCreateDocument
codebase query callers --procedure FCD_Cons_tConfigParam --limit 100 --json
```

`query callers` показывает как обычные `calls_procedure`, так и generated subscriber calls (`dispatches_to_subscriber`) из препроцессированных `.t01`, если такие файлы были проиндексированы.

#### Детали SQL-процедуры

```bash
codebase query procedure --name API_RuleDoc_MassCreateDocument
codebase query procedure --name API_RuleDoc_MassCreateDocument --json
```

`query procedure` показывает детали SQL-процедуры по точному имени: путь к файлу, диапазон строк, список параметров с типами и default-значениями и полный текст тела. Для нечёткого поиска используйте `query symbol --name <name> --type procedure --like`.

Если процедуры нет в индексе, команда возвращает пустой результат (`count = 0`), а не ошибку.

#### Поиск PAS-методов по имени

```bash
codebase query method --name Execute
codebase query method --name Exec --like
codebase query method --name Execute --json
```

`query method` ищет PAS-методы напрямую в `pas_methods` и возвращает unit, class, файл, строку, signature и visibility.

#### Поиск методов, работающих с таблицей

```bash
codebase query methods --table pAPI_Accrual_Object
```

`query methods --table` использует graph relations и показывает PAS-методы, связанные с указанной SQL-таблицей через query fragments.

#### Поиск SQL/query fragments по тексту

```bash
codebase query sql-fragment --text "from tContract"
codebase query sql-fragment --text "exec API_" --json
```

Поиск выполняется по:

- `query_fragments.query_text`

Для ускорения используется `GIN` индекс с `pg_trgm` по `query_fragments.query_text`.

Сверхширокие шаблоны (десятки-сотни тысяч совпадений, например `--text "select"`) ограничиваются потолком кандидатов `query.sql_fragment_match_cap` (по умолчанию 50000, `0` — без ограничения): выборка останавливается на cap+1 совпадениях вместо таймаута, а ответ помечается усечением — в CLI `--json` это `meta.truncated=true` + `meta.hint`, в MCP-инструменте `codebase_query_sql_fragment` ответ является объектом `{items, truncated, hint}`. Ниже потолка результат не отличается от поиска без ограничения.

#### Поиск DFM forms

```bash
codebase query form --name AimCnt
codebase query form --name Aim --like
codebase query form --name "Цель кредита" --json
```

Поиск выполняется по:

- `form_name`
- `form_class`
- `caption`

#### Поиск DFM form components

```bash
codebase query form-component --name dlName
codebase query form-component --name Name --like
codebase query form-component --name "Наименование" --json
```

Поиск выполняется по:

- `component_name`
- `component_type`
- `caption`
- `form_name`
- `form_class`

#### Поиск report forms

```bash
codebase query report-form --name Credit
codebase query report-form --name Cred --like
codebase query report-form --name Portfolio --json
codebase query report-form --name TFormCreditReport
```

Поиск выполняется по:

- `report_name` (имя отчёта)
- `form_name` (имя DFM-формы)
- `form_class` (класс DFM-формы)

#### Поиск report fields

```bash
codebase query report-field --name Sum
codebase query report-field --name Su --like
```

#### Поиск report params

```bash
codebase query report-param --name InstitutionID
codebase query report-param --name Date --like
codebase query report-param --name Date --json
```

#### Поиск VBScript functions

```bash
codebase query vb-function --name Create
codebase query vb-function --name Creat --like
codebase query vb-function --name Execute --json
```

#### Поиск DSArchitect API contracts

```bash
codebase query api-contract --name API_CCred_BindClassifier
codebase query api-contract --name API_CCred --like
codebase query api-contract --name OnAfterLoan_MassInsert --json
```

#### Поиск DSArchitect API tables

```bash
codebase query api-table --name pAPI_CredS_InsertCCred
codebase query api-table --name pAPI_CredS --like
codebase query api-table --name pAPI_ContractCredit_ID --json
```

#### Поиск индексов standalone DSArchitect API tables

```bash
codebase query api-table-index --name XIE0pAPI_CCred_Agreement
codebase query api-table-index --name pAPI_CCred_Agreement --json
```

#### Поиск индексов обычных SQL-таблиц

```bash
codebase query table-index --name IX_Contract

codebase query table-index --name tContract --json
```

Поиск выполняется по:

- `index_name`
- `table_name`

#### Поиск DSArchitect API params

```bash
codebase query api-param --name BranchID
codebase query api-param --name Branch --like
codebase query api-param --name AccountID --json
```

#### Поиск JS functions (JS-функций)

```bash
codebase query js-function --name OnClick
codebase query js-function --name Click --like
codebase query js-function --name Execute --json
```

#### Поиск SMF instruments (SMF-инструментов)

```bash
codebase query smf-instrument --name CreditMassOperation
codebase query smf-instrument --name Credit --like
codebase query smf-instrument --name Accrual --json
codebase query smf-instrument --name ТР_ГПККНач
codebase query smf-instrument --name TS_CardCreditMassAcrual --json
```

Поиск выполняется по:

- `instrument_name` (внутреннее имя инструмента)
- `brief` (краткое название)
- имени файла SMF-сценария

SMF-инструменты также доступны через unified `query symbol` с `symbol_type = "smf_instrument"`:

```bash
codebase query symbol --name CreditMassOperation --type smf_instrument
codebase query symbol --name CreditMassOperation --json
```

#### Поиск SMF по типу сценария

```bash
codebase query smf-type --type instrument_model
codebase query smf-type --type mass_operation --json
```

#### Поиск relations (связей)

```bash
codebase query relations --source-type sql_procedure --source-name API_ --limit 100
codebase query relations --target-type sql_table --target-name tContract --relation-type selects_from --json
codebase query relations --relation-type depends_on_capability --limit 10 --json
```

`query relations` ищет связи графа по именам и/или типам сущностей (хотя бы один фильтр обязателен).

- `--source-type`/`--target-type` принимают словарь entity-типов графа (17 значений): `sql_procedure`, `sql_table`, `query_fragment`, `pas_method`, `dfm_form`, `js_function`, `smf_instrument`, `api_contract`, `report_form`, `report_field`, `report_param`, `vb_function`, `spec_capability`, `spec_change`, `spec_requirement`, `spec_scenario`, `spec_usecase`. Дополнительно принимаются kind-типы API-контрактов (`service`, `event`, `callback_event`, `used_service`) как алиасы канонического `api_contract` — нормализация выполняется до валидации и применяется в name-резолве и SQL-фильтре. Name-фильтр (`--source-name`/`--target-name`) резолвит имя по всем 17 типам словаря.
- `--relation-type` принимает словарь типов связей (21 значение): `builds_query`, `calls_procedure`, `change_modifies`, `deletes_from`, `depends_on_capability`, `dispatches_to`, `dispatches_to_subscriber`, `executes_contract`, `executes_query`, `has_field`, `has_param`, `implements_contract`, `inserts_into`, `publishes_event`, `references_code`, `references_table`, `selects_from`, `subscribes_to_event`, `updates`, `usecase_involves`, `uses_param`.
- Неизвестное значение любого из фильтров возвращает **ошибку со списком допустимых значений** (валидация выполняется до обращения к БД), а не пустой результат.

#### Поиск SQL implementations (реализаций SQL) API contracts

```bash
codebase query api-impl --name API_CCred_BindClassifier
codebase query api-impl --name CON_RuleDoc_MassGetLimitAcc --json
```

#### Поиск publishers (публикаторов) событий API

```bash
codebase query api-publishers --event OnAfterLoan_MassInsert
codebase query api-publishers --event OnCCred_FindListIDByParam --json
```

#### Поиск consumers (потребителей) API contracts

```bash
codebase query api-consumers --name API_Account_FindIDByNumber
codebase query api-consumers --name API_CCred_BindClassifier --json
```

#### Поиск кодов возврата (retcode)

```bash
codebase query retcode --code -27
codebase query retcode --message "не найден" --json
```

`query retcode` ищет в справочнике `ds_return_codes` двумя режимами:

- `--code <N>` — точный поиск по числовому коду: возвращает message, proc_name, module_id;
- `--message <text>` — регистронезависимый частичный поиск по тексту сообщения; возвращает все совпадения.

Один из флагов `--code` или `--message` обязателен.

#### Поиск по описаниям процедур и API-контрактов (desc-search)

```bash
# Точка входа для вопросов на естественном языке
codebase query desc-search --text "привязка кредитных договоров к классификатору"
codebase query desc-search --text "возврат сумм из банка-партнера" --kind procedure
codebase query desc-search --text "массовые операции" --kind service --kind event --json
```

Поиск ведёт по человеческим описаниям: header-комментарии SQL-процедур и
`ShortDescription`/`FullDescription` API-контрактов (гибрид exact FTS + семантика LSA).
Совпадение по имени ранжируется выше совпадения по описанию (веса A/B, конфигурация
`'russian'`). Процедура, реализующая контракт с непустым описанием, представляется
в выдаче контрактом (`kind=service`); при пустом описании контракта — процедурой
(fallback). Каждый хит помечен источником (`exact` / `semantic`); без обученной
desc-LSA-модели поиск возвращает только exact-хиты.

Semantic-слой применяет гейт лексического покрытия запроса: если доля распознанных
слов ниже `lsa_min_query_coverage` (по умолчанию `0.6`, `0` отключает проверку),
semantic-хиты не возвращаются, а exact-слой продолжает работать. Причина пустой
semantic-секции и метрики доступны в `meta.semantic_meta` (CLI) и `semantic_meta`
(MCP): `reason` (`query_coverage` / `threshold` / `oov`), `coverage`,
`coverage_threshold`, `oov_terms`, `filtered_out`, `threshold`, `hint`.

MCP-инструмент `codebase_query_desc_search` (`text`, `kind`, `limit`) возвращает
объект `{items, has_more, semantic_meta}` (breaking change: ранее возвращался
массив).

Миграция (важно):

- `api_contracts` доступны для поиска **сразу после бэкфилла** векторов — переиндексация
  не требуется (бэкфилл выполняется при каждом `init`/`update` идемпотентно);
- `sql_procedures.description` заполняется **только при перепарсинге файлов** —
  полная пересборка (`codebase update --modified=false`) или инкрементальный `update`
  изменённых файлов;
- desc-LSA-модель (`desc_lsa_model.bin`) обучается фоновой задачей переобучения, когда
  корпус описаний достигает `desc_lsa.lsa_min_corpus` (в том числе при полной пересборке —
  sidecar-файлы модели при ней удаляются), а переобучение инициируется в `init`/`update`
  по порогу накопленных изменений `desc_lsa.lsa_retrain_threshold` (или при изменении
  fingerprint при нулевом пороге); `init`/`update` не ожидают завершения обучения.
  Исход постановки виден в под-стадии `desc-lsa` прогресса (`enqueued`,
  `already-running`, `deferred: pending N% (M/T)`, `skipped: corpus unchanged`),
  статус фоновой задачи — в секции `lsa_retrain` команд `stats`/`health` (см.
  «Фоновое переобучение LSA-моделей (spec/desc)»). До публикации модели работает
  exact-слой (или предыдущее поколение desc-модели). Модель настраивается секцией
  `[desc_lsa]` в `codebase.toml` и не зависит от спековой LSA-модели.

#### Inspect сущности с graph context (контекстом графа)

```bash
codebase query inspect --name Cons_Check_Restr_API
codebase query inspect --name Cons_Check_Restr_API --json
codebase query inspect --name MassAccrual_Start --type procedure --json
codebase query inspect --name DeleteLinkToPolicy --type method --json
codebase query inspect --name API_OCvr_MassInsertAssessment --type api_contract --json
```

`query inspect` находит символ по имени и возвращает все входящие и исходящие связи графа (`incoming`/`outgoing`) и соседние символы (`neighbors`). Тип символа транслируется в словарь relations, поэтому inspect работает для всех типов unified index: SQL-процедуры/таблицы, PAS-методы/юниты/классы (включая `builds_query`-фрагменты), JS-функции, DFM-формы/компоненты, API-контракты всех kind-типов (включая `implements_contract`), SMF-инструменты, отчётные формы и spec-сущности. Параметр `--type` принимает тот же словарь и алиасы, что и `query symbol --type`; неизвестное значение — ошибка со списком допустимых.

#### Спеки: поиск и навигация

```bash
# Полнотекстовый поиск по спецификациям (лексический + семантический)
codebase query spec search --query "отключение SMS-уведомлений"
codebase query spec search --query "арест счёта" --layer both --json

# Спеки по имени код-сущности (обратные references_code)
codebase query spec by-code --name API_DepoAccount_MassInsert

# Граф зависимостей capability
codebase query spec deps --name card-limits --direction depends_on --max-depth 2

# Usecase-слой с involved capabilities
codebase query spec usecase --name scenario-sms-disable
codebase query spec usecase --product fa-financialasset
codebase query spec usecase --name 467512912

# Покрытие кода спеками (перечень покрытых сущностей по capability)
codebase query spec coverage --product fa-cards
codebase query spec coverage --product fa-cards --name card-limits
codebase query spec coverage --product fa-cards --kind api_contract

# История изменения capability по changes
codebase query spec history --name card-limits

# Профиль продукта, статистика сущностей и иерархия capabilities
codebase query spec config --product fa-cards
codebase query spec config --product fa-cards --include-hierarchy true --depth 2
```

Спеки индексируются из `openspec/` директорий финпродуктов: capabilities, requirements, scenarios, usecases, changes. Usecase-слой поддерживает четыре формата (`scenarios/`, `usecases/`, `business-processes/`, `specs/usecases/`) с извлечением inline-метаданных, шагов (`**Шаг N**.`, табличных, нумерованных), ветвлений WHEN/ELSE, Confluence pageId и ссылок на capabilities. Поиск поддерживает два слоя: лексический и семантический (TF-IDF + LSA). Лексический слой (`--layer exact`) = полнотекстовый tsvector 'russian' + trgm по техименам (`related_code`, точные совпадения и trgm по `spec_code_mentions.mention_name` — работают для запроса любой длины); similarity-trgm по текстам требований/сценариев/usecases выполняется только для коротких запросов (≤ 2 лексических единиц) — для длинных фраз он гарантированно пуст и пропускается. Semantic-слой использует тот же гейт `lsa_min_query_coverage` (по умолчанию `0.6`, `0` отключает): при низком покрытии `semantic=[]`, а `semantic_meta` содержит `reason=query_coverage`, `coverage`, `coverage_threshold` и `oov_terms`. Фильтры: `--product`, `--level` (capability|requirement|scenario|usecase), `--layer` (exact|semantic|both).

Флаги остальных подкоманд: `deps` — `--name` (capability slug), `--direction` (`depends_on` по умолчанию или `depended_by`), `--max-depth` (по умолчанию 2), `--product`; `history` — `--name` или `--change` (один из двух), `--product`; `usecase` — `--name` или `--product`; `coverage` — `--product`, `--name`, `--kind`; `config` — `--product`, `--include-hierarchy` (по умолчанию true), `--depth` (по умолчанию 2).

Опции для всех запросов:
- `--json` - вывод в формате JSON
- `--summary` - summary output (сводный вывод) по результатам запроса
- `--ndjson` - NDJSON output (построчный JSON) для pipeline/automation
- `--limit` - максимум результатов (по умолчанию 100)

#### CLI contract для machine-readable modes (машино-читаемых режимов)

Короткий список режимов, на которые можно безопасно опираться в `Skills` и automation (автоматизации):

- `codebase query <subcommand> --json`
  - JSON envelope (JSON-конверт) с полями `success`, `format_version`, `command`, `count`, `items`, `meta`
  - при использовании `--summary` дополнительно возвращается поле `summary`
- `codebase query <subcommand> --summary`
  - summary-only JSON object (только JSON-объект со сводкой)
- `codebase query <subcommand> --ndjson`
  - NDJSON stream (поток NDJSON): один result item (элемент результата) на строку
- `codebase stats --json`
  - JSON envelope со статистикой индекса
- `codebase health --json`
  - JSON envelope со status (статусом) и массивом `checks`
- `codebase review <файл> --json` / `codebase review --files <список> --json`
  - JSON envelope с `success`, `format_version`, `command`, `count`, `items`, `summary`, `meta`;
    пакетный режим дополнительно содержит `mode="batch"` и блок `files`
    (`total`/`succeeded`/`failed`/`results`) — см. «Review (проверка SQL перед деплоем)»

Гарантии для machine-readable modes:

- banner/output noise (лишний баннер и служебный вывод) подавляются
- ошибки возвращаются в structured JSON format (структурированном JSON-формате)
- пустые результаты стабильно возвращаются как пустые массивы `[]`, а не `null`
- `format_version` зафиксирован как `1.0`
- **ошибка → ненулевой exit code** (начиная с build 1650; BREAKING для скриптов,
  полагавшихся на 0): envelope c `success: false` сохраняется, текст ошибки не
  дублируется в stderr; командный лог фиксирует `status=error` с текстом

### Готовность схемы (read-only команды)

Схему БД создают только `codebase init` и `codebase update`. Все остальные
команды (`query`, `stats`, `health`, `review`, `rti`, `trc`, `dsinfo`, MCP)
выполняют read-only проверку версии схемы и **не создают и не изменяют** объекты
БД — это исключает deadlocks блокировок при параллельных запусках.

- Если схема не создана или маркер версии устарел (например, после обновления
  бинарника), команда завершается ошибкой `schema not initialized` /
  `schema update required` с подсказкой выполнить `codebase init` или
  `codebase update`.
- **После обновления CodeBase выполните один раз `codebase update`** — он
  применит миграции схемы (одноразовый DDL-проход); до этого read-only команды
  возвращают описанную ошибку.

### Статистика

Вывод статистики по индексу:

```bash
codebase stats
codebase stats --json
```

`stats` (CLI и MCP `codebase_stats`) читает снапшот из таблицы `stats_snapshot`, который перезаписывается по завершении `init`/`update`. Снапшот привязан к активному поколению LSA (из sidecar-state модели `spec_lsa_state.json`): при несовпадении поколений или отсутствии снапшота статистика пересчитывается живым подсчётом и сохраняется (best-effort). Недоступный или повреждённый state — фолбэк на полный счёт spec-метрик по всем поколениям.

Дополнительно `stats` и `health` (CLI и MCP) возвращают секцию `lsa_retrain` — статус фонового переобучения LSA для моделей `spec` и `desc` (`state`: `none` / `running` / `completed` / `failed` / `cancelled`, `started_at`, `elapsed_ms`, `generation`, `error`, `pid`). Секция читается напрямую из `lsa_retrain_jobs` на каждый вызов (read-only, не из снапшота): задача с устаревшим heartbeat показывается как `failed` / `stale heartbeat` без изменения записи. Для `health` секция информационная и не влияет на общий статус готовности.

### Health checks (проверки готовности)

Проверка readiness (готовности) CLI, БД и индекса:

```bash
codebase health
codebase health --json
```

Команда проверяет:

- `config`
- `database`
- `schema`
- `index readiness` (готовность индекса по completed scan run)

Дополнительно в выводе (JSON и текстовом) присутствует информационная секция `lsa_retrain` — статус фонового переобучения LSA (см. «Статистика»); на общий статус readiness она не влияет.

Пример вывода:

```
Health status: ok

- config: ok
- database: ok
- schema: ok
- index: ok
```

### RTI-анализатор

Анализ RTI-трейс логов (`.rti`, `.hrti`) Diasoft 5NT. HRTI (Hashed RTI) — формат анонимизированных RTI-логов, в котором все строковые поля кодируются алгоритмом TDsHash. Парсер автоматически детектирует HRTI по маркерам `6D6...6D6` и декодирует строковые значения (параметры, контексты ошибок, имена блоков BLog, ячейки таблиц) с использованием встроенного декодера (ключи M1=3, M2=102):

```bash
# Парсинг файла и сохранение в БД
codebase rti parse path/to/file.rti
codebase rti parse path/to/file.rti --name "Проблемный расчёт"

# Сводка по логу
codebase rti summary path/to/file.rti
codebase rti summary --session 42
codebase rti summary --json

# Дерево вызовов
codebase rti tree path/to/file.rti
codebase rti tree --session 42 --proc MyProc --depth 3

# Ошибочные вызовы (ret_val ≠ 0)
codebase rti errors path/to/file.rti
codebase rti errors --session 42 --json

# Медленные вызовы
codebase rti slow path/to/file.rti
codebase rti slow --session 42 --slow-ms 500

# Детали конкретной процедуры (параметры, checkpoints, enrichment)
codebase rti details path/to/file.rti --proc MyProc
codebase rti details --session 42 --proc MyProc --json

# Бизнес-лог процедуры: блоки, checkpoints с timestamp, дампы таблиц
codebase rti blog path/to/file.rti --proc FCD_CORE_MassAccrual_Start
codebase rti blog --session 42 --proc FCD_CORE_MassAccrual_Start --json

# Дерево клиентских событий (thick client d5nt) по PID
codebase rti client-tree path/to/file.rti
codebase rti client-tree --session 42 --pid 1234 --json

# Единый хронологический timeline серверных и клиентских событий
codebase rti timeline path/to/file.rti
codebase rti timeline --session 42 --json

# Список сохранённых сессий
codebase rti list
codebase rti list --limit 10

# Управление сессиями
codebase rti delete --session 42
codebase rti delete --session 42 --hard
codebase rti delete --name "Проблемный расчёт"
codebase rti prune --keep-last 5
codebase rti prune --keep-hours 24
```

Прогресс в CLI: в интерактивном терминале `codebase rti parse` выводит в stderr одну обновляемую ASCII-строку (кадр спиннера, имя файла, фаза, счётчики): `hash` (прочитано/размер файла), `read` (чтение файла), `decode` (только для не-UTF-8), `parse` (строки и процент по байтам контента), `save` (таблица и стадия k/6), `analyze`. Строка затёрта по завершении (успех или ошибка), итог печатается с чистой строки. Прогресс подавляется при `--json` и при перенаправленном stderr (файл/пайп); offline-разбор без БД показывает фазы `read`/`decode`/`parse`. MCP-контракт не меняется.

Подкоманды:
- **`parse`** — распарсить `.rti` файл и сохранить результат в БД; выводит сводку + session ID + счётчик использования (`use count`). Имя сессии по умолчанию — имя файла (`filepath.Base`), `--name` задаёт своё. Повторный `parse` файла с тем же содержимым (SHA-256), разобранного текущей версией парсера, молча возвращает существующую сессию без повторного разбора (ключ кэша — `file_hash + parser_version` в `rti_sessions`; CLI и MCP); при reuse с явным `--name` сессия переименовывается, без `--name` имя не меняется. Каждый успешный parse инкрементирует счётчик `use_count` сессии (первый — 1, reuse — +1; при гонке параллельных разборов +1 получает победитель), актуальное значение возвращается в поле `use_count` ответа. Принудительный перепарсинг — `delete --hard` + `parse` (обычный `delete` при `use_count > 1` только декрементирует, и сессия остаётся переиспользуемой); после изменения логики разбора (инкремент `rti.ParserVersion`) тот же файл даёт новую сессию
- **`summary`** — общая сводка: total_calls, errors_count, max_nest_level, top_slow
- **`tree`** — дерево вызовов с временами и кодами возврата
- **`errors`** — вызовы с ненулевым ret_val + расшифровка кода из `ds_return_codes`; также клиентские ошибки (kind=error)
- **`slow`** — вызовы медленнее порога (по умолчанию 100 мс); также медленные client SQL blocks
- **`details`** — параметры, checkpoints, enrichment (путь к файлу, строки, `product`/`branch_used`) для конкретной процедуры; `--dsinfo <id>` выбирает линию установленного профиля
- **`blog`** — бизнес-лог процедуры: блоки с Enter/Exit и elapsed_ms, контрольные точки с timestamp, дампы таблиц с заголовками и строками
- **`client-tree`** — дерево клиентских событий (thick client d5nt), сгруппированных по PID; enrichment из индекса (PAS-методы, DFM-формы, SQL-фрагменты)
- **`timeline`** — единый хронологический timeline серверных вызовов и клиентских событий; enrichment клиентских событий из индекса
- **`list`** — список сохранённых сессий с `session_name` и счётчиком использования `use_count`
- **`delete`** — удалить сессию по `--session` (ID) или `--name` (точное имя; обрабатываются все совпадения). Учитывает счётчик: при `use_count > 1` декрементирует и оставляет сессию (ответ `deleted=false`, `decremented=true`, `use_count` — остаток), при `use_count <= 1` удаляет окончательно (CASCADE всех связанных записей; в результате `deleted_count`/`session_ids`). `--hard` удаляет окончательно независимо от счётчика; при удалении по имени результат содержит также `decremented_ids`
- **`prune`** — удалить старые сессии: оставить последние `--keep-last N` либо только сессии за последние `--keep-hours N` часов (режимы взаимоисключающие, `--keep-hours` > 0); игнорирует счётчик использования — удаляет окончательно

Общие флаги для большинства подкоманд:
- `--session` — загрузить данные из сохранённой сессии вместо файла
- `--proc` — имя процедуры (для `details`, `blog`, `tree`)
- `--json` — вывод в JSON

Командно-специфичные флаги:
- `--depth N` — максимальная глубина дерева (для `tree`, 0 = без лимита)
- `--slow-ms N` — порог медленности в миллисекундах (для `slow`, по умолчанию из `[rti] slow_threshold_ms`)
- `--name NAME` — имя сессии (для `parse`, по умолчанию имя файла; для `delete` — точное имя, взаимоисключающе с `--session`)
- `--hard` — окончательное удаление мимо счётчика использования (для `delete`)
- `--keep-last N` — сколько последних сессий оставить (для `prune`; взаимоисключающе с `--keep-hours`)
- `--keep-hours N` — оставить нетронутыми сессии за последние N часов (для `prune`, N > 0; удаляются сессии с `parsed_at` старше cutoff)
- `--limit N` — максимум сессий в списке (для `list`, по умолчанию 20)

### TRC-анализатор

Анализ файлов SQL Server Profiler: бинарных `.trc`, XML-экспортов (`.xml`) и Extended Events (`.xel`). Формат определяется автоматически по сигнатуре содержимого (content sniffing) — указывайте любой путь:

```bash
# Парсинг файла и сохранение в БД (поддерживаются .trc, .xml и .xel)
codebase trc parse path/to/file.trc
codebase trc parse path/to/file.xml
codebase trc parse path/to/file.xel
codebase trc parse path/to/file.trc --name "Проблемный SPID"

# Сводка по трейсу
codebase trc summary path/to/file.trc
codebase trc summary --session 42

# Список декодированных событий: массивы фильтров, время, длительность,
# постраничная выборка и short-формат
codebase trc events path/to/file.trc
codebase trc events --session 42 --spid 55 --proc MyProc
codebase trc events --session 42 --spids 728,700 --event-names "SP:Completed,RPC:Completed"
codebase trc events --session 42 --spids 728 --time-from 2026-09-14T13:56:50Z --min-duration-ms 1000
codebase trc events --session 42 --spids 728 --limit 1000 --format short
codebase trc events --session 42 --spids 728 --after-id 12345 --format short   # следующая страница

# Агрегация вызовов процедур (по умолчанию только SP:Completed;
# --event-names задаёт явный набор классов, --top/--sort/--group-by-spid)
codebase trc procedures path/to/file.trc
codebase trc procedures --session 42 --json
codebase trc procedures --session 42 --spids 728 --top 20 --sort avg_ms
codebase trc procedures --session 42 --group-by-spid
codebase trc procedures --session 42 --event-names "RPC:Completed"

# Сравнение Top-N процедур focus SPID с peer SPID (одним вызовом:
# focus-метрики, каждый peer, взвешенный peer_combined, ratios)
codebase trc compare-procedures --session 42 --focus-spid 728 --compare-spids 700,179
codebase trc compare-procedures --session 42 --focus-spid 728 --compare-spids 700,179 --top 10 --sort count

# Сводка активности SPID без выгрузки сырых событий (первый обзор трейса)
codebase trc spids --session 42
codebase trc spids --session 42 --sort error_count
codebase trc spids path/to/file.trc --spids 728,700 --time-from 2026-09-14T13:00:00Z

# Дерево вызовов, сгруппированное по SPID
codebase trc tree path/to/file.trc
codebase trc tree --session 42 --spid 55 --max-depth 3 --limit 50

# Дерево от конкретной процедуры (только её поддерево)
codebase trc tree path/to/file.trc --proc MyProc
codebase trc tree --session 42 --proc MyProc --spid 55

# События с ошибками (Error(31) ≠ 0)
codebase trc errors path/to/file.trc
codebase trc errors --session 42 --json

# Медленные события (порог в миллисекундах)
codebase trc slow path/to/file.trc
codebase trc slow --session 42 --slow-ms 500

# Список сохранённых сессий
codebase trc list
codebase trc list --limit 10

# Управление сессиями
codebase trc delete --session 42
codebase trc delete --session 42 --hard
codebase trc delete --name "Проблемный SPID"
codebase trc prune --keep-last 5
codebase trc prune --keep-hours 24
```

Поддерживаемые форматы файлов:
- **Бинарный `.trc`** — собственный формат SQL Server Profiler; декодируется через `ParseHeader` + `ParseEvents`
- **XML-экспорт `.xml`** — трейс, сохранённый через File → Export в SQL Server Profiler; декодируется через `ParseXML` (с автоматическим определением кодировки UTF-16/UTF-8)
- **Extended Events `.xel`** — бинарный формат SQL Server Extended Events; декодируется через `ParseXEL` (самоописывающийся формат с dictionary-блоком, декодирование событий wait_completed, sql_batch_completed, sql_statement_completed, sp_statement_completed, калибровка timestamp)

Прогресс в CLI: в интерактивном терминале `codebase trc parse` выводит в stderr одну обновляемую ASCII-строку (кадр спиннера, имя файла, фаза, счётчики): `hash` (прочитано/размер файла), `read` (чтение XEL-файла в память), `load` (записано батчей и событий; после первого записанного батча — оценка общего числа с `~` и процент по записанным событиям), `prepare` (пост-обработка offline-разбора), `analyze`. Строка затёрта по завершении (успех или ошибка), итог печатается с чистой строки. Прогресс подавляется при `--json` и при перенаправленном stderr (файл/пайп); offline-разбор без БД показывает `load`/`prepare` (без `hash`). MCP-контракт не меняется.

Подкоманды:
- **`parse`** — распарсить `.trc`, `.xml` или `.xel` файл и сохранить результат в БД; выводит сводку + session ID + счётчик использования (`use count`). Имя сессии по умолчанию — имя файла (`filepath.Base`), `--name` задаёт своё. Повторный `parse` файла с тем же содержимым (SHA-256), разобранного текущей версией парсера, молча возвращает существующую сессию без повторного разбора (ключ кэша — `file_hash + parser_version` в `trc_sessions`; CLI и MCP); параллельные разборы одного файла сериализуются advisory-lock'ом; при reuse с явным `--name` сессия переименовывается, без `--name` имя не меняется. Каждый успешный parse инкрементирует счётчик `use_count` сессии (первый — 1, reuse — +1; при гонке параллельных разборов +1 получает победитель), актуальное значение возвращается в поле `use_count` ответа. Принудительный перепарсинг — `delete --hard` + `parse` (обычный `delete` при `use_count > 1` только декрементирует, и сессия остаётся переиспользуемой); после изменения логики разбора (инкремент `trc.ParserVersion`) тот же файл даёт новую сессию
- **`summary`** — общая сводка: total_events, метаданные провайдера/сервера/версии
- **`events`** — список декодированных событий с фильтрами (`--spids`, `--event-names`, `--proc`, `--time-from/--time-to`, `--min-duration-ms`), постраничной выборкой (`--after-id`) и форматами (`--format full|short`). Ответ содержит `filtered_count` (полный размер отфильтрованного набора — на каждой странице), `total_count` (только на первой странице, при `after_id` отсутствует), `has_more` и `next_after_id` (курсор следующей страницы, отсутствует при `has_more=false`). Short-формат исключает `params`/`columns`; для saved-session short-запрос не читает колонки снимков. `--spid` — legacy-алиас `--spids` с одним значением; одновременно `--spid` и `--spids` — ошибка
- **`procedures`** — агрегация вызовов процедур: по умолчанию только `SP:Completed` с непустым именем (count, min/max/avg/total duration; enrichment из индекса). `--event-names` задаёт явный набор классов событий (длительности разных уровней пересекаются — суммы не являются wall-clock time), `--spids` ограничивает SPID, `--top N` (0 = все, max 1000), `--sort total_ms|avg_ms|max_ms|count` (secondary: procedure, затем spid), `--group-by-spid` — группы `(spid, procedure)` без событий с NULL spid
- **`compare-procedures`** — одним вызовом: Top-N самых дорогих процедур focus SPID (`--focus-spid`) и те же процедуры для каждого peer (`--compare-spids`, focus исключается). Отсутствующая пара `(spid, procedure)` — `count=0`, `total_ms=0`, nullable `min/max/avg` (отличимо от нулевой длительности); `peer_combined` — взвешенное среднее по всем peer-вызовам (не среднее средних); ratios `avg_vs_peers`/`max_vs_peers`/`count_vs_peers` (null при нулевом знаменателе). `--top` default 20, max 100. Ответ содержит warnings: completed-only, elapsed ≠ wall-clock и «метрики длительности недоступны» для трейсов без колонки Duration (рабочий путь — `--sort count` и `count_vs_peers`)
- **`spids`** — сводка активности SPID без сырых событий: `event_count`, `first/last_time` (null без start_time), счётчики `sp/rpc/batch_completed`, `error_count`, `max_duration_ms`, самые частые `application_name`/`login_name`/`host_name` (tie — самое раннее событие). Первый инструмент обзора после parse; `--sort event_count|first_time|last_time|max_duration_ms|error_count`, фильтры `--spids`/`--time-from`/`--time-to`. Только факты, без флага «незавершённости»
- **`tree`** — дерево вызовов, сгруппированное по SPID. Вложенность восстанавливается через Starting/Completed пары (RPC, SQL:Batch, SQL:Stmt, SP, SP:Stmt); для Completed-only SPID без Starting применяется fallback по временной вложенности интервалов с иерархией классов событий `RPC:Completed` > `SP:Completed` > `SP:StmtCompleted` > `SQL:BatchCompleted` > `SQL:StmtCompleted` строго внутри одного SPID. В смешанном SPID префикс до первого Starting остаётся плоским (как в file-mode). Вычисленные `parent_id`/`depth` сохраняются при `parse` (для Completed-only SPID после успешного разбора выполняется финальный fixup изменившихся строк), поэтому дерево из сохранённой сессии совпадает с file-mode; старые сессии, разобранные до инкремента `trc.ParserVersion` (текущая версия 2), могут содержать плоское дерево — перепарсите файл.
- **`errors`** — события с ненулевой колонкой Error(31)
- **`slow`** — события медленнее порога (по умолчанию 100 мс), отсортированные по убыванию длительности
- **`list`** — список сохранённых сессий с `session_name` и счётчиком использования `use_count`
- **`delete`** — удалить сессию по `--session` (ID) или `--name` (точное имя; обрабатываются все совпадения). Учитывает счётчик: при `use_count > 1` декрементирует и оставляет сессию (ответ `deleted=false`, `decremented=true`, `use_count` — остаток), при `use_count <= 1` удаляет окончательно (батчами удаляет все связанные события, затем сессию; в результате `deleted_count`/`session_ids`). `--hard` удаляет окончательно независимо от счётчика; при удалении по имени результат содержит также `decremented_ids`
- **`prune`** — удалить старые сессии: оставить последние `--keep-last N` либо только сессии за последние `--keep-hours N` часов (режимы взаимоисключающие, `--keep-hours` > 0); игнорирует счётчик использования — удаляет окончательно

#### Хранение сессий RTI/TRC в БД

Таблицы сессий (`trc_sessions`/`trc_events`, `rti_sessions` и шесть дочерних) — **UNLOGGED** (схема v15): загрузка не пишет WAL (на слабом диске это убирает и гигабайты записи на трейс, и ожидания его сброса). Цена: **после аварийного останова сервера PostgreSQL сохранённые сессии отсутствуют** (`trc list`/`rti list` пусты — это ожидаемое состояние после crash), файлы перепарсиваются за минуты; штатные `init`/`update`/`delete`/`prune` на сохранённые сессии не влияют.

- **Автовааккум на таблицах-приёмниках** (`trc_events`, `rti_calls`, `rti_params`, `rti_checkpoints`, `rti_blog_*`, `rti_client_events`): insert-triggered VACUUM и авто-ANALYZE не срабатывают при загрузке до 10 млн строк (пороги хранения на уровне таблиц), вакуум мёртвых строк после `delete`/`prune` остаётся серверским. Статистику после загрузки обновляет явный `ANALYZE` (best-effort: ошибка шага пишется в лог и не отменяет загрузку).
- **Снимки колонок TRC** (`trc_events.columns`/`params`) хранятся как JSON-текст (`text`): их сериализует и читает только Go; `rti_client_events.payload` остаётся `jsonb` — его читают SQL-запросы.
- **Внешний ключ** `trc_events.session_id → trc_sessions` отсутствует (построчная проверка на миллионах строк); порядок «сессия раньше событий, события раньше сессии» держит приложение.
- **Конвейер загрузки TRC**: разбор батча N+1 перекрывается записью батча N; для Completed-only SPID после успешного разбора выполняется финальный fixup `parent_id`/`depth` (временная таблица + COPY + один UPDATE); в журнале команды — строка фаз `trc: load phases header=… first_event=… decode=… serialize=… copy=… fixup=… fixup_rows=… batches=… events=… pipeline=…`.
- **Переход на схему v15**: первый `init`/`update` после обновления переводит таблицы по одной (транзакция и маркер на таблицу, отмена на границе таблицы сохраняет переведённое; требуется запас диска не меньше объёма крупнейшей таблицы сессий); до этого запуска read-only команды сообщают `ErrSchemaUpdateRequired`.
- **Состояние «удаляется» (схема v16)**: колонка `deleting_since TIMESTAMPTZ` в `trc_sessions`/`rti_sessions`. Перед первым батчем удаления сессия помечается «удаляется» и освобождает ключ reuse (`file_hash`/`parser_version` → NULL, иначе partial unique index не даст создать новую сессию при повторном parse). Прерванное удаление (таймаут write-бюджета, отмена ctx, ошибка БД) **безопасно**: сессия остаётся в БД помеченной, видна в `list`/`summary` со статусом `deleting=true`/`deleting_since`, ошибка сообщает, что удаление можно продолжить повторным `delete`/`prune`; повторный вызов идемпотентно завершает удаление по оставшимся строкам.
- **Возобновляемое удаление**: помеченная сессия не декрементируется счётчиком (`ReleaseSession` игнорирует `deleting_since IS NOT NULL`), не переиспользуется по хешу (`AcquireSessionByHash` guard) и всегда направляется в окончательное удаление независимо от `use_count`/`--hard`; в `prune` помеченные входят в цели независимо от окна и не занимают слоты `keep_last`.
- **Миграция v15 → v16**: колонка добавляется `ALTER TABLE … ADD COLUMN IF NOT EXISTS` на первом `init`/`update` (существующие строки — `deleting_since IS NULL`); до этого read-only команды сообщают `ErrSchemaUpdateRequired`.
- **Ручной GC**: если помеченных сессий стало много (например, после серии прерванных удалений), их можно завершить одним `prune` (помеченные всегда входят в выборку) или выборочно `delete` по `session_id`; несогласованных остатков помеченная сессия не оставляет — дочки удаляются батчами до строки сессии.
- **Прогресс удаления/очистки в CLI**: в интерактивном терминале `trc/rti delete` и `prune` выводят в stderr одну обновляемую ASCII-строку с кадром спиннера: `<trc|rti> delete | session <id> (k/N) | delete` (у `prune` префикс тот же — `trc delete`/`rti delete`; фаза на уровне сервиса; store-API удаления не меняется, у `prune` — единый путь через `PruneSessions*Progress` с callback по сессиям, `VACUUM ANALYZE` остаётся в store). Прогресс подавляется при `--json` и перенаправленном stderr; мгновенные операции (декремент `use_count`, `TRUNCATE` при `keep_last=0`) завершаются до первого кадра. MCP не затронут.

Общие флаги для большинства подкоманд:
- `--session` — загрузить данные из сохранённой сессии вместо файла
- `--json` — вывод в JSON

Командно-специфичные флаги:
- `--spid N` — legacy-фильтр по одному SPID (для `events`, `tree`, 0 = все); для `events` взаимоисключающ с `--spids`
- `--spids A,B` — фильтр по списку SPID через запятую (для `events`, `procedures`; только положительные)
- `--event-names A,B` — фильтр/набор имён событий через запятую (для `events`, `procedures`)
- `--time-from`/`--time-to` — RFC3339-границы полуинтервала `[from;to)` по `start_time` (для `events`)
- `--min-duration-ms N` — минимальная длительность (для `events`)
- `--after-id N` — keyset-курсор `next_after_id` предыдущей страницы (для `events`)
- `--format full|short` — представление событий ответа (для `events`, default full)
- `--top N`, `--sort METRIC`, `--group-by-spid` — параметры агрегации (для `procedures`)
- `--proc NAME` — фильтр по имени процедуры (для `events` и `tree`, exact match)
- `--slow-ms N` — порог медленности в миллисекундах (для `slow`, по умолчанию из `[trc] slow_threshold_ms`)
- `--max-depth N` — максимальная глубина дерева (для `tree`, 0 = без лимита)
- `--limit N` — максимум root nodes и children per node (для `tree`, 0 = без лимита)
- `--name NAME` — имя сессии (для `parse`, по умолчанию имя файла; для `delete` — точное имя, взаимоисключающе с `--session`)
- `--hard` — окончательное удаление мимо счётчика использования (для `delete`)
- `--keep-last N` — сколько последних сессий оставить (для `prune`; взаимоисключающе с `--keep-hours`)
- `--keep-hours N` — оставить нетронутыми сессии за последние N часов (для `prune`, N > 0; удаляются сессии с `parsed_at` старше cutoff)

### DiasoftSystemInfo (dsinfo)

Парсер CSV-выгрузок DiasoftSystemInfo (снимок окружения Diasoft 5NT) и хранилище профилей. Имя файла не канонично — файл определяется по содержимому (WIN-1251 CSV с секциями «Продукты Digital Q» и «Модули» с заголовком `FileName;`). Профиль содержит манифест продуктов (`raw_name`, `packet_ref`, нормализованные `product_name`/`branch_key`/`hotfix_name`), список модулей (BPL/EXE с пакетами и хотфиксами) и полную таблицу объектов БД — основу для точного резолва «процедура → пакет».

```bash
# Парсинг файла и сохранение профиля (идемпотентно по SHA-256 + parser_version)
codebase dsinfo parse path/to/DiasoftSystemInfo.csv
codebase dsinfo parse path/to/file.csv --name "testdb2-октябрь"

# Список профилей (по убыванию parsed_at, активный помечен *)
codebase dsinfo list
codebase dsinfo list --limit 10

# Просмотр профиля: метаданные + манифест + модули
codebase dsinfo show 1
# Процедуры — только с фильтром (без фильтра возвращается только счётчик):
codebase dsinfo show 1 --module MoneyMarket
codebase dsinfo show 1 --packet FA-MoneyMarket --limit 20
codebase dsinfo show 1 --search AdditionalDeal --limit 20

# Активный профиль (singleton в БД, виден CLI и MCP)
codebase dsinfo use 1     # назначить
codebase dsinfo use       # показать текущий

# Удаление (окончательное; активного — со сбросом активного на NULL)
codebase dsinfo delete 1
```

Подкоманды и семантика:

- **`parse`** — разобрать CSV и сохранить профиль. Идемпотентность: тот же SHA-256 содержимого + `parser_version` → тот же `profile_id` с `reused: true` (счётчик использования НЕ ведётся — в отличие от RTI/TRC сессий; удаление всегда окончательное). Секции «Установленные пакеты» и вторая «Модули» (формат параметров модулей) не разбираются; метаданные `db_server`/`db_name` (секция «Конфигурация») и `client_alias` (секция «Информация») сохраняются, их отсутствие — не ошибка
- **`list`** — профили по убыванию `parsed_at` с метаданными окружения, счётчиками строк и пометкой активного (`*`)
- **`show`** — метаданные + продукты и модули (обе секции ограничены `--limit`, def 100 / max 1000, ответ содержит флаги `truncated`); процедуры НЕ выгружаются без фильтра — только `procedures_count`. Фильтры: `--module` (точное имя модуля), `--packet` (частичное совпадение по пакету, case-insensitive), `--search` (частичное совпадение по имени объекта); комбинируются, строки ограничены `--limit`
- **`use`** — назначить активный профиль (singleton-таблица `dsinfo_state`, id=1) или показать текущий; неизвестный id — ошибка без изменения состояния
- **`delete`** — окончательное удаление с CASCADE дочерних строк; удаление активного профиля сбрасывает ссылку на NULL (FK `ON DELETE SET NULL`), ответ содержит `was_active`/`active_reset`

`--json` — machine-readable envelope (`success`, `format_version`, `command`, `count`, `items`, `meta`); флаг ставится после группы: `codebase dsinfo parse f.csv --json`.

`parse` и `show` выводят таблицу сопоставления манифеста с проиндексированными линиями (продукт, запрошенная и фактическая линия, статус) и итог `matched N/M products; K branches missing`; в JSON — поле `matching`. Сопоставление пересчитывается при каждом выводе, поэтому после `codebase update` статусы обновляются без повторного разбора CSV.

> **Терминология**: «профиль dsinfo» — сохранённый снимок DiasoftSystemInfo (`dsinfo use/show/...`), а `--profile` MCP-сервера — подмножество регистрируемых инструментов (`codebase mcp --profile=query`). Это независимые понятия; dsinfo-инструменты MCP доступны во всех MCP-профилях.

#### Профиль развёртывания в анализе (`--dsinfo`)

Профиль dsinfo — это снимок установленных в банке продуктов и линий; команды
анализа используют его как контекст выбора ветки. Сопоставление с индексом
вычисляется на лету и не изменяет снимок:

- точное совпадение `(продукт, branch_key)` с `ds_products_branch`;
- fallback по числовым токенам хвоста в пределах того же продукта:
  манифест `fa-contracts-11-01-7` совпадает с индексной линией `sup/11-01-7`;
  точное совпадение всегда приоритетнее;
- статусы в таблице сопоставления (`dsinfo parse`/`show`): `ok`,
  `branch_not_indexed`, `product_not_indexed`; итог — `matched N/M products;
  K branches missing`.

Цепочка выбора профиля: `--dsinfo <id>` (CLI) / `dsinfo_id` (MCP) >
`CODEBASE_DSINFO_ID` > активный профиль (`dsinfo use`) > без профиля
(default-ветка). Несуществующий id и некорректный env — ошибка.

Приоритет копии при выборе: `not_generated` → `profile_match` (линия профиля
для продукта) → `is_default` → больший id. Если запрошенная линия в индексе
отсутствует, запрос показывает default-ветку продукта; элемент содержит
`branch_requested` (линия манифеста) и `branch_used` (фактическая линия), а
ответ — массив `warnings` (одна строка на продукт).

Границы применения: профиль учитывают entity/API-запросы с выбором копии,
поиск символов, лексический слой `query desc-search`, `query retcode` и
enrichment RTI/TRC. Не учитывают: `query callers`, `query relations`,
`query inspect`, команды `query spec ...` (остаются на default-конфигурации)
и semantic-слой `desc-search`; флаг на них принимается, но результат не
зависит от профиля, предупреждений не добавляется.

```bash
# Профиль на один вызов (или через CODEBASE_DSINFO_ID / dsinfo use)
codebase query procedure --name MyProc --dsinfo 5
codebase query table --name TA_CONTRACTS --dsinfo 5 --json
codebase query desc-search --text "кредит" --dsinfo 5
codebase rti details log.rti --proc MyProc --dsinfo 5
codebase trc procedures log.trc --dsinfo 5
```

В MCP параметр `dsinfo_id` объявлен у query-инструментов, выбирающих копию
(entity/API/retcode/desc/symbol), и у rti/trc-инструментов с обогащением
(`codebase_rti_tree/errors/slow/details`, `codebase_trc_procedures`). У
`codebase_query_callers/relations/inspect`, spec-инструментов и `dsinfo_*`
параметра нет; warnings возвращаются в верхнем уровне результата.

### Review (проверка SQL перед деплоем)

Статический анализ SQL-файлов для выявления проблем перед деплоем. Review-движок распознаёт CTE-преамбулу как часть оператора (CTE-имена не считаются таблицами в правилах deploy-stoppers/postgre-requirements/fine-code, `) update/insert/delete/truncate` после многострочного CTE поддерживается), квотированные идентификаторы `[name]`/`"name"` с нормализацией и schema-префиксами, а также `INSERT ... WITH (hint) (cols)`. Маскирование PL/pgSQL-блоков перед анализом сохранено:

```bash
codebase review <путь_к_файлу.sql>
codebase review <путь_к_файлу.sql> --json
codebase review <путь_к_файлу.sql> --rules foreignTablesUsing,execNotExistsProc
codebase review --files list.txt --json
```

**Deploy stoppers** (severity=1, критические ошибки, блокирующие деплой):

- `execNotExistsProc` — `EXEC` несуществующей процедуры (проверка по индексу)
- `procDuplicate` — дублирование имени процедуры в одном файле
- `procParamDefValue` — параметр процедуры с DEFAULT значением
- `procElseCase` — `ELSE` в `CASE` без обработки ошибок
- `useSelectAll` — использование `SELECT *`
- `truncTbl` — использование `TRUNCATE TABLE`
- `ansiInJoin` — ANSI-89 join syntax (comma joins)
- `insertRowLock` — `INSERT` без `ROWLOCK`
- `useEqColumn` — сравнение колонок разных типов
- `tableFullScan` — условия, приводящие к full scan
- `tableHintExists` — отсутствие required table hints
- `tableHintIsRight` — проверка корректности table hints
- `indexExistsInDB` — использование индекса, отсутствующего в БД (для таблицы без создающего источника в индексе — `CREATE TABLE`, `SELECT INTO` или объявление DSArchitect — проверка не выполняется: набор индексов неполон)
- `indexWrong` — неправильное использование индекса (проверка SPID для p-таблиц)
- `updateOnlyVar` — `UPDATE` только переменных без обновления полей таблицы
- `pTableSpid` — отсутствие условия по `SPID` для p-таблицы
- `forceOrder2Tbl` — запрос с 2+ таблицами без force-order макроса (`M_FORCEORDER`, `M_FORCEORDER_NOSPOOL`, `M_FORCEORDER_FAST`, `M_FORCEORDER_WO_LOOPJOIN`, `M_FORCEORDER_WO_LOOPJOIN_NOSPOOL`; любой из них в тексте оператора, включая UNION, подавляет finding)
- `saveTran` — использование `SAVE TRAN/TRANSACTION`
- `useDrop` — использование `DROP`/`DROP_CREATE` в теле процедуры
- `mathOperations` — математические операции в `BETWEEN` и сравнениях (риск overflow)
- `existsWithAndInIf` — `IF` с запросом к таблицам и `AND` (нет гарантии short-circuit)
- `deferredUpdate` — отложенное обновление: `UPDATE` изменяет колонку, входящую в индекс из table hint того же оператора
- `inSubQuery` — использование `IN` с подзапросом (рекомендуется `EXISTS`)
- `varcharSize` — `VARCHAR` без указания размера
- `columnInsert` — `INSERT` без явного указания колонок
- `memoryUniqueIndexUpdate` — изменение полей уникального индекса таблицы, объявленной «таблицей в памяти» (in-memory enforcement немедленный)
- `apiProcDirectCall` — прямой `exec` API-процедуры (`API_*`) чужого продукта (нужен фасад с `API_EXEC`; вызов API-процедуры своего продукта легален, дедуп на уникальное имя)
- `apiExecOutsideFacade` — макрос `API_EXEC` вне фасадного скрипта (препроцессор раскрывает его только в скриптах с префиксами `FCD_`/`Facade_`/`API_`/`_fcd_`, без учёта регистра; вхождения в комментариях и строковых литералах не учитываются)
- `debugProfileEnabled` — включённое отладочное профилирование: активный `#define PROFILE` (до `#include <macros.h>`, если он есть) + точка профилирования в файле — прямые `PROFILE_*` вызовы или каркасные носители (`RETURN_PROFILE(_EX)`, `DCL_PROC_BODY`, `DCL_PROC_END`, `COMMIT_TRAN`, `__END_TRAN__`, `__BEGIN_PROCEDURE__`, `__END_PROCEDURE__`, `__CHECK_ERROR__`, `M_TRACE_DCL_PROC_END_START`); применяется к `.sql`/`.h` (расширение без учёта регистра); выключение — закомментировать директиву (`-- #define PROFILE`) или удалить её
- `tableExistsInMetadata` — таблица отсутствует в метаданных: для DML-обращения не найден ни создающий DDL (`CREATE TABLE` с schema/db-префиксом имени — `dbo.t`, `MIDDLE..t` — или модификатором `UNLOGGED`/`TEMP`), `SELECT INTO` или объявление DSArchitect, ни свидетельство изменения структуры патчем (`ALTER TABLE … ADD`, `M_ADD_FIELD`, `CREATE INDEX`, `M_CRT_INDEX` — по снимку индекса), ни регистрация в реестре продукта `__REG_TABLE_NAME__` (`DB/ProductTable.sql`) в разрешённой области продукта; обращения к представлениям атрибутируются `viewUsageInServerCode`
- `viewUsageInServerCode` — использование представления (VIEW) в серверном коде: DML-обращение к имени, определённому в индексе фрагментом `create [or replace] view` (сопоставление по имени без product-scope; при ошибке БД правило инертно — fail-open)

**PostgreReq** (severity=2, требования PostgreSQL):

- `nullComparison` — сравнение с `NULL` через `=`/`<>` вместо `IS NULL`/`IS NOT NULL`
- `shouldBeCP866` — строковые литералы должны быть в кодировке CP866
- `tooManyJoins` — превышение лимита JOIN (более 12)
- `maxProcParam` — превышение лимита параметров процедуры (более 90)
- `modifyOutProc` — модификация выходных параметров процедуры
- `emptyReturn` — пустой `RETURN` без значения
- `rawTransactionControl` — прямое управление транзакциями (`BEGIN TRAN`/`COMMIT`/`ROLLBACK`)
- `postgreLabelGotoLevel` — обратный переход `GOTO` к метке выше перехода в том же батче
- `dateIntoString` — приведение даты к строке
- `emptyStringDate` — сравнение даты с пустой строкой
- `varUseAfterCursor` — использование переменной после закрытия курсора
- `excessProcParams` — избыточные параметры процедуры
- `duplicateOutputVariable` — дублирование выходной переменной
- `useOnlyDeclaredCursors` — использование курсоров без объявления
- `cursorFetchArguments` — проверка аргументов `FETCH` курсора
- `usageVarInSameSelect` — использование переменной в том же `SELECT`
- `varAssignInUpdate` — присвоение переменной в `UPDATE`
- `statementsWithJoinsRequireAliases` — запросы с JOIN требуют алиасы таблиц
- `useFuncInIndCol` — использование функции в индексированной колонке
- `isNullSameTypes` — `ISNULL` с аргументами разных типов
- `diffTypesComparison` — сравнение выражений разных типов в `WHERE`/`ON`/`IF`/`CASE WHEN`
- `floatToStringConvert` — приведение `FLOAT`/`DSFLOAT` к строке через `CONVERT`/`CAST`
- `selectAfterSetRowcount` — `SELECT` в переменные и `INSERT...SELECT` после `SET ROWCOUNT N` без `ORDER BY`
- `aliasWhenUsingUnion` — колонки `ORDER BY` при `UNION` должны быть в алиасах первого `SELECT`

**Fine code** (severity=3, рекомендации по качеству кода):

- `foreignTablesUsing` — использование таблиц из других продуктов
- `foreignPTablesUsing` — использование p-таблиц из других продуктов
- `foreignProcedureUsing` — вызов процедур из других продуктов (API-процедуры `API_*` исключены: прямой вызов чужой API-процедуры — deploy-stopper `apiProcDirectCall`)
- `datatype` — потенциальная потеря точности при assignment/conversion; тип колонки-приёмника разрешается с приоритетом: определение из того же файла → из того же продукта → глобальное latest-wins (исключает ложные срабатывания на кросс-продуктовых дубликатах DDL); для параметров exec-вызовов — направление потока данных (output-аргумент: проверка param→arg с формулировкой «при получении из параметра»; input: arg→param), числовые типы с известной точностью/масштабом сравниваются до семантических групп (сужение — loss, расширение — не находка), для input-аргументов-переменных — провенанс: находка подавляется, если все точки записи переменной в области процедуры вызова (SET/SELECT-присваивания, declare-инициализаторы, output-параметры exec-вызовов, `exec @x = P`, FETCH INTO, UPDATE SET, параметры процедуры) типизированы и совместимы с параметром без потери точности; нерезолвленный писатель или литерал несовместимого семейства подавление блокируют

Опции:
- `--rules` — список проверяемых правил (по умолчанию все правила каталога)
- `--min-severity` — верхний порог severity: выводятся findings с `severity <= N` (`<=0` или отсутствие → 3 — все уровни; `1` — только deploy stoppers; `2` — deploy stoppers + PostgreReq)
- `--json` — вывод в формате JSON
- `--files <list-file>` — пакетный режим: путь к файлу-списку SQL-файлов (один путь на строку, UTF-8) вместо позиционного аргумента; подробности ниже

Пример JSON вывода:
```json
{
  "success": true,
  "format_version": "1.0",
  "command": "review",
  "count": 1,
  "items": [
    {
      "rule": "foreignTablesUsing",
      "severity": 3,
      "message": "Использование таблицы из другого продукта: OtherProduct.tTable",
      "file": "D:/.../Procedure.sql",
      "line": 42,
      "object": "MyProcedure"
    }
  ]
}
```

#### Пакетный режим (--files)

Прогон review по списку файлов одним запуском: один процесс и одно соединение с
БД, переиспользуемые между файлами scope-инвариантные lookup'ы (списки
продуктов/веток, dsinfo-профиль). Ко всем файлам применяются одни и те же
`--rules`, `--min-severity` и `--dsinfo`; набор findings каждого файла
совпадает с одиночным запуском при неизменном индексе и профиле.

```bash
codebase review --files list.txt
codebase review --files list.txt --json
codebase review --files list.txt --rules truncTbl --min-severity 1 --json
```

Формат списка (UTF-8, один путь на строку):

- пустые строки и строки-комментарии (`# ...`) игнорируются;
- окружающие пробелы и парные кавычки `"`/`'` снимаются;
- дубликаты путей схлопываются с сохранением порядка первого вхождения;
- относительные пути разрешаются от текущей рабочей директории — как позиционный аргумент;
- отсутствующий, нечитаемый или пустой список — ошибка `invalid_arguments` (ненулевой exit code);
- одновременная передача позиционного пути и `--files` — ошибка `invalid_arguments`.

Изоляция ошибок: ошибка отдельного файла не прерывает пакет — она попадает в
`files.results[]` со стабильным кодом (`not_indexed` — файл не проиндексирован,
`missing_product` — не заполнен `ds_product_id`, `review_failed` — ошибка
чтения/декодирования/парсинга), остальные файлы обрабатываются. Exit code
ненулевой, если завершился ошибкой хотя бы один файл. Человекочитаемый вывод
печатает блок по каждому файлу сразу после его обработки и общий итог в конце;
прогресс `review [i/N] <file> rules k/m` идёт в stderr, в `--json` stdout
содержит только JSON-конверт.

Пакетный JSON-конверт (`mode=batch`):

```json
{
  "success": false,
  "format_version": "1.0",
  "command": "review",
  "mode": "batch",
  "count": 1,
  "items": [
    { "rule": "truncTbl", "severity": 1, "file": "D:/.../A.sql", "line": 42, "object": "..." }
  ],
  "summary": { "total": 1, "by_rule": { "truncTbl": 1 }, "by_severity": { "1": 1 } },
  "files": {
    "total": 2,
    "succeeded": 1,
    "failed": 1,
    "results": [
      { "file": "D:/.../A.sql", "status": "ok", "count": 1, "summary": { "total": 1 } },
      { "file": "D:/missing.sql", "status": "error", "count": 0, "summary": { "total": 0 },
        "error": { "code": "not_indexed", "message": "file is not indexed: D:/missing.sql" } }
    ]
  },
  "meta": { "rules": ["truncTbl"], "min_severity": 3 }
}
```

- `files.total` — число уникальных файлов после дедупа, `succeeded + failed = total`;
- `items` — плоский массив findings успешных файлов в порядке списка; каждый finding содержит `file` — индексный путь, как в одиночном режиме;
- `results[].file` — нормализованный путь (`normalizePath`) в том виде, в каком путь передан в списке;
- `success=false` при `failed > 0`; findings успешных файлов всё равно включаются в `items`;
- одиночный `review <файл> --json` и MCP `codebase_review_sql` не меняются — поля `mode`/`files` в их ответах отсутствуют;
- пакетный режим доступен и в MCP: инструмент `codebase_review_sql_batch` (см. «MCP режим») использует тот же файл-список и записывает тот же конверт в файл `output_path`.

### MCP режим (stdio JSON-RPC)

Запуск MCP сервера:

```bash
codebase mcp
```

Особенности режима:

- используется явный запуск `codebase mcp` (авто-детект по TTY не используется)
- `stdout` зарезервирован под JSON-RPC транспорт (без баннера и лишнего текстового вывода)
- инструменты MCP реализованы поверх внутреннего сервисного слоя, без вызова Cobra-команд

#### Профили инструментов (--profile)

Флаг `--profile` позволяет зарегистрировать только подмножество инструментов, релевантное профилю. Без флага регистрируются все 71 инструменты (текущее поведение). Это решает проблему обрезки `tools/list` response некоторыми IDE MCP-клиентами при превышении лимита размера JSON-RPC сообщения.

```bash
codebase mcp --profile=query
codebase mcp --profile=rti
codebase mcp --profile=trc
codebase mcp --profile=review
```

Доступные профили:

| Профиль | Инструментов | Размер `tools/list` | Описание |
|---------|-------------|---------------------|----------|
| (без флага) | 71 | ~50 KB | Все инструменты |
| `query` | 45 | ~26 KB | Базовые + query инструменты (включая spec) |
| `rti` | 21 | ~13 KB | Базовые + RTI инструменты |
| `trc` | 21 | ~16 KB | Базовые + TRC инструменты |
| `review` | 11 | ~7 KB | Базовые + review инструменты |

Базовые инструменты (`codebase_ping`, `codebase_health`, `codebase_stats`, `codebase_read_more` и пять `dsinfo_*`) доступны во всех профилях.

IDE может подключить несколько MCP-серверов на один бинарник с разными профилями:

```json
"codebase-query": {
  "args": ["mcp", "--profile=query", "--config", "D:\\path\\codebase.toml"],
  "command": "D:\\path\\CodeBase.exe",
  "disabled": false
},
"codebase-rti": {
  "args": ["mcp", "--profile=rti", "--config", "D:\\path\\codebase.toml"],
  "command": "D:\\path\\CodeBase.exe",
  "disabled": false
}
```

При неизвестном профиле возвращается ошибка с перечислением доступных профилей.

В логировании tool-вызовов каждое сообщение содержит поле `profile=<name>` (при запуске без флага — `profile=all`), что позволяет отличить записи от разных MCP-серверов при одновременном запуске нескольких профилей.

Формат записи tool-вызова (пишется в общий дневной лог `codebase_YYYYMMDD.log`):

```
profile=<name> tool=<name> args=<аргументы> duration=<d> duration_ms=<ms> status=<success|error> error="<текст>"
```

Все аргументы вызова логируются детерминированно: ключи отсортированы, пары `ключ:значение` соединены запятой, пустой набор аргументов — `-`. Значения приватных аргументов `text` и `sql` (могут содержать полнотекстовые SQL-запросы и фрагменты кода) маскируются как `key:***` и не попадают в лог.

Ключевые MCP tools:

- `codebase_ping` — проверка живости MCP-сервера
- `codebase_health` — проверка готовности БД и индекса
- `codebase_stats` — статистика индекса
- `codebase_query_*` для всех query-подкоманд CLI (включая spec-запросы); инструменты, выбирающие копию сущности, принимают `dsinfo_id`
- `codebase_review_sql` — статический анализ SQL-файла (review rules); один файл за вызов; необязательный `min_severity` — верхний порог severity (`severity <= N`; `<=0` или отсутствие → 3, все уровни; `1` — только deploy stoppers), нормализация идентична CLI `review` и batch-инструменту
- `codebase_review_sql_batch` — пакетный review по файлу-списку: параметр `files` (путь к списку, формат идентичен CLI `--files`), результат — полный batch-конверт в файле `output_path` (обязательный; UTF-8, pretty, перезапись; родительский каталог обязан существовать); инлайн-ответ малый — только счётчики и агрегаты (`total`, `succeeded`, `failed`, `findings`, `by_rule`, `by_severity`, `output_file`), findings в ответе отсутствуют (читаются из output-файла), пагинация не применяется; ошибки отдельных файлов — данные (`failed`, `success=false` в файле), а не tool-error; tool-error — только операционные сбои (нет/пуст список, не записался output, таймаут, БД); параметры `rules`/`min_severity`/`dsinfo_id` — семантика `codebase_review_sql`; таймаут вызова — `review_timeout_sec × N` (N — файлов списка), для корпусов на тысячи файлов рекомендуется CLI `review --files`
- `codebase_read_more` — пагинация MCP-ответов
- `dsinfo_*` — управление профилями DiasoftSystemInfo (см. таблицу ниже)

**Spec tools:**

| Tool | Описание | Обязательные параметры |
|------|----------|------------------------|
| `codebase_query_spec_search` | Полнотекстовый поиск по спецификациям (лексический + семантический LSA) | `query`, опц. `product`/`level`/`layer`/`limit` |
| `codebase_query_spec_by_code` | Спеки, ссылающиеся на код-сущность | `name` |
| `codebase_query_spec_deps` | Граф зависимостей capability | `name`, опц. `direction`/`max_depth`/`product` |
| `codebase_query_spec_usecase` | Usecase-слой с involved capabilities; список по продукту; поиск по pageId | опц. `name` или `product` (один) |
| `codebase_query_spec_coverage` | Перечень покрытых код-сущностей по capability | `product`, опц. `name`/`kind` |
| `codebase_query_spec_history` | История изменения capability по changes | `name` или `change` (один), опц. `product` |
| `codebase_query_spec_config` | Профиль OpenSpec-продукта (layout, язык, cross-ref style, флаги traceability/changes/ADR, контекст), статистика сущностей, иерархия capabilities | `product`, опц. `include_hierarchy`/`depth` |

**RTI tools:**

| Tool | Описание | Обязательные параметры |
|------|----------|------------------------|
| `codebase_rti_parse` | Парсинг `.rti`/`.hrti` файла и сохранение в БД; reuse того же содержимого, ответ содержит `use_count` | `file_path` |
| `codebase_rti_list` | Список сохранённых сессий (с `use_count`) | — |
| `codebase_rti_summary` | Сводка сессии | `session_id` или `file_path` |
| `codebase_rti_tree` | Дерево вызовов | `session_id` или `file_path`, опц. `dsinfo_id` |
| `codebase_rti_errors` | Вызовы с ошибками (ret_val ≠ 0) | `session_id` или `file_path`, опц. `dsinfo_id` |
| `codebase_rti_slow` | Медленные вызовы | `session_id` или `file_path`, опц. `dsinfo_id` |
| `codebase_rti_details` | Детали процедуры с enrichment из индекса (`product`/`branch_used`) | `session_id` или `file_path`, `procedure`, опц. `dsinfo_id` |
| `codebase_rti_blog` | Бизнес-лог процедуры: блоки/checkpoints/таблицы | `session_id` или `file_path`, `procedure` |
| `codebase_rti_client_tree` | Дерево клиентских событий по PID | `session_id` или `file_path`, опц. `pid` |
| `codebase_rti_timeline` | Единый timeline серверных и клиентских событий | `session_id` или `file_path`, опц. `time_from`/`time_to` |
| `codebase_rti_delete` | Удалить сессию: при `use_count > 1` декремент (`deleted=false`, `decremented=true`), окончательно при `use_count <= 1` или `hard=true` | `session_id` |
| `codebase_rti_prune` | Удалить старые сессии, оставить N | `keep_last` |

Пример вывода `codebase_rti_blog`:
```json
{
  "procedure": "FCD_CORE_MassAccrual_Start",
  "count": 1,
  "calls": [{
    "enter_line": 42,
    "elapsed_ms": 1430,
    "blog_blocks": [
      { "block_name": "Основной блок", "enter_time": "...", "exit_time": "...", "elapsed_ms": 143 }
    ],
    "checkpoints": [
      { "label": "FCD_CORE_MassAccrual_Start_Begin_1", "timestamp": "16:59:03.500", "elapsed_ms": 263 }
    ],
    "blog_tables": [
      { "table_name": "tAccrualData", "columns": ["ID:int", "Amount:numeric"], "row_count": 42, "rows": ["..."] }
    ]
  }]
}
```

**TRC tools:**

| Tool | Описание | Обязательные параметры |
|------|----------|------------------------|
| `codebase_trc_parse` | Парсинг `.trc`, `.xml` или `.xel` файла и сохранение в БД; reuse того же содержимого, ответ содержит `use_count` | `file_path` |
| `codebase_trc_list` | Список сохранённых сессий (с `use_count`) | — |
| `codebase_trc_summary` | Сводка сессии: total_events, метаданные | `session_id` или `file_path` |
| `codebase_trc_events` | Декодированные события с server-side фильтрами и keyset-пагинацией; `filtered_count` на каждой странице, `total_count` только на первой, `has_more`/`next_after_id`, `format=full\|short` | `session_id` или `file_path`, опц. `spids[]`/`event_names[]`/`procedure`/`time_from`/`time_to`/`min_duration_ms`/`after_id`/`format`/`limit`; legacy `spid`/`event_name` нормализуются в массивы |
| `codebase_trc_procedures` | Агрегация вызовов процедур (default `SP:Completed`) с enrichment (`product`/`branch_used`), `spids[]`, `event_names[]`, `top`, `sort_by`, `group_by_spid` | `session_id` или `file_path`, опц. `spids[]`/`event_names[]`/`top`/`sort_by`/`group_by_spid`/`dsinfo_id` |
| `codebase_trc_compare_procedures` | Top-N процедур focus SPID vs те же процедуры в peer SPID: nullable peer-метрики, взвешенный `peer_combined`, ratios `avg/max/count_vs_peers`, warnings | `session_id` или `file_path`, `focus_spid`, `compare_spids[]`, опц. `event_names[]`/`top` (default 20)/`sort_by` |
| `codebase_trc_spids` | Сводка активности SPID без сырых событий: счётчики, границы времени, ошибки, max duration, мода app/login/host | `session_id` или `file_path`, опц. `spids[]`/`time_from`/`time_to`/`sort_by`/`limit` |
| `codebase_trc_tree` | Дерево вызовов по SPID (Starting/Completed + интервальный fallback Completed-only SPID) с опц. фильтром по процедуре | `session_id` или `file_path`, опц. `spid`/`max_depth`/`limit`/`procedure` |
| `codebase_trc_errors` | События с ненулевой Error(31) | `session_id` или `file_path` |
| `codebase_trc_slow` | Медленные события (порог DurationMs) | `session_id` или `file_path`, опц. `threshold_ms` |
| `codebase_trc_delete` | Удалить сессию: при `use_count > 1` декремент (`deleted=false`, `decremented=true`), окончательно при `use_count <= 1` или `hard=true` | `session_id` |
| `codebase_trc_prune` | Удалить старые сессии, оставить N | `keep_last` |

**DiasoftSystemInfo tools** (без префикса `codebase_`; входят в base-набор — доступны во всех профилях):

| Tool | Описание | Обязательные параметры |
|------|----------|------------------------|
| `dsinfo_parse` | Парсинг CSV DiasoftSystemInfo (детект по содержимому, WIN-1251) и сохранение профиля; идемпотентно по SHA-256 — повторный parse того же содержимого возвращает `reused: true` и тот же `profile_id` | `file_path`, опц. `name` |
| `dsinfo_list` | Список профилей по убыванию parsed_at: метаданные окружения (db_server/db_name/client_alias), счётчики строк, пометка активного | опц. `limit` |
| `dsinfo_show` | Профиль: метаданные + манифест продуктов + модули (обе секции с `limit` и флагами truncated); процедуры только при наличии фильтра `module` (точное имя) / `packet` (ILIKE) / `search` (ILIKE по object_name) — иначе только `procedures_count` | `profile_id`, опц. `module`/`packet`/`search`/`limit` |
| `dsinfo_delete` | Окончательное удаление профиля (CASCADE продуктов/модулей/процедур); активного — со сбросом (`was_active`/`active_reset`) | `profile_id` |
| `dsinfo_use` | Назначить активный профиль (`profile_id`) или показать текущий (`active: null`, если не назначен) | опц. `profile_id` |

Контракт формата:

- **MCP**: tools возвращают чистые доменные данные (например `{ "count": N, "items": [...] }`); `codebase_query_desc_search` возвращает объект `{ "items": [...], "has_more": false, "semantic_meta": {...} }` (не массив)
- **CLI**: сохраняет текущий JSON envelope (`success`, `format_version`, `command`, `meta`, ...)

### Пагинация MCP-ответов

Если сериализованный JSON-ответ MCP-инструмента превышает лимит (по умолчанию 8 000 байт), он автоматически разбивается на чанки. Первый чанк возвращается с заголовком-подсказкой, остальные запрашиваются через инструмент `codebase_read_more`.

Особенности:

- Размер чанка по умолчанию — 8 000 байт (≈ 6 600–8 000 символов Unicode, безопасно под IDE-лимит ~10 000 символов)
- Чанки выравниваются по границе UTF-8 руны — не режут посередине многобайтовых символов (кириллица и т.п.)
- Чанки хранятся в памяти (TTL 15 минут по умолчанию), после чего автоматически удаляются
- Конфигурация через `[mcp]` секцию в `codebase.toml` (`pagination_chunk_size`, `pagination_ttl`)

Формат ответа при пагинации:

```
⚠️ PAGINATED RESPONSE: chunk 1/N | continuation_id="abc123"
👉 Call codebase_read_more(...) for next part.

<данные чанка>
```

Последний чанк помечается `✅ FINAL CHUNK: chunk N/N`.

Инструмент `codebase_read_more` принимает параметры `continuation_id` и `chunk` (номер чанка, начиная с 1) и возвращает следующий чанк. Для последнего чанка повторный вызов вернёт ошибку (сессия пагинации завершена).

Конфигурация:

```toml
[mcp]
pagination_chunk_size = 8000
pagination_ttl = "15m"
query_timeout_sec = 30
review_timeout_sec = 120
regexp_cache_max_entries = 10000
warmup_enabled = true
warmup_timeout_sec = 60
```

`regexp_cache_max_entries` — лимит кэша скомпилированных regexp-паттернов (по умолчанию без лимита).

#### Таймауты tool-вызовов

Каждый MCP tool-вызов получает `context.Context` с таймаутом, определяемым по имени инструмента:

| Инструмент | Источник таймаута | По умолчанию |
|------------|-------------------|--------------|
| `codebase_review_sql` | `[mcp] review_timeout_sec` | 120 сек |
| `codebase_review_sql_batch` | `[mcp] review_timeout_sec` × N (N — файлов в списке; вычисляется в handler после чтения списка) | 120 сек × N |
| `codebase_trc_parse` | `[trc] parse_timeout_sec` | 300 сек |
| `codebase_rti_parse` | `[rti] parse_timeout_sec` | 300 сек |
| `codebase_trc_delete`, `codebase_trc_prune` | `[trc] parse_timeout_sec` × N (N — окончательно удаляемых сессий; вычисляется в handler после фазы планирования) | 300 сек × N |
| `codebase_rti_delete`, `codebase_rti_prune` | `[rti] parse_timeout_sec` × N (N — окончательно удаляемых сессий; вычисляется в handler после фазы планирования) | 300 сек × N |
| Остальные инструменты | `[mcp] query_timeout_sec` | 30 сек |

Значение `0` отключает таймаут для соответствующей группы. Отдельные `parse_timeout_sec` для RTI и TRC позволяют задать увеличенный таймаут для тяжёлых операций парсинга, не влияя на query-инструменты. Для `codebase_review_sql_batch` таймаут зависит от аргументов вызова: N известно только после чтения файла-списка, поэтому `context.WithTimeout` применяется внутри handler'а (статическая обёртка для этого инструмента отключена — иначе default-ветка дала бы `query_timeout_sec`).

Для `trc/rti delete/prune` применяется тот же принцип: handler сначала выполняет лёгкую фазу планирования (расчёт N по метаданным сессий — окончательно удаляемые; декрементируемые не считаются, помеченные как удаляемые входят в N и дают N=1 для delete по id), затем оборачивает контекст бюджетом `parse_timeout_sec × max(1, N)` и выполняет удаление. Фаза планирования идёт вне write-бюджета и не ограничена `query_timeout_sec`; решение «декремент или окончательное удаление» принимается атомарно при исполнении (план — только оценка бюджета). Прерванное бюджетом удаление безопасно: сессия остаётся помеченной «удаляется» (см. раздел «Хранение сессий анализаторов»), повторный `delete`/`prune` продолжает удаление.

#### Warm-up probe при старте

При старте MCP-сервера профиля `query` (с включённым логированием) в фоне запускается warm-up probe: последовательность реплей-вызовов tool-хендлеров с дешёвыми аргументами, прогревающая буферы PostgreSQL и ленивые LSA/embeddings-кэши. Первый вызов каждого инструмента перестаёт платить «холодную» цену 5–30 с (замер: `desc_search` 25.7 с → 113 мс, `callers` 14.3 с → 35 мс после прогрева).

- Probe асинхронный: не блокирует `initialize` и первые запросы; работает параллельно (~47 с на живой БД FA)
- Best-effort: ошибки отдельных проб игнорируются (счётчик в лог-строке `profile=... warmup probes=N done=M elapsed=... errors=K`)
- Общий таймаут пачки — `[mcp] warmup_timeout_sec` (по умолчанию 60 с, `0` — без ограничения)
- Отключение: `[mcp] warmup_enabled = false`
- Probe запускается только при включённом логировании (файл `codebase_<дата>.log` рядом с executable); stdout не затрагивается — транспортный контракт MCP не меняется

## Архитектура

```
CodeBase/
├── cmd/                           # CLI команды и wiring
│   ├── root.go                    # Корневая команда и bootstrap CLI
│   ├── init.go                    # Полная инициализация индекса
│   ├── update.go                  # Инкрементальное обновление индекса
│   ├── query.go                   # Регистрация query-флагов и подкоманд
│   ├── query_shared.go            # Общие типы/флаги query CLI
│   ├── query_commands.go          # Query-команды поиска по индексу
│   ├── query_execution.go         # Выполнение query и форматирование вывода
│   ├── query_desc.go              # query desc-search: поиск по описаниям процедур и API-контрактов
│   ├── query_api.go               # API query-команды
│   ├── query_spec.go              # Спек query-команды: search/by-code/deps/usecase/coverage/history/config
│   ├── query_spec_exec.go         # Выполнение и форматирование spec query
│   ├── query_sqlfragment.go       # query sql-fragment: поиск по тексту SQL (потолок кандидатов query.sql_fragment_match_cap)
│   ├── profile.go                 # Сводка per-file профиля индексации и override --profile-out
│   ├── review.go                  # Review команда (проверка SQL перед деплоем)
│   ├── rti.go                     # RTI-анализатор: parse/summary/tree/errors/slow/details/blog/client-tree/timeline/list/delete/prune
│   ├── trc.go                     # TRC-анализатор: parse/summary/events/procedures/compare-procedures/spids/tree/errors/slow/list/delete/prune
│   ├── dsinfo.go                  # DiasoftSystemInfo: parse/list/show/delete/use
│   ├── stats.go                   # Команда stats
│   ├── health.go                  # Команда health
│   ├── lsa_retrain.go             # Скрытая служебная команда lsa-retrain (фоновое обучение LSA)
│   ├── lsa_retrain_status.go      # Форматирование статуса фонового переобучения LSA (stats/health)
│   └── mcp.go                     # Команда запуска MCP сервера (с флагом --profile)
├── internal/
│   ├── branchkey/                 # Нормализация имён продуктов и branch_key (общая для манифеста DiasoftSystemInfo и git-веток)
│   ├── config/                    # Конфигурация
│   ├── encoding/                  # Кодировки CP866/WIN1251/UTF8, авто-детект MD
│   ├── errs/                      # Типовые ошибки приложения (ErrConfigNotLoaded, ErrDBConnect, ...)
│   ├── fswalk/                    # Обход ФС (Walker: walkRoot/relRoot) и пакетный ListSource с канонизацией списка
│   ├── filelist/                  # Общий ридер списков путей update --files / review --files
│   │   ├── indexer.go                         # Indexer, общие file processors, statsCollector и рендер прогресса
│   │   ├── runner.go                          # Init/Update pipeline: runInitPipeline, UpdateScopedStartedAt, finalizeRun; worker pool
│   │   ├── walk_scope.go                      # WalkScope: full / dir / files — скоупы прогона update
│   │   ├── source_git.go                      # gitDetector: ветка и commit каталога-источника
│   │   ├── source_registry.go                 # Реестр источников: discoverGitSources, привязка файлов к продукту/линии
│   │   ├── indexer_sql_pas.go                 # Индексация SQL/PAS и SQL-like pipeline для препроцессированных `.t01`
│   │   ├── indexer_lst.go                     # Индексация .lst (ModuleTableInMemory.lst → memory_tables)
│   │   ├── indexer_spec.go                    # Индексация OpenSpec-артефактов (MD/YAML)
│   │   ├── indexer_relations.go               # Построение relations и query-fragment helpers
│   │   ├── indexer_relations_reconcile.go     # Согласование графа связей при update + safety-net поколений файлов
│   │   ├── indexer_profile.go                 # Per-file профиль: сбор записей и NDJSON-дамп
│   │   ├── indexer_postprocess_pas.go         # Постобработка PAS классов/методов
│   │   ├── indexer_postprocess_sql_calls.go   # Резолв вызовов SQL-процедур (calls_procedure)
│   │   ├── indexer_postprocess_callbacks.go   # Связи callback-событий
│   │   ├── indexer_postprocess_fragments.go   # Ссылки query fragments, вызовы JS, подписчики .t01
│   │   ├── indexer_postprocess_include.go     # Include-директивы: batch-резолв + H-fallback
│   │   ├── indexer_postprocess_retcode.go     # Замена констант кодов возврата на значения
│   │   ├── indexer_postprocess_scope.go       # Вспомогательные сборщики сущностей для scoped-резолва
│   │   ├── indexer_postprocess_spec.go        # Спек-постпроцессор: резолв code mentions
│   │   ├── indexer_postprocess_spec_deps.go   # depends_on_capability, иерархия capabilities, usecase_involves
│   │   ├── indexer_postprocess_spec_profile.go # Профили OpenSpec-продуктов
│   │   ├── indexer_postprocess_spec_lsa.go    # Оценка и постановка фоновой задачи spec-LSA
│   │   ├── indexer_postprocess_desc_lsa.go    # Оценка и постановка фоновой задачи desc-LSA
│   │   ├── lsa_retrain.go                     # Постановка/координация фоновой задачи переобучения LSA
│   │   ├── lsa_retrain_worker.go              # Фоновое обучение и публикация поколения LSA
│   │   ├── lsa_spawn_windows.go               # Detached-запуск процесса lsa-retrain (Windows)
│   │   └── lsa_spawn_other.go                 # Detached-запуск процесса lsa-retrain (Unix)
│   ├── model/                     # Модели данных (включая spec-сущности)
│   ├── parser/
│   │   ├── sql/                   # SQL-парсер (CTE-scope, квотированные идентификаторы, INSERT WITH hint, guard комментариев)
│   │   ├── h/                     # H-файлов парсер
│   │   ├── dfm/                   # DFM-парсер
│   │   ├── pas/                   # PAS-парсер
│   │   ├── js/                    # JS-парсер
│   │   ├── smf/                   # SMF-парсер
│   │   ├── tpr/                   # TPR-парсер
│   │   ├── rpt/                   # RPT-парсер
│   │   ├── dsxml/                 # DSArchitect XML-парсер
│   │   ├── apimacro/              # API macro parser для исходных SQL
│   │   ├── openspecmd/            # OpenSpec markdown-парсер: capabilities, requirements, scenarios, usecases, changes, code mentions
│   │   ├── retcode/               # Парсер определений кодов возврата (ReturnCode_Insert, _ADD_RETCODE_, ...)
│   │   └── lst/                   # Парсер .lst (ModuleTableInMemory.lst → объявления таблиц в памяти)
│   ├── query/
│   │   ├── query.go               # Базовые query-типы и прочие read-model сценарии
│   │   ├── query_sql.go           # SQL/table/procedure query-сценарии
│   │   ├── query_relations.go     # Запросы relation graph
│   │   └── api_query.go           # Query API-контрактов и DSArchitect сущностей
│   ├── querysvc/                  # Внутренний runtime и compose-логика query (CLI + MCP): Execute/ExecuteWith, inspect, нормализация результата procedure (не найдено → пустой результат)
│   ├── specsvc/                   # Спек-сервис: ExecuteSpecSearch (LSA), ExecuteSpecByCode, ExecuteSpecDeps, ExecuteSpecUsecase, ExecuteSpecCoverage, ExecuteSpecHistory, ExecuteSpecConfig
│   ├── specfts/                   # Полнотекстовый слой: tokenizer, TF-IDF, LSA (gonum SVD), кеш эмбеддингов, state модели, диагностика semantic-слоя
│   ├── systemsvc/                 # Внутренний runtime для health/stats (CLI + MCP); stats читает снапшот с привязкой к поколению LSA
│   ├── review/                    # Review rules engine и SQL checker
│   │   ├── types.go               # Типы Finding, RuleID, Severity
│   │   ├── catalog.go             # Каталог правил (ruleCatalog) — единый источник rule metadata
│   │   ├── review_rules.go        # Реализация проверок (deploy stoppers)
│   │   ├── review_helpers.go      # Вспомогательные функции
│   │   ├── review_lookup.go       # Lookup-функции для типов данных и макросов
│   │   ├── review_cte.go          # Общий разбор CTE-преамбулы и сегментация операторов review
│   │   ├── review_identifiers.go  # Квотированные идентификаторы в разборе review
│   │   ├── review_parser.go       # SQL-парсер для review (split statements, CASE tracking)
│   │   ├── runner.go              # Review runner и execution pipeline
│   │   ├── runner_test.go         # Тесты для review rules
│   │   ├── review_rules_test.go   # Тести правил
│   │   ├── review_parser_test.go  # Тесты review-парсера
│   │   └── review_helpers_test.go # Тесты helper-функций
│   ├── reviewsvc/                 # Сервис review (CLI + MCP): одиночная и пакетная проверка (--files)
│   ├── rti/                       # RTI-анализатор (поддержка .rti и .hrti)
│   │   ├── model.go               # RTICall, RTIParam, RTICheckpoint, RTIBLogBlock, RTIBLogTable, RTISummary, RTIClientEvent
│   │   ├── parser.go              # ParseFile, parseContent (regex state machine, CP866/UTF8) — серверные вызовы, авто-детект HRTI
│   │   ├── hrti.go                # Декодер TDsHash для HRTI: decodeHRTIString, isHRTIContent, DecodeHRTIResult
│   │   ├── parser_client.go       # Парсинг клиентских событий (thick client d5nt)
│   │   ├── tree.go                # BuildTree, FormatTree, RTITreeNode
│   │   ├── timeline.go            # FormatUnifiedTimeline, FormatUnifiedTimelineEnriched
│   │   ├── symbols.go             # moduleIDMap (94 записи), ModuleNameByID
│   │   ├── enrich.go              # ProcedureLookup, EnrichCalls (enrichment серверных вызовов из индекса)
│   │   ├── enrich_client.go       # EnrichClientEvents (enrichment клиентских событий: PAS, DFM, SQL-фрагменты)
│   │   ├── link.go                # Связывание клиентских событий с серверными вызовами
│   │   └── store.go               # SaveSession, LoadCalls, LoadClientEvents, ListSessions, ...
│   ├── rtisvc/                    # Сервис RTI (CLI + MCP): парсинг и сохранение сессий, выбор профиля dsinfo, enrich-вызовы
│   ├── trc/                       # TRC-анализатор (бинарные .trc, XML .xml и Extended Events .xel файлы SQL Server)
│   │   ├── model.go               # TraceHeader, TRCEvent, TRCParam, TRCSession, SystemTime, SystemTimeFromLocalParts
│   │   ├── parser.go              # ParseFile — точка входа: DetectFormat → ParseXML/ParseXEL или ParseHeader+ParseEvents
│   │   ├── xml_parser.go          # ParseXML, DetectFormat — парсинг XML-экспорта трейса (UTF-16/UTF-8)
│   │   ├── xel_parser.go          # ParseXEL — парсинг бинарных .xel (Extended Events): декодирование событий
│   │   ├── xel_format.go          # XEL-формат: dictionary-блок, TLV-структуры, калибровка timestamp
│   │   ├── xel_event_map_generated.go # Сгенерированная карта событий XEL (event name → decoder)
│   │   ├── gen_xel_mapping.go     # Генератор карты событий XEL
│   │   ├── header.go              # Разбор заголовка бинарного формата: OrderedColumns, TracedEvents, EventsOffset
│   │   ├── extract.go             # Извлечение procedure/params из TextData (regex-эвристика)
│   │   ├── aggregate.go           # AggregateByProcedure (count/min/max/avg/total duration)
│   │   ├── tree.go                # BuildTreesWithDepth, ComputeParentIDs, FormatTrees — дерево вызовов и интервальный fallback Completed-only
│   │   ├── parent_tracker.go      # IncrementalParentTracker: Starting/Completed стек + метаданные/finalize Completed-only SPID
│   │   ├── enrich.go              # EnrichEvents, EnrichAggregates — enrichment из индекса
│   │   ├── enrich_parallel.go     # Параллельный enrichment для больших трейсов
│   │   ├── format.go              # FormatTrees — текстовое форматирование дерева
│   │   ├── utf16.go               # UTF-16LE декодирование для .xel
│   │   ├── parse_to_db.go         # ParseToDB — связка парсинг + сохранение в БД, parent_id/depth и fixup Completed-only
│   │   └── store.go               # SaveSession, LoadEvents, ListSessions, DeleteSession, PruneSessions
│   ├── trcsvc/                    # Сервис TRC (CLI + MCP): парсинг, события, агрегация, дерево вызовов, обогащение с профилем dsinfo
│   ├── dsinfo/                    # Парсер DiasoftSystemInfo CSV (WIN-1251, сниффинг по содержимому)
│   │   ├── dsinfo.go              # Profile/Product/Module/Procedure, ParserVersion
│   │   ├── parser.go              # ParseFile — state machine по секциям, метаданные окружения
│   │   └── normalize.go           # NormalizeProduct — product_name/branch_key/hotfix_name
│   ├── dsinfosvc/                 # Сервис dsinfo (CLI + MCP): ExecuteParse/List/Show/Delete/Use
│   ├── mcp/                       # MCP stdio JSON-RPC transport, tools registry, handlers, пагинация
│   │   ├── server.go              # MCP SDK server, stdio transport, tool dispatch
│   │   ├── registry.go            # Registry всех MCP tools (query, RTI, TRC, review, health, stats), profile filtering
│   │   ├── warmup.go              # Warm-up probe при старте: реплей хендлеров для прогрева кэшей БД и LSA/embeddings
│   │   ├── pagination.go          # Пагинация больших MCP-ответов (chunking, TTL)
│   │   ├── tools.go               # Вспомогательные типы для tool definitions
│   │   └── types.go               # Внутренние типы MCP
│   └── store/
│       ├── db.go                  # Основной persistence layer, NewDB, DSN-экранирование
│       ├── db_tx.go               # Транзакционная обёртка: WithBatchTxCtx, ExecContext, QueryContext
│       ├── db_schema.go           # InitSchema — создание всех таблиц и индексов
│       ├── db_schema_version.go   # CheckSchemaVersion — совместимость версии схемы (schema_migrations)
│       ├── db_files.go            # CRUD для files, DeleteFilesByPath(s), точечный lookup по списку, backfill rel_path
│       ├── db_insert_sql.go       # BatchInsert для SQL procedures/tables/columns/indexes
│       ├── db_insert_pas.go       # BatchInsert для PAS units/classes/methods/fields
│       ├── db_insert_dfm.go       # BatchInsert для DFM forms/components
│       ├── db_insert_h.go         # BatchInsert для H defines
│       ├── db_insert_j.go         # BatchInsert для JS functions/constants
│       ├── db_insert_reports.go   # BatchInsert для report forms/fields/params/VB functions
│       ├── db_insert_retcode.go   # BatchInsert для ds_return_codes
│       ├── db_insert_spec.go      # BatchInsert для spec-сущностей (COPY IN, to_tsvector)
│       ├── db_lookup_sql.go       # Lookup для SQL entities (procedures, tables, columns, indexes)
│       ├── db_lookup_pas.go       # Lookup для PAS entities + batch update DFM links
│       ├── db_lookup_dfm.go       # Lookup для DFM forms/components
│       ├── db_lookup_h.go         # Lookup для H defines
│       ├── db_lookup_j.go         # Lookup для JS functions/constants
│       ├── db_lookup_reports.go   # Lookup для report forms/fields/params
│       ├── db_lookup_retcode.go   # Lookup для ds_return_codes
│       ├── db_lookup_spec.go      # Lookup для spec-сущностей
│       ├── db_lookup_spec_deps.go # Lookup для deps/change_modifies/usecase-refs (capabilities, deltas, proposal-ссылки)
│       ├── db_lookup_spec_mentions.go # Resolution code-mentions (references_code): lookup'ы, scoped load, замена рёбер по источникам
│       ├── db_lookup_priority.go  # buildLookupPriority — общий SQL-фрагмент приоритета lookup'ов и precise-проверки
│       ├── db_spec_mentions_incremental.go # Инкрементальный резолв: источники по файлам/прогонам, имена сущностей, precise-проверка
│       ├── db_lookup_spec_profile.go  # Профиль продукта: загрузка/детект профиля, статистика конфига, иерархия capabilities
│       ├── db_lookup_keys.go      # Lookup key builders (unified symbol index keys)
│       ├── db_resolve_retcode.go  # ResolveRetCodeConstants — замена LOC_RETCODE_* на значения
│       ├── db_scan_runs.go        # CreateScanRun, UpdateScanRun
│       ├── db_stats.go            # Stats — статистика индекса: снапшот stats_snapshot + живой пересчёт
│       ├── db_lsa.go              # LSA: загрузка spec-сущностей для обучения, публикация/ротация поколений LSA
│       ├── db_lsa_retrain.go      # Фоновые задачи переобучения LSA: enqueue/heartbeat/complete/fail/cancel/reap/publish-for-job
│       ├── db_nullable.go         # Nullable helpers (NullableString, NullableInt, NullableInt64)
│       ├── db_products.go         # Продукты Diasoft (product catalog)
│       ├── db_upsert_spec.go      # Upsert spec capabilities/changes, контейнеры capability (advisory lock)
│       ├── api_store.go           # Persistence для API/DSArchitect сущностей
│       ├── ds_info_store.go       # Профили DiasoftSystemInfo: CRUD, фильтры процедур, активный профиль
│       └── testutil/              # Test utilities (Open, DSN для integration-тестов)
├── main.go                        # Точка входа приложения
└── codebase.toml                  # Конфигурация
```

## Схема БД

Основные таблицы:

- `scan_runs` - метадеанные запусков сканирования
- `stats_snapshot` — снапшот статистики индекса (payload JSONB, `lsa_generation` активного поколения LSA)
- `schema_migrations` - применённые версии схемы БД
- `files` - индекс файлов: `encoding` — кодировка по детекции содержимого, `is_generated` — признак генерируемой копии (сегмент `UPLOAD` в пути или расширение `.t01`)
- `sql_procedures` - SQL-процедуры
- `sql_tables` - таблицы в SQL
- `sql_columns` - поля таблиц
- `sql_column_definitions` - определения колонок таблиц из `CREATE TABLE` и schema patches (`ALTER TABLE ... ADD`, `M_ADD_FIELD`)
- `sql_index_definitions` - определения индексов обычных SQL-таблиц из `CREATE INDEX` и `M_CRT_INDEX`
- `sql_index_definition_fields` - поля индексов обычных SQL-таблиц
- `pas_units` - Pascal юниты (прямая привязка `file_id` к файлу)
- `pas_classes` - Pascal классы с прямой ссылкой `dfm_form_id` на DFM форму
- `pas_methods` - Pascal методы (прямая привязка `file_id`)
- `pas_fields` - Pascal поля с прямой ссылкой `dfm_component_id` на DFM компонент
- `js_functions` - JavaScript функции
- `js_constants` - JavaScript константы
- `smf_instruments` - модели Ф.О. из SMF
- `dfm_forms` - DFM формы с `caption`
- `dfm_components` - DFM компоненты формы с `caption` и `parent_name`
- `report_forms` - отчётные формы TPR/RPT
- `report_fields` - поля отчётов TPR
- `report_params` - параметры отчётов TPR/RPT
- `vb_functions` - VBScript-функции из RPT
- `h_files_defines` - Определения из H-файлов
- `api_business_objects` - бизнес-объекты DSArchitect
- `api_contracts` - контракты DSArchitect API
- `api_contract_params` - scalar-параметры контрактов
- `api_contract_tables` - табличные параметры контрактов
- `api_contract_table_fields` - поля табличных параметров контрактов
- `api_business_object_params` - standalone params (отдельные параметры) BObject
- `api_business_object_tables` - standalone tables (отдельные таблицы) BObject
- `api_business_object_table_fields` - поля standalone tables BObject
- `api_business_object_table_indexes` - индексы standalone tables BObject
- `api_business_object_table_index_fields` - поля индексов standalone tables BObject
- `api_contract_return_values` - return values (возвращаемые значения) контрактов
- `api_contract_contexts` - contexts (контексты) контрактов
- `api_macro_invocations` - извлечённые API macros (макросы API) из исходных `.sql`
- `memory_tables` — объявления «таблиц в памяти» из `ModuleTableInMemory.lst` (product_name, module_name, table_name, file_id, line_number); используются query-командами и review
- `reg_table_name` — регистрации таблиц продукта `__REG_TABLE_NAME__([имя])` из `.sql` и `.h` (в т.ч. `DB/ProductTable.sql`): table_name, file_id, line_number; источник для review-правила `tableExistsInMetadata`
- `rti_sessions` — сессии парсинга RTI-логов (включая `file_hash`/`parser_version` для reuse и счётчик использования `use_count`)
- `rti_calls` — вызовы процедур из RTI-лога (Enter/Exit, elapsed_ms, ret_val, nest_level)
- `rti_params` — параметры вызовов
- `rti_checkpoints` — контрольные точки (`M_BUSINESSLOG_CHECKPOINT`) с timestamp
- `rti_blog_blocks` — бизнес-лог блоки (`M_BUSINESSLOG_BLOCK_BEGIN/END`) с Enter/Exit временами и elapsed_ms
- `rti_blog_tables` — дампы таблиц из бизнес-лога (`M_LOG_TABLE`/`M_LOG_TABLE_LISTID`) с заголовками и строками
- `rti_client_events` — клиентские события (thick client d5nt): SQL blocks, recordset open, connection, BPL load, errors, memory; с enrichment-ссылкой на серверный вызов (`server_call_id`)
- `trc_sessions` — сессии парсинга `.trc`/`.xml`/`.xel` файлов (file_path, file_size, total_events, provider/server/version metadata, `file_hash`/`parser_version` для reuse, счётчик использования `use_count`)
- `trc_events` — декодированные события из `.trc`/`.xml`/`.xel` (event_class, event_name, text_data, procedure, spid, duration_ms, cpu, reads, writes, error, parent_id, depth, params JSONB, columns JSONB)
- `dsinfo` — профили DiasoftSystemInfo: метаданные окружения (`db_server`/`db_name`/`client_alias`), `file_hash`+`parser_version` (partial unique — идемпотентность parse, без счётчика использования), счётчики продуктов/модулей/процедур
- `dsinfo_products` — манифест «Продукты Digital Q»: raw_name, packet_ref, нормализованные product_name/branch_key/hotfix_name
- `dsinfo_modules` — клиентские модули (BPL/EXE): версии продукта, packet_name, hotfix_name
- `dsinfo_procedures` — объекты БД из секции «Процедуры»: объект → модуль/пакет/state/status (~62k строк на профиль; install_date хранится как текст)
- `dsinfo_state` — singleton (id=1) со ссылкой на активный dsinfo-профиль (`active_dsinfo_id`, FK `ON DELETE SET NULL`)
- `ds_return_codes` — справочник кодов возврата процедур
- `ds_products` — каталог продуктов Diasoft (product catalog)
- `ds_products_branch` — релизные линии продуктов из git-checkout'ов (branch_name, нормализованный branch_key, path, commit_sha, is_default; unique `(ds_product_id, branch_key)` и `path`); `files.ds_product_branch_id` привязывает файл к линии
- `relations` - Связи между сущностями
- `query_fragments` - SQL-фрагменты в коде, включая отдельные SQL statements из `.sql` и препроцессированных `.t01` procedures/scripts, пригодные для текстового поиска
- `include_directives` - include-директивы и их разрешение
- `symbols` - Унифицированный индекс для поиска
- `spec_configs` — конфигурация OpenSpec-продуктов (schema_name, product_name, context_text, профиль: usecase_layout, id_style, has_changes, has_adr, normative_lang, cross_ref_style)
- `spec_capabilities` — capabilities из spec.md (slug, title, purpose, notes, related_code, line ranges)
- `spec_requirements` — требования (body_text, given/when/then, req_order, line ranges; GIN search_vector + pg_trgm)
- `spec_scenarios` — сценарии (given/when/then, scn_order, line ranges)
- `spec_usecases` — usecase-сценарии (actors, preconditions, postconditions, pageId)
- `spec_usecase_steps` — шаги usecase (step_order, action, expected_result, involved capability)
- `spec_changes` — changes (name, status, artifacts, skip_specs)
- `spec_change_deltas` — delta-секции changes (таблица `spec_change_delta`; section: ADDED/MODIFIED/REMOVED, requirement_name, body_text)
- `spec_code_mentions` — staging-таблица упоминаний кода в текстах спек (kind, target_name, source_entity)
- `spec_vocab` — словарь терминов для LSA (term, doc_freq)
- `spec_embeddings` — LSA-эмбеддинги спек (embed_level, vector)
- `desc_vocab` — словарь терминов desc-LSA (generation, term, doc_freq, idf)
- `desc_embeddings` — LSA-эмбеддинги описаний процедур и API-контрактов (entity_type, entity_id, embed_text, embedding, embed_method, embed_dim) по поколениям
- `lsa_retrain_jobs` — фоновые задачи переобучения LSA (model, status, pid, started_at, heartbeat_at, fingerprint, generation, error, finished_at; частичный уникальный индекс — одна активная задача на модель)

## Актуальные детали индексации

### SQL schema patches

- Поддерживаются schema patches для обычных SQL-таблиц из Consumer patch-файлов:
  - `ALTER TABLE <table> ADD <column_def>` - добавление колонок
  - `M_ADD_FIELD('<table>','<column_def>')` - макрос добавления колонок
  - `CREATE [UNIQUE] INDEX <index> ON <table>(<fields>)` - создание индексов
  - `M_CRT_INDEX('<type>','<index>','<table>','<fields>')` - макрос создания индексов
- Определения колонок из `CREATE TABLE` и schema patches индексируются в `sql_column_definitions` с полем `definition_kind` для различения origin (create_table, alter_add, macro_add_field)
- Определения индексов индексируются в `sql_index_definitions` с полями индексов в отдельной таблице `sql_index_definition_fields`
- Поиск schema таблиц: `query table-schema --name <table>` - показывает все определения колонок с указанием origin
- Поиск индексов SQL-таблиц: `query table-index --name <index_or_table>` - поиск по имени индекса или таблицы

### DSArchitect XML

- Поддерживаются XML-схемы `Object`, `Table`, `Param` для DSArchitect API/BObject сущностей.
- Для standalone `Table` XML индексируются не только поля таблицы, но и секция `Indexses` с индексами и составом полей индекса.
- XML с root element (корневым элементом) `<message>` считаются неподдерживаемым форматом и пропускаются без ошибки.
- Для `api_business_objects.module_name` значение извлекается только из path (пути), как имя каталога перед `DSArchitectData`.
- Для `api_contracts.owner_module` используется то же path-based rule (правило на основе пути).
- Для XML с declared encoding (заявленной кодировкой) `windows-1251` поддерживается корректное decoding (декодирование) через `CharsetReader`.

### Качество данных SQL-парсера

- Имена колонок из многострочного `UPDATE ... SET` не попадают в `sql_tables` как ложные таблицы (ранее — до ~31 тыс. мусорных строк на корпусе FA); колонки `SET`-присваиваний извлекаются в `sql_columns`.
- Хинт-макросы Diasoft (`M_FORCEORDER`, `M_KEEPPLAN`, `#M_*`, ...) и макро-плейсхолдеры (`##NAME##`, `##_TABLENAME_##`) не индексируются как таблицы.
- CTE-преамбула (`WITH ... AS (...)`, `;WITH`, `WITH RECURSIVE`, многострочная форма `name AS` + `(`) распознаётся в пределах оператора: имена CTE и алиасы CTE не попадают в `sql_tables`/`sql_columns`, реальные таблицы внутри тел CTE и основного DML индексируются, query-фрагмент сохраняет преамбулу целиком.
- Квотированные идентификаторы `[name]` / `"name"` (включая экранирование `]]`/`""`, schema/db-префиксы и квотированные ключевые слова) нормализуются в `sql_tables`/`sql_columns`; schema/db-сегменты не считаются таблицами, системные схемы `sys`/`information_schema` исключаются.
- Ссылки внутри строковых литералов и комментариев не извлекаются: позиционный guard проверяет интервалы блочных комментариев по однократно построенному индексу и маску строки, без повторного сканирования файла на каждое совпадение.
- Списки колонок `INSERT ... WITH (hint) (Col1, Col2)` и многострочные `INSERT` (`insert into t` + `(Col1, Col2)` + `select ...`, `M_WITH_ROWLOCK`) разбираются корректно; скобки хинта и `VALUES` не принимаются за список колонок.
- Многострочный `#define NAME(args)\` потребляет continuation-строки как тело макроса и извлекается в `h_files_defines` с пустым нормализованным значением.

### Препроцессированные `.t01`

- `.t01` индексируются как SQL-like layer: из них извлекаются процедуры, вызовы процедур, query fragments и table usage.
- Для `.t01` не выполняется API macro extraction: предполагается, что макросы уже раскрыты препроцессором.
- Поверх SQL parsing для `.t01` дополнительно извлекаются generated subscriber calls по паттернам `exec GetAPIProcessID ...` и `exec @RetVal = <proc> ... @ProcessID = @GlobalProcessID`.
- Такие вызовы сохраняются в graph как relation `dispatches_to_subscriber`.
- Индексация `.t01` остаётся опциональной: отсутствие `.t01` не мешает базовой индексации проекта по исходным `.sql`.

### OpenSpec-артефакты

- Поддерживается индексация markdown- и YAML-файлов из `openspec/` директорий финпродуктов.
- Парсер `openspecmd` извлекает: capabilities (из `spec.md`), requirements (`### Requirement:`), scenarios (`#### Scenario:`), usecases (4 формата: `scenarios/`, `usecases/`, `business-processes/`, `specs/usecases/`), changes (активные + `archive/`), delta-секций (`## ADDED/MODIFIED/REMOVED Requirements`).
- Упоминания кода извлекаются из Related code, inline-текстов требований/сценариев и delta-текстов; разрешаются в пост-обработке в relations `references_code` с приоритетом (общий SQL-фрагмент `buildLookupPriority`): не-генерируемый источник → ветка scope файла спеки → продукт scope → default-ветка → `id DESC`; при заданном продукте кандидаты ограничены ярусами (ветка файла, default-ветка продукта, прочие продукты) — генерируемые копии (`UPLOAD`/`.t01`) и копии того же продукта в других ветках не перехватывают покрытие канонических файлов.
- Резолв инкрементальный (build ≥ 1775): пересчитываются только затронутые источники spec-сущностей — spec-файлы прогона (и сменившие привязку), источники с упоминанием имён сущностей, которых коснулся прогон (precise-отбор «результат мог измениться» для single-winner kind'ов, simple — для api_table/method-фолбэка/unknown), источники рёбер, удалённых reconcile как unresolved. Замена — одна транзакция, при совпадении множества с БД (`unchanged`) записи нет. Полный резолв — `init`, смена default-ветки, запись предыдущего прогона с `scan_runs.spec_mentions_pending = TRUE` (после апгрейда все legacy-записи помечены — первый прогон полный; отмена прогона до изменения БД снимает признак своей записи). Заметка под-стадии: `affected sources=N/M, replaced (K rows)` / `unchanged` / `affected sources=0, untouched (N rows)` / `affected sources=ALL, full: pending run #id`.
- Строятся relations: `depends_on_capability` (5 маркеров: markdown-ссылки, «Связан с доменами», inline-упоминания, cci:-хвост, sibling-резолв), `change_modifies` (из delta и proposal-извлечений).
- Dual-write: spec-сущности дублируются в `symbols` для unified `query symbol`.
- Полнотекстовый поиск: лексический слой (tsvector 'russian' + pg_trgm) + семантический слой (TF-IDF + LSA через gonum, k=512 (настраивается)). Модель пересчитывается при достижении порога изменённых capability и публикуется как новое поколение LSA (`lsa_generation`); предыдущее поколение удерживается для отката, устаревшие поколения удаляются. Активное поколение фиксируется в sidecar-state модели (`spec_lsa_state.json`).
- Профиль продукта детектируется автоматически: usecase_layout, id_style, has_changes, has_adr, normative_lang, cross_ref_style.
- Инкрементальность: `codebase update` переиндексирует только изменённые `.md`/`.yaml` файлы.

### Снапшот статистики индекса

- Таблица `stats_snapshot` (id=1) хранит последний снапшот статистики: `payload` (JSONB со всеми счётчиками) и `lsa_generation` — активное поколение LSA, по которому считались spec-метрики.
- `codebase init` / `codebase update` по завершении пересчитывают статистику живым подсчётом и перезаписывают снапшот (`RefreshStatsSnapshot`).
- `codebase stats` (и MCP `codebase_stats`) читает снапшот, если он есть и поколение LSA совпадает с активным (из sidecar-state модели); иначе — живой пересчёт с best-effort сохранением нового снапшота.
- Несовпадение поколения (например, после переобучения LSA), отсутствие или ошибка чтения снапшота не являются ошибками: выполняется фолбэк на живой подсчёт.

### Логирование

#### Command logs (логи команд CLI)

- Все команды CLI логируются в файл `codebase_YYYYMMDD.log` (один файл на день).
- Лог содержит информацию о каждой выполненной команде: `started_at`, `command`, `duration`, `status`, `error`.
- В тот же файл пишется информационная диагностика инструментов, которая не должна рвать строку прогресса: поблочная миграция таблиц сессий (`schema: session table <t> migrated in <d> (<работы>)`, результат проверки свободного места, если каталог данных недоступен), фазы загрузки TRC (`trc: load phases …`), длительности best-effort `ANALYZE` после `trc`/`rti parse` и предупреждения о его пропуске. Ошибки, которые обязаны быть на консоли (индексатор, `systemsvc`), по-прежнему идут в stderr.
- Логирование включено по умолчанию.
- Для отключения установите `logging.command_enabled = false` в `codebase.toml`.

#### Error logs (логи ошибок индексатора)

- Ошибки индексатора пишутся в отдельный log file (лог-файл) на каждый запуск.
- Формат имени: `indexer_errors_YYYYMMDD_HHMMSS.log`.
- В каждой записи указывается путь файла, на котором произошла ошибка.
- Это предотвращает смешивание ошибок от разных запусков `init`/`update`.

#### MCP tool call logs (логи tool-вызовов MCP)

- Вызовы MCP-инструментов пишутся в тот же дневной файл `codebase_YYYYMMDD.log` с полем `profile=<name>`.
- Формат записи и маскирование приватных аргументов `text`/`sql` описаны в разделе «MCP режим».

## Integration-тесты

Обычный `go test` **не** подключается к PostgreSQL.

Integration-тесты (тег `integration`) есть в пакетах `cmd` и `internal/{dsinfosvc,indexer,mcp,query,querysvc,review,reviewsvc,rti,rtisvc,specsvc,store,trc,trcsvc}`. Каждый создаёт отдельную БД `codebase_test_<pid>_<nano>` на том же сервере, что и `[database]` в `codebase.toml` (host/port/user/password), но **не** использует имя `codebase`. После теста БД удаляется.

```powershell
go test ./cmd/... ./internal/... -count=1
go test ./cmd/... ./internal/... -tags=integration -count=1
```

Полная integration-suite индексатора перезаписывает tracked sidecar-файлы LSA в каталоге пакета (`internal/indexer/desc_lsa_state.json`, `desc_lsa_model.bin`) — после прогона восстанавливайте их `git checkout -- <файлы>`.

Опционально задать DSN к системной БД `postgres` (не к `codebase`):

```powershell
$env:CODEBASE_TEST_DSN = "postgres://postgres:123456@localhost:5435/postgres?sslmode=disable"
```

Если Postgres недоступен, integration-тесты делают `Skip`, а не fail.

## Планы развития

### Текущее состояние
- [x] Каркас CLI и БД
- [x] Индекс файлов и метаданных
- [x] SQL-парсер (процедуры, таблицы, поля)
- [x] SQL schema symbols (определения колонок и индексов в `query symbol`)
- [x] H-парсер (константы, макросы)
- [x] PAS-парсер (юниты, классы, методы, поля, SQL-фрагменты)
- [x] PAS symbols (юниты, классы и методы в `query symbol`)
- [x] JS-парсер (функции, константы, SQL-запросы)
- [x] JS constants storage и symbols (`js_constants`, `query symbol --type constant`)
- [x] DFM-парсер (формы, компоненты, `Caption`, запросы)
- [x] DFM component symbols (`query symbol --type component`)
- [x] SMF-парсер (модели Ф.О., встроенный JavaScript)
- [x] TPR-парсер
- [x] RPT-парсер
- [x] Индексация relations (связей) между сущностями
- [x] Базовый unified symbols index
- [x] Query mode (режим query) для DFM/report-сущностей
- [x] Unified JSON output (унифицированный JSON-вывод) для query/stats
- [x] Query relations / inspect / summary / ndjson
- [x] Полнотекстовый поиск по SQL/query fragments (`query sql-fragment`)
- [x] Health command (команда health) с readiness checks (проверками готовности)
- [x] DSArchitect XML indexing (индексация DSArchitect XML)
- [x] API business object symbols (`query symbol --type api_business_object`)
- [x] API macro extraction из исходных SQL и SQL-like indexing/preprocessed dispatch extraction для `.t01`
- [x] Query mode (режим query) для `api-contract` / `api-table` / `api-param`
- [x] Query mode (режим query) для `api-impl` / `api-publishers` / `api-consumers`
- [x] SQL schema patches (ALTER TABLE ... ADD, M_ADD_FIELD, CREATE INDEX, M_CRT_INDEX) для обычных SQL-таблиц
- [x] Query mode (режим query) для `table-schema` и `table-index` обычных SQL-таблиц
- [x] RTI-анализатор: парсинг трейс-логов, сохранение в БД, CLI и MCP tools
- [x] RTI бизнес-лог: блоки `M_BUSINESSLOG_BLOCK_BEGIN/END`, checkpoint timestamps, дампы `M_LOG_TABLE`
- [x] RTI клиентские события: парсинг thick client d5nt (SQL blocks, recordset open, connection, BPL, errors, memory), enrichment из индекса, client-tree и timeline
- [x] TRC-анализатор: парсинг бинарных `.trc` файлов SQL Server Profiler, декодирование событий, агрегация по процедурам, дерево вызовов по SPID, enrichment из индекса, CLI и MCP tools
- [x] TRC XML-поддержка: автоматическое определение формата (content sniffing), парсинг XML-экспортов `.xml` (UTF-16/UTF-8), маппинг в существующую модель данных без изменения схемы БД
- [x] TRC XEL-поддержка: парсинг бинарных `.xel` (Extended Events), декодирование событий (wait_completed, sql_batch_completed, sql_statement_completed, sp_statement_completed), калибровка timestamp, маппинг в существующую модель данных
- [x] Review rule catalog: единый источник rule metadata (catalog.go), CLI `--rules` и MCP `codebase_review_sql` валидация
- [x] MCP limit clamp: `optionalLimit` ограничивается `queryMaxLimit` (защита от DoS через MCP)
- [x] Конфигурация через PersistentPreRunE: отказ от `os.Exit` при ошибке загрузки конфига, корректная обработка через cobra error flow
- [x] Транзакционная запись include-директив: `ExecContext` с `boundTx`, возврат ошибки вместо глушения
- [x] MCP tool profiles: флаг `--profile` (query, rti, trc, review) для раздельной регистрации инструментов; один бинарник — несколько MCP-серверов в IDE с разными подмножествами tools
- [x] MCP parse timeout: отдельные `parse_timeout_sec` для RTI и TRC парсинга (по умолчанию 300 сек), маршрутизация таймаута через switch по имени инструмента
- [x] OpenSpec-индексация: парсер `openspecmd` (capabilities, requirements, scenarios, usecases, changes, delta, code mentions), MD/YAML в walker, авто-детект кодировки MD, dual-write в symbols, spec-постпроцессор (references_code, depends_on_capability, change_modifies), профиль продукта
- [x] Спек-полнотекстовый поиск: лексический (tsvector 'russian' + pg_trgm) и семантический (TF-IDF + LSA через gonum), пересчёт модели по порогу
- [x] Spec query CLI и MCP tools: `spec search`, `spec by-code`, `spec deps`, `spec usecase`, `spec coverage`, `spec history`, `spec config`
- [x] Снапшот статистики индекса: `stats` читает `stats_snapshot` с привязкой к поколению LSA, перезапись снапшота по завершении init/update, фолбэк на живой подсчёт
- [x] Логирование MCP tool-вызовов: все аргументы в детерминированном `k:v`-формате с маскированием приватных `text`/`sql` и полем `profile`
- [x] `query procedure`: отсутствие процедуры в индексе — пустой результат (`count = 0`) вместо ошибки (CLI и MCP)
- [x] Скоупированный резолв типов колонок в review-правиле `datatype`: определение из того же файла → из того же продукта → глобальное (fix ложных срабатываний на кросс-продуктовых дубликатах DDL)
- [x] Маркировка генерируемых копий `files.is_generated` (UPLOAD/`.t01`) + приоритетный резолв упоминаний спек (не-копия → свой продукт → tie-break): канонические файлы не теряют покрытие
- [x] Фикс загрязнения `sql_tables`: SET-колонки многострочного UPDATE, хинт-макросы `M_*` и плейсхолдеры `##NAME##` не индексируются как таблицы; колонки `SET` извлекаются в `sql_columns`
- [x] Полная пересборка `update --modified=false`: TRUNCATE таблиц кодовой базы + init-пайплайн (RTI/TRC-сессии и история `scan_runs` сохраняются; прогресс — в общем формате фаз)
- [x] Полнотекстовый и семантический поиск по описаниям процедур и API-контрактов (`query desc-search` / MCP `codebase_query_desc_search`, desc-LSA-модель с ротацией поколений)
- [x] Прямая привязка PAS-сущностей к файлу (`pas_units`/`pas_classes`/`pas_methods`/`pas_fields`.`file_id`)
- [x] Детекция кодировки по содержимому для single-byte legacy-форматов (карта расширений → prior, `Encoding refined` в сводке) — устраняет mojibake CP1251-файлов и корректно читает UTF-8 исходники
- [x] Единый словарь типов символов (`internal/model/symbol_types.go`): алиасы relations-стиля (`sql_procedure`, `sql_table`, `pas_method`, `js_function`, `dfm_form`, `dfm_component`, `api_contract`) в `query symbol`/`query inspect`, strict-валидация неизвестного типа (ошибка со списком допустимых вместо пустого результата), полный мост symbols→relations для inspect (PAS-методы/юниты/классы, JS-функции, API-контракты всех kind-типов)
- [x] Строгая валидация фильтров `query relations`: словарь entity-типов (17) и типов связей (21) в `internal/model/relation_types.go`; неизвестное значение — ошибка `invalid_arguments` со списком допустимых **до** обращения к БД (устранён seq-scan/таймаут на неизвестном `relation_type`); два индекса `relations` — `(relation_type, id DESC)` и `(source_type, relation_type, id DESC)`
- [x] Алиасы kind-типов API-контрактов в `query relations`: `service`/`event`/`callback_event`/`used_service` нормализуются в `api_contract` (валидация + name-резолв + type-only SQL, `NormalizeRelationEntityType` в `internal/model`); name-фильтр покрывает все 17 entity-типов словаря (добавлены `dfm_form`, `spec_capability`, `spec_change`, `spec_requirement`, `spec_scenario`, `spec_usecase`); обновлено описание MCP-инструмента и справка флагов
- [x] Fallback `query symbol --type report_form` по `form_name`/`form_class` (LEFT JOIN `report_forms`, активен только при явном типе, точный поиск регистронезависим) и расширение `query report-form` полем `form_class` — устранена асимметрия unified-индекса (TC-142)
- [x] Счётчик использования RTI/TRC-сессий `use_count` (refcount): каждый успешный parse — +1 (fresh — вместе с хешем, reuse — атомарный acquire, победитель конфликта — +1), `delete` без `--hard` при `use_count > 1` декрементирует (сессия остаётся переиспользуемой), при `<= 1` удаляет окончательно; `delete --hard`/`hard=true` — всегда окончательно; `prune` игнорирует счётчик; `use_count` в ответах parse/list/delete
- [x] Профили DiasoftSystemInfo (`dsinfo`): парсер по содержимому (WIN-1251, секции «Продукты Digital Q»/«Модули»/«Процедуры»), хранение в 5 таблицах с идемпотентным parse по SHA-256 (удаление окончательное, без use_count), CLI `dsinfo parse/list/show/delete/use` + MCP-инструменты `dsinfo_*`, активный профиль-указатель; профиль — контекст выбора линии в query/retcode/desc-search, обогащении RTI/TRC и review (`--dsinfo` / `dsinfo_id`)
- [x] Пакетная индексация `update --files <список>`: формат списка един с `review --files`, резолв относительных записей от `root_path`, заякоренная канонизация регистра ДО lookup (без дубликатов поколений), pre-filter/hash как в полном прогоне, per-file ошибки (путь вне корня / отсутствует на диске), удаление отсутствующих файлов не выполняется; валидации флагов до баннера и NewDB
- [x] Расцепление identity/walk-scope в update-пайплайне: `WalkScope` (full/dir/files) + `UpdateScopedStartedAt`; фикс 5 дефектов исторического `-p` — rel_path относительно `root_path` во всех режимах (+ backfill-лечение исторических строк), discovery источников всегда по identity-корню (без псевдопродуктов), `--modified=false -p` — ошибка валидации (прежде — уничтожение корпуса), `scan_runs.root_path` — корень конфигурации, баннер `walkScope=`
- [x] Резолв include-директив в пакетной пост-обработке: точный batch-резолв + H-fallback по чанкам вместо per-file транзакции; резолв порядконезависимый, висячие ссылки `include_directives.resolved_file_id` устранены
- [x] PAS/INC include-граф: директивы `{$I ...}`/`{$INCLUDE ...}` из `.pas`/`.inc`, индексация `.inc` PAS-пайплайном (сущности под псевдо-юнитами `pas_units`), счётчик `INC files` в сводке прогона
- [x] Per-file профиль индексации: `logging.per_file_profile_enabled` / `per_file_profile_out`, разовый флаг `--profile-out`, сводка min/median/max по parse/copy/query/exec/commit/cpu и NDJSON-дамп пофайловых записей
- [x] Прогресс прогона по фазам `preparing` → `indexing` → `post-processing` → `finalizing`: агрегатор под-стадий пост-обработки (`done k/N | running: ... | errors=N`), шаг и исход LSA, отчёт `Stage timings` с под-стадиями, `Finalizing`, `Total`, `Unaccounted`; строка `Hash unchanged` в Stats
- [x] TRC Completed-only вложенность: fallback по временной вложенности интервалов строго в рамках SPID для Completed-only SPID (без Starting) в file-mode и streaming-загрузке; паритет `trc tree --session` с `trc tree <file>` (включая SPID >5000 событий), финальный fixup `parent_id`/`depth` после разбора, метаданные вместо полных событий в памяти, `fixup`/`fixup_rows` в логе фаз, `trc.ParserVersion` 1 → 2
- [x] Exec-параметры правила `datatype`: направление потока данных (output — проверка param→arg с сообщением «при получении из параметра»), precision-first для числовых типов (сужение — loss вместо incompatible, расширение — не находка), провенанс input-аргументов-переменных: полный набор форм записи (SET/SELECT, declare-инициализаторы, output-параметры, `exec @x = P`, FETCH INTO, UPDATE SET, параметры процедуры), скоуп процедуры вызова (писатель чужой процедуры не подавляет), семейная проверка литеральных писателей, ленивый сбор точек записи — 473 ложных срабатывания устранены на корпусе Consumer\SERVER (1829 → 1371, +15 законных находок с уточнённым сообщением)
- [x] Память прогона индексации: строки `Memory (indexing)`/`Memory (peak)` в конце `Stage timings` (проба `runtime.ReadMemStats` раз в 1 с независимо от строки прогресса: живая куча `HeapAlloc` и `Sys` к концу индексации и пик за прогон с меткой фазы/активных под-стадий; `n/a` без пробы); компактизация отложенных ссылок — интернинг идентификаторов на границе `addPending*` (ключ и значение — одна копия, без срезов строк/стейтментов файла, один экземпляр данных на повторяющееся имя), проекция `PendingSQLCallFile` (имя/границы строк/id вместо `model.SQLProcedure` и карты имён), интернинг списков include-кандидатов по тройке (класс расширения источника, каталог, include-путь) — live-куча к концу индексации ×3.3 меньше (1 285 → 392 MB на 209k файлов; 5 287 → 1 624 MB и RSS-пик 15.1 → 3.8 GB на 884k), граф и `Stats` побайтово идентичны

## Лицензия

Внутренний инструмент Diasoft.
