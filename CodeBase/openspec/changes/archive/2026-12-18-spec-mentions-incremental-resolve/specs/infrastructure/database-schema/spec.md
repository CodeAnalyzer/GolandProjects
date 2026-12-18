## MODIFIED Requirements

### Requirement: Управление scan runs

Система SHALL отслеживать запуски сканирования через таблицу `scan_runs` с метаданными: start_time, end_time, status, total_files, processed_files, а также исход прогона по файлам: `files_added` (новые пути в индексе), `files_updated` (переиндексированные изменённые файлы), `files_deleted` (пути, отсутствующие в источнике и удалённые из индекса; в режиме `--files` всегда ноль). Колонка `root_path` записи SHALL равняться `root_path` конфигурации (identity-корню) во всех режимах прогона — включая скоупированные (`update -p <каталог>`, `update --files <список>`): каталог обхода или список файлов не подменяют `root_path` записи. Скоуп прогона отражается в выводе команды (баннер и сводка), а не в `scan_runs`. Новые колонки добавляются в существующую БД идемпотентным `ALTER TABLE … ADD COLUMN IF NOT EXISTS` с bump версии схемы; записи предыдущих прогонов сохраняют нулевые значения.

Колонка `spec_mentions_pending BOOLEAN NOT NULL DEFAULT TRUE` SHALL отмечать прогоны, чей пересчёт `references_code` не подтверждён: новая запись прогона создаётся с `TRUE`; после успешного завершения пост-обработки упоминаний (включая пустое множество затронутых источников и пропуск по совпадению) колонка снимается в `FALSE` у **всех** записей. Прогон, отменённый до какого-либо изменения БД (ни один файл не сохранён, переиндексирован или удалён; привязки, default-ветка и граф связей не менялись), SHALL снимать признак только своей записи — полный резолв следующему прогону не нужен; признаки прочих записей при этом не меняются. Наличие любой записи предыдущего прогона с `TRUE` SHALL приводить текущий прогон к полному резолву — независимо от того, какие файлы менял незавершённый прогон. При обновлении схемы записи предыдущих прогонов получают `TRUE` (значение по умолчанию), поэтому первый прогон после апгрейда выполняет полный резолв. Discovery, обнаруживший смену default-ветки продукта, SHALL помечать `TRUE` все записи прогонов — текущий прогон выполняет полный резолв.

#### Scenario: Завершённый scan run

- **GIVEN** запущенный `codebase init`
- **WHEN** инициализация завершена
- **THEN** в `scan_runs` создана запись со status `completed` и метаданными

#### Scenario: Скоупированный прогон записывает корень конфигурации

- **GIVEN** `root_path` конфигурации `D:/GITHUB/GolandProjects/FA`
- **WHEN** выполняется `codebase update -p D:/GITHUB/GolandProjects/FA/fa-contracts` (или `codebase update --files list.txt`)
- **THEN** запись `scan_runs` прогона имеет `root_path = D:/GITHUB/GolandProjects/FA`
- **AND** скоуп прогона виден в выводе команды (баннер/сводка), но не в `root_path` записи

#### Scenario: Инкрементальный прогон фиксирует исход по файлам

- **GIVEN** проиндексированный проект
- **WHEN** выполняется `codebase update`, в котором добавлены новые файлы, переиндексированы изменённые и удалены отсутствующие в источнике
- **THEN** запись `scan_runs` прогона содержит ненулевые `files_added`, `files_updated`, `files_deleted`, согласующиеся со сводкой прогона в выводе команды

#### Scenario: Существующая БД получает колонки исхода

- **GIVEN** БД предыдущей версии схемы с историей `scan_runs`
- **WHEN** выполняется первый `codebase update` после апгрейда
- **THEN** в `scan_runs` присутствуют колонки `files_added`, `files_updated`, `files_deleted`
- **AND** записи предыдущих прогонов сохранились с нулевыми значениями новых колонок

#### Scenario: Признак снимается по завершении стадии

- **GIVEN** прогон с изменёнными spec-файлами
- **WHEN** пост-обработка упоминаний завершилась успешно
- **THEN** запись прогона имеет `spec_mentions_pending = FALSE`
- **AND** при ошибке стадии признак остаётся `TRUE` до следующего успешного пересчёта

#### Scenario: Отмена без изменений снимает признак только своего прогона

- **GIVEN** записи предыдущих прогонов со снятым признаком и одна «застрявшая» запись с `TRUE`
- **WHEN** новый прогон отменён до сохранения первого файла
- **THEN** запись отменённого прогона имеет `spec_mentions_pending = FALSE`
- **AND** «застрявшая» запись остаётся `TRUE`

#### Scenario: No-op прогон не накапливает незавершённых записей

- **GIVEN** завершённые прогоны, у которых признак уже снят
- **WHEN** выполняется `codebase update` без изменённых файлов
- **THEN** запись прогона после успешной пост-обработки имеет `spec_mentions_pending = FALSE`
- **AND** повторные no-op прогоны не оставляют ни одной записи с `TRUE`

#### Scenario: Незавершённая запись предыдущего прогона вызывает полный резолв

- **GIVEN** запись предыдущего прогона с `spec_mentions_pending = TRUE` (прогон прерван после смены поколений кода-файлов)
- **WHEN** выполняется следующий `codebase update`
- **THEN** пост-обработка выполняет полный резолв всех источников
- **AND** после успешного завершения все записи имеют `FALSE`

#### Scenario: Первый прогон после апгрейда помечен полным

- **GIVEN** БД предыдущей версии схемы с историей `scan_runs`
- **WHEN** применяется миграция схемы
- **THEN** колонка `spec_mentions_pending` существует, все записи предыдущих прогонов имеют `TRUE`
- **AND** после первого прогона с успешной пост-обработкой все записи имеют `FALSE`

### Requirement: Индексы для производительности

Система SHALL создавать индексы для оптимизации запросов: GIN-индекс `pg_trgm` для `query_fragments.query_text`, составные индексы для часто используемых запросов, индексы на `session_id` для RTI/TRC таблиц, составной индекс `idx_symbols_entity_type_entity_id` на `symbols(entity_type, entity_id)` для JOIN-запросов, резолвящих сущности из `relations.target_id` через unified-индекс.

Для TRC-событий система SHALL создавать составной индекс `idx_trc_events_session_spid_id` на `trc_events(session_id, spid, id)`, поддерживающий keyset-пагинацию и фильтрацию событий по одному или нескольким SPID. `InitSchema` SHALL удалять устаревший индекс `idx_trc_events_session_spid (session_id, spid)` как префикс нового индекса по существующему паттерну legacy-drop.

Для графа связей система SHALL создавать два индекса на `relations`: `idx_relations_relation_type_id` на `(relation_type, id DESC)` для запросов с фильтром только по типу связи и `idx_relations_source_type_relation_id` на `(source_type, relation_type, id DESC)` для комбинированного фильтра `source_type + relation_type` с сортировкой `ORDER BY id DESC`. Существующие составные индексы `(source_type, source_id)`, `(target_type, target_id)`, `(source_type, relation_type, source_id)`, `(target_type, relation_type, target_id)` SHALL сохраняться. `InitSchema` SHALL сохранять легаси-`DROP INDEX IF EXISTS idx_relations_relation_type` как идемпотентную чистку старых БД; имя нового индекса отличается и этой чисткой не затрагивается.

Для таблицы `files` система SHALL создавать индекс `idx_files_path` на
`files(path)` с opclass `text_pattern_ops` (колонка объявлена `TEXT`);
предикаты pre-walk запросов инкрементального update (загрузка предыдущего
состояния, поиск дубликатов поколений, backfill привязок источников) MUST быть
sargable (экранированный LIKE-префикс, единый хелпер экранирования).
Узкопрефиксные запросы с план-константным (параметризованным) LIKE-паттерном —
`update --path <подпуть>` (загрузка предыдущего состояния и поиск дубликатов
поколений по подпути) — MUST использовать индекс вместо полного
последовательного скана таблицы. Полнокорневая загрузка предыдущего состояния
(LIKE-префикс покрывает все строки корня) и bulk-backfill привязок источников
(один UPDATE с VALUES-джойном: LIKE-паттерн вычисляется из колонки джойна и
не даёт индексного диапазона; префиксы источников покрывают всё дерево)
допускают Seq Scan. Добавление индекса SHALL сопровождаться bump версии схемы:
существующие БД получают индекс штатной миграцией при следующем `InitSchema`
(update); до первого `update` после замены бинарника read-only команды
возвращают ошибку необходимости обновления схемы.

Для lookup'a контрактных таблиц по имени (мультикарта `api_table` → контракты-владельцы) система SHALL создавать функциональный индекс `idx_api_contract_tables_lower_table_name` на `api_contract_tables(LOWER(table_name))`: предикат `LOWER(table_name) = ANY($1)` MUST использовать индекс, а не последовательный скан; владельцы и признак каноничности SHALL вычисляться за один проход по таблице, без повторного чтения того же множества строк. Добавление индекса сопровождается тем же bump версии схемы.

#### Scenario: GIN-индекс для полнотекстового поиска

- **GIVEN** пустая БД
- **WHEN** выполняется `InitSchema`
- **THEN** создан GIN-индекс `pg_trgm` на `query_fragments.query_text`

#### Scenario: Индекс на symbols для JOIN по entity_id

- **GIVEN** пустая БД
- **WHEN** выполняется `InitSchema`
- **THEN** создан составной индекс `idx_symbols_entity_type_entity_id` на `symbols(entity_type, entity_id)`
- **AND** JOIN вида `symbols s ON s.entity_id = r.target_id AND s.entity_type = $1` использует этот индекс

#### Scenario: Составной индекс SPID-пагинации TRC

- **GIVEN** пустая БД
- **WHEN** выполняется `InitSchema`
- **THEN** создан индекс `idx_trc_events_session_spid_id` на `trc_events(session_id, spid, id)`
- **AND** устаревший индекс `idx_trc_events_session_spid` удалён

#### Scenario: Пагинация по SPID использует новый индекс

- **GIVEN** БД с сохранённой TRC-сессией
- **WHEN** выполняется постраничный запрос событий одного или нескольких SPID с курсором по `id`
- **THEN** план запроса использует `idx_trc_events_session_spid_id`

#### Scenario: Индексы графа связей по типу связи

- **GIVEN** пустая БД
- **WHEN** выполняется `InitSchema`
- **THEN** созданы индексы `idx_relations_relation_type_id` на `relations(relation_type, id DESC)` и `idx_relations_source_type_relation_id` на `relations(source_type, relation_type, id DESC)`
- **AND** легаси-индекс `idx_relations_relation_type` отсутствует

#### Scenario: Индекс на files(path) создаётся InitSchema

- **GIVEN** пустая БД
- **WHEN** выполняется `InitSchema`
- **THEN** создан индекс `idx_files_path` на `files(path)` с opclass `text_pattern_ops`

#### Scenario: Миграция индекса на существующей БД

- **GIVEN** БД предыдущей версии схемы с заполненной таблицей `files`
- **WHEN** выполняется `codebase update`
- **THEN** индекс `idx_files_path` создан миграцией версии схемы
- **AND** узкопрефиксный параметризованный запрос `SELECT ... FROM files WHERE path LIKE '<подпуть update --path>/%'` использует индексный скан по `idx_files_path` (структурная проверка плана при отключённом seq scan)
- **AND** до выполнения этого `update` read-only команды возвращают ошибку необходимости обновления схемы

#### Scenario: Bulk-backfill привязок источников допускает Seq Scan

- **GIVEN** БД со схемой текущей версии и заполненной таблицей `files` под несколькими источниками
- **WHEN** выполняется bulk-backfill привязок (один UPDATE с VALUES-джойном по префиксам источников)
- **THEN** привязываются все строки под префиксы источников с границей разделителя (предикат sargable-вида)
- **AND** план запроса не обязан использовать `idx_files_path`: паттерн LIKE вычисляется из колонки джойна и не даёт индексного диапазона (фактическое поведение зафиксировано канарейка-тестом плана)

#### Scenario: Lookup контрактных таблиц использует индекс

- **GIVEN** БД со схемой текущей версии и заполненной `api_contract_tables`
- **WHEN** выполняется lookup владельцев по списку имён таблиц `LOWER(table_name) = ANY($1)`
- **THEN** план запроса содержит индексный скан по `idx_api_contract_tables_lower_table_name` (проверка плана при отключённом seq scan)
- **AND** результат (владельцы и фильтр каноничности) совпадает с прежним двухпроходным lookup'ом

### Requirement: Полнотекстовые индексы спек

Система SHALL создавать для полнотекстового слоя спек: GIN-индексы на `search_vector` (tsvector, конфигурация 'russian') таблиц `spec_capabilities`, `spec_requirements`, `spec_scenarios`, `spec_usecases`; GIN-индекс pg_trgm на текстовых полях спек для поиска технических идентификаторов; btree-индексы на `spec_capabilities (LOWER(capability_name))`, `(spec_config_id)`, `(parent_id)`, `spec_requirements (capability_id)`, `spec_scenarios (requirement_id)`, `spec_usecases (spec_config_id)`, `spec_usecase_steps (usecase_id, flow_kind, step_order)`, `spec_code_mentions (LOWER(mention_name))`, `(source_type, source_id)`, `(file_id)`, `spec_scenarios (file_id)`, `spec_usecases (file_id)`, `spec_change_delta (change_id)`, `spec_vocab (term)` (уникальный), `spec_embeddings (spec_id, embed_level)`. Индекс `idx_spec_code_mentions_file_id` на `spec_code_mentions(file_id)` SHALL обслуживать загрузку упоминаний по списку spec-файлов инкрементальной пост-обработки и каскадное удаление упоминаний при удалении строк `files` (FK `ON DELETE CASCADE`); до его появления обе операции выполнялись последовательным сканом. Индексы `idx_spec_scenarios_file_id` и `idx_spec_usecases_file_id` SHALL обслуживать выборку источников-сущностей инкрементальной пост-обработки по `file_id` и каскадное удаление сценариев и usecase'ов при удалении строк `files`; до их появления выборка сценариев по файлу при разборе spec-файла и каскадные удаления выполнялись последовательным сканом. Новые relation_type (`depends_on_capability`, `usecase_involves`, `references_code`, `change_modifies`) не требуют отдельных индексов спек — доступ к графу связей обеспечивается индексами таблицы `relations` (см. требование «Индексы для производительности»).

#### Scenario: GIN-индексы полнотекста

- **GIVEN** пустая БД
- **WHEN** выполняется `InitSchema`
- **THEN** созданы GIN-индексы search_vector на четырёх таблицах спек и pg_trgm-индекс для технических идентификаторов

#### Scenario: Уникальность словаря

- **GIVEN** повторная вставка термина `CON_STP_MassAccrual` в `spec_vocab`
- **WHEN** выполняется batch insert словаря
- **THEN** дубликат не создаётся (уникальный индекс по term)

#### Scenario: Индекс file_id упоминаний

- **GIVEN** пустая БД
- **WHEN** выполняется `InitSchema`
- **THEN** созданы индексы `idx_spec_code_mentions_file_id` на `spec_code_mentions(file_id)`, `idx_spec_scenarios_file_id` на `spec_scenarios(file_id)`, `idx_spec_usecases_file_id` на `spec_usecases(file_id)`
- **AND** на БД предыдущей версии схемы индексы создаются миграцией при первом `update`
