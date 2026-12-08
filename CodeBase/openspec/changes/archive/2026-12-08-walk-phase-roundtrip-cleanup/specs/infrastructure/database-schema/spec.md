## MODIFIED Requirements

### Requirement: FTS-индексация описаний процедур и контрактов

Схема SHALL хранить описание SQL-процедуры в колонке `sql_procedures.description`
типа `TEXT`, добавляемой идемпотентной миграцией (`ADD COLUMN IF NOT EXISTS`).
Схема SHALL поддерживать полнотекстовые векторы:
`sql_procedures.search_vector` (имя процедуры — вес A, описание — вес B,
конфигурация `'russian'`) и `api_contracts.search_vector` (имя контракта — вес A,
краткое и полное описание — вес B). На оба вектора SHALL существовать GIN-индексы;
на `sql_procedures.description` SHALL существовать trgm-GIN-индекс для частичных
совпадений. Бэкфилл векторов SHALL выполняться одним идемпотентным SQL-обновлением
(`WHERE search_vector IS NULL`) после завершения фазы обхода прогона — в обоих
режимах `init` и `update`, без переиндексации файлов; обновления векторов в
файловых транзакциях фазы обхода SHALL NOT выполняться. По завершении прогона
векторы MUST быть заполнены с теми же весами, что и при per-file заполнении.

#### Scenario: Миграция на существующей БД

- **GIVEN** проиндексированная БД предыдущей версии схемы
- **WHEN** выполняется `InitSchema`
- **THEN** колонка `sql_procedures.description` и FTS-индексы созданы,
  существующие данные не повреждены

#### Scenario: Бэкфилл вектора контрактов без переиндексации

- **GIVEN** проиндексированная БД с заполненными `api_contracts.full_description`
- **WHEN** выполняется бэкфилл `search_vector`
- **THEN** векторы контрактов заполнены и поиск по описаниям контрактов работает
  без переиндексации файлов

#### Scenario: Описание появляется после перепарсинга

- **GIVEN** БД после миграции, где `sql_procedures.description` пуст
- **WHEN** файл с процедурой перепарсивается (полная пересборка или инкрементальный
  update изменённого файла)
- **THEN** колонка `description` заполнена, а вектор процедуры заполнен проходом
  бэкфилла по завершении прогона

#### Scenario: Per-file обновления векторов отсутствуют

- **GIVEN** фаза обхода прогона вставляет процедуры и контракты
- **WHEN** выполняются файловые транзакции фазы
- **THEN** в файловых транзакциях не выполняется `UPDATE … search_vector`
- **AND** по завершении прогона все вставленные векторы заполнены

#### Scenario: Идемпотентный повтор прохода

- **GIVEN** завершённый прогон с заполненными векторами
- **WHEN** проход бэкфилла выполняется повторно
- **THEN** обновления строк не происходит

### Requirement: Batch insert для сущностей спек

Система SHALL загружать сущности спек batch insert (COPY IN, `pq.CopyIn`) по
образцу существующих сущностей: `BatchInsertSpecCapabilities`,
`BatchInsertSpecRequirements`, `BatchInsertSpecScenarios`,
`BatchInsertSpecUsecases` (+steps), `BatchInsertSpecChanges` (+delta),
`BatchInsertSpecCodeMentions`, `BatchInsertSpecVocab`,
`BatchInsertSpecEmbeddings`. Размер batch — общий `batch_insert_size`.
Batch insert MUST NOT заполнять tsvector-колонки `search_vector` при вставке:
векторы spec-сущностей SHALL заполняться одним идемпотентным проходом после
завершения фазы обхода прогона (`WHERE search_vector IS NULL`) — тем же
проходом, что и векторы процедур/контрактов (см. требование «FTS-индексация
описаний процедур и контрактов»).

#### Scenario: Массовая загрузка требований

- **GIVEN** 60 000 распарсенных требований
- **WHEN** выполняется `BatchInsertSpecRequirements`, затем проход векторов после фазы обхода
- **THEN** требования загружены через COPY IN батчами
- **AND** `search_vector` заполнен для каждой записи по завершении прогона
