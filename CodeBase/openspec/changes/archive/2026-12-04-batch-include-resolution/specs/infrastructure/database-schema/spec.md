## ADDED Requirements

### Requirement: Функциональные индексы путей в files

Для пакетного резолва include-директив система SHALL создавать btree-индексы
`idx_files_lower_path` на `files(LOWER(path))` и `idx_files_lower_rel_path` на
`files(LOWER(rel_path))`. Пакетные предикаты сопоставления путей
(`LOWER(path) = ANY(...)` и `LOWER(rel_path) = ANY(...)`, в production-форме —
отдельные ветки запроса) SHALL обеспечиваться индексным планом; проверка
выполняется при отключённом последовательном скане. Добавление индексов SHALL
сопровождаться bump версии схемы: существующие БД получают индексы штатной
миграцией при следующем `InitSchema` (`update`); до первого `update` после
замены бинарника read-only команды возвращают ошибку необходимости обновления
схемы.

#### Scenario: Индексы создаются InitSchema

- **GIVEN** пустая БД
- **WHEN** выполняется `InitSchema`
- **THEN** созданы индексы `idx_files_lower_path` на `files(LOWER(path))` и
  `idx_files_lower_rel_path` на `files(LOWER(rel_path))`

#### Scenario: Миграция на существующей БД

- **GIVEN** БД предыдущей версии схемы с заполненной таблицей `files`
- **WHEN** выполняется `codebase update`
- **THEN** оба индекса созданы миграцией версии схемы
- **AND** до выполнения этого `update` read-only команды возвращают ошибку
  необходимости обновления схемы

#### Scenario: Пакетный резолв использует индексы

- **GIVEN** БД с индексами и заполненной таблицей `files`
- **WHEN** выполняются пакетные предикаты сопоставления путей в production-форме
  (ветка по `LOWER(path)` и ветка по `LOWER(rel_path)`) при отключённом
  последовательном скане
- **THEN** ветка по `LOWER(path)` использует `idx_files_lower_path`, ветка по
  `LOWER(rel_path)` — `idx_files_lower_rel_path`
