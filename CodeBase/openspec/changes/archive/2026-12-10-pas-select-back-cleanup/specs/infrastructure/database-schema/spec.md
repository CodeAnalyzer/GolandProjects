## ADDED Requirements

### Requirement: Индекс pas_classes(unit_id)

Система SHALL создавать в `InitSchema` индекс `idx_pas_classes_unit_id` на
`pas_classes(unit_id)`, поддерживающий выборку классов юнита в per-file
PAS-пайплайне. Добавление индекса SHALL сопровождаться bump версии схемы:
существующие БД получают индекс штатной миграцией при следующем
`InitSchema` (init/update); до первого `update` после замены бинарника
read-only команды возвращают ошибку необходимости обновления схемы.

#### Scenario: Индекс создаётся InitSchema

- **GIVEN** пустая БД
- **WHEN** выполняется `InitSchema`
- **THEN** создан индекс `idx_pas_classes_unit_id` на `pas_classes(unit_id)`

#### Scenario: Миграция индекса на существующей БД

- **GIVEN** БД предыдущей версии схемы с заполненной таблицей `pas_classes`
- **WHEN** выполняется `codebase update`
- **THEN** индекс `idx_pas_classes_unit_id` создан миграцией версии схемы
- **AND** выборка классов юнита использует индексный скан (структурная проверка плана при отключённом seq scan)
- **AND** до выполнения этого `update` read-only команды возвращают ошибку необходимости обновления схемы
