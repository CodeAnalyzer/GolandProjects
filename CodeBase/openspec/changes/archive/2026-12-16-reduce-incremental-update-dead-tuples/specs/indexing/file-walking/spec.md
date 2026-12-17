## MODIFIED Requirements

### Requirement: Порядок постобработки

Система SHALL выполнять постобработку после завершения индексации всех файлов. Сначала удаляются все `subscribes_to_event` relations (`DeleteSubscribesToEventRelations`), затем запускаются параллельные постпроцессоры: PAS-DFM links, SQL procedure call relations, callback event relations, retcode constants, fragment relations и spec-постпроцессор (резолв `spec_code_mentions` → `references_code`, построение `depends_on_capability`, иерархия capability, `change_modifies`; поведение — см. `indexing/openspec-parsing`). Если индексируемых спек нет, spec-постпроцессор удаляет оставшиеся в `relations` рёбра `references_code` от spec-сущностей (если они есть — производное множество пусто) и завершается, не мешая прочим постпроцессорам. Пересчёт LSA-модели полнотекстового слоя (см. `query/spec-search`) выполняется после завершения всех постпроцессоров, по порогу изменений.

#### Scenario: Постобработка после update

- **GIVEN** завершённая индексация изменённых файлов
- **WHEN** выполняется `runPostProcessingParallel`
- **THEN** сначала удалены все `subscribes_to_event` relations
- **AND** затем постпроцессоры, включая spec-постпроцессор, запущены параллельно

#### Scenario: Спек в дереве отсутствует

- **GIVEN** индексация проекта без openspec-корней
- **WHEN** выполняется постобработка
- **THEN** spec-постпроцессор не создаёт записей и не мешает прочим постпроцессорам
- **AND** если в `relations` оставались рёбра `references_code` от spec-сущностей, они удалены
