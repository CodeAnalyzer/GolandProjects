# Proposal: pas-inc-include-graph

## Why

Клиентская цепочка Diasoft 5NT индексируется асимметрично серверной: все
12 770 `.inc` (6% корпуса) имеют files-строку, но ни одной сущности
(«тёмные» файлы), а 20 843 include-директивы `{$I}`/`{$INCLUDE}` 5 356
`.pas`-хостов не попадают в `include_directives` — include-граф клиентской
части пуст. Серверная цепочка (`.sql` + `#include` + `.h`) индексируется
полностью, поэтому навигация «кто инклюдит» работает только для сервера.
Dry-run 2026-12-06 (`Tests/Temp/inc-include-dryrun`) доказал: кандидаты
резолва SQL-мира покрывают лишь 27.5% `{$I}`-целей — Delphi include search
path в Diasoft разрешается в сестринские `Intf`-каталоги
(`Intf/{Required,Public,Private}` — 97.8% всех `.inc`), покрытие 98.8%.

## What Changes

- `.inc` диспетчеризируются через PAS-пайплайн: ветка `INC` в
  `processFileInTx`, парсинг контента PAS-парсером (unit-less фрагмент —
  через псевдо-юнит `pas_units` с именем файла: контур резолва сущностей
  и схема БД не меняются), счётчик `INCFiles` перестаёт быть призраком,
  `scanned − indexed` ребилда 13 515 → 745.
- Из `.pas` и `.inc` извлекаются `{$I ...}` / `{$INCLUDE ...}` сырым сканом
  контента до стриппинга комментариев → `include_directives` через
  существующий NULL-INSERT + пакетный резолв контур (per-file стоимости
  нет — `batch-include-resolution`).
- Кандидаты резолва становятся language-aware: для хостов `.pas`/`.inc` —
  same-dir плюс сестринские `Intf`-каталоги каталогов-предков хоста
  (`Intf/`, `Intf/Required/`, `Intf/Public/`, `Intf/Private/`, ≤4 уровня
  вверх); при нескольких совпадениях приоритет у ближайшего предка. Для
  хостов SQL/H — прежний набор кандидатов без изменений (регресс-нуль).
  H-fallback по basename не применяется к директивам с целью не `.h`.
- Ожидаемый эффект на корпусе FA: +20 843 директивы (~98.8% resolved,
  ~251 честный NULL — vendor-инклюды), 11 566 из 12 770 `.inc` (91%)
  получают обратную связь «кто инклюдит».
- Non-Goals: `= interface`-типы (5 676 файлов — отдельная итерация
  pas-парсера), H-макросы `indexAPIMacros` в `.h` (ценность ~4 файла),
  переразрешение dangling прошлых прогонов.

## Capabilities

### New Capabilities

(нет)

### Modified Capabilities

- `indexing/pas-dfm-parsing`: ADD требований — диспетчеризация `.inc`
  через PAS-пайплайн (сущности, счётчики, unit-less) и извлечение
  include-директив `{$I}`/`{$INCLUDE}` из PAS/INC в include-контур.
- `indexing/include-resolution`: MODIFIED требования «Пакетный резолв
  include-директив после обхода» — language-aware кандидаты (Intf-семантика
  для PAS/INC-хостов), приоритет ближайшего предка при нескольких
  совпадениях, ограничение H-fallback целями `.h`.

## Impact

- Код: `internal/indexer/indexer.go` (ветка `INC` в `processFileInTx`,
  `parsePASFile`: псевдо-юнит + запись includes до раннего выхода,
  `buildIncludePathCandidates`, `mergeScanStats`), `internal/parser/pas/
  pas_parser.go` (экстрактор `{$I}` до `directiveRe`, допуск unit-less),
  `internal/model/model.go` (поле `ScanStats.INCFiles`),
  `cmd/init.go` и `cmd/update.go` (строка «INC files: N» в сводке),
  `internal/indexer/indexer_postprocess_include.go` (приоритет
  кандидатов). `DBStats.INCFiles` (db_stats.go) и печать в `cmd/stats.go`
  уже существуют — не меняются.
- Тесты (сигнатура кандидатов становится level-aware):
  `indexer_include_pending_test.go`, `indexer_relations_helpers_test.go`
  (`TestBuildIncludePathCandidates`),
  `indexer_include_resolution_integration_test.go` (литералы
  `PendingIncludeRef`).
- Данные: новые строки `include_directives` и сущности PAS от `.inc`
  появляются только после полного перестроения
  (`codebase update --modified=false`); инкрементальный update обслуживает
  изменённые `.inc`/`.pas` автоматически. Схема БД не меняется, публичные
  контракты CLI/MCP не меняются.
- Регресс-контроль: SQL/H-директивы резолвятся прежним набором кандидатов —
  дифф `resolved_file_id` по корпусу до/после rebuild = 0 изменений;
  поведение SQL/H/TPR/SMF-пайплайнов не затрагивается.
- Опора: dry-run 2026-12-06 на локальном корпусе FA (206 559 файлов, БД
  run 55) — `Modifications/index-inc-pas-fragments.md` (актуализация
  2026-12-06), `Tests/Temp/inc-include-dryrun/report-final.txt`.
