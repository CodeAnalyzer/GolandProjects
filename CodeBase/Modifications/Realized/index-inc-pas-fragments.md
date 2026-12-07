# Индексация INC-фрагментов клиентской части и include-графа PAS

**СТАТУС: РЕАЛИЗОВАНО (2026-12-07)**, change `pas-inc-include-graph`
(архив: `openspec/changes/archive/2026-12-07-pas-inc-include-graph/`),
build 1746. Реализованы пункты 1 и 2 (диспетчеризация INC, извлечение
`{$I}`/`{$INCLUDE}`, Intf-резолв с приоритетом ближайшего предка); пункт 3
(H-макросы) не реализован — ожидаемая ценность ~4 файла. Фактические
результаты и отличия от прогноза — в разделе «Реализация» в конце
документа. Исходный текст предложения (эксплорация 2026-12-03, dry-run
2026-12-06) сохранён ниже как история. Зеркальная история для серверной
цепочки — `Modifications/Realized/index-h-file-sql-procedures.md`.

Актуализация 2026-12-06 (dry-run резолва, `Tests/Temp/inc-include-dryrun/`):
допущение пункта 2 «резолв уже реализован (same-dir)» опровергнуто — 27.5%
покрытия; вместо него — Intf-семантика 98.8% (см. пункт 2). Ценовой барьер
пункта 2 снят change'ом `2026-12-04-batch-include-resolution` (архив):
перезапись `saveIncludeDirective` на NULL-INSERT + пакетный резолв в
пост-обработке.

## Контекст: асимметрия клиентской и серверной цепочек

Diasoft 5NT: клиент — Delphi (`.pas` + инклюды `.inc`), сервер — SQL
(`.sql` + инклюды `.h`).

Серверная цепочка индексируется симметрично:

- `.sql` парсится; `#include` → `include_directives` с `resolved_file_id`
  (`internal/indexer/indexer_sql_pas.go:418`);
- `.h` парсится standalone двойным парсером: h-парсер (defines) +
  SQL-парсер по маркерам процедур (`internal/indexer/indexer.go:485`);
  собственные `#include` файла тоже пишутся (`indexer.go:690`);
- TPR/SMF также пишут include-директивы (`indexer.go:1118, 1358`).

Клиентская цепочка — нет:

- `.pas` парсится, но директивы `{$I ...}` / `{$INCLUDE ...}` не
  извлекаются — записей в `include_directives` от PAS-пайплайна нет;
- `.inc` не парсится вовсе: ветки `case "INC"` в `processFileInTx` нет
  (`internal/indexer/indexer.go:1708-1788`).

## Доказанная фактура (не подозрения)

| Факт | Как проверено |
|---|---|
| 12770/12770 `.inc` — files-строка есть, сущностей 0 во всех 36 таблицах с `file_id` | SQL-чек анти-джойнами по information_schema-списку таблиц |
| 13515 = scanned − indexed (run 55) = 12770 INC + 745 вне-DSA XML — INC составляет весь «неиндексируемый» массив помимо XML | сверка счётчиков прогона со списком языков |
| Счётчик `INCFiles` — призрак: поле есть (`internal/store/db.go:30`), читается в snapshot (`db_stats.go:119`), печатается (`cmd/stats.go:124`), не инкрементируется ничем и не участвует в `mergeScanStats` | grep по internal/ |
| Корпус `.inc`: 50 с `= class(`, 5676 с `= interface` (44%), 5777 с `procedure`/`function` (45%) — извлекаемая ценность значима | filesystem grep по FA (12770 файлов) |
| `classDeclRe` pas-парсера ловит только `= class\|object\|record`; `= interface`-типы не извлекаются (симметричный пробел и для `.pas`) | `internal/parser/pas/pas_parser.go:25` |
| AGENTS.md/README/`codebase.toml` обещают INC как формат индексации (`*.inc` в include_patterns) | документация проекта |
| `{$I}`-директивы: 20 843 — 20 385 от 5 356 хостов `.pas` (из 10 496) + 458 от 110 самих `.inc` (вложенные include); форм `(*$I*)`/кавычек/путей с `/`: 0/0/21; экзотических целей (`.iid/.int/.lrs/.pas`): 16 | dry-run 2026-12-06: rg + `Tests/Temp/inc-include-dryrun` |
| Размещение 12 725 `.inc`: `Intf/Required` 7 040, `Intf/Public` 3 559, `Intf/Private` 1 710, корень `Intf` 131, вне-Intf ~285 | гистограмма родительских каталогов rg |
| Кандидаты same-dir (`buildIncludePathCandidates`, SQL-мир) покрывают 27.5% `{$I}`-целей; Intf-семантика — 98.8% | dry-run точного батч-резолва против `files` (read-only) |

Содержимое крупнейших `.inc` — Pascal-фрагменты клиентской части
(`fa-*/Client/Intf/KERNEL.INC`, ~900KB: const/type-декларации).

## Предлагаемая доработка

### 1. Диспетчеризация INC через PAS-пайплайн (главная дельта)

- `case "INC"` в `processFileInTx` → парсинг контента PAS-парсером по
  образцу `parsePASFile`; `stats.INCFiles++`, `stats.FilesIndexed++`;
- проводка `INCFiles` в `mergeScanStats` (сегодня поле в слияние не входит);
- **дизайн-вопросы к проработке в change**: поведение PAS-парсера на
  unit-less фрагменте (`pas_parser.go:1474` — распознавание `unit`-строки;
  при отсутствии — пустой UnitName: пропуск `pas_units`, извлечение
  classes/methods/fields как есть); извлечение `= interface`-типов
  (расширение `classDeclRe`) или явный Non-Goal итерации 1 — 5676 файлов
  ждут этого решения.

### 2. Include-граф клиентской части

Извлечение директив:

- pas-парсер `{$...}` считает комментарием и вырезает
  (`stripInlinePasComments`, `pas_parser.go:371`; многострочность —
  1238-1266), поэтому извлечение — сырой скан контента до стриппинга:
  `(?i)\{\$(?:I|INCLUDE)\s+([^}]*)\}` по образцу SQL (`includeRe`,
  `sql_parser.go:48`) → `model.IncludeRef{IncludePath, LineNumber}` из
  парсера — симметрично серверной цепочке (альтернатива — прескан в
  индексере, паттерн `retcode.HasReturnCodes`).
- Писать через существующий `saveIncludeDirective` (`indexer.go:1944`):
  сигнатура прежняя; семантика после `batch-include-resolution` — INSERT
  `resolved_file_id = NULL` + `RETURNING id` + регистрация в
  `pendingIncludeRefs`, резолв пакетный в пост-обработке. Per-file
  SELECT-барьер снят, порядок «цель позже хоста» не важен.

Резолв целей — Intf-семантика (главная новая дизайн-задача, dry-run
2026-12-06):

- same-dir кандидаты SQL-мира покрывают только **27.5%** — Delphi include
  search path в Diasoft разрешается в **сестринские Intf-каталоги**
  каталогов-предков хоста (≤4 уровня вверх): `Intf/`, `Intf/Required/`,
  `Intf/Public/`, `Intf/Private/`. Покрытие: **98.8%** директив
  (20 592/20 843), хостов 99.4%, first-hit: Required 38.5% / same_dir
  27.5% / Public 22.5% / Private 9.0% / Intf-корень 1.5%;
- нужны language-aware кандидаты: для хостов `.pas`/`.inc` — same-dir +
  Intf-семейство, для SQL/H — прежний набор (`buildIncludePathCandidates`
  или отдельный builder; H-fallback `extension='h'` для `{$I}` непригоден);
- неоднозначность: 216 директив (1.0%) имеют несколько разных целей —
  базовые имена дублируются между продуктами (`IEP_AclGridExtension.inc`
  в 12+ продуктах). Нужен same-product приоритет (по образцу `branch_match`
  в `FindLatestSQLTableIDsByNames`) либо документированные MAX(id)-семантики
  v1 — решение за дизайном change;
- остаток 251 (1.2%) — vendor-инклюды сторонних компонентов
  (FastReport `frx.inc`, SynEdit) — честный NULL.

Эффект: `include_directives.resolved_file_id` начнёт связывать `.pas` →
`.inc` (плюс 458 вложенных `.inc` → `.inc`), симметрично `#include`
серверной цепочки; **11 566 из 12 770 `.inc` (91%)** получают обратную
связь «кто инклюдит» — перестают быть «тёмными» даже без собственного
контента.

### 3. H-макросы — переоценка и рекомендация

Исходная гипотеза «H-макросы как класс FN» корпусом **не подтвердилась**:
`__ADD_`-семейство — 5 `.h`-файлов; паттерны apimacro
(`API_EXEC`/`API_CREATE_PROC`/`API_INIT_EVENT`) — 4 `.h`-файла; 781
нулевой `.h` — в основном data-файлы (`OkvedCodes.h` — INSERT-дамп
классификатора, `FlatXMLData_*.h` — XML-данные) и fill-скрипты.

Рекомендация: ограничиться дешёвой симметрией — вызов `indexAPIMacros`
в `.h`-ветке двойного парсинга (по образцу `indexer_sql_pas.go:394`),
**без** расширения apimacro на `__ADD_`-семейство (нет target-сущности в
схеме, объём 5 файлов). Альтернатива — исключить пункт вовсе: ожидаемый
прирост ~4 файла инвокаций, ценность околонулевая. Решение оставить за
дизайном change.

## Затронутые файлы

- `internal/indexer/indexer.go` — ветка INC в `processFileInTx`;
  извлечение `{$I}` в `parsePASFile`; language-aware кандидаты в
  `buildIncludePathCandidates` (`indexer.go:1957`: Intf-семейство для
  PAS/INC-хостов); (опц.) `indexAPIMacros` в `parseHFile`
- `internal/parser/pas/pas_parser.go` — экстрактор `{$I}` по сырым строкам
  до стриппинга комментариев (`Includes` в результате); (опц.)
  interface-декларации; допуск unit-less фрагмента
- `internal/indexer/*_test.go` + fixtures — тесты диспетчеризации и include
- `internal/store/db_stats.go`, merge-функция stats — проводка `INCFiles`

## Миграция и совместимость

- Схема БД не меняется; новые сущности и новые `include_directives` от
  PAS-пайплайна появятся только после полного перестроения:
  `codebase update --modified=false` (pre-filter по mtime+size не
  перепарсит неизменённые `.inc` и `.pas`).
- Инкрементальный update обслуживает изменённые `.inc` автоматически.
- Публичные контракты CLI/MCP не меняются — появляется больше данных;
  stats-вывод получает осмысленный `INCFiles`.

## Тесты

- Диспетчеризация: `.inc` с class/method → `pas_classes`/`pas_methods` с
  `file_id` .inc-файла; `.inc` только с const → `FilesIndexed++`,
  сущностей 0, ошибок 0; unit-less фрагмент не ломает парсер.
- Include: `.pas` с `{$I KERNEL.INC}` → запись `include_directives` с
  `resolved_file_id` (same-dir резолв); хост `<dir>/Sub/x.pas` с
  `{$I a.inc}` при `<dir>/Intf/Required/a.inc` → резолв Intf-правилом;
  неразрешимый include → NULL, ошибки 0; .pas без include-директив —
  поведение не изменилось.
- Кандидаты: для PAS/INC-хостов — same-dir + Intf-семейство, для SQL/H —
  прежний набор (регресс-нуль: дифф resolved по корпусу до/после для
  SQL-директив — 0 изменений).
- Приоритет при нескольких целях: цель того же продукта выигрывает у
  чужеродной (фикстура с двумя продуктами, одинаковым basename).
- Счётчики: `INCFiles` инкрементируется и переживает merge воркеров;
  `scanned − indexed` после ребилда = 745 (только вне-DSA XML).

## Ожидаемый результат

| Метрика | Сейчас | После |
|---|---|---|
| `.inc` с сущностями | 0/12770 | methods/fields из ~5.8k файлов с proc/func; итог уточнится решением по interface-типам |
| `include_directives` от PAS-пайплайна | 0 | 20 843 директивы (dry-run): ~98.8% resolved, ~251 NULL (vendor) |
| «тёмные» `.inc` с обратной связью | 0 | 11 566 из 12 770 (91%) |
| `INCFiles` в stats | 0 (призрак) | 12770 |
| `scanned − indexed` (ребилд) | 13515 | 745 (только вне-DSA XML) |
| `api_macro_invocations` из `.h` | 0 | ~4 файла (пункт 3, опционально) |

## Реализация (2026-12-07, change `pas-inc-include-graph`)

Change: `openspec/changes/archive/2026-12-07-pas-inc-include-graph/`
(спеки `indexing/pas-dfm-parsing` +2 требования, `indexing/include-resolution`
MODIFIED). Отчёт приёмки: `Tests/Temp/pas-inc-include-graph-acceptance.md`;
лог полного ребилда: `Tests/codebase-update-20261207.md`.

### Что сделано

1. **Диспетчеризация INC** — ветка `case "INC"` в `processFileInTx`
   (`internal/indexer/indexer.go`), парсинг через `parsePASFile`;
   `ScanStats.INCFiles` + `mergeScanStats` + строка `INC files: N` в
   `cmd/init.go`/`cmd/update.go`. Unit-less фрагменты с сущностями получают
   **псевдо-юнит** в `pas_units` (UnitName = имя файла с расширением,
   LineStart 1) — вместо пропуска `pas_units`: весь контур unit_id-лукапов,
   symbols и orphan-cleanup работает без правок. INC без сущностей
   (только const) псевдо-юнита не создаёт.
2. **Извлечение `{$I}`/`{$INCLUDE}`** — регекс
   `(?i)\{\$(?:I|INCLUDE)\s+([^}]*)\}` в `internal/parser/pas/pas_parser.go`,
   экстрактор в главном цикле между гвардом `//`-комментариев и директив
   (чистая строка-директива иначе проглатывается `continue` до стриппинга);
   гард `insidePasStringLiteral` отсекает `Add('{$I dc.inc}')`. Запись через
   прежний `saveIncludeDirective` (NULL + pending), резолв пакетный.
3. **Language-aware кандидаты** — `buildIncludePathCandidates`:
   для хостов `.pas`/`.inc` same-dir + Intf-семейство 4 предков
   (`Intf`, `Intf/Required`, `Intf/Public`, `Intf/Private`), у кандидата
   появилось поле `Level`; для SQL/H — прежний набор (level 0).
   Выбор: минимальный уровень, при равенстве — max id (SQL вырождается в
   прежнее правило max-id). H-fallback отсечён для целей с расширением
   (не `.h`/без расширения) — `hFallbackEligible`.

### Факт против прогноза

| Метрика | Прогноз | Факт (build 1746) |
|---|---|---|
| `include_directives` PAS/INC | 20 843 | **20 752** (20 294 .pas + 458 .inc; 91 закомментированных отсеклись; −1 FP строкового литерала после правки ревью → ожидание 20 751) |
| Resolved PAS/INC | ~98.8% | **99.04%** (20 553; NULL 199 — vendor: dc.inc 82, frx.inc 44, *.iid 6, jvcl* 14) |
| `.inc` с сущностями | ~5.8k | 5 736 файлов с псевдо-юнитом: classes 369, methods 7 196, fields 2 651 |
| «тёмные» `.inc` с обратной связью | 11 566 | 11 477 distinct целей |
| `INCFiles` в stats | 12 770 | **12 770** |
| `scanned − indexed` | 745 | **746** (745 XML + 1 MD с сетевым таймаутом) |
| Регресс SQL-директив | 0 | **resolved→NULL = 0**; NULL→resolved 38 068 (перерезолв старого dangling); смена target 162 674 — все с тем же basename (артефакт max-id переназначения file id, pre-existing) |

Производительность: INC-файлы дешёвые — медиана parse 1.06 мс (Σ 2.58 с на
12 770 файлов); PAS медиана 139.8 мс. Полный ребилд FA: 3 ч 06 мин,
ошибок 1 (сетевой таймаут MD).

### Отличия от исходного предложения

- **unit-less**: не «пропуск pas_units», а псевдо-юнит (иначе сущности
  терялись при orphan-cleanup/лукапах по unit_id).
- **interface-типы** (`= interface`, 5 676 файлов): осознанный Non-Goal
  итерации — `classDeclRe` не расширялся.
- **same-product приоритет** для 216 неоднозначностей: заменён на
  приоритет ближайшего уровня (min level → max id) — все кандидаты
  строятся от предков самого хоста, межпродуктовых коллизий нет.
- **пункт 3 (H-макросы)**: не реализован, ценность ~4 файла.
- Счётчик `DBStats.INCFiles` (SQL-агрегат по files) не трогали; новый
  `ScanStats.INCFiles` — счётчик прогона.

### Открытые ветки

- **SMF**: 3 958 include-директив, resolved только 16.27% (644) — формат
  include в SMF отличается от PAS/SQL, нужен отдельный разбор.
- 199 vendor-NULL (сторонние компоненты вне путей индексации) — честные.
- INC только с константами/дефайнами в графе невидимы (нет сущностей).
