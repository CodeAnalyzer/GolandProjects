# Code Review: pas-inc-include-graph

Ревью **реализации** change `pas-inc-include-graph`. Дата: 2026-12-07.
Метод: анализ `git diff` по изменённым файлам, сверка с `proposal.md` /
`design.md` / `tasks.md` / дельта-спеками, прогон сборки и тестов, чтение
`Tests/Temp/pas-inc-include-graph-acceptance.md`.

Проверено:
- Код: `internal/indexer/indexer.go`, `indexer_sql_pas.go`,
  `indexer_postprocess_include.go`, `internal/parser/pas/pas_parser.go`,
  `internal/model/model.go`, `cmd/init.go`, `cmd/update.go`, `cmd/root.go`.
- Тесты (изменённые/новые): `indexer_relations_helpers_test.go`,
  `indexer_include_pending_test.go`,
  `indexer_include_resolution_integration_test.go`, `pas_parser_test.go`,
  `indexer_include_candidates_test.go`, `indexer_inc_pipeline_integration_test.go`.
- Приёмка: `Tests/Temp/pas-inc-include-graph-acceptance.md`.

Проверки окружения: `go build ./...` — OK; `go vet -tags integration
./internal/indexer/...` — OK; `go test ./internal/parser/pas/... ./internal/indexer/...`
— OK (не-integration). Полный `go test ./...`/`go vet ./...` не перезапускался
(приёмочный прогон уже выполнен пользователем).

## Итог

Реализация **соответствует** запланированным в change изменениям (задачи
1.1–4.4 закрыты кодом и тестами), логика резолва и псевдо-юнита корректна,
регресса по PAS/SQL-пайплайнам по коду и по приёмке **не выявлено**. Блокеров
нет. Перед коммитом/архивацией нужно устранить гигиенические правки (C1–C3):
в рабочем дереве остались включённое профилирование в `codebase.toml` и BOM в
`cmd/root.go`; файлы не прогнаны через `gofmt`.

## Соответствие change (трассировка задач → код)

| Задача | Реализация | Статус |
|---|---|---|
| 1.1 экстрактор `{$I}` | `includeDirectiveRe` + извлечение в цикле **после** гвардов блочных комментариев и `commentLineRe`, **до** `directiveRe` (`pas_parser.go:1263`); `ParseResult.Includes` (`:264`) | OK |
| 1.2 unit-less | `pasUnitWithNonEmptyName` + `hasPASEntities` (`indexer_sql_pas.go:1101,1116`) | OK |
| 1.3 тесты парсера | `pas_parser_test.go`: регистр, чистая директива, хвост, комментарии, edge-cases (`{$I+}`, `{$IOCHECKS}`, `(*$I*)`), unit-less | OK |
| 2.1 INC-ветка + псевдо-юнит + includes до выхода | `case "INC"` (`indexer.go:1794`); includes сразу после `ParseContent` (`indexer_sql_pas.go:849-853`); псевдо-юнит `UnitName=basename, LineStart=1` (`:856-870`) | OK |
| 2.2 `INCFiles` | `model.ScanStats.INCFiles`, `mergeScanStats`, `cmd/init.go`/`cmd/update.go` (строка «INC files: N»); тест слияния | OK |
| 2.3 инкрементальный update | интеграционный `TestINC_UpdateIncremental` (каскад старого поколения) | OK |
| 3.1 кандидаты | `buildIncludePathCandidates` возвращает `[]IncludePathCandidate` с `Level`; PAS/INC — same-dir + Intf ≤4, без bare; прочие — прежний набор level 0 (`indexer.go:1994-2040`) | OK |
| 3.2 приоритет | `latestIncludeTargetID`: min level, tie → max id (`indexer_postprocess_include.go:136`) | OK |
| 3.3 H-fallback-отсечка | `hFallbackEligible` в обоих циклах `resolveIncludeFallbacks` (`:123`) | OK |
| 3.4 интеграционный include-граф | `TestINC_Pipeline_DispatchAndPseudoUnit` | OK |
| 4.x приёмка | `pas-inc-include-graph-acceptance.md` (build 1746) | OK |

Ключевые решения change реализованы как задумано: псевдо-юнит закрывает
unit-less индекс (лукапы скоупятся `unit_id`, orphan-cleanup честный),
директивы пишутся до раннего выхода по юниту, экстрактор стоит до
`directiveRe`, level-aware резолв вырождается в прежний max-id для SQL.

## Находки

### C1. [Средняя, устранить до коммита] `codebase.toml`: включён per-file profiler и абсолютный путь

В рабочем дереве изменён `CodeBase/codebase.toml`:
`per_file_profile_enabled = false → true`, `per_file_profile_out =
"D:/GITHUB/GolandProjects/CodeBase/codebase_index_profiler.ndjson"`. Это
разовый артефакт приёмочного прогона, а не часть change (в `proposal.md`
Impact конфиг не заявлен). В таком виде профилирование включено по умолчанию
для всех будущих `init/update` (накладные расходы + запись в
машинно-специфичный путь). Рекомендация: вернуть `false`/`""` (или исключить
файл из коммита), при необходимости держать override через `--profile-out`.

### C2. [Низкая] `cmd/root.go`: в начало файла добавлен UTF-8 BOM

Дифф первой строки: `-package cmd` → `+﻿package cmd` (BOM). Go BOM на старте
компилятором допускается, но это непреднамеренная правка (вероятно, след
инструмента редактирования), из-за неё `gofmt -l` показывает файл. Снять BOM,
оставив корректный `buildNumber = "1746"` (bump ожидаем по процессу).

### C3. [Низкая] Код не прогнан через `gofmt`

`gofmt -l` помечает: `pas_parser.go` (выравнивание полей `Parser`, блок
`directiveRe/includeDirectiveRe/asmRe/endRe/beginRe`), `pas_parser_test.go`
(лишний отступ у `content :=` в `TestParseContent_IncludeDirectiveEdgeCases`),
`indexer_include_candidates_test.go` (выравнивание литерала `map`),
`indexer_relations_helpers_test.go`, `model.go`, `cmd/root.go` (BOM). Код
компилируется, но нарушает идиоматический стиль Go. Прогнать `gofmt -w` по
изменённым файлам.

### C4. [Низкая] `hasPASEntities` не учитывает `result.Tables`

`hasPASEntities` (`indexer_sql_pas.go:1116`) проверяет
Classes/Methods/Fields/SQLFragments, но не `result.Tables`. Если unit-less
`.inc` даст `Tables` без классов/методов/полей/фрагментов, функция вернёт
`false`, `parsePASFile` выйдет до `BatchInsertSQLTables` — таблицы потеряются,
псевдо-юнит не создастся. На практике таблицы в PAS идут вместе с
SQL-фрагментами, поэтому в корпусе не проявилось; для полноты стоит включить
`len(result.Tables) > 0` в предикат (либо явно зафиксировать инвариант
«таблицы без фрагментов не встречаются»).

### C5. [Низкая/инфо] Raw-скан ловит `{$I ...}` внутри строковых литералов

Экстрактор применяется к сырой строке без учёта строковых литералов
(`pas_parser.go:1263`), поэтому `s := '{$I foo.inc}';` даст ложную директиву.
В design оговорён только шум однострочных brace-комментариев; строковые
литералы не оговорены. Частота близка к нулю, но при желании можно
использовать `stripInlinePasComments`-подобную маску строк либо добавить
оговорку/тест. Не блокер.

### C6. [Инфо] Изменение поведения `.pas` с пустым unit-именем (malformed)

Раньше `parsePASFile` брал `result.Units[0]` (в т.ч. с пустым именем). Теперь
при отсутствии непустого имени создаётся псевдо-юнит (`<file>.pas`) или файл
пропускается. Это задумано для `.inc`, но затрагивает и `.pas` без
unit-декларации. Приёмка показывает `Units = 11 023 (.pas, ровно по одному) +
5 736 псевдо-юнитов`, пустых имён 0 — в корпусе регресса нет.

### C7. [Инфо, принято] Отклонение приёмки от буквы «diff = 0»

Multiset-дифф SQL/H/TPR/SMF-директив не нулевой: `resolved → NULL = 0`
(регрессов нет), `NULL → resolved = 38 068` (перерезолв накопленных
dangling-директив после полного rebuild), `смена target = 162 674` — все с тем
же basename, старый target существует в новой БД. Это следствие
переназначения `file id` при полном rebuild и правила max-id — pre-existing
поведение (зафиксировано в приёмке `batch-include-resolution`). Принято как
не-регресс; стоит явно записать эту оговорку в описание архивации, чтобы
критерий «diff = 0» не читался буквально.

## Анализ регресса (по коду)

- **SQL/H-ветка кандидатов не изменена**: `buildIncludePathCandidates`
  оставляет bare/same-dir/`<parent>/Include`, все `level=0`;
  `latestIncludeTargetID` при равных уровнях выбирает max id — прежнее
  поведение (`indexer_postprocess_include.go:136-155`). Тест `TestLatestIncludeTargetID`
  подтверждает вырождение.
- **H-fallback-отсечка** применяется ко всем неразрешённым, но по построению
  no-op для `.inc` (basename с расширением не совпадает с H-целью) и не
  затрагивает `.h`/безрасширительные цели; `TestHFallbackEligible` покрывает
  регистр/backslash/`""`. Приёмка: 0 PAS-директив ушли в H-fallback.
- **TPR/SMF/H-хосты** идут по default-ветке кандидатов (расширение источника
  не `.pas/.inc`) — изменения их не касаются.
- **PAS с реальным unit** — прежний путь (`pasUnitWithNonEmptyName` вернёт
  реальный юнит), псевдо-юнит не синтезируется; приёмка: `.pas` — ровно по
  одному юниту, пустых нет.
- **Инкрементальный update** — каскад по `file_id` удаляет старое поколение
  сущностей и директив (`include_directives.file_id ... ON DELETE CASCADE`),
  затем пишется новое; покрыто интеграционным тестом.
- Счётчики: `INCFiles` инкрементится в ветке `INC`, суммируется
  `mergeScanStats`, печатается в `cmd/init.go`/`cmd/update.go`; приёмка
  `INC files: 12770`.

## Что сделано хорошо

- Точка экстракции ровно там, где требовал ревью артефактов: после гвардов
  блочных комментариев/`commentLineRe`, до `directiveRe` — чистые
  строки-директивы больше не теряются.
- Запись `result.Includes` вынесена **до** раннего выхода по юниту — unit-less
  `.inc` пишут вложенные `{$I}` (приёмка: 458 директив из 110 `.inc`-хостов).
- Псевдо-юнит (`UnitName=basename, LineStart=1`) закрывает исходный блокер
  F1: сущности скоупятся `unit_id`, symbols и связи работают, orphan-cleanup
  инвариант сохранён; отдельно обработан `interface`/`uses`-фрагмент с пустым
  парсерным именем.
- Level-aware резолв минимальный по объёму и детерминированный; покрыт
  юнит-тестом и интеграционным `TestIncludeResolution_LevelPriority`.
- Тесты содержательные: псевдо-юнит, пропуск пустого имени, const-only,
  unit-less include, H-fallback-отсечка, приоритеты уровней, инкрементальный
  update.

## Действия

1. **C1:** вернуть `per_file_profile_enabled = false` и пустой
   `per_file_profile_out` (не включать профилирование по умолчанию).
2. **C2:** убрать BOM в `cmd/root.go`, сохранить `buildNumber = "1746"`.
3. **C3:** `gofmt -w` по изменённым Go-файлам (`pas_parser.go`,
   `pas_parser_test.go`, `indexer_include_candidates_test.go`,
   `indexer_relations_helpers_test.go`, `model.go`, `cmd/root.go`).
4. **C4/C5** (не блокеры): по желанию — учесть `result.Tables` в
   `hasPASEntities` и/или добавить оговорку про строковые литералы.
5. **C7:** зафиксировать оговорку про `162 674` смены target в описании
   архивации.

Блокеров нет: after C1–C3 change готов к шагу 5.3 (обработка ревью) и
архивации.

## Резолюции (2026-12-07, шаг 5.3)

### C1 — принято, исправлено
`codebase.toml`: `per_file_profile_enabled = false`, `per_file_profile_out = ""`.
Профилирование приёмочного прогона — разовый артефакт, по умолчанию выключено;
override остаётся через `--profile-out`.

### C2 — принято, исправлено
BOM (EF BB BF) снят с `cmd/root.go`; `buildNumber = "1746"` сохранён.

### C3 — принято, исправлено
`gofmt -w` по изменённым файлам: `pas_parser.go`, `pas_parser_test.go`,
`indexer_include_candidates_test.go`, `indexer_relations_helpers_test.go`,
`indexer_sql_pas.go`, `model.go`, `cmd/root.go`. `gofmt -l internal cmd` по
этим файлам чист. Остальные файлы из вывода `gofmt -l` (`dsinfosvc`,
`encoding`, `fswalk`, `query`, `review`, `rti`, `trc`) — pre-existing
отступления форматирования вне скоупа change, не тронуты.

### C4 — принято, исправлено
`hasPASEntities` учитывает `len(result.Tables) > 0` (таблицы вставляются после
создания юнита — без предиката unit-less `.inc` с таблицами без фрагментов
потерял бы их). Добавлен `TestHasPASEntities` (6 кейсов, включая «только
таблицы»).

### C5 — принято, исправлено
Добавлен гард `insidePasStringLiteral` (чётность апострофов до позиции матча;
строки Pascal не переносятся, поэтому построчный подсчёт достаточен) +
`TestParseContent_IncludeDirectiveInsideStringLiteralNotExtracted`. Проверка по
корпусу: ровно **1** реальный кейс — `fa-administrator/Components/Dream/import.pas:2284`
(`Add('{$I dc.inc}');`, генератор кода Dream) — устраняется. Случаи «код +
inline-`// {$I}`»: 0 на корпусе (80 строк вида `//{$I ...}` в начале строки уже
отсекаются гвардом `commentLineRe`), отдельный гард не требуется.
**Следствие для приёмки:** при следующем полном rebuild ожидается 20 751
PAS/INC-директива (минус один FP), а не 20 752; на число resolved/NULL не
влияет.

### C6 — принято как инфо, действий не требуется
Изменение поведения `.pas` с пустым unit-именем — сознательная часть решения
D1 (псевдо-юнит и для malformed `.pas`, иначе сущности теряются). Приёмка:
11 023 юнитов на 11 023 `.pas`, пустых имён 0 — регресса нет.

### C7 — принято
Оговорка про 162 674 смены target (дубликаты того же basename, порядко-
зависимый max-id при переназначении file id — pre-existing) зафиксирована в
`Tests/Temp/pas-inc-include-graph-acceptance.md` §4 и будет перенесена в
описание архивации.

### Проверки после правок
`go test ./internal/parser/pas/... ./internal/indexer/...` — ok;
`go test -tags integration ./internal/indexer -run 'TestINC|TestInclude'` — ok;
`go vet ./internal/parser/... ./internal/indexer/... ./cmd/... ./internal/model/...`
— чисто. Бинарь в корне (`build 1746`) собран до этих правок: финальная
пересборка и, при желании, контрольный rebuild с ожиданием 20 751 директивы —
за пользователем.
