# Code review реализации change `update-files-batch`

- Дата: 2026-12-01
- Объект: рабочее дерево `CodeBase` (tracked diff + новые файлы change)
- Change: `openspec/changes/update-files-batch/`
- Режим: ревью после реализации; код в рамках ревью не менялся

## Вердикт

Реализация в целом соответствует change: identity-корень и walk-скоуп разведены, `--files`/`-p`/full работают через единый пайплайн, добавлены `CanonicalizeList`, `ListSource`, `GetLatestFilesByPaths`, `BackfillRelPaths*`, CLI-валидация до баннера и общий ридер списков. Полный/init-пайплайн и review не деградировали; DDL не менялся.

Проверки проходят: `go build ./...`, `go vet` по затронутым пакетам, `go test ./...`, интеграционные тесты `TestUpdatePathScope`, `TestUpdatePathScope_BackfillHeal`, `TestUpdateFiles`, `TestGetLatestFilesByPaths`, `TestBackfillRelPaths`, `openspec validate update-files-batch --strict` — valid.

Блокирующих регрессий нет. Есть одно **Medium**-замечание C1: `ListSource` проверяет расширение по глобальному списку, а не по include-паттернам прогона, и делает `stat` до include/exclude-фильтров. Для суженного `include_patterns` (и для `.t01` в текущем FA-конфиге) несуществующий путь даёт per-file stat-ошибку вместо skip без ошибки, что расходится с дельтой/design/tasks. C2 — Low (дублирование списка расширений). Остальное — ограничения/покрытие тестами.

## 1. Соответствие tasks

| Задача | Статус | Комментарий |
|---|---|---|
| 1.1–1.2 Общий ридер `internal/filelist` | выполнено | `filelist.ReadFileList` — перенос поведения `ReadReviewFileList`; `reviewsvc` делегирует; unit-тесты BOM/комментариев/кавычек/дедупа/пустого/отсутствующего файла |
| 2.1–2.3 `Walker` с `walkRoot`/`relRoot` | выполнено | сигнатура 4 аргумента; все 16 тестовых вызовов обновлены; фильтрация walk-relative, `RelPath` identity-relative; тесты `TestRelPathRelativeToRelRoot`, `TestExcludeScopeAnchoredPatternsAtDirScope` |
| 3.1 `CanonicalizeList` | выполнено | относительные от `identityRoot`, `Abs`/`Clean`, заякоренная канонизация, несуществующий хвост, дедуп; тесты `TestCanonicalizeList*` |
| 3.2 Общий worker-хелпер | выполнено | `buildFileInfo`/`buildPreFilteredFileInfo` используются `Walker` и `ListSource`; тест идентичности `FileInfo` |
| 3.3–3.4 `ListSource` | **частично** | основной сценарий работает, но проверка расширения не использует include-паттерны прогона и выполняется до `stat` не полностью — C1 |
| 4.1–4.3 Store lookup/backfill | выполнено | `GetLatestFilesByPaths` (sargable plan-тест), `BackfillRelPathsByRoot`/`ByPaths` (идемпотентность, scoped) |
| 5.1–5.6 Runner scope | выполнено | `WalkScope`, `UpdateScopedStartedAt`, discovery/scan_run по identity, удаление только full/dir, backfill-порядок; интеграционные тесты list/dir |
| 6.1–6.3 CLI и баннер | выполнено | `--files`, конфликты флагов, пустой список, `-p` вне корня/равен корню, `Abs`/`Clean`, `walkScope` в баннере; unit-тесты |
| 7.1 Версия/сборка | выполнено | `0.9.6`, build `1738` |
| 7.2–7.5 Проверка на FA | в рамках ревью не выполнялась | интеграционные тесты на временной БД проходят; реальный прогон FA этим ревью не подтверждён |

## 2. Замечания

### C1 (Medium). `ListSource` нарушает приоритет «include-паттерны → существование»

- Место: `internal/fswalk/listsource.go:198-236` (проверка `isSupportedExt` → `os.Stat` → `isExcluded`/`isIncluded`), `internal/fswalk/listsource.go:303-311` (`isSupportedExt`).
- Ожидание: дельта `specs/indexing/file-walking/spec.md:70`, design `design.md:77`, task `tasks.md:16` (3.3) — проверка расширения ведётся по **include-паттернам прогона** и предшествует существованию: несуществующий путь неподдерживаемого расширения пропускается без ошибки, поддерживаемого — per-file ошибка `stat`.
- Факт: `ListSource` использует жёстко зашитый `isSupportedExt` (глобальный список `GetSupportedExtensions`), а `isExcluded`/`isIncluded` применяет уже **после** `os.Stat`. Поэтому путь с расширением, поддерживаемым индексером, но отсутствующим в `include_patterns` прогона, при отсутствии файла даёт ошибку `failed to stat`, а не skip.
- Воспроизведение: `NewListSource(root, []string{root + "/Missing.h"}, []string{"*.sql"}, nil)` → канал ошибок содержит `failed to stat ... Missing.h`. Ожидалось: `.h` вне `*.sql` — skip без ошибки.
- Актуальность для FA: в текущем `codebase.toml` `include_patterns` не содержит `*.t01`, хотя `GetSupportedExtensions` его содержит; удалённый `.t01` в `--files` даст такую же ошибку. При сужении `include_patterns` (например, только `*.sql`) аналогично ведут себя `.h`, `.pas` и т.д.
- Дополнительно: `os.Stat` выполняется до `isExcluded`/`isIncluded`, поэтому отсутствующий путь, исключённый `exclude_patterns`, тоже даёт ошибку.
- Рекомендация: вычислять допустимый набор расширений из фактических `includePatterns` прогона (fallback — `GetSupportedExtensions`), а `relPath` + `isExcluded`/`isIncluded` проверять **до** `os.Stat`. Для несуществующего пути вне include-паттернов — `continue` без ошибки; для входящего в include — `stat`-ошибка. Добавить тест: `include_patterns=["*.sql"]`, отсутствующий `.h` → 0 ошибок; отсутствующий `.sql` → 1 stat-ошибка; отсутствующий `.sql` под `exclude_patterns` → 0 ошибок (если exclude должен применяться до stat).

### C2 (Low). `isSupportedExt` дублирует `GetSupportedExtensions`

- Место: `internal/fswalk/listsource.go:303-311`; `internal/fswalk/fswalk.go:513-516`.
- Суть: ручной `switch` повторяет глобальный список расширений. При добавлении нового расширения в `GetSupportedExtensions` `ListSource` молча продолжит его пропускать; тест `TestGetSupportedExtensions` это не поймает.
- Рекомендация: убрать дублирование — использовать `GetSupportedExtensions`/набор из include-паттернов (см. C1).

## 3. Регрессии и проверка

- **Full/init**: `runInitPipeline` и `UpdateCtxStartedAt` используют `NewWalker(root, root, ...)`; поведение full/init не изменилось (кроме нормализации `identityRoot` через `filepath.Abs` в `cmd/update.go` и нового `BackfillRelPathsByRoot`). `go test ./...` — все пакеты проходят.
- **`-p`**: `TestUpdatePathScope` и `TestUpdatePathScope_BackfillHeal` проходят: `rel_path` от identity-корня, discovery по корню, `scan_runs.root_path` = конфигурационный корень, псевдопродукт не создаётся, старая строка лечится без нового поколения.
- **`--files`**: `TestUpdateFiles` проходит: относительные/абсолютные пути, new/modified, отсутствующий путь не удаляется, путь вне корня — per-file ошибка, повторный прогон другим регистром не плодит поколения, pre-filter работает.
- **Store**: `TestGetLatestFilesByPaths`, `TestGetLatestFilesByPaths_PlanUsesIdx`, `TestBackfillRelPaths` проходят; `path = ANY(...)` использует `idx_files_path` при `enable_seqscan=off`.
- **Review/MCP**: `reviewsvc.ReadReviewFileList` делегирует `filelist`; сигнатура и поведение сохранены; `cmd/review.go` и MCP используют тот же ридер. Тесты `reviewsvc` проходят.
- **DDL**: изменений `db_schema.go` нет, `CurrentSchemaVersion` не бампался; новые методы — только SQL.
- **Сборка/версия**: `go build ./...` успешно; `cmd/root.go` — `0.9.6`/`1738`.

## 4. Покрытие тестами: пробелы

1. Нет теста C1: отсутствующий путь с расширением, поддерживаемым индексером, но отсутствующим в `include_patterns` (`.h` при `*.sql`), и отсутствующий путь под `exclude_patterns`.
2. Task 5.6 требует интеграционный тест «новый файл, записанный относительной и абсолютной записью → одна строка `files`»; `TestCanonicalizeList` проверяет дедуп, но end-to-end сценарий в `TestUpdateFiles` не воспроизведён.
3. Нет теста согласованности относительного `root_path`: `init` (`cmd/init.go:90`) не абсолютизирует корень, `update` (`cmd/update.go:48`) — абсолютизирует. При относительном `root_path` возможны разные `files.path` и дубли при первом update после init; на FA `root_path` абсолютный, поэтому это ограничение, а не blocking-регресс.
4. Реальный прогон на FA (7.2–7.5) в этом ревью не выполнялся; выводы по интеграционным тестам на временной БД.

## 5. Примечания к артефактам (вне кода)

- N6 из v3 не отражён: `design.md:34` по-прежнему называет `filepath.Rel` регистрозависимым, тогда как на Windows он использует `strings.EqualFold` (проверено по исходникам Go). Ручная проверка в коде корректна; это ошибка обоснования в design.
- N7 из v3 не отражён: `design.md:139` (Migration Plan) обещает лечение исторических `-p`-строк в целом, но строки с другим регистром компонент `files.path` (старый `-p`, набранный в другом регистре) не попадают в точные `LIKE`/`= ANY`-скоупы. На текущем корпусе FA расхождение по префиксу корня — 0 строк; для других развёртываний остаётся остаток, который стоит зафиксировать в Risks/Non-Goals.
- `tasks.md` не отмечен чекбоксами; для архивации потребуется актуализировать статусы.

## 6. Итог

Change реализован по плану; архитектурно решение (identity/scope, pre-step канонизации, точечный lookup, отдельный `BackfillRelPaths`, общий ридер) выдержано. Регрессий в full/init/review/store не выявлено. Перед архивацией рекомендуется закрыть C1 (и заодно C2), добавить тест из п. 4.1 и, при необходимости, зафиксировать ограничение относительного `root_path` и остаток N7. После C1 изменение можно принимать.
