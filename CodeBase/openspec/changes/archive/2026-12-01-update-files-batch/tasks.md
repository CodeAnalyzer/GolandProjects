## 1. Общий ридер списков путей

- [x] 1.1 Создать пакет `internal/filelist`: перенести `ReadReviewFileList` из `internal/reviewsvc/batch.go` (UTF-8, BOM, `#`-комментарии, парные кавычки, дедуп по lowercase+ToSlash); `reviewsvc` делегирует общему ридеру, сигнатура поведения не меняется. Проверка: `go build ./... && go test ./internal/reviewsvc/...`
- [x] 1.2 Юнит-тесты `internal/filelist`: BOM, комментарии, кавычки, дедуп в разном регистре/сепараторах, пустой список, несуществующий файл. Проверка: `go test ./internal/filelist/...`

## 2. fswalk: identity/scope в Walker

- [x] 2.1 `NewWalker(walkRoot, relRoot, include, exclude)` — эмитируемый `RelPath` вычисляется от `relRoot`, фильтрация include/exclude — по walk-relative (сохранение якорных паттернов `exe/*` при `-p`); обновить вызовы init/rebuild (единый корень) и все тестовые вызовы `NewWalker` в `fswalk_test.go` (16 мест, сигнатура 3 → 4 аргумента). Проверка: `go build ./... && go test ./internal/fswalk/...`
- [x] 2.2 Юнит-тест rel_path: walkRoot = подкаталог, relRoot = корень конфигурации → `RelPath` относителен relRoot; полный режим → без изменений. Проверка: `go test ./internal/fswalk/ -run TestRelPath`
- [x] 2.3 Юнит-тест фильтрации при `-p`-базе: якорный `exe/*` и неякорный `*/backup/*` при walkRoot = подкаталог — семантика исключений сохранена. Проверка: `go test ./internal/fswalk/ -run TestExcludeScope`

## 3. fswalk: канонизация списка и ListSource

- [x] 3.1 Реализовать `canonicalizeList(paths, identityRoot)` в fswalk (экспорт для runner): резолв относительных записей от identityRoot, `Abs`+`Clean`, канонизация регистра per-component ReadDir, заякоренная на identityRoot (префикс identityRoot — дословно в регистре конфигурации, компоненты ниже — по фактическому регистру диска), несуществующий хвост сохраняется как записан (существование проверяется в ListSource, не здесь), `ToSlash`; дедуп по каноническому ключу (lowercase+ToSlash, порядок первого вхождения) после канонизации; per-file ошибка — только путь вне корня (регистронезависимо), не блокирует остальные. Проверка: `go test ./internal/fswalk/ -run TestCanonicalizeList`
- [x] 3.2 Выделить общий хелпер чтения+хеша+детекции кодировки (worker-логика Walker) для переиспользования обоими источниками. Проверка: `go build ./...`, тест идентичности `FileInfo` для одного файла через Walker и ListSource
- [x] 3.3 Реализовать `ListSource{relRoot, paths, include, exclude}` (пути — уже канонизированные из 3.1): `SetPreFilter` (маркер `Hash=""` без чтения при совпадении mtime+size), порядок проверок «расширение → существование → чтение» (несуществующий путь неподдерживаемого расширения — skip без ошибки; поддерживаемого — per-file ошибка stat), stat-fail → per-file ошибка; эмит `FileInfo` в `filesCh` той же формы, фильтрация по identity-relative rel_path. Проверка: `go test ./internal/fswalk/ -run TestListSource`
- [x] 3.4 Юнит-тесты: регистронесовпадающий путь → канонический `path`; root_path в конфиге другим регистром, чем на диске → канонизированный путь совпадает с `path`, который записал бы Walker (префикс identityRoot дословно); несуществующий путь поддерживаемого расширения → ошибка; несуществующий путь неподдерживаемого расширения → skip без ошибки; путь вне relRoot → ошибка; относительная + абсолютная запись одного файла → один канонический путь (дедуп после канонизации); повторный прогон того же списка — стабильные ключи; pre-filter skip. Проверка: `go test ./internal/fswalk/ -run TestListSource`

## 4. Store: точечный lookup и нормализация rel_path

- [x] 4.1 `GetLatestFilesByPaths(ctx, paths)` — `SELECT DISTINCT ON (path) ... WHERE path = ANY($1)` (пути `ToSlash`-нормализованы, `pq.Array`) `ORDER BY path, id DESC`. Проверка: интеграционный тест `internal/store` (несколько путей, последнее поколение, пустой список)
- [x] 4.2 План-тест sargable: `EXPLAIN` запроса `path = ANY(...)` использует `idx_files_path` (по образцу существующих план-тестов `db_files_path_predicates_integration_test.go`). Проверка: `go test ./internal/store/ -run TestGetLatestFilesByPaths`
- [x] 4.3 `BackfillRelPaths(ctx, rootLike | paths)` — один UPDATE: `rel_path = substr(path, ...)`, фильтр `IS DISTINCT FROM`, скоуп по режиму (LIKE-префикс / `= ANY`). Проверка: интеграционный тест — порченая строка без переиндексации получает канонический rel_path; повторный вызов — no-op

## 5. Runner: прокидывание скоупа через update-пайплайн

- [x] 5.1 Ввести тип скоупа (full / dir / files) и новую точку входа `UpdateScoped(...)` (или расширение `UpdateCtxStartedAt`): `CreateScanRun` и `discoverGitSources` — по `cfg.RootPath` во всех режимах; выбор источника перечисления (Walker full / Walker dir с relRoot / ListSource); контракт источника — `FileSource` (`WalkParallelCtx` + `SetPreFilter`). Проверка: `go build ./...`
- [x] 5.2 Загрузка предыдущего состояния по скоупу: full/dir — `GetLatestFilesByRootPath` (dir — с префиксом каталога, как сегодня); list — `canonicalizeList` ДО lookup, затем `BackfillRelPaths` (скоуп `= ANY` канонизированных путей), затем `GetLatestFilesByPaths` + fingerprint-карта перечисленных путей для `SetPreFilter`. Проверка: `go test ./internal/indexer/...`
- [x] 5.3 `removedPaths` по скоупу: full/dir — как сегодня; list — ветка удаления не выполняется вовсе (`removedPaths = ∅`, `DeleteFilesByPaths` не вызывается); safety-net дублей поколений в list-режиме пропускается; `BackfillRelPaths` — отдельная фаза, не привязанная к safety-net: full/dir — после discovery-backfill до загрузки предыдущего состояния, list — между `canonicalizeList` и lookup (5.2). Проверка: интеграционный тест list-режима — «путь в списке + запись в индексе + файла нет → строка жива», удалённых файлов нет, `FilesDeleted = 0`
- [x] 5.4 Интеграционные тесты фикса `-p` (`-p` внутрь каталога-чекаута, изменённый файл): новое поколение с rel_path от cfg.RootPath, `ds_product_id` = канонический продукт, `ds_product_branch_id` ≠ NULL, псевдопродукт не создан. Проверка: `go test ./internal/indexer/ -run TestUpdatePathScope`
- [x] 5.5 Интеграционный тест самолечения: строка с псевдоатрибуцией и/или порченым `rel_path` (неизменённый файл) → scoped-прогон с discovery по корню → привязка и rel_path восстановлены без переиндексации. Проверка: `go test ./internal/indexer/ -run TestBackfillHeal`
- [x] 5.6 Интеграционные тесты list-режима: новые файлы индексируются с корректной привязкой; неизменённый — пропущен; изменённый — новое поколение со сменой старого; несуществующий путь — ошибка без удаления; новый файл, записанный в списке относительной и абсолютной записью, — одна строка `files` (дедуп после канонизации); повторный прогон списка с другим регистром путей — дубликатов поколений нет; общий хэппи-путь `--files` (по образцу `pipeline_integration_test.go`). Проверка: `go test ./internal/indexer/ -run TestUpdateFiles`

## 6. CLI: флаги, валидация, баннер

- [x] 6.1 `cmd/update.go`: флаг `--files`, чтение списка через `internal/filelist`, валидация до баннера и `NewDB`: `--files` × `-p` — ошибка; `--files` × `--modified=false` — ошибка; пустой список — ошибка; `-p` вне `cfg.RootPath` (после `Abs`+`Clean` обеих сторон; сравнение регистронезависимо — по компонентам с границей разделителя, не регистрозависимый `HasPrefix`) — ошибка; `-p == cfg.RootPath` (регистронезависимо) — полный скоуп, каталог `-p` канонизируется заякоренно от `cfg.RootPath` (3.1); относительный `-p`/`root_path` — `Abs`+`Clean`. Проверка: юнит-тесты флагов в `cmd/` (в т.ч. баннер не печатается до валидации; `-p` другим регистром внутри корня — не ошибка)
- [x] 6.2 Баннер прогона: строка `walkScope=full|dir:<path>|files:<list>` рядом с `rootPath=`; сводка не меняется. Проверка: ручной прогон на тестовом корне
- [x] 6.3 `cmd/review.go` / `reviewsvc`: использование общего ридера (поведение review не меняется). Проверка: `go test ./cmd/... ./internal/reviewsvc/...`

## 7. Верификация на реальном корпусе (FA)

- [x] 7.1 Бамп в `cmd/root.go`: version `0.9.5` → `0.9.6` (несколько ключевых изменений в коде), buildNumber `1733` → `1738`; сборка `go build`. Проверка: номер версии и сборки в выводе бинарника
- [x] 7.2 Контрольный цикл: 2–3 новых SQL/H-файла в чекауте → `codebase update --files list.txt` → `codebase review --files list.txt`: гейт пройден, findings по новым файлам, атрибуция продукт/ветка в БД корректна. Проверка: вывод команд + SELECT сверки `files` JOIN `ds_products_branch`
- [x] 7.3 `-p`-прогон в каталог чекаута с изменённым файлом (в т.ч. с `-p`, набранным другим регистром root_path — `files.path` без дублей поколений по регистру): rel_path/привязка/scan_run.root_path соответствуют дельтам; показатели полного прогона до/после (`files`, сущности) без деградации. Проверка: дифф агрегатов прогонов
- [x] 7.4 Повторный `--files`-прогон того же списка (в т.ч. с путями, набранными другим регистром): `FilesAdded = 0`, `FilesUpdated = 0`, дубликатов поколений нет (`GROUP BY path HAVING COUNT(*) > 1` пусто). Проверка: SQL-сверка
- [x] 7.5 `--modified=false -p ...` и `--modified=false --files ...` — ошибки валидации до сброса таблиц, индекс нетронут. Проверка: вывод команд + целостность индекса
