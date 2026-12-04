## 1. Схема БД

- [x] 1.1 Добавить в `InitSchema` (`internal/store/db_schema.go`) индексы `idx_files_lower_path ON files (LOWER(path))` и `idx_files_lower_rel_path ON files (LOWER(rel_path))`, bump `CurrentSchemaVersion`; проверить интеграционным тестом, что `InitSchema` на пустой БД создаёт оба индекса.
- [x] 1.2 Проверить миграцию: на БД предыдущей версии схемы `update` создаёт индексы, read-only команды до этого требуют обновления схемы; тест `EXPLAIN` при `enable_seqscan = off` подтверждает индексный план production-формы (ветка `LOWER(path)` → `idx_files_lower_path`, ветка `LOWER(rel_path)` → `idx_files_lower_rel_path`; образец — `db_files_path_predicates_integration_test.go`).

## 2. Store: пакетные методы резолва

- [x] 2.1 Реализовать `FindLatestFileIDsByLowerPaths(ctx, paths)` — нормализация входа (`lower` + `\`→`/` + `TrimSpace`, как в текущем методе), уникализация, чанки, `MAX(id) GROUP BY` по `LOWER(path)`/`LOWER(rel_path)` со слиянием дубликатов ключей из двух веток `UNION ALL` по max; интеграционный тест: дубли поколений → максимальный id; нормализованный путь совпал по обеим веткам → максимальный id; отсутствующие пути → нет в мапе.
- [x] 2.2 Реализовать `FindLatestHFileIDsByLowerBaseNames(ctx, names)` — нормализация basename как в `FindLatestHFileIDByNameLike`, `LIKE ANY` по `LOWER(path)`/`LOWER(rel_path)` с фильтром `LOWER(extension) = 'h'`, группировка `GROUP BY LOWER(substring(path from '[^/]+$'))` + `MAX(id)`; интеграционный тест: несколько H-файлов с одинаковым basename → максимальный id; два basename в одном запросе → каждый свой max id.
- [x] 2.3 Реализовать `UpdateIncludeDirectiveResolutions(ctx, pairs)` — пакетный `UPDATE ... FROM (VALUES ...)` по id, чанки; интеграционный тест: обновление существующих строк, id несуществующей строки не вызывает ошибку (0 rows).

## 3. Indexer: отложенный резолв

- [x] 3.1 Добавить `pendingIncludeRefs` в `indexerSharedState` (элемент: id директивы, include-путь, кандидаты в поисковой нормализации `lower` + `\`→`/` + `TrimSpace`) с add/snapshot под `pendingMu`; unit-тест конкурентного добавления и снапшота.
- [x] 3.2 Переписать `saveIncludeDirective`: только `INSERT ... (resolved_file_id = NULL) RETURNING id` через `QueryRowContext(...).Scan(&id)` + регистрация в pending, удалить оба SELECT-резолва; интеграционный тест подтверждает запись директивы с NULL до постобработки и отсутствие строки при откате транзакции файла.
- [x] 3.3 Реализовать `postProcessIncludeDirectives` (точный batch-резолв → H-fallback → batch UPDATE) и вызвать его первым в `runPostProcessingParallel`; no-op при пустом pending; выбор max id по всем кандидатам одной директивы; интеграционные тесты на мини-корпусе: заполнение `resolved_file_id`, два кандидата → разные файлы → max id, смешанный регистр include-пути (`Common.INC` → `common.inc`).
- [x] 3.4 Удалить ставшие мёртвыми `FindLatestFileIDByPaths` и `FindLatestHFileIDByNameLike`; проверить `go build ./...`, `go vet ./...` и отсутствие вызовов (grep).

## 4. Поведенческие тесты

- [x] 4.1 Порядконезависимость: источник обработан и вставлен раньше цели — директива резолвится после постобработки; смешанный регистр include-пути резолвится независимо от порядка обработки; тест.
- [x] 4.2 H-fallback по basename и отсутствующая цель (`resolved_file_id = NULL` при сохранённой директиве); тест.
- [x] 4.3 Отказы: ошибка пакетного резолва не прерывает прогон (учтена в ошибках, директивы NULL); отмена до постобработки сохраняет записанные директивы; тесты.
- [x] 4.4 Инкрементальная идемпотентность: повторный `update` без изменений не создаёт директив и не выполняет batch-резолв; изменённый файл получает новые директивы и новый резолв; тесты.
- [x] 4.5 `go build ./...`, `go vet ./...`, `go test ./...` — без регрессий.

## 5. Приёмка на живом корпусе

- [x] 5.1 Сохранить текущий бинарь как baseline, bump `buildNumber` в `cmd/root.go` с `"1740"` до `"1743"` (несколько существенных изменений), собрать новый; артефакты — в `Tests/Temp/`.
- [x] 5.2 Снять baseline `include_directives` на подкаталоге fa-cards (UPDATE-хирургия: `hash_sha256='invalid'`, `modified_at - 1 day`), прогнать baseline-бинарь; затем повторить ту же хирургию и прогнать новый бинарь.
- [x] 5.3 Сравнить `include_directives` по ключу `(source path, include_path, line_number)` с путём цели (`JOIN files ON files.id = resolved_file_id`): число resolved не уменьшилось; добавленные резолвы объяснимы (цели, обработанные позже); случаи смены цели классифицированы (новое поколение цели — допустимо); dangling-ссылки (`resolved_file_id` → отсутствующий `files.id`) до/после не выросли; зафиксировать отчёт в `Tests/Temp/`.
- [x] 5.4 Проверить pg_stat_statements: точечные `FindLatestFileIDByPaths`/H-LIKE-запросы исчезли, появились batch-запросы резолва; зафиксировать mean/max H-fallback-запроса и общее время прогона до/после.

### Результаты приёмки (fa-cards, 2026-12-04)

Бинари: baseline CodeBase-baseline-1740.exe vs new CodeBase-1743.exe (Tests/Temp/include-batch/);
корпус fa-cards 13 677 файлов (12 966 indexed), UPDATE-хирургия (hash='invalid', mtime−1d) перед каждым прогоном.
Полный отчёт: Tests/Temp/include-batch/acceptance-summary.md.

- **Прогоны**: baseline 43.6 мин → new 37.1 мин (**−15%**); оба 12 966 indexed / 0 errors.
  Миграция v9→v10: idx_files_lower_path 3.7 с, idx_files_lower_rel_path ~2 с.
- **Директивы**: 18 637 ключей (source path, include_path, line_number) — состав идентичен
  (0 добавлено / 0 удалено); resolved 17 280 → 17 280 (не уменьшилось).
- **Dangling** (resolved → несуществующий files.id): baseline 6 390 → new **0**
  (валидных резолвов 10 890 → 17 280).
- **Смены цели**: 2 932 — во всех newID > oldID (последнее поколение; baseline был
  порядок-зависим: брал цель, вставленную раньше источника). NULL→resolved: 6 390.
- **pg_stat_statements** (reset перед прогоном 1743): точечные exact-резолв
  (18 637 × 699 мс = 13.0 млн мс) и H-LIKE (9 693 × 161 мс = 1.56 млн мс) **исчезли**;
  новые batch-запросы: exact 1 вызов 2 127 мс, H-fallback 1 вызов 94 мс, UPDATE VALUES
  9 чанков 253 мс, INSERT директив 18 637 × 0.8 мс. Стоимость include-резолва
  ~4 ч → ~2.5 с (~в 5000 раз); доля DB-wait 82% → <0.2%.
- Следующие кандидаты (вне скоупа): DELETE FilesByPathsExcept 28 × 13.6 с,
  UPDATE relations-remap 28 × 6.1 с, advisory-lock 7 459 × 423 мс, ANALYZE 79 с.
