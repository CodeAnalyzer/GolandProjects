## 1. Удаление мёртвого field SELECT-back (D1)

- [x] 1.1 Удалить из `parsePASFile` (`internal/indexer/indexer_sql_pas.go:995-1007`) вызов `FindPASFieldIDsByUnit` и цикл резолва id полей с `addPendingField`; построение `fieldsBatch` (присвоение `FileID`/`ClassID`), `BatchInsertPASFields` и `stats.PASFields` не меняются. Верификация: `go build ./...`; `rg -n "FindPASFieldIDsByUnit|addPendingField" internal/indexer` — пусто.
- [x] 1.2 Удалить из `internal/store/db_lookup_pas.go` методы `FindPASFieldIDsByUnit`, `BatchUpdatePASFieldClass` и неиспользуемый `UpdatePASFieldClass`. `BuildPASFieldLookupKey` (`db_lookup_keys.go:36`) осознанно сохраняется: после удаления production-вызовов не остаётся, но функция остаётся спецификацией формата ключа, проверяемой тестом `db_test.go`. Верификация: `go build ./...`; `rg -n "FindPASFieldIDsByUnit|BatchUpdatePASFieldClass|UpdatePASFieldClass"` — пусто по всему модулю.
- [x] 1.3 Удалить pending-field механику: тип `PendingField` и `addPendingField` (`internal/indexer/indexer_postprocess_pas.go`), поле `pendingFields` и его инициализацию (`internal/indexer/indexer.go`), ветку полей в `postProcessPASPending` (загрузка `fieldScopes`, формирование и применение `fieldClassPairs`), параметры `pendingFields`/`fieldScopes` из сигнатуры `resolvePASClassTargets`; комментарий `indexer.go:60` («Для пост-обработки методов и полей с отсутствующими классами») привести к «Для пост-обработки методов с отсутствующими классами». Ветки pending классов (DFM-формы) и методов (привязка к классу), а также привязка полей к DFM-компонентам (`FindPASFieldDFMLinkCandidates`) остаются без изменений. Верификация: `go build ./...`, `go vet ./...`; `rg -n "PendingField|pendingFields|fieldScopes" internal/` — пусто.

## 2. Индекс pas_classes(unit_id) (D2)

- [x] 2.1 Добавить в DDL-список `internal/store/db_schema.go` (рядом с прочими PAS-индексами) `CREATE INDEX IF NOT EXISTS idx_pas_classes_unit_id ON pas_classes(unit_id)`; поднять `CurrentSchemaVersion` с `codebase_schema_v10` до `codebase_schema_v11`. Верификация: интеграционный тест `InitSchema` — индекс присутствует в `pg_indexes`, `CheckSchemaVersion` после InitSchema проходит.
- [x] 2.2 Тест миграции существующей БД: БД с маркером `codebase_schema_v10` без индекса → `InitSchema` создаёт `idx_pas_classes_unit_id` и записывает маркер v11; до выполнения `InitSchema` read-only проверка версии возвращает ошибку необходимости обновления схемы (по образцу существующей канарейки readonly-schema-policy). Верификация: тест зелёный.
- [x] 2.3 Структурный тест плана: при `SET enable_seqscan = off` запрос классов юнита (`FindPASClassIDsByUnit`) использует `idx_pas_classes_unit_id` (по образцу канарейки `idx_files_path`). Верификация: тест зелёный.

## 3. Тесты эквивалентности (D3)

- [x] 3.1 Интеграционный тест: индексация PAS-фикстуры с классом и полями → поля сохранены в `pas_fields` с `class_id` класса того же файла, символы класса/методов и привязки созданы; повторная индексация изменённого файла пересоздаёт поля каскадом. Верификация: тест зелёный; состав сущностей совпадает с ожидаемым набором.
- [x] 3.2 Тест «поле с нерезолвнутым классом» (страховка главного инварианта удаления): на интеграционном индексе после индексации фикстуры симулировать нерезолвнутый класс у одного поля (`UPDATE pas_fields SET class_id = NULL WHERE id = …`) и выполнить пост-обработку PAS — `class_id` остаётся NULL, ошибок нет, состав прочих сущностей (классы/методы/символы/DFM-привязки) не изменился. Верификация: тест зелёный.
- [x] 3.3 Регрессионный прогон: `go build ./...`, `go vet ./...`, полный прогон тестов пакетов `internal/store` и `internal/indexer`. Верификация: ноль падений.

## 4. Сборка

- [x] 4.1 Пользователь бампит buildNumber и пересобирает бинарник (конвенция пользователя). Верификация: `codebase --version` показывает новый номер.

## 5. Приёмка на корпусе (локальный ПК, тюнингованный сервер)

- [x] 5.1 `pg_stat_statements_reset()` до запуска; зафиксировать конфиг сервера (`pg_settings`: shared_buffers, max_wal_size, checkpoint_timeout, synchronous_commit); контрольный полный rebuild `codebase update --modified=false` (первый прогон новой сборки применяет миграцию v11 — создаёт индекс). Верификация: errors=0; индекс `idx_pas_classes_unit_id` присутствует в БД.
- [x] 5.2 Срез TOP pg_stat_statements сразу после прогона, до любых посторонних запросов: `FindPASFieldIDsByUnit` отсутствует (было 16 759 вызовов × 112 мс); среднее время `FindPASClassIDsByUnit` < 1 мс (было 10-29 мс). Верификация: числа зафиксированы в отчёте.
- [x] 5.3 Эквивалентность данных против baseline 2026-12-08 (`Tests/codebase-update-20261208-tuned.md`): счётчики `pas_units`/`pas_classes`/`pas_methods`/`pas_fields`/`symbols`/`relations`/`include_directives`, распределение `pas_fields.class_id IS NULL` (ожидание 0) и `symbols.owner_name` для метода; мультисет-дифф сущностей = 0; spot-сверка контрольных PAS-файлов (FctPS_PreCalc_F.pas, SMRepStream.pas, `.inc`-хост) построчно. Верификация: дифф = 0, сверки зафиксированы в отчёте.
- [x] 5.4 Дельта полного rebuild против baseline: ожидание 7 087 → ~4.7-5.0 тыс. c; супер-линейный рост снят (в per-file пайплайне нет запросов, сканирующих `pas_fields`/`pas_classes` целиком). Верификация: сравнение фаз и TOP-запросов в отчёте.
- [x] 5.5 Обновить `Modifications/postgres-tuning-indexing-part-3.md`: ветка 3 закрыта, числа приёмки, приоритетный список актуализирован. Верификация: файл обновлён.
- [x] 5.6 Итоги разработки: `implementation-report-pas-select-back-cleanup.md` в каталоге change (числа приёмки, соответствие плану, наблюдения). Код-ревью выполняет пользователь отдельной сессией (независимая модель), его отчёт обрабатывается отдельной задачей. Верификация: файл на диске.
