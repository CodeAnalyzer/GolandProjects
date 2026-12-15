# Ревью кода: lsa-retrain-off-critical-path

Дата: 2026-12-15. Ревью реализации change (implementation-report, изменённый/новый код, тесты, отсутствие регресса, соответствие плану).

## Что проверено и как

- Код: `internal/store/db_lsa_retrain.go` (новый), `db_lsa.go`, `db.go`, `db_schema.go`; `internal/indexer/lsa_retrain.go`, `lsa_retrain_worker.go`, `lsa_spawn*.go` (новые), `indexer_postprocess_spec_lsa.go`, `indexer_postprocess_desc_lsa.go`, `indexer.go`; `internal/systemsvc/runtime.go`; `internal/specsvc/spec_embeddings_cache.go`; `internal/query/desc_semantic_holder.go`; `cmd/lsa_retrain.go`, `lsa_retrain_status.go`, `stats.go`, `health.go`, `root.go`; тесты (`indexer_lsa_retrain_integration_test.go`, адаптированные пост-обработки, `db_lsa_retrain_integration_test.go`, `runtime_lsa_retrain_integration_test.go`, `cmd/lsa_retrain_status_test.go`).
- Прогоны: `go build ./...` — ок; `go vet` по затронутым пакетам — чисто; `gofmt -l` — замечания только в файлах, не относящихся к change (предсуществующие); юнит `go test -count=1` (store, indexer, systemsvc, specsvc, query, cmd) — зелёные; integration `-tags integration`: `internal/store`, `internal/systemsvc` — зелёные, `internal/specsvc`, `internal/query` — зелёные, `internal/indexer` — **FAIL (один тест, см. C1)**.

## Соответствие плану

- Задачи 1–6 из tasks.md закрыты; заявленные артефакты на месте (DDL v12 + частичный уникальный индекс, store-методы, скрытая команда `lsa-retrain`, detached-spawn Windows/Unix, heartbeat 10 с / stale 60 с, лог `lsa_retrain_*.log` рядом с binary, секция статуса в stats/health через systemsvc, build 1765).
- Архитектурные решения D1–D8 реализованы: координация по fingerprint в БД (D3/D4), сериализация отмены/публикации через `SELECT ... FOR UPDATE` в `publishLSAGenerationForJob` (D5 — ровно как в дизайне: отмена до блокировки запрещает публикацию, после — проигрывает), под-стадии с исходами `enqueued`/`already-running`/`skipped`/`deferred`/`failed:*` (D6), read-only статусы (D7), лог с nDocs/nTerms/dense/пиком памяти/таймингами (D8).
- Алгоритм обучения не изменён (словарь → TF-IDF → SVD → эмбеддинги, те же вызовы specfts); сброс долга (`Pending`, `RetryFingerprint`) перенесён в момент успешной публикации — тесты подтверждают сохранение долга при отмене/ошибке.
- Замечания change-review отработаны: R1 — `--config` передаётся абсолютным путём при spawn; R3 — единый словарь исходов; R5 — stale отображается виртуально без UPDATE, физический reap только при постановке; R7 — unique violation → `already-running` (тест конкурентной постановки); R9 — статус проверяется в heartbeat-тике; R8 — `load corpus`/`fingerprint` остались деталями прогресса; R10 — инвариант «already-running не переписывает state» зафиксирован и покрыт тестом; R4 — пограничная гонка описана в design/отчёте и покрыта тестом store.
- Отклонение «переключение держателей по sidecar-state» (п. 1 отчёта реализации) — обоснованно и корректно: EXISTS-проверка не различала активное и удерживаемое предыдущее поколения; решение сохраняет fallback для legacy-БД. Тесты переключения держателя — зелёные.

## Замечания

### Важное

- **C1. `TestUpdateDeletesSpecBeforeLSAPublication` не адаптирован — полный integration-прогон `./internal/indexer/` красный.** Тест (`pipeline_integration_test.go:259`) после `update` ожидает синхронно опубликованную модель (`specfts.LoadLSAModel` → падает: файл не создан, обучение теперь фоновое). Функционального регресса нет — семантика «удаление capability до переобучения не оставляет её эмбеддинги» сохранена (обучение идёт по актуальному корпусу из БД, покрыто `TestRunLSARetrainJob_SpecPublishesGeneration`); но заявление отчёта о зелёных интеграционных тестах неточно — они запускались выборочно, полный пакетный прогон падает. Дополнительно: тест не подменяет `idx.spawnLSARetrain` → из теста реально запускается detached-копия `indexer.test.exe` (запущенный exe не даёт себя удалить — отсюда периодический `unlinkat ... Access is denied` после прогона; в тестовой БД остаётся running-задача). Рекомендация: адаптировать тест по образцу `indexer_lsa_retrain_integration_test.go` (подмена spawn → `RunLSARetrainJob` → проверка, что публикация поколения не содержит удалённую capability).

### Малые

- **C2. `truncateLSARetrainError` режет по байтам.** `msg[:2000]` может разрезать UTF-8-руну (ошибки Go содержат кириллические пути) — недопустимый UTF-8 в TEXT отклоняется PostgreSQL, `FailLSARetrainJob` упадёт, задача останется `running` до stale-reap. Рекомендация: усекать по границе рун.
- **C3. Смешение часов клиента и БД.** `heartbeat_at`/`started_at` пишет серверный `NOW()`, а `Stale(now)` и cutoff в `ReapStaleLSARetrainJobs` — клиентское `time.Now()`. При расхождении часов порог смещается. Для локальной БД (штатный сценарий) приемлемо — зафиксировать как известное ограничение.
- **C4. `CompleteLSARetrainJob`/`CancelActiveLSARetrainJobs` не используются проде-кодом** (только тестами; завершение идёт внутри `publishLSAGenerationForJob`). Либо оставить как API с тестовым покрытием, либо убрать.

### Нити

- **C5.** `trainSpecLSAJob`/`trainDescLSAJob` — ~100 строк копипасты (параметризуются корпусом/таблицами); читаемость приемлемая, при следующей доработке обучения стоит обобщить.
- **C6.** `lsaRetrainStatuses` при ошибке чтения молча опускает секцию (без лога) — наблюдаемость падения самой проверки теряется.
- **C7.** Воркер на пустом корпусе возвращает `empty corpus` как **failed** (в гонке «корпус опустел после постановки»); сходимость есть (следующий прогон skip), но семантически это «нет данных», не ошибка.
- **C8.** Лог фона рядом с binary: если каталог не доступен для записи, лог теряется в DevNull молча (fallback `os.Stderr` = DevNull у detached-процесса).

## Позитив

- Постановка/жизненный цикл задачи, кооперативная отмена, защита публикации от гонки, конкурентная постановка, stale-reap — всё покрыто интеграционными тестами с реальной БД (проверены прогоны).
- Ошибки постановки (spawn, save state) корректно переводят задачу в `failed` в отвязанном контексте (`context.WithoutCancel`) — Ctrl+C прогона не оставляет «зависшую» running-задачу.
- Разделение «решение/обучение» чистое: пост-обработка минимально изменена, машина `decideLSARetrain` не тронута (юнит-тесты нетронуты).
- DDL идемпотентен, bump v12 по контракту; read-only команды статус не пишут.
- Прогон `RunLSARetrainJob` из теста (без detach) как основной способ проверки фона — удачный выбор, E2E-сценарии (kill процесса, изменившийся корпус, MCP-потребитель) зафиксированы в отчёте.

## Итог

Реализация соответствует плану change, замечания предварительного ревью отработаны, функционального регресса не выявлено. **До архивации необходимо исправить C1** (адаптация упавшего интеграционного теста — без неё красный полный integration-прогон и фактический spawn тест-бинаря). C2 желательно; C3–C8 — на усмотрение (нить/известные ограничения).

## Отработка замечаний

- **C1 — принято.** `TestUpdateDeletesSpecBeforeLSAPublication` адаптирован под фоновое обучение: конфиг через `enableSpecLSATestConfig(t, root, 1, 0)`, `idx.spawnLSARetrain` подменён заглушкой (запоминает `spawnedRetrain`, detached-процесс из теста не запускается), после `Update` запускается `RunLSARetrainJob` для активной задачи и проверяются: задача `completed`, опубликованная модель загружается, `model.Generation == active.Fingerprint`, эмбеддинги поколения — 1 (только оставшаяся capability). Полный интеграционный прогон `go test -count=1 -tags integration ./internal/indexer/` — `ok` (211.6 с), ранее падавший тест — PASS.
- **C2 — принято.** `truncateLSARetrainError` в `internal/store/db_lsa_retrain.go` усекает по границе руны UTF-8 (`utf8.RuneStart`, до 2000 байт); добавлен unit-тест `internal/store/db_lsa_retrain_test.go` (`TestTruncateLSARetrainError`: кириллица/эмодзи/ASCII, валидность UTF-8 и префикс).
- **C3 — принято как известное ограничение.** Зафиксировано в `implementation-report-lsa-retrain-off-critical-path.md`, раздел «Известные ограничения», п. 6 (часы БД для `NOW()` vs клиентское `time.Now()` для stale/порога; для локальной БД приемлемо).
- **C4 — принято частично.** `CancelActiveLSARetrainJobs` удалён (прод-код не использовал; тест `TestLsaRetrainPartialUniqueIndex` переведён на `CancelLSARetrainJob`); `CompleteLSARetrainJob` оставлен как API с тестовым покрытием (имитация завершения без публикации в `runtime_lsa_retrain_integration_test.go` и lifecycle-тесте store).
- **C5 — принято, отложено.** Обобщение `trainSpecLSAJob`/`trainDescLSAJob` вынесено в кандидаты-последователи отчёта реализации.
- **C6 — принято.** `lsaRetrainStatuses` (`internal/systemsvc/runtime.go`) при ошибке `LatestLSARetrainJobs` логирует её (`log.Printf("systemsvc: read lsa retrain status: %v", err)`) и возвращает `nil` (секция опускается).
- **C7 — отклонено.** Контракт статусов задачи ограничен `running`/`completed`/`failed`/`cancelled` (design D2/D7): `completed` подразумевает опубликованное поколение, `cancelled` — отмену постановкой. Пустой/малый корпус у уже поставленной задачи — редкая гонка (корпус изменился между постановкой и загрузкой); `failed` с текстом `empty corpus` сходится на следующем прогоне (`skipped: empty corpus` в пост-обработке, долг переоценивается). Введение нового статуса/«skipped» расширило бы контракт БД и stats ради редкого случая.
- **C8 — принято.** `openLSARetrainLog` (`cmd/lsa_retrain.go`) при недоступном для записи каталоге binary пробует `os.TempDir()` с теми же кандидатами имён; при недоступности обоих — `os.Stderr`/DevNull.

Проверки после правок: `go build ./...`, `go vet -tags integration ./internal/store/ ./internal/indexer/ ./internal/systemsvc/ ./cmd/`, `gofmt -l` — чисто; unit (`internal/store`, `internal/systemsvc`, `cmd`) — зелёные; integration `./internal/store/ -run TestLsaRetrain` — PASS; полный integration `./internal/indexer/` — `ok`; отчёт реализации обновлён (разделы «Что реализовано», «Результаты проверок», «Известные ограничения», «Кандидаты-последователи», «Отработка ревью кода»).
