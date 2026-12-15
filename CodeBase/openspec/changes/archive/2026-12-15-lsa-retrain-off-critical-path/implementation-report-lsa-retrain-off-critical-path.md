# Отчёт о реализации: lsa-retrain-off-critical-path

## Что реализовано

### Схема БД и store-слой
- `internal/store/db_schema.go` — `CurrentSchemaVersion` v11 → v12; DDL таблицы
  `lsa_retrain_jobs` (`id, model, status, pid, started_at, heartbeat_at,
  fingerprint, generation, error, finished_at`) и частичный уникальный индекс
  `idx_lsa_retrain_jobs_active_model ON lsa_retrain_jobs(model) WHERE status = 'running'`.
- `internal/store/db_lsa_retrain.go` — константы (`spec`/`desc`, статусы
  `running/completed/failed/cancelled`, heartbeat 10 с, stale 60 с), тип
  `LSARetrainJob` (+ `Stale`/`EffectiveStatus`/`EffectiveError`),
  `LSARetrainStatusInfo`; методы: `GetLSARetrainJob`, `GetLSARetrainJobStatus`,
  `EnqueueLSARetrainJob` (unique violation → `ErrLSARetrainJobActive`),
  `MarkLSARetrainJobStarted`, `HeartbeatLSARetrainJob`, `CompleteLSARetrainJob`,
  `FailLSARetrainJob`, `CancelLSARetrainJob`,
  `ReapStaleLSARetrainJobs`, `ActiveLSARetrainJob`, `LatestLSARetrainJobs`,
  `publishLSAGenerationForJob` (в транзакции `SELECT ... FOR UPDATE` по строке
  задачи, публикация и перевод в `completed`).
- `internal/store/db_lsa.go` — `PublishSpecLSAGenerationForJob`,
  `PublishDescLSAGenerationForJob` поверх `publishLSAGenerationForJob`.
- `internal/store/db.go` — в `store.Stats` добавлено `LSARetrain map[string]LSARetrainStatusInfo`.

### Разделение «решение / обучение», постановка фоновой задачи
- `internal/indexer/lsa_retrain.go` — исходы постановки (`enqueued`,
  `already-running`, `failed: enqueue|save state|spawn`), хелперы параметров и
  корпусов, `loadLSAPreviousGeneration`; `(*Indexer).enqueueLSARetrain`:
  reap stale → проверка активной задачи (тот же fingerprint → `already-running`,
  иной → `cancelled`) → вставка задачи (`ErrLSARetrainJobActive` →
  `already-running`) → запись retry-маркера state (`beforeSpawn`) → запуск
  отсоединённого процесса (ошибка → задача `failed`, исход `failed: spawn`).
- `internal/indexer/indexer_postprocess_spec_lsa.go` /
  `indexer_postprocess_desc_lsa.go` — оставлены оценка (загрузка корпуса,
  fingerprint, порог, `pending`, незавершённая попытка) и исходы; синхронное
  обучение удалено; на критическом пути остались `load corpus` и `fingerprint`.
- `internal/indexer/lsa_retrain_worker.go` — `RunLSARetrainJob`: `MarkStarted(pid)`,
  heartbeat-горутина (тик 10 с: `Heartbeat` + проверка `cancelled`),
  `trainLSAModel` (словарь → TF-IDF → SVD → эмбеддинги, алгоритм не менялся,
  проверка отмены между шагами), публикация поколения через `Publish*ForJob`,
  `ActivateLSAModel`, `SaveLSAState` (сброс `pending` и `retry_fingerprint`
  только здесь), ротация поколений, подробный лог.
- `internal/indexer/lsa_spawn.go`, `lsa_spawn_windows.go`
  (`CREATE_NEW_PROCESS_GROUP | DETACHED_PROCESS`), `lsa_spawn_other.go`
  (`Setsid: true`): запуск `CodeBase.exe lsa-retrain --model --job-id`
  (+ абсолютный `--config`, если задан у родителя), `Process.Release()`.
- `internal/indexer/indexer.go` — тестовая подмена `spawnLSARetrain`, комментарий
  к `SubstageNote`.

### CLI, статус в stats/health, потребители
- `cmd/lsa_retrain.go` — скрытая команда `lsa-retrain` (`--model`, `--job-id`,
  `--config`), лог-файл рядом с binary (`openLSARetrainLog`, при недоступном
  каталоге binary — fallback в `os.TempDir()`), вызов
  `indexer.RunLSARetrainJob`.
- `internal/systemsvc/runtime.go` — `HealthResult.LSARetrain`, заполнение из
  `lsa_retrain_jobs` (не из снапшота), статус не влияет на readiness;
  `cmd/stats.go`, `cmd/health.go`, `cmd/lsa_retrain_status.go` — JSON и
  текстовый вывод секции статуса.
- `internal/specsvc/spec_embeddings_cache.go`,
  `internal/query/desc_semantic_holder.go` — сверка поколения holder'ов со
  sidecar-state (fallback `Has*Generation`, если state без поколения).
- `cmd/root.go` — `buildNumber` 1760 → 1765; `CodeBase.exe` пересобран
  (`CodeBase 0.9.6 build 1765`).

## Ключевые решения и отклонения от плана

1. **Переключение holder'ов на новое поколение.** Выявлено на сквозной
   проверке (MCP): после публикации нового поколения semantic-поиск продолжал
   возвращать OOV-reason. Причина — предыдущее поколение остаётся в БД для
   ротации, и EXISTS-проверка `Has*Generation` для старого поколения даёт
   `true`; holder не перечитывал модель. Исправлено: быстрое условие сверяет
   поколение holder'а с `generation` из sidecar-state (fallback на EXISTS при
   отсутствии/пустом поколении в state).
2. **Коллизия имён лог-файлов** при старте `spec` и `desc` в одну секунду:
   имя получает суффикс `_<model>` (и `_2..` при повторе) через `O_CREATE|O_EXCL`.
3. **Порядок публикации**: обучение выполняет `Publish*ForJob` (задача
   `completed` в БД), затем `ActivateLSAModel` + `SaveLSAState`. Потребители
   переключаются по sidecar-state после активации модели; при падении между
   шагами state остаётся старым, и следующий `update` переобучает (fingerprint
   state расходится с корпусом).

## Результаты проверок и замеров

### Тесты
- `go test ./...` — все пакеты зелёные, кроме предсуществующего
  `Tests/Temp/spec-profile-compare [build failed]` (легаси-ошибка не из этого
  change).
- Полный integration-прогон `go test -tags integration ./internal/indexer/` —
  `ok` (после адаптации `TestUpdateDeletesSpecBeforeLSAPublication` под фоновое
  обучение; см. «Отработка ревью кода»).
- Интеграционные (`-tags integration`): `internal/store` (схема/fast-path,
  lifecycle, частичный уникальный индекс, reap stale, гонка cancel/publish,
  publish for job), `internal/indexer` (исходы пост-обработки, already-running и
  отмена при изменении корпуса, ошибка spawn и повтор, конкурентная постановка,
  публикация поколения, отмена до публикации, stale reap, desc-сценарий),
  `internal/systemsvc` (stats/health: none → running → completed → stale без
  записи), `internal/specsvc` и `internal/query` (переключение holder'а на новое
  поколение при сохранённом старом), `cmd` (unit: строки/JSON статуса).
- `go vet -tags integration ./internal/indexer/ ./internal/store/ ./cmd/` — чисто;
  `gofmt -l` по изменённым файлам — чисто.
- `openspec validate "lsa-retrain-off-critical-path" --strict` — valid.

### Сквозная проверка (E2E, `Tests/Temp/lsa-retrain-e2e`, синтетическая БД)
Корпус: 1345 spec-файлов, 110 SQL-процедур; `lsa_retrain_threshold=0`,
`lsa_min_corpus=100`, `lsa_k=16`, `lsa_min_df=1`, `lsa_max_df=1.0`.

- `init` — 7.18 с; под-стадии `spec-lsa` 93 мс (`enqueued`), `desc-lsa` 90 мс
  (`enqueued`); фон: spec ≈ 8.5 с, desc ≈ 0.36 с.
- `update` после изменения корпуса — 1.67 с (не ждёт обучения), сразу после
  `update` статус `running`, после публикации `completed` с новым поколением.
- Долгоживущий MCP-процесс: semantic-поиск до публикации — OOV, после — находит
  изменённый документ без рестарта.
- Лог spec: `nDocs=1345`, `nTerms=5429`, dense-матрица 55.7 MB, SVD k=16
  (7.81 с), publish 1.76 с, peak heap 174.4 MB / peak sys 310.5 MB,
  `result=completed`; desc-лог — аналогично.
- Убийство фонового процесса (6.3a): `update` 4.73 с, PID убит `taskkill /F`;
  state-поколение не изменилось, запись задачи в БД осталась `running`; через
  ~60 с `stats` показывает `failed` / `stale heartbeat` без UPDATE записи
  (в БД по-прежнему `running`); следующий `update` (1.19 с) перевёл старую
  задачу в `failed` (`stale heartbeat`), поставил новую (`running` →
  `completed` 6.96 с) с новым поколением, state обновлён.
- Изменившийся корпус во время обучения (6.3b): задача A (`running`,
  fp `b10a2e1f…`), второе изменение корпуса → `update` 1.86 с → A
  `cancelled` (`error=cancelled`), задача B (`running` → `completed`, fp
  `90bde4a7…`); embeddings поколения A — 0, поколения B — 1345;
  `state.Generation == fp B`; в новых логах присутствуют `result=cancelled`
  и `result=completed`.
- Записи `lsa_retrain_jobs` в серии: `completed`, `failed` (`stale heartbeat`),
  `cancelled` (`cancelled`) — как ожидается.

## Известные ограничения
1. Публикация поколения в БД (`completed`) и переключение sidecar-файлов
   (активация модели + `SaveLSAState`) неатомарны: в коротком окне `stats`
   показывает `completed` с новым поколением, тогда как sidecar-state/модель
   ещё старые (они между собой согласованы). При падении в окне следующий
   `update` переобучит.
2. Отмена после входа фонового процесса в критическую секцию публикации
   проигрывает публикации (design.md D5): задача станет `completed`.
3. При отсутствии sidecar-state с поколением (legacy-модель) потребители
   используют fallback-проверку EXISTS по поколению в БД.
4. Stale-задача видна как `failed` (`stale heartbeat`) в `stats`/`health` только
   после ~60 с с момента последнего heartbeat; физический перевод в `failed` —
   при следующей постановке задачи (`init`/`update`).
5. E2E выполнен на синтетической БД `codebase_lsa_retrain_e2e`; замеры на
   рабочем корпусе FA не проводились.
6. Смешение часов клиента и БД: `started_at`/`heartbeat_at` пишет серверный
   `NOW()`, а сравнение с порогом stale (`LSARetrainJob.Stale`,
   `ReapStaleLSARetrainJobs`) использует клиентское `time.Now()`. При
   расхождении часов сервера и клиента порог смещается; для локальной БД
   (штатный сценарий) приемлемо (замечание ревью C3).

## Кандидаты-последователи
- Замена плотного TF-IDF + SVD на AᵀA/folding-in для больших корпусов
  (сейчас dense-оценка и пик памяти растут как nDocs × nTerms).
- Атомарность/двухфазность публикации поколения (БД + sidecar) или
  переключение потребителей без окна.
- Retention/очистка старых записей `lsa_retrain_jobs` и лог-файлов
  `lsa_retrain_*.log`.
- Снятие предсуществующей ошибки сборки `Tests/Temp/spec-profile-compare`
  (не относится к change).
- Обобщение `trainSpecLSAJob`/`trainDescLSAJob` (~100 строк однотипного кода,
  параметризуются корпусом/таблицами) — замечание ревью C5, отложено до
  следующей доработки обучения.

## Отработка ревью кода

Отчёт ревью: `code-review-lsa-retrain-off-critical-path.md`.

- **C1 (важное, принято).** `TestUpdateDeletesSpecBeforeLSAPublication`
  адаптирован под фоновое обучение: конфиг через `enableSpecLSATestConfig`,
  `spawnLSARetrain` подменён заглушкой, после `Update` запускается
  `RunLSARetrainJob` для активной задачи и проверяется, что поколение
  опубликовано, задача `completed`, эмбеддинги только по оставшейся
  capability (1), а generation совпадает с fingerprint задачи.
- **C2 (принято).** `truncateLSARetrainError` усекает текст ошибки по границе
  руны UTF-8 (до 2000 байт); добавлен unit-тест
  `TestTruncateLSARetrainError` (кириллица/эмодзи, валидность UTF-8 и префикс).
- **C3 (принято как известное ограничение).** Зафиксировано в разделе
  «Известные ограничения» (п. 6).
- **C4 (принято частично).** `CancelActiveLSARetrainJobs` удалён (прод-код не
  использовал; тест частичного индекса переведён на `CancelLSARetrainJob`);
  `CompleteLSARetrainJob` оставлен как API с тестовым покрытием (имитация
  завершения без публикации в интеграционных тестах).
- **C5 (принято, отложено).** Вынесено в кандидаты-последователи.
- **C6 (принято).** `lsaRetrainStatuses` при ошибке чтения
  `LatestLSARetrainJobs` логирует её (`log.Printf`) и опускает секцию.
- **C7 (отклонено).** Контракт статусов задачи ограничен `running`/`completed`/
  `failed`/`cancelled` (design D2/D7); `completed` означает опубликованное
  поколение с `generation`, `cancelled` — отмену постановкой. Пустой/малый
  корпус у уже запущенной задачи — редкая гонка (корпус изменился между
  постановкой и загрузкой); `failed` с текстом `empty corpus` сходится на
  следующем прогоне (`skipped: empty corpus` в пост-обработке). Новый статус
  расширил бы контракт БД и stats ради редкого случая.
- **C8 (принято).** `openLSARetrainLog` при недоступном для записи каталоге
  binary пробует `os.TempDir()` с теми же кандидатами имён.
