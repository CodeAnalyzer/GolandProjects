# Отчёт о реализации — spec-advisory-convoy-cleanup

Дата: 2026-12-11; доработки по итогам приёмки и финальная приёмка — 2026-12-12.
Сервер: PostgreSQL 18.1 (localhost:5435, db `codebase`).

## 1. Статус

| Группа | Состояние |
|---|---|
| 1.1–1.4 Store (D1, D2, D2.1, D3, комментарии-протокол) | реализовано, тесты зелёные |
| 2.1–2.8 Тесты и регрессия | реализовано, зелёные (в т.ч. прогон на старом коде — тесты различают поведение) |
| 3.1 Сборка (buildNumber + go build) | выполнено пользователем: build 1754 |
| 4.1 Baseline данных (build 1753) | выгрузка на диске, числа в разделе 4 |
| 4.2 Полный rebuild | выполнено пользователем: build 1754, scan_run id=83, errors=0 (раздел 6.1) |
| 4.3 Сверка advisory (первая сборка) | измерено (раздел 6.2): вызовы 1 929 ≤ 2 880 — норма; Σ 1 539.8 с при критерии ≤ 120 с — **критерий по времени не достигнут** |
| 4.4 Эквивалентность данных (первая сборка) | измерено (раздел 6.3): счётчики = baseline, строгий дифф по 10 датасетам = 0; расхождения 3 классов — существующая недетерминированность порядка обработки |
| 1.5–1.6, 2.9–2.10 Доработка D1′/D1″ (решение пользователя по 4.3) | реализовано, тесты зелёные (разделы 2.4, 3) |
| 3.2 Сборка после доработки | выполнено пользователем: build 1755 |
| 4.2b Повторный полный rebuild | выполнено пользователем: build 1755, scan_run id=84, errors=0 (раздел 6.2b) |
| 4.3/4.4 после доработки | измерены (разделы 6.2b, 6.3b): вызовы 3 533 — норма; Σ 337.2 с при критерии ≤ 120 с — **не достигнут** (остаточная очередь на общем ключе конфигурации × I/O-столлы); данные эквивалентны |
| 1.7, 2.11–2.12 Сужение ключа лока до строки (решение пользователя по 4.3) | реализовано, тесты зелёные (разделы 2.5, 3) |
| 3.3 Сборка после сужения ключа | выполнено пользователем: build 1756 |
| 4.2c Полный rebuild после сужения ключа | выполнено пользователем: build 1756, scan_run id=85, errors=0 (раздел 6.5) |
| 4.3 Сверка advisory (третья сборка) | **достигнут**: вызовы 3 417 ≤ 6 127, Σ 49.1 с ≤ 120 с; необъяснённых ожиданий `spec.md` — 0 (раздел 6.5) |
| 4.4c Эквивалентность данных (третья сборка) | счётчики = baseline, строгий дифф по 11 датасетам = 0; два класса существующей недетерминированности (раздел 6.6) |
| 4.5 Инкрементальный update | выполнено пользователем на сборке 1756 (scan_run id=86–88, errors=0): advisory 0 / 1 / 1 вызов; данные после возврата файла совпали с состоянием после полного rebuild (раздел 6.7) |
| 4.6 part-3.md | обновлён: раздел «Доработка 2026-12-12», ветка закрыта, приоритеты актуализированы |
| 4.7 Итоги | подведены (раздел 7); раздел 6.7 заполнен |
| Код-ревью R1–R3 | приняты и исправлены (раздел 2.6): BOM в `cmd/root.go`, двойной учёт времени fallback в per-file профиле, формулировка инварианта дельта-спеки; отклонённых нет |

## 2. Что изменено

### 2.1 `internal/store/db_upsert_spec.go` — основной изменённый файл продукта (D1–D3 как в build 1754; доработки D1′/D1″ и ключ лока — разделы 2.4, 2.5)

- **D1 — `GetOrCreateSpecCapabilityContainer`.** Перед advisory-локом выполняется
  чтение по уникальному ключу (`id, parent_id, ds_product_id`). Найденная «полная»
  строка возвращается без лока. Неполная — `parent_id IS NULL` при заданном
  родителе либо `ds_product_id IS NULL` при известном продукте (ровно те случаи,
  когда прежний `DO UPDATE` с `COALESCE` менял бы строку). Отсутствующая или
  неполная строка идёт прежним путём: advisory-лок (в 1754 —
  `spec-config/<configID>`; после задачи 1.7 — ключ строки, раздел 2.5) + тот же текст
  `INSERT … ON CONFLICT DO UPDATE … RETURNING id`.
- **D2 / D2.1 — `UpsertSpecCapability`.** Advisory-лок удалён, текст upsert и сброс
  `search_vector` без изменений. При `ParentID > 0` перед upsert'ом выполняется
  pre-lock `SELECT id FROM spec_capabilities WHERE id = $1 FOR KEY SHARE`.
- **D3 — `UpsertSpecChange`.** Оба advisory-лока удалены.
  `INSERT … ON CONFLICT (spec_config_id, change_name) DO NOTHING RETURNING id`;
  при `sql.ErrNoRows` — прежний `SELECT id … ORDER BY id DESC LIMIT 1`; пустой
  `SELECT` — явная ошибка (`spec change … vanished after conflict`), не `0, nil`;
  для `authoritative` — прежний `UPDATE`. Проверка существования `spec_configs`
  (контракт `isSpecConfigError`) и обёртка `withCopyInTxCtx` сохранены.
- **1.4 Комментарии.** В начале файла — протокол блокировок (какой путь берёт
  advisory-лок, почему остальные записи не создают дедлоков: порядок «родитель
  прежде потомок», D2.1/D4; почему `DO NOTHING` + SELECT для change). Формулировок
  «Serialize spec writes…» / «can deadlock…» в файле нет.
- `rg -n "pg_advisory_xact_lock" internal/store/db_upsert_spec.go` → одна строка
  (путь промаха `GetOrCreateSpecCapabilityContainer`).

Не менялись: схема и `CurrentSchemaVersion`, `GetOrCreateSpecConfig`,
`UpdateSpecConfig`, пост-обработка иерархии. Дополнительно изменены по итогам
приёмки (разделы 2.4, 2.5): `internal/indexer/indexer_spec.go` (D1″ — лист в
цепочке контейнеров) и `internal/store/db.go` (поле `specConfigLocks`).

### 2.2 Тесты (integration, `-tags=integration`)

`internal/store/db_upsert_spec_integration_test.go`:

- `TestSpecContainerLookup_ExistingRowDoesNotBlock` (2.1) — при удерживаемом в
  другой сессии локе `spec-config/<configID>` «полная» строка возвращается без
  ожидания; после COMMIT держателя результат тот же.
- `TestSpecContainerLookup_MissWaitsForLockHolder` (2.2) — промах ждёт держателя
  (истекает контекст 2 с), после COMMIT создаётся одна строка с ожидаемыми
  `parent_id`/`ds_product_id`.
- `TestSpecContainerLookup_IncompleteRowFilledByLockedPath` (2.3) — неполная
  строка дополняется сериализованным путём (id прежний), повторный вызов идёт без
  лока.
- `TestUpsertSpecChange_AuthoritativeWinsInAnyOrder` (2.4) — authoritative /
  non-authoritative последовательно в обоих порядках и конкурентно (15 раундов):
  строка одна, атрибуты — от авторитетного вызова; несуществующий конфиг → ошибка
  «spec_config … does not exist».
- `TestSpecWrites_LockOrderInversion` (2.5):
  - `control_inversion_causes_deadlock` — инверсия «потомок → родитель» при силе
    `FOR UPDATE` даёт ровно один 40P01;
  - `parent_first_order_is_deadlock_free` — порядок D2.1 (`FOR KEY SHARE` родителя
    → `FOR UPDATE` потомка) завершается без ошибки;
  - `production_functions_in_file_tx` — A: `GetOrCreateSpecCapabilityContainer` над
    неполным контейнером держит строку до COMMIT; B: `UpsertSpecCapability`
    потомка с таймаутом 5 с — без 40P01, обе транзакции зафиксированы, `parent_id`
    корректен.
- `TestSpecWrites_ConcurrentStress` (2.6) — 36 заданий в 12 горутинах (общие
  предки, дубли slug'а, общие changes) в файловых транзакциях: ошибок нет, по
  одной строке на уникальный ключ, иерархия и требования корректны, атрибуты
  change — от авторитетного вызова.

`internal/indexer/spec_advisory_convoy_integration_test.go`:

- `TestInitUpdate_SpecTreeLockFreeUpdate` (2.7) — `InitCtx` временного
  openspec-дерева (8 spec.md, 8 changes с proposal/tasks/design/delta, SQL-файл
  процедуры) с parallel=12: счётчики, иерархия `parent_id` (включая контейнер без
  spec.md), `depends_on_capability` / `change_modifies` / `references_code`; затем
  при удерживаемом в другом соединении локе `spec-config/<configID>` — `UpdateCtx`
  изменённого spec.md с таймаутом 10 с: завершается за 196 мс, errors=0, требования
  пересозданы каскадом, состав relations не изменился.

### 2.4 Доработка D1′/D1″ — после прогона build 1754 (задачи 1.5, 1.6)

Причина — раздел 6.2: read-first не убирает ожидание, пока создатель держит
advisory-лок до COMMIT файла. Изменены три файла продукта:

- **`internal/store/db_upsert_spec.go` (D1′).** Путь промаха
  `GetOrCreateSpecCapabilityContainer` выполняется короткой транзакцией на
  другом соединении пула: `db.DB.Conn` (бюджет ожидания соединения
  `containerCommitConnTimeout` = 2 с) → `conn.BeginTx` → advisory-лок
  (в первой версии — `spec-config/<configID>`, сужен до ключа строки — раздел
  2.5) → прежний текст `INSERT … ON CONFLICT DO UPDATE …
  RETURNING id` → COMMIT. Строка видна всем сразу, лок живёт миллисекунды.
  Текст сериализованного разрешения вынесен в
  `upsertSpecCapabilityContainerLocked` (исполнитель — `*sql.Tx` либо сам `DB`).
  При любой неудаче автономной попытки — rollback и прежний путь в транзакции
  вызывающего файла (fallback); ошибка попытки наружу не отдаётся. Длительность
  автономной попытки учитывается в `prof.addExec` (уточнение по ревью —
  раздел 2.6).
- **`internal/store/db.go`.** Поле `DB.specConfigLocks` (только у клона с
  `boundTx`): конфигурации, для которых файловая транзакция уже взяла лок в
  fallback. Повторные промахи той же транзакции идут сразу в неё — без
  автономной попытки.
- **`internal/indexer/indexer_spec.go` (D1″).** `parseSpecMD` разрешает через
  цепочку контейнеров и лист: `CapabilityAncestors(slug)` + `slug`; скелет
  листа фиксируется короткой транзакцией, атрибуты записывает
  `UpsertSpecCapability` поверх неё.

**Дефект, найденный при реализации.** Первая версия fallback давала
самоожидание: после первого fallback файловая транзакция держит advisory-лок
до COMMIT, а второй промах той же транзакции уходил в автономную попытку на
втором соединении и ждал этот лок вечно — цикла нет, детектор дедлоков сервера
его не видит. Стресс-тест `TestSpecWrites_ConcurrentStress` повис (10 минут до
`test timed out`) на симуляции кода без D1′, где fallback случается на каждом
промахе; с D1″ второй промах есть у каждого вложенного `spec.md` (скелет
листа), т.е. в бою завис бы первый файл каждого ключа конфигурации. Исправлено
признаком `specConfigLocks`; зафиксировано вторым промахом в подтестах 2.9/(в)
(с таймаутом 5 с на самоожидание) и 2.9/(г) (второй промах < 1 с).

Тесты 2.9 `TestSpecContainerLookup_AutonomousCommit` (а)–(е), 2.5/(в) и 2.6
приведены к новому протоколу (описания — tasks.md).

### 2.5 Сужение ключа лока — после прогона build 1755 (задача 1.7)

Причина — раздел 6.2b: ключ advisory-лока был общим для всей конфигурации,
поэтому создатели *разных* строк стояли в одной очереди за остановившимся
держателем. Изменения:

- **`internal/store/db_upsert_spec.go`.** В `upsertSpecCapabilityContainerLocked`
  ключ лока — `spec-config/<configID>/<capability_name>` (повторяет уникальный
  ключ строки; `name` — та же строка, что идёт в `capability_name`). Один и тот
  же ключ используется короткой транзакцией D1′ и fallback-путём. Текст upsert
  не менялся. Комментарии-протокол переписаны: ключ строки, порядок ключей по
  цепочке предков, причина повторного промаха (FK-проверка незафиксированных
  строк самой файловой транзакции, а не advisory-лок).
- **`internal/store/db.go`.** Содержимое не менялось; уточлён комментарий
  `specConfigLocks` — семантика пометки та же (после fallback повторные промахи
  идут в файловую транзакцию напрямую).
- `UpdateSpecConfig` (ключ `spec-config/<configID>`) и `GetOrCreateSpecConfig`
  (`spec-config-key/…`) не менялись.

Почему дедлок невозможен: файловая транзакция (fallback) берёт ключи строк по
цепочке сверху вниз — в порядке строковых блокировок D2.1/D4; у разных цепочек
общие префиксы идут в одном порядке; короткая транзакция берёт ровно один ключ
и до вставки ничего не держит.

Тесты: добавлен 2.11 `TestSpecContainerLookup_RowScopedLock` ((а) остановившийся
держатель ключа строки `a/stalled` не задерживает 12 создателей других строк —
создатель `a/stalled` ждёт, «соседи» проходят за время меньше таймаута;
(б) 12 одновременных создателей одной строки получают один id). Ключи держателей
в 2.1–2.3, 2.7, 2.9/(а) переведены на ключ соответствующей строки.

### 2.6 Правки по код-ревью (R1–R3)

Код-ревью пользователя — `code-review-spec-advisory-convoy-cleanup.md`:
открытых дефектов нет, три замечания уровня Low приняты и исправлены,
отклонённых нет (реакция — в конце файла ревью).

- **R1 — BOM в начале `cmd/root.go`.** Подтверждено: файл в рабочем дереве
  начинался с байтов `EF BB BF`, в HEAD — без BOM, поэтому в диффе была
  лишняя первая строка (`package cmd` с BOM). BOM удалён побайтово, без
  перекодирования: дифф `root.go` к HEAD теперь содержит только
  `buildNumber` (1 строка). Причина — инструмент правки `buildNumber`
  сохраняет файл в UTF-8 с BOM; чтобы BOM не возвращался при следующей
  правке, файл нужно сохранять в UTF-8 без BOM.
- **R2 — двойной учёт времени на fallback-пути.** Подтверждено: внешний
  таймер (`defer db.prof.addExec`) обёртывал весь промах, а statements
  fallback (`db.ExecContext` / `db.QueryRowContext`) добавляли те же
  интервалы хуками ещё раз. Исправление в `internal/store/db_upsert_spec.go`:
  таймер стоит только вокруг автономной попытки D1′ (её statements идут
  через соединение короткой транзакции мимо хуков и иначе не учитывались
  бы вовсе); statements fallback учитываются хуками как обычные statements
  файла. Поведение записи не менялось — только метрика per-file профиля.
  Влияние на приёмку 4.3 (build 1756, прежний учёт): двойной учёт возможен
  не более чем у 15 `spec.md` за прогон — fallback проходит первый
  spec-файл каждого из 15 конфигов (его `spec_configs` ещё не
  зафиксирована). Задвоение только завышает `exec_ms`, поэтому не могло
  скрыть необъяснённое ожидание — проверка «объясняется остановкой
  соседнего воркера» при завышенном значении лишь строже. Вывод раздела
  6.5 (52 из 52 объяснены) сохраняется.
- **R3 — формулировка инварианта в дельта-спеке.** Требование «Неконвойная
  запись общих строк спек» дополнено: инвариант распространяется на
  детерминированные данные по уникальному ключу и не распространяется на
  зависящие от порядка обработки значения — владелец (`file_id`) строк
  контейнеров без своего файла с заголовком capability и выбор таблицы
  среди дублей имени, отличающихся регистром, при связывании упоминаний
  кода. Формулировка приведена в соответствие с приёмкой 4.4 (разделы
  6.3, 6.6).

Верификация после правок: `gofmt -l` — пусто; `go build ./...`, `go vet`
(в том числе `-tags=integration` для store и indexer) — без замечаний;
unit-тесты ok; integration-тесты ok — store: `TestSpecContainerLookup_*`,
`TestSpecWrites_*`, `TestUpsertSpecChange_*` (69,8 с), indexer:
`TestInitUpdate_SpecTreeLockFreeUpdate` (2,9 с); `openspec validate` —
valid. Сборка 1756 содержит прежний учёт времени (R2 — только метрика):
правка попадёт в бинарник при следующей сборке пользователя, повторная
приёмка не требуется.

### 2.3 Инструмент приёмки `Tests/Temp/spec-advisory-accept/main.go` (временный)

- `dump <outdir> <dsn>` — 13 датасетов TSV по бизнес-ключам (без суррогатных id) и
  `summary.txt` (счётчики таблиц, N, NULL-векторы, последние scan_runs, advisory-
  вызовы `pg_stat_statements` с разбивкой по базам).
- `compare <dirA> <dirB>` — строгий дифф-мультимножество по бизнес-ключам;
  колонки-пути файлов (`file_id` победителя дублей slug'а в ветках) — «мягкие»
  (статус SOFT с примерами); exit code 1 при строгом расхождении. Самопроверка
  инструмента: изменение статуса change → DIFF/exit 1; изменение пути файла
  владельца capability → SOFT/exit 0.

## 3. Верификация

| Проверка | Результат |
|---|---|
| `go build ./...`, `go vet ./...` | ok |
| `go test ./internal/store/... ./internal/indexer/... -count=1` | ok (store 0.6 s, indexer 4.5 s) |
| `go test ./internal/store/... ./internal/indexer/... -tags=integration -count=1` | ok (store 447 s, indexer 305 s), падений нет |
| `TestSpecWrites_ConcurrentStress -count=3` | 3/3 PASS |
| Контроль чувствительности: те же тесты против HEAD-версии `db_upsert_spec.go` | падают 2.1, 2.3, 2.5/(в), 2.7 (лока берётся / UpdateCtx упирается в таймаут 10 с); 2.2 и 2.4 проходят и на старом коде — их семантика сохранена |
| Замер 2.5/(в) на PG 18.1 | upsert потомка под держимой строкой контейнера — 10.9 мс (без ожидания COMMIT держателя: `DO UPDATE` держит `FOR NO KEY UPDATE`, совместимый с `FOR KEY SHARE`) |

**После доработки D1′/D1″ (задача 2.10):**

| Проверка | Результат |
|---|---|
| `go build ./...`, `go vet ./...`, `go vet -tags=integration ./internal/store/... ./internal/indexer/...` | ok; `gofmt -l` по изменённым файлам — пусто |
| `go test ./internal/store/... ./internal/indexer/... -count=1` | ok (store 0.7 s, indexer 5.8 s) |
| `go test ./internal/store/... ./internal/indexer/... -tags=integration -count=1` | ok (store 377 s, indexer 298 s), падений нет (`Tests/Temp/spec-convoy-int2.log`) |
| `TestSpecWrites_ConcurrentStress -count=3` | 3/3 PASS |
| `TestSpecContainerLookup_AutonomousCommit`: (е) файл-потомок при открытой транзакции файла-листа | 0.07 с; (г) первый промах под исчерпанным пулом 2.001 с (бюджет), второй — единицы мс |
| Чувствительность: симуляция кода без D1′ (автономная попытка отключена, fallback всегда) | падают 2.9/(а) «строка не видна до COMMIT», 2.9/(б) «скелет удалён откатом», 2.9/(г) «первый промах без ожидания бюджета», 2.9/(е) «потомок ждёт COMMIT листа»; (в), (д) и остальные тесты проходят (`Tests/Temp/spec-convoy-firstround-sim.log`) |

**После сужения ключа лока (задача 2.12):**

| Проверка | Результат |
|---|---|
| `go build ./...`, `go vet -tags=integration ./internal/store/... ./internal/indexer/...` | ok; `gofmt -l` по изменённым файлам — пусто |
| `go test ./internal/store/... ./internal/indexer/... -count=1` | ok (store 0.6 s, indexer 4.8 s) |
| `go test ./internal/store/... ./internal/indexer/... -tags=integration -count=1` | ok (store 399 s, indexer 172 с), падений нет (`Tests/Temp/spec-convoy-rowscope-int-store.log`, `…-int-indexer2.log`) |
| `TestSpecContainerLookup_RowScopedLock`, `TestSpecWrites_ConcurrentStress` `-count=3` | ok |
| Чувствительность: 2.11 на коде с ключом конфигурации | падает подтест (а) «соседи остановившегося создателя встали в очередь» (`Tests/Temp/spec-convoy-rowscope-oldkey.log`) |

Побочный эффект прогона integration-suite: тесты desc-LSA перезаписывают
`internal/indexer/desc_lsa_state.json` (`retry_fingerprint`) и
`desc_lsa_model.bin` в каталоге пакета — оба файла tracked, после suite их нужно
возвращать к HEAD (`git checkout --`). Удаление `desc_lsa_model.bin` (сделано
по ошибке в предыдущей фазе) роняет `TestRegTableIndexing` («desc-lsa: model
load error») — первый прогон indexer-suite после сужения ключа упал только на
этом; после восстановления файла из HEAD suite зелёный. Это поведение
существующих тестов, к change не относится.

## 4. Baseline (задача 4.1) — индекс build 1753

Источник: `scan_run id=82` (2026-12-10 23:57:47 → 2026-12-11 01:44:19,
files_indexed=205 814, errors=0). Выгрузка:
`Tests/Temp/spec-advisory-baseline/` (13 TSV, каждый совпадает со счётчиками
таблиц) + `summary.txt`.

| Таблица | Строк |
|---|---|
| spec_configs | 15 |
| spec_capabilities | 3 187 |
| spec_requirements | 20 325 |
| spec_scenarios | 34 610 |
| spec_usecases | 702 |
| spec_usecase_steps | 4 855 |
| spec_changes | 656 |
| spec_change_delta | 2 584 |
| spec_code_mentions | 159 931 |
| symbols (entity_type = 'spec') | 24 710 |
| relations (source_type LIKE 'spec\_%') | 136 677 |

- N — уникальных контейнеров-предков (`count(DISTINCT parent_id)` по
  spec_capabilities) = **235**; предел advisory-вызовов 12 × N + 60 = **2 880**.
- `search_vector IS NULL` по spec_configs / capabilities / requirements /
  scenarios / changes / usecases = 0.
- Конфигураций без продукта = 0, дублей таких корней = 0.
- Advisory-окно с reset 2026-12-10 14:54:03 (три full rebuild 1751/1752/1753):
  62 536 вызовов `pg_advisory_xact_lock`, Σ 7 091.4 с → на rebuild
  **20 845 вызовов × 113.4 мс = 2 363.8 с**.

## 5. Наблюдения вне scope (кандидаты на отдельные баг-репорты)

1. **`GetOrCreateSpecConfig` не сериализует создание конфигурации для корня без
   продукта.** Сериализация и поиск по ключу выполняются только при
   `dsProductID > 0 && rootDir != ""`; при `dsProductID = 0` каждый промах
   вставляет новую строку, а уникальный индекс `(ds_product_id, root_dir)` дубль
   не отсекает (NULL ≠ NULL). При parallel=12 первая параллельная волна spec-файлов
   создаёт по строке `spec_configs` на файл (воспроизведено на тестовом дереве без
   продукта: 8 строк `spec_configs` вместо 1, число зависит от interleaving). На
   корпусе не проявляется (`spec_configs_without_product = 0`); тест 2.7 обходит
   это каталогом `fa-*`.
2. **`stats.SpecChangeDeltas` не попадает в итоговую статистику прогона** —
   счётчик инкрементируется в `parseChangeDelta`, но `mergeScanStats` его не
   переносит (InitCtx вернул 0 при 8 delta-файлах). В тесте 2.7 дельты проверены
   по таблице.
3. Integration-тесты desc-LSA пишут sidecar-файлы в каталог пакета
   `internal/indexer` (см. конец раздела 3) — загрязняет рабочее дерево после
   каждого прогона suite.
4. **Владелец строк-контейнеров недетерминирован** (`spec_capabilities.file_id`
   строк без заголовка): контейнер берёт `file_id` конфигурации на момент
   создания, `UpdateSpecConfig` позже подменяет владельца конфигурации на
   `config.yaml`, и кто успел — зависит от порядка walk (раздел 6.6). На
   запросы не влияет. Кандидат — детерминировать владельца скелетов.
5. **Конвой `GetOrCreateSpecConfig`** (ключ
   `spec-config-key/<product>/<rootDir>`; лок берётся в файловой транзакции и
   живёт до её COMMIT): единичные ожидания 1.5–2 с на usecase-/change-файл
   (в прогоне 1756 — 3 usecase-файла fa-custody, 2 change-файла fa-factoring).
   Тот же сюжет, что был у контейнеров до D1/D1′; на full rebuild вклад мал.
6. **I/O-остановки бьют по всем воркерам одновременно** — кластеры записей
   разных воркеров с одинаковым `copy_ms` в per-file профиле, совпадающие с
   фазами чекпойнтов; среда сервера, не код индексатора (ветка 6 part-3).
7. **Строка файла в `files` при обновлении файла получает новый id** вместо
   обновления прежней строки (инкрементальные прогоны: 3351030 → 3402466 →
   3402467 для одного spec-файла). Идентификаторы `files.id` нестабильны
   между прогонами — на них нельзя ссылаться извне дольше одного прогона.
   На приёмку не влияет: выгрузка и дифф идут по бизнес-ключам.
8. **Spec-LSA не переобучается на инкрементальном прогоне с изменённым
   spec-файлом:** решение `decideLSARetrain` — отложить обучение; в
   `spec_lsa_state.json` сохранён `pending: 142`, отпечаток и время обучения
   прежние. После возврата файла состояние не менялось (корпус совпал с
   обученным). Влияние отложенного обучения на семантический поиск не
   исследовалось — вне scope.

## 6. Приёмка на корпусе (задачи 4.2–4.5)

Порядок для прогона после изменения (4.2 выполняет пользователь):

1. `pg_stat_statements_reset()` до запуска; конфиг сервера и per-file профилировщик
   — по чек-листу part-3; `codebase update --modified=false` сборкой с новым
   buildNumber.
2. Срез advisory сразу после завершения:

   ```
   go run ./Tests/Temp/spec-advisory-accept stats "host=localhost port=5435 user=postgres password=123456 dbname=codebase sslmode=disable"
   ```

3. Выгрузка после прогона и дифф с baseline:

   ```
   go run ./Tests/Temp/spec-advisory-accept dump Tests/Temp/spec-advisory-after "host=localhost port=5435 user=postgres password=123456 dbname=codebase sslmode=disable"
   go run ./Tests/Temp/spec-advisory-accept compare Tests/Temp/spec-advisory-baseline Tests/Temp/spec-advisory-after
   ```

Критерии:

| Критерий | Ожидание |
|---|---|
| advisory-вызовы за прогон (задача 4.3) | ≤ C + 12×N + 60 = 6 127, где C — строки `spec_capabilities`, N = 235 (исходная оценка «≤ 2 880» снята прогоном 1754, раздел 6.2); Σ времени ≤ 120 с; каждый `spec.md` с exec > 1 с объясняется I/O-остановкой соседнего воркера (необъяснённых — 0) |
| Эквивалентность данных (4.4) | compare: все датасеты OK (SOFT только по колонкам-путям дублей, с разбором примеров); счётчики = baseline; `search_vector IS NULL` = 0 |
| Инкрементальный update (4.5) | no-op: errors=0, advisory ≈ 0; изменённый spec.md пересоздаётся; возврат файла — без ошибок — **выполнено**: advisory 0 / 1 / 1 вызов (раздел 6.7) |
| Логи прогона и сервера | нет 40P01 (deadlock) и 23505 (duplicate key) |

### 6.1 Прогон 4.2 — build 1754, scan_run id=83

- 2026-12-11 19:05:33 → 20:56:38 = **6 665 с** (1753: 6 451 с; +3,3 % — внутри
  разброса walk-фазы ±12 %; per-file профилировщик был включён, его накладные
  расходы ~1 %). files scanned 206 559, indexed 205 814, **errors=0**, лог
  `indexer_errors_20261211_190534.log` чистый.
- Конфиг сервера (`Tests/Temp/spec-advisory-after-server-config.txt`): reset
  2026-12-11 18:54:55.454; shared_buffers 4 ГБ, max_wal_size 8 ГБ, min_wal_size
  1 ГБ, checkpoint_timeout 900 с, synchronous_commit off — всё
  `configuration file`, совпадает с условиями прогонов 1751–1753.
- Серверное время за прогон 47 922 с (baseline ≈ 46 000 с): COPY 42 461 с
  (39 291), advisory 1 540 с (2 364), INSERT files 1 810 с (2 237), include
  884 с (978), FTS update 315 с (456), прочее 935 с. Топ-30 —
  `Tests/Temp/spec-advisory-after-top30.txt`.
- Чекпойнты: 8 за прогон (6 «wal», 1 «wal time», 1 «time»), встык; longest fsync
  до 125.6 с — картина та же, что в part-3 (раздел 6).
- Лог сервера за окно прогона: deadlock (40P01) — 0, duplicate key (23505) — 0;
  единственный ERROR — «canceling autovacuum task» (автовакуум pg_toast, штатно).

### 6.2 Сверка advisory (4.3)

Источник: `pg_stat_statements`, queryid 5293927807625851446, db `codebase`,
reset 18:54:55, один rebuild в окне (`Tests/Temp/spec-advisory-after-stats.txt`).

| Метрика | Baseline (1751–1753) | После (1754) | Критерий 4.3 | Итог |
|---|---|---|---|---|
| Вызовы за rebuild | 20 845 | **1 929** | ≤ 12×N+60 = 2 880 | норма (ожидание «300–800» превышено) |
| Σ времени | 2 363.8 с | **1 539.8 с** (−35 %) | ≤ 120 с | **не достигнут** |
| Среднее / максимум | 113.4 мс / — | 798.2 мс / 11.0 с | — | — |

Состав по per-file профилю (`Tests/Temp/spec-advisory-profile-decompose.txt`,
бакет `exec_ms` — в нём сидят ожидания advisory-лока):

| Класс файлов | Файлов | exec Σ, с | Доля |
|---|---|---|---|
| `specs/**/spec.md` | 3 041 | 1 483.9 | 96.4 % |
| файлы `changes/**` | 3 376 | 56.0 | 3.6 % |
| `openspec/config.yaml` | 15 | 4.1 | 0.3 % |
| прочие openspec | 1 205 | 0.7 | 0.05 % |

Σ = 1 544.7 с ≈ 1 539.8 с из `pg_stat_statements` — ожидания почти целиком
в spec.md. Из 3 041 spec.md файлов 1 273 прошли без лока (exec ≤ 1 мс,
read-first), 1 768 — с локом; гистограмма ожидания: ≤ 100 мс — 71 файл,
≤ 1 с — 1 377, ≤ 10 с — 312, > 10 с — 8. По продуктам: fa-reports (3 760
openspec-файлов одной волной) — 1 270.2 с (83 %), fa-contracts — 113.4 с,
fa-contracts-11017 — 70.7 с, fa-contracts-11016 — 42.1 с, fa-payments — 25.3 с,
fa-generalledger — 14.5 с.

**Диагноз: остался «конвой промахов контейнеров».** На полном rebuild
родительский контейнер невидим другим транзакциям до COMMIT создателя. Файлы
одного поддерева walk выдаёт 12 воркерам одновременно, поэтому ~58 % spec.md
файлов (1 768 из 3 041) промахиваются хотя бы на одном предке (до 12 промахов
на контейнер — отсюда 1 929 ≈ 235 × 8 вместо «числа контейнеров») и встают в
очередь на единый advisory-лок `spec-config/<configID>`, который держатель
не отпускает до COMMIT своей файловой транзакции. Очередь «поездом» даёт
среднее 798 мс и остановки до 11 с, когда заблокированы все 12 воркеров.
Change убрал половину конвоя — часть change-файлов (≈ −850 с), но не часть
spec.md. Оценка design (F3: 300–800 вызовов, Σ ≤ 120 с) для полного rebuild
оказалась неверной: она исходила из «одного промаха на контейнер», а промах
делает каждый файл, обработанный до COMMIT создателя. Для инкрементального
режима (контейнеры существуют и полны) путь read-first должен давать 0 локов —
не измерялось (4.5).

### 6.3 Эквивалентность данных (4.4)

Выгрузка `Tests/Temp/spec-advisory-after/` (13 датасетов, каждый совпадает со
счётчиками таблиц), дифф с baseline —
`Tests/Temp/spec-advisory-after-compare.log`.

- Счётчики = baseline: capabilities 3 187, requirements 20 325, scenarios
  34 610, usecases 702, usecase_steps 4 855, changes 656, change_delta 2 584,
  code_mentions 159 931, symbols(spec) 24 710, relations(spec) 136 677.
- Строгий дифф = 0: configs, requirements, scenarios, change_delta,
  code_mentions, usecases, usecase_steps, symbols_spec(+counts),
  relations_spec_counts. `search_vector IS NULL` = 0 по 6 spec-таблицам.
- Расхождения — три класса, все являются недетерминированностью порядка
  обработки, существовавшей до change (правки change не касаются этих путей):
  1. **capabilities, 10 строк-контейнеров** — отличается только файл-владелец
     (`config.yaml` ↔ `proposal.md` change): контейнер получает
     `spec_configs.file_id` на момент создания, а `UpdateSpecConfig` меняет
     его позже. В самом baseline владельцы внутри одного родителя уже разные
     (9 × config.yaml + 1 × proposal.md) — признак зависимости от порядка.
  2. **changes, 1 строка** — владелец не-authoritative change
     (`concept.md` ↔ `umbrella.md`): строку создаёт первый обработанный файл.
  3. **relations, 249 строк `references_code → sql_table`** — выбор среди
     дубликатов имени, различающихся регистром (36 имён с 2–4 вариантами в
     `symbols`, например `tCRD_Account_Sync` × 1408 / `tCrd_Account_Sync` × 12):
     резолвер `FindLatestSQLTableIDsByNames` при равном приоритете берёт
     `id DESC` (`internal/store/db_lookup_sql.go:155`), то есть зависит от
     порядка вставки. Свертка без учёта регистра: остаток 0/0
     (`Tests/Temp/spec-advisory-diff-classify.txt`).

### 6.2b Вторая сборка — build 1755 (после D1′/D1″), scan_run id=84

- 2026-12-12 09:13:17 → 11:19:49 = **7 592 с** (1754: 6 665; 1753: 6 451):
  walk+save 5 562 с (4 502 / 4 372), post-processing 1 974 с. errors=0,
  deadlock / duplicate key — 0. Конфиг сервера тот же (reset 09:11:08.880).

| Метрика | Baseline (1751–1753) | 1754 read-first | **1755 D1′/D1″** | Критерий 4.3 |
|---|---|---|---|---|
| Вызовы advisory за rebuild | 20 845 | 1 929 | **3 533** | ≤ C + 12×N + 60 = 6 127 — норма (ожидание ≈ 3 300) |
| Σ advisory | 2 363.8 с | 1 539.8 с | **337.2 с** | ≤ 120 с — **не достигнут** |
| Среднее / максимум | 113.4 мс | 798.2 мс / 11.0 с | 95.4 мс / 16.7 с | — |
| exec-бакет `spec.md` | — | 1 483.9 с | **450.7 с** | — |
| `spec.md` с ожиданием > 1 с | — | 320 | **91** | — |

**Почему прогон длиннее.** Прирост не в spec-пути: COPY 53 456 с (42 461),
commit 2 555 с (1 085), include 1 742 с (884) — по всем языкам; медианы те же
(copy 5.14 против 5.08 мс). «Ядро» — файлы с copy ≤ 1 с в обоих прогонах
(192 548 шт.) — стало быстрее: Σ 6 311 → 4 012 с (−36 %). Весь прирост — «хвост»:
104 файла с copy > 30 с дали Σ 5 356 с против 1 741 с на тех же файлах в 1754
(`WDealT.pas` 0.3 → 124 с). Лог сервера: 8 чекпойнтов встык, total 912–1 332 с
(в 1754 — 520–975), longest fsync 42 / 146 / 168 с (максимум 125.6), warning
«autovacuum worker took too long to start». Это I/O-состояние машины, а не
эффект change (exec-бакет, где живут изменения, упал на 62 %). Разбор:
`Tests/Temp/spec-profile-compare-1v2.txt`.

**Откуда 337 с.** Statement лока I/O не делает — его время чистое ожидание
очереди. Разбор окон профиля (`Tests/Temp/spec-profile-window`): держатель —
автономная транзакция, вставка/COMMIT которой встал на I/O (seq 200308:
19.1 с; upsert контейнеров в `pg_stat_statements`: 3 408 вызовов, 133 с,
max 19.1 с); за ним на **общем для конфигурации** ключе ждут файлы, созда-
ющие *другие* строки — 12 файлов (seq 200312–200323) по 8.6 с = 103 с, каждый
из них создавал свой скелет листа, соперником по строке не был; аналогично
seq 200753–200761 (4 × ≈ 4.9 с), 200172 (10.9 с). Итог: очередь × столлы I/O.
Устраняется сужением ключа лока до строки
(`spec-config/<configID>/<capability_name>`): тогда ждут только соперники той
же строки (у листа создатель один; у контейнера-родителя — братья, пришедшие
до COMMIT создателя), ожидание — единицы–десятки секунд.

### 6.3b Эквивалентность данных — вторая сборка

`Tests/Temp/spec-advisory-after2/`, `spec-advisory-after2-compare.log`,
`spec-advisory-diff-classify2.txt`. Счётчики = baseline; строгий дифф = 0 по
11 датасетам (включая changes — строго); те же два класса недетерминированности:
capabilities SOFT — 7 строк-владельцев контейнеров; relations — 346 строк
`references_code → sql_table` с выбором регистра дубля (43 имени с вариантами),
свертка без учёта регистра 0/0. `search_vector IS NULL` = 0.

### 6.5 Третья сборка — build 1756 (ключ лока — строка), scan_run id=85: advisory (4.3)

- 2026-12-12 13:05:46 → 14:54:56 = **6 590 с** (1754: 6 665; 1755: 7 592):
  walk+save 4 512 с (4 502 / 5 562), пост-обработка 2 034 с. errors=0,
  deadlock / duplicate key — 0. Конфиг сервера тот же
  (`Tests/Temp/spec-advisory-after-server-config3.txt`, reset 13:04:10.535:
  checkpoint_timeout 900 с, max_wal_size 8192 MB, min_wal_size 1024 MB,
  shared_buffers 524 288 × 8 kB, synchronous_commit off).

| Метрика | Baseline (1751–1753) | 1754 | 1755 | **1756 ключ строки** | Критерий 4.3 |
|---|---|---|---|---|---|
| Вызовы advisory за rebuild | 20 845 | 1 929 | 3 533 | **3 417** | ≤ C + 12×N + 60 = 6 127 — норма |
| Σ advisory | 2 363.8 с | 1 539.8 с | 337.2 с | **49.1 с** | ≤ 120 с — **достигнут** |
| Среднее / максимум | 113.4 мс | 798.2 мс / 11.0 с | 95.4 мс / 16.7 с | 14.4 мс / 3 690 мс | — |
| exec-бакет `spec.md` | — | 1 483.9 с | 450.7 с | **289.9 с** | — |
| `spec.md` с exec > 1 с | — | 320 | 91 | **52** | — |
| из них без I/O-соседа | — | н/д | 13 | **0** | 0 |

Окно `pg_stat_statements` = один rebuild (всего 47 315.7 с / 2 827 017
вызовов; `Tests/Temp/spec-advisory-after3-stats.txt`,
`spec-advisory-after3-pgstat.txt`): upsert контейнера (`INSERT INTO
spec_capabilities … ON CONFLICT … DO UPDATE`) — 3 316 вызовов / 221.9 с
(mean 66.9 мс, max 11 965 мс); read-first SELECT — 13 993 / 80.6 с; pre-lock
`FOR KEY SHARE` — 2 612 / 15.7 с; upsert capability с атрибутами — 3 028 /
77.3 с; `INSERT INTO spec_changes … DO NOTHING` — 3 368 / 51.3 с; чтение
после конфликта — 2 712 / 19.7 с; UPDATE authoritative — 470 / 3.8 с; COPY
spec_code_mentions 737 с, spec_requirements 504 с, spec_scenarios 429 с.
Разложение exec по классам (`Tests/Temp/spec-advisory-after3-decompose.txt`):
spec_md 289.9 с, change_file 26.8 с, openspec_other 7.7 с, config_yaml 1.2 с;
всего по openspec-файлам 334.8 с (1755: 592.8).

**Остаток exec `spec.md` — I/O-остановки, не advisory-очередь**
(`Tests/Temp/spec-advisory-after3-stallcheck.txt`; пробник
`Tests/Temp/spec-profile-stallcheck` — для каждой записи с exec > порога ищет
в окне ±14 seq чужую запись с copy/query/commit ≥ 0,7 × exec):

- все 52 `spec.md` с exec > 1 с имеют такого соседника, необъяснённых — 0
  (в профиле 1755 — 13: та самая очередь за держателем). Примеры групп
  остановок (seq / exec): 200017, 200020 — по 11.97 с; 200100–200102 — по
  10.26 с; 199816, 199821 — по 8.67 с; 109455–109460 — шесть файлов по 4.8 с;
  45687, 45689, 45724 — по 4.92 с;
- ожидание больше 3 690 мс не может быть advisory-ожиданием — таков максимум
  advisory-оператора за прогон; Σ advisory (49.1 с) много меньше суммы
  ожиданий top-40 `spec.md` (≈ 215 с), а времени upsert'а контейнера
  (221.9 с) она соответствует: остановка бьёт прямо по statement'у вставки
  контейнера одновременно с copy/query/commit соседних воркеров (окна seq
  109446–109460, 45678–45727, 67378–67386, 32189–32206, 199444–199449,
  199807–199821, 200008–200023, 200096–200105, 200598–200609);
- Σ exec, объяснённый остановками, — 257.7 с; необъясненный 11.0 с — 3
  usecase-файла fa-custody (1.5–1.8 с; конвой `GetOrCreateSpecConfig`) и 3
  записи прочих классов (1 `.lst`; 2 change-файла fa-factoring, 1.8–2.1 с).

Лог сервера за прогон (`Tests/Temp/spec-advisory-after3-pglog.txt`):
40P01 / 23505 / FATAL — нет; 8 чекпойнтов `wal` встык (13:08:40 → 14:52:41),
total 549–877 с, sync до 259 с, longest fsync 182.6 с (дважды) — та же
I/O-картина, что в part-3 (раздел 6).

Итог 4.3: число вызовов и Σ времени — в норме; требование «нет очереди за
остановившимся держателем другой строки» выполнено (необъяснённых ожиданий
`spec.md` — 0). Трактовка третьего пункта критерия согласована с
пользователем 2026-12-12.

### 6.6 Эквивалентность данных — третья сборка (4.4c)

`Tests/Temp/spec-advisory-after3/` (13 датасетов; каждый совпадает со
счётчиками таблиц), `spec-advisory-after3-compare.log`,
`spec-advisory-diff-classify3.txt`.

- Счётчики = baseline: spec_configs 15, capabilities 3 187, requirements
  20 325, scenarios 34 610, usecases 702, usecase_steps 4 855, changes 656,
  change_delta 2 584, code_mentions 159 931, symbols(spec) 24 710,
  relations(spec) 136 677; `count(DISTINCT parent_id)` = 235;
  `search_vector IS NULL` = 0 по 6 spec-таблицам; конфигов без продукта 0.
- Строгий дифф = 0 по 11 датасетам (включая changes).
- **capabilities, SOFT 11 строк-контейнеров без заголовка** — отличается
  только владелец (`file_id`): `accrual-core/base-algorithms/*` в fa-contracts;
  baseline — `openspec/config.yaml`, теперь —
  `changes/archive/2026-08-17-bki-json-timezone/proposal.md` (в 1754 — 9
  строк с владельцем `…bki-card-overdue-sameday/proposal.md`, в 1755 — 7
  строк). Механизм: вставка контейнера берёт `file_id` из `spec_configs` на
  момент создания (`db_upsert_spec.go:169`); `GetOrCreateSpecConfig` создаёт
  строку конфигурации с `file_id` первого встреченного spec-файла продукта
  (каталог `changes/` в обходе идёт раньше `config.yaml`),
  `UpdateSpecConfig` позже заменяет владельца на `config.yaml`. До change
  общий advisory-лок `spec-config/<configID>` случайно ставил каждое
  создание контейнера за COMMIT `config.yaml`; теперь это гонка этапа walk.
  Атрибуты строк идентичны (title пуст, line_start 1, line_end 0); на запросы
  не влияет — владелец используется как запасной источник продукта/ветки
  (`JOIN files`), обе записи в одном корне продукта. В БД 1756 контейнеров
  без заголовка с владельцем ≠ `config.yaml`: fa-factoring 29 (все; так же в
  baseline), fa-contracts 13, fa-administrator 2.
- **relations, 372 строки `references_code → sql_table`** — тот же класс,
  что в 6.3/6.3b: выбор регистра дубля таблицы; свертка без учёта регистра —
  остаток 0/0.

Класс «владелец строк-контейнеров» рассмотрен с пользователем 2026-12-12 и
принят как существовавшая недетерминированность (наблюдение 5.4).

### 6.7 Инкрементальный режим (4.5), part-3 (4.6)

part-3 (4.6) обновлён 2026-12-12: раздел «Доработка 2026-12-12» (таблица
трёх прогонов, разбор промежуточных, классы недетерминированности, остатки),
ветка «Advisory-конвой спек-конфигов» закрыта, раздел 6 дополнен, приоритетный
список и чек-лист замера актуализированы.

Инкрементальный `codebase update` (4.5) выполняет пользователь на сборке
1756 (решение 2026-12-12): перед каждым прогоном —
`pg_stat_statements_reset()`, после — `spec-advisory-accept stats` в
`Tests/Temp/spec-advisory-inc{1,2,3}.txt`. Прогоны: (1) без изменений;
(2) с добавленным требованием в один `spec.md`; (3) после возврата файла.
Ожидания: no-op — files updated 0, advisory 0–30 вызовов, ожидание ≈ 0;
после изменения — requirements 20 326 / scenarios 34 611 (исходно 20 325 /
34 610), errors=0; после возврата — исходные числа.

**Результаты (2026-12-12, build 1756, три прогона пользователя).** Во всех
прогонах errors=0; в логе сервера за окна прогонов нет 40P01/23505.

| Прогон | scan_run | Файлы | advisory за прогон | Счётчики после прогона |
|---|---|---|---|---|
| 1. Без изменений | id=86, 20:40:17 → 20:42:40 | indexed 0, updated 0 | **0 вызовов**, 0 с | = baseline: capabilities 3 187, requirements 20 325, scenarios 34 610, changes 656, code_mentions 159 931 |
| 2. Добавлено требование (тело и сценарий с GIVEN/WHEN/THEN) в `FA/fa-generalledger/openspec/specs/infrastructure/spec.md` | id=87, 21:04:45 → 21:05:42 | indexed 1, updated 1 | **1 вызов**, 0,01 мс | requirements **20 326**, scenarios **34 611**; остальные без изменений |
| 3. Файл возвращён (`git checkout`) | id=88, 21:12:39 → 21:13:36 | indexed 1, updated 1 | **1 вызов**, 0,01 мс | = baseline |

Длительность прогонов: 203 / 83 / 85 с (walk 65 / 10 / 11 с, пост-обработка
67 / 39 / 38 с). Ожидания задачи 4.5 выполнены (no-op — 0–30 вызовов;
после изменения — 20 326 / 34 611; после возврата — исходные числа).

Состав advisory: локов контейнеров и change-строк нет вовсе; единственный
вызов в прогонах 2 и 3 — ключ `spec-config-key/<product>/<rootDir>`
процедуры `GetOrCreateSpecConfig` при обработке изменённого spec-файла
(наблюдение 5.5). `GetOrCreateSpecConfig` в окне прогона 2 вызвана ровно один
раз (её чтение `spec_configs` по продукту — 1 вызов), путь промаха
контейнера не срабатывал ни разу — контейнеры цепочки найдены чтением.

Прогон 2, состав: новое требование — id 332780, строки 630–639, порядок 53,
вектор поиска построен; сценарий — id 564565, строки 634–639,
GIVEN/WHEN/THEN заполнены; capability `infrastructure` (id 538324) — та же
строка, атрибуты переписаны, в ней 53 требования. В файле 53 требования /
88 сценариев / 473 упоминания кода; вставлено 142 строки. Per-file профиль
(`Tests/Temp/spec-advisory-inc.ndjson`): parse 1 063 мс = copy 743 +
query 247 + exec 2 + commit 0.

Прогон 3, возврат: SHA-256 файла в базе — `8ee67480…b481`, размер
122 728 байт — совпадает с хешем до изменения; тестовых требования и
сценария в индексе нет; в файле 52 требования / 87 сценариев / 473
упоминания; висячих требований, сценариев и capabilities — 0. Per-file
профиль: parse 284 мс = copy 182 + query 74 + exec 0 + commit 1.

Эквивалентность после цикла: `compare Tests/Temp/spec-advisory-after3
Tests/Temp/spec-advisory-inc3` — **все 13 датасетов strict OK** (данные
возвращены точно в состояние после полного rebuild 1756, включая связи
переиндексированного файла); `compare` с baseline — те же два известных
класса, что в 6.6 (SOFT capabilities 11 — владелец строк-контейнеров;
relations 372 — регистр дубля), новых расхождений нет. `search_vector IS
NULL` = 0 по 6 таблицам после всех трёх прогонов.

Состав окна no-op (13 642 выз. / 164 с серверного времени): операторов с
advisory-локом нет; спек-пост-обработка идёт чтениями — read-first SELECT
5 568 выз. по 0,03 мс, `UPDATE spec_capabilities SET parent_id` 3 187 выз. /
4,7 с; из спек-операторов самый тяжёлый — запрос профиля конфигурации
(`config_root`), 30 выз. / 15,6 с.

Побочные наблюдения (вне scope, пункты 7 и 8 раздела 5): строка файла в
`files` при обновлении пересоздаётся с новым id (3351030 → 3402466 →
3402467); spec-LSA на инкрементальном прогоне не переобучается — после
прогона 2 сохранено `pending: 142` (обучение отложено), после возврата
файла состояние не менялось (корпус совпал с обученным).

Файлы: `Tests/Temp/spec-advisory-inc{1,2,3}.txt` (статистика advisory),
`spec-advisory-inc{1,2}-pgstat.txt` (состав окна),
`spec-advisory-inc.ndjson` (per-file профиль), `spec-advisory-inc3\`
(выгрузка), `spec-advisory-inc3-compare-baseline.log`,
`spec-advisory-inc3-compare-after3.log`.

## 7. Соответствие плану и отклонения

- Все правки продукта сосредоточены в `internal/store/db_upsert_spec.go`, как
  задано design (D1–D5); схема не менялась, `CurrentSchemaVersion` не менялся.
- Отклонений от задач в коде нет. Уточнения, найденные при реализации:
  - в задаче 2.7 счётчик delta проверяется по таблице, а не по
    `stats.SpecChangeDeltas` (наблюдение 5.2);
  - тест 2.7 размещает дерево в каталоге `fa-convoy`, чтобы файлы резолвились в
    продукт (наблюдение 5.1), — иначе параллельный Init создавал бы дубли
    `spec_configs`.
- **Отклонение по приёмке:** критерий задачи 4.3 «Σ времени ≤ 120 с» на полном
  rebuild первой сборки не достигнут (1 539.8 с, раздел 6.2) — оценка числа
  промахов в design (F3) занижена. По решению пользователя доработка выполнена
  в рамках change (D1′/D1″, раздел 2.4): артефакты proposal/design/spec/tasks
  обновлены, добавлены задачи 1.5, 1.6, 2.9, 2.10, 3.2, 4.2b; критерий 4.3
  переформулирован (вызовы ≤ C + 12 × N + 60). Дополнительное отклонение от
  первоначального design: изменён `internal/indexer/indexer_spec.go` (лист в
  цепочке контейнеров) и `internal/store/db.go` (поле `specConfigLocks`).
- **Второе отклонение по приёмке:** критерий «Σ ≤ 120 с» не достигнут и на
  второй сборке (337.2 с, раздел 6.2b) — очередь на общем для конфигурации
  ключе за остановившимся держателем. По решению пользователя ключ лока сужен
  до строки (раздел 2.5): добавлены задачи 1.7, 2.11, 2.12, 3.3, 4.2c, 4.4c;
  критерий 4.3 дополнен (нет групп `spec.md` с одинаковым ожиданием). Ожидание
  по сужению — оценка, **подтверждена прогоном 1756** (раздел 6.5).
- **Итог приёмки (третья сборка, 1756):** критерий 4.3 достигнут — 3 417
  вызовов ≤ 6 127, Σ 49.1 с ≤ 120 с, необъяснённых ожиданий `spec.md` — 0
  (раздел 6.5); данные эквивалентны baseline (раздел 6.6). Третий пункт
  критерия 4.3 переформулирован по согласованной с пользователем трактовке:
  вместо «нет групп файлов с одинаковым ожиданием» — «каждый `spec.md` с
  exec > 1 с объясняется I/O-остановкой соседнего воркера» (проверка —
  пробник `Tests/Temp/spec-profile-stallcheck`): близкие ожидания встречаются
  и при I/O-остановке, бьющей по всем воркерам сразу, — она не является
  очередью за держателем.
- **Принятый класс расхождений:** владелец строк-контейнеров без заголовка
  (11 строк, раздел 6.6) — недетерминированность, существовавшая до change;
  на запросы не влияет. Детерминирование владельца — отдельный кандидат
  (наблюдение 5.4).
- Сводка трёх приёмочных прогонов: advisory 20 845 выз. / 2 363.8 с (baseline)
  → 1 929 / 1 539.8 с (1754) → 3 533 / 337.2 с (1755) → **3 417 / 49.1 с**
  (1756); данные во всех трёх эквивалентны baseline.
- **Инкрементальный режим (4.5):** три прогона пользователя на сборке 1756 —
  без изменений, с добавленным требованием, после возврата файла; errors=0,
  advisory 0 / 1 / 1 вызов (единственный вызов — `GetOrCreateSpecConfig`,
  наблюдение 5.5); после возврата файла все 13 датасетов строгого диффа с
  состоянием после полного rebuild совпали (раздел 6.7).
- **Код-ревью (2026-12-12):** открытых дефектов нет; замечания R1–R3 (Low)
  приняты и исправлены (раздел 2.6), отклонённых нет; добавлены и закрыты
  задачи 1.8 и 4.8.
- Открытых задач нет; все 35 задач tasks.md выполнены. Далее — архивация
  change.
