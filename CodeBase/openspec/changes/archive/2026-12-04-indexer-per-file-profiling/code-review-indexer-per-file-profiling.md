# Code review: `indexer-per-file-profiling` (этап реализации)

- Дата: 2026-12-04
- Объект: рабочее дерево `CodeBase` (build 1740) — код change
  `indexer-per-file-profiling`; сверка с `proposal.md`, `design.md`, `tasks.md`,
  дельтой `specs/indexing/per-file-profiling/spec.md` и резолюциями
  `change-review-...-A/B.md`.
- Метод: чтение диффа/новых файлов, сверка с планом, `go build ./...`,
  `go vet ./...` (4 затронутых пакета), `go test ./...`, `openspec validate --strict`,
  точечная сверка с артефактами приёмки.

## Вердикт

Реализация соответствует запланированному change: все 13 задач `tasks.md`
закрыты по коду, публичные контракты (`ScanStats`, JSON-envelope, DDL) не
затронуты, регресса в ветке «профиль выключен» не выявлено.
`go build ./...`, `go vet`, `go test ./...` — зелёные;
`openspec validate indexer-per-file-profiling --strict` — valid.

Найдено: **0 блокирующих (Must), 2 к исправлению (Should, гигиена/качество
вывода), 2 наблюдения (без обязательных действий)**.

## 1. Соответствие плану (tasks.md)

| Задача | Реализация | Вердикт |
|---|---|---|
| 1.1 `TxProfile` + `prof` на `DB` + guard-замеры | `internal/store/tx_profile.go`; `internal/store/db.go:22-26`; `internal/store/db_tx.go:91-165` (`ExecContext`/`Query*`/`QueryRow*`, bound-ветка под `db.prof != nil`) | ✓ |
| 1.2 Стенка `fn` в `withCopyInTxCtx` → `copy_ns` | `db_tx.go:9-35` (bound и non-bound ветки; non-bound на root-DB с `prof=nil` — no-op) | ✓ |
| 1.3 `WithBatchTxCtxProfiled` (parse/commit/failed) | `db_tx.go:44-85`; `setParse` в defer обёртки (включает Commit/Rollback), `commit_ns` — подынтервал; `WithBatchTxCtx` делегирует с `nil`; commit-failure → `failed` | ✓ |
| 2.1 `ProfileRecord` + коллектор + top-20 + NDJSON | `internal/indexer/indexer_profile.go` (мьютекс, компактные метрики, `pushTop`, инкрементальный `ndjsonWriter`, flush каждые 512) | ✓ |
| 2.2 Проводка в `processFileCtx` | `internal/indexer/indexer.go:1704-1724`; запись для каждого файла, прошедшего транзакцию (включая ошибки и XML вне `/DSArchitectData/`) | ✓ |
| 2.3 Сводка — снимок из индексера, печать в cmd | `indexer_profile.go:284-310` (`ProfileSummary`/`ProfileWriteErr`/`closeProfile`); `cmd/profile.go`; вызовы после `printPipelineTimings` (`cmd/init.go:177`, `cmd/update.go:119`); при отмене cmd выходит раньше (сводка не печатается) | ✓ |
| 2.4 Контракты не изменены | `model.ScanStats`, `db_schema.go`, JSON-envelope не в диффе | ✓ |
| 3.1 Конфиг `[logging]` + `codebase.toml` | `internal/config/config.go:92-99`, `codebase.toml:59-63`; дефолты `false`/`""` | ✓ |
| 3.2 Флаг `--profile-out` + warning при disabled | `cmd/profile.go:13-29`; регистрация у init/update; warning на stderr до старта; файл не создаётся | ✓ |
| 3.3 Инкрементальный NDJSON, отмена, ошибка записи | `indexer_profile.go:83-118,139-151,172-180,216-227`; первая ошибка отключает дамп, копится для warning; `closeProfile` в defer пайплайнов | ✓ |
| 4.x Приёмка | Артефакты в `Tests/Temp/profiling/` (см. §4) | ✓ |

## 2. Анализ регресса

- **Профиль выключен (`false`, дефолт).** `Indexer.profile == nil`
  (`indexer.go:302-304`), `processFileCtx` идёт через
  `WithBatchTxCtxProfiled(..., nil)`; guard `prof != nil` в каждой точке замера.
  Поведение транзакции идентично прежнему (Commit/Rollback, обработка ошибки).
- **`WithBatchTxCtx`.** Сигнатура не менялась, делегирует в `...Profiled(nil)`;
  существующие store-тесты не затронуты.
- **Порядок defer.** `setParse` регистрируется раньше commit-defer, поэтому
  выполняется позже — `parse_ns` включает `commit_ns`; инвариант
  `Σ(copy+query+exec+commit) ≤ parse_ns` и `cpu_ms ≥ 0` держится по построению
  (подтверждено store- и indexer-тестами).
- **Commit-failure.** `cerr := tx.Commit(); ... if cerr != nil { err = cerr }` —
  семантика совпадает с прежним `err = tx.Commit()`, дополнительно
  `failed=true` и `commit_ns > 0`.
- **Конкурентность.** `TxProfile` — на файл/воркер без мьютексов; коллектор —
  под мьютексом; `Summary()` сортирует копии слайсов, состояние коллектора не
  мутируется; `Summary()`/`ProfileWriteErr()` вызываются после завершения
  воркеров.
- **Дамп/отмена.** `closeProfile` в `defer` обоих пайплайнов
  (`runner.go:85-87`, `:237-239`), идемпотентен; при отмене частичный дамп
  дописывается (flush), сводка в cmd не печатается (ранний `return` при
  `context.Canceled`).
- **Проверки:** `go build ./...` — успех; `go vet` (store/config/indexer/cmd) —
  чисто; `go test ./...` — все пакеты `ok`.

## 3. Замечания

### R1 (Should, качество вывода). Список top-20 печатается неупорядоченным

`internal/indexer/indexer_profile.go:195-211` (`pushTop`) поддерживает набор из
20 самых тяжёлых записей, но не сортирует его; `Summary()`
(`indexer_profile.go:240`) отдаёт `Top` как есть, `cmd/profile.go:67-73` печатает
под заголовком «top N by parse_ms» в порядке вставки/замещения.
Требование спеки («список top-20 тяжёлых файлов») смыслово выполнено, но
вывод не выглядит как ранжированный топ (в `Tests/Temp/profiling/fa-cards_summary.txt`
ранжирование сделано внешним скриптом, а не бинарём).
**Правка:** отсортировать `s.Top` по `ParseMs` убыв. в `Summary()` (несколько
строк, контракты не затрагивает).

**Резолюция: принято, исправлено.** `Summary()` сортирует `Top` по убыванию
`ParseMs` (`sort.Slice` перед возвратом); добавлен регрессионный ассерт
ранжирования в `TestFileProfileCollector_TopHeavy`.

### R2 (Should, гигиена). Форматирование/BOM в новых файлах

- `internal/config/config_test.go:10` — при правке слиплись две строки:
  `func TestSetConfigFileAndGetConfigFile(t *testing.T) {\toldConfigFile := configFile`
  (компилируется, но не `gofmt`-clean; внесено этим change).
- UTF-8 BOM в начале новых `internal/indexer/indexer_profile.go`,
  `indexer_profile_test.go`, `indexer_profile_integration_test.go`
  (в остальном репозитории — без BOM; компилятор BOM допускает).
**Правка:** `gofmt -w` по `config_test.go`, убрать BOM из трёх файлов
(`go test`/`build` не трогает логику).

**Резолюция: принято, исправлено (шире замечания).** `config_test.go`
приведён к `gofmt` (слипшаяся строка разъединена); BOM снят с трёх
`indexer_profile*.go`. Дополнительно выявлено, что инструмент правки перевёл
10 tracked-файлов LF→CRLF (в рабочем дереве репозитория норма — LF) — LF
восстановлен во всех затронутых файлах, включая `tasks.md`/`design.md`.
`gofmt -l` по новым/правленным Go-файлам — пусто; `git ls-files --eol` — `w/lf`.

### R3 (Наблюдение). «Нулевой overhead» при выключенном профиле — не строго ноль

`WithBatchTxCtxProfiled` (`db_tx.go:49-56`) делает `time.Now()` и регистрирует
defer независимо от `prof`; на пути `profile==nil` это один `time.Now()` на
файл (~десятки нс). Формулировка design D3/D6 «накладных ноль» фактически
означает «пренебрежимо мало»; на измерения/поведение не влияет.
**Действие:** не требуется (при желании — оставить `WithBatchTxCtx` на старом
пути без `time.Now`).

**Резолюция: принято как наблюдение; улучшено.** `time.Now()` в
`WithBatchTxCtxProfiled` вынесен под `if prof != nil` — на выключенном профиле
обёртка не читает часы; формулировка D3 «накладных ноль» стала строгой
(правка в 3 строки, без изменения семантики).

### R4 (Наблюдение). Память сводки — O(метрики × файлы), а не O(буфер)

Коллектор хранит 6 `[]float64` (по значению на файл) для median/min/max —
≈ 34 МБ на 700k файлов; это существенно меньше «копии всех записей» (~150 МБ),
но формулировка design D6 «память O(буфер)» неточна.
**Действие:** не требуется; при желании уточнить формулировку D6.

**Резолюция: принято, уточнено.** Формулировка D6 в `design.md` исправлена:
дамп пишется инкрементально без копии записей; в памяти только агрегаты —
6 числовых срезов по значению на файл (≈48 байт/файл; 700k ≈ 34MB) и top-20
с путями.

## 4. Сверка с артефактами приёмки (`Tests/Temp/profiling/`)

- **4.1**: `profile_run1.ndjson` — 467 строк (батч 467 файлов), сводка и записи
  консистентны; `failed=0`. (`profile.ndjson` — 464 строки: другой/ранний
  прогон, не противоречит.)
- **4.2**: `ab_comparison.txt` — чередующийся A/B, разница в пределах шума
  (walk −8.6%, parse −8.0%), зафиксировано, что конфаунд первой попытки (+49…55%)
  раскрыт; порог 1% обозначен как guard.
- **4.3**: `fa-cards_summary.txt` — 13 677 записей, DB-wait 98.6% / CPU 1.4%,
  commit 0.09%; топ SQL подтверждает узкое место
  `FindLatestFileIDByPaths` (`LOWER(path)=ANY OR LOWER(rel_path)=ANY`, 18 637
  вызовов × ~699 мс) — согласуется с замером `query_ns` (SELECT-back'и идут
  через инструментированный bound-клон).

## 5. Итог

Change реализован в объёме плана; блокирующих дефектов и регресса нет.
К устранению (не блокируют приёмку): **R1** (сортировка top-20) и **R2**
(gofmt/BOM). R3/R4 — наблюдения, действий не требуют.

## 6. Резолюция (по замечаниям ревью)

Все четыре замечания приняты.

| Пункт | Статус | Что сделано |
|---|---|---|
| R1 (Should) | Принято, исправлено | `Summary()` сортирует `Top` по `ParseMs` убыв.; регрессионный ассерт в `TestFileProfileCollector_TopHeavy` |
| R2 (Should) | Принято, исправлено шире замечания | `config_test.go` — `gofmt`; BOM снят с трёх `indexer_profile*.go`; возвращён LF в 10 файлах, переведённых инструментом правки в CRLF |
| R3 (наблюдение) | Принято, улучшено | `time.Now()` под `if prof != nil` — нулевой overhead на выключенном профиле строгий |
| R4 (наблюдение) | Принято, уточнено | Формулировка D6 в `design.md` приведена к фактическому расходу памяти агрегатов |

Проверка после правок: `go build ./...`, `go vet` (store/config/indexer/cmd),
`go test ./...` — зелёные; интеграционные `TestTxProfile*`, `TestExecContext*`,
`TestWithBatchTx` — PASS; `gofmt -l` по затронутым файлам — пусто;
`openspec validate indexer-per-file-profiling --strict` — valid.
