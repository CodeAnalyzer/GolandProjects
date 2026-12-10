# Code review: pas-select-back-cleanup

Ревью реализованного кода, отсутствия регресса и соответствия change. Дата: 2026-12-10.
Режим: только анализ (код не изменялся).

Проверено:
- Дифф: `cmd/root.go`, `internal/indexer/indexer.go`,
  `internal/indexer/indexer_postprocess_pas.go`,
  `internal/indexer/indexer_sql_pas.go`, `internal/store/db_lookup_pas.go`,
  `internal/store/db_schema.go`, новые тесты
  `internal/store/db_pas_classes_unit_idx_integration_test.go`,
  `internal/indexer/indexer_pas_fields_integration_test.go`.
- Артефакты: `design.md`, `tasks.md`,
  `implementation-report-pas-select-back-cleanup.md`,
  `Logs/CodeBase-update-after-20261210.md`,
  `Tests/Temp/pas-select-back-accept-20261210.txt` (+ `.sql`),
  `Modifications/postgres-tuning-indexing-part-3.md`.

## Итог

`openspec validate pas-select-back-cleanup` — **valid**. Реализация **соответствует
плану D1/D2 и задачам 1.1–5.6**, регресса данных и поведения не выявлено.
Блокеров нет; ниже 3 некритичных замечания (F1–F3), из них только F1 правит
рабочее дерево (косметически), F2 — пробел в доказательной базе приёмки, F3 —
nit по тесту.

## Что проверено независимо

- `go build ./...` — **exit 0** (BOM в `cmd/root.go` компилятор tolerated, см. F1).
- `go vet ./...` — **exit 0**; `go vet -tags integration ./internal/store/... ./internal/indexer/...` — **exit 0** (новые интеграционные тесты компилируются).
- `go test ./internal/store/... ./internal/indexer/...` — **ok** (unit-level; integration-gated тесты требуют DSN и в этой сессии не запускались).
- `rg "FindPASFieldIDsByUnit|BatchUpdatePASFieldClass|UpdatePASFieldClass|PendingField|addPendingField|pendingFields|fieldScopes"` по модулю — **пусто**.
- Лог приёмки: `CodeBase 0.9.6 build 1751`, `14:55:45 → 16:50:20` (≈6875 c), `errors=0`.
- Срез pg_stat (`...accept-20261210.txt`): `===FIELD_SELECTBACK===` — **0 rows**;
  `===CLASS_LOOKUP===` — `16759 | 0.02 | 348`; `idx_pas_classes_unit_id` присутствует;
  `pas_fields.class_id IS NULL = 0`; `methods 979841 / classless 46783 / with_class 933058`;
  `method_symbols 975232`; `classless_with_symbol 42174 / owner 0`;
  `classless_no_symbol 4609` — всё совпадает с implementation-report.

## Соответствие плану

- **D1 удаление field SELECT-back.** Цикл и вызов `FindPASFieldIDsByUnit` удалены
  (`indexer_sql_pas.go`); `fieldsBatch`/`BatchInsertPASFields`/`stats.PASFields`
  не тронуты. Store-методы `FindPASFieldIDsByUnit`, `BatchUpdatePASFieldClass`,
  `UpdatePASFieldClass` удалены. Pending-field механика (`PendingField`,
  `addPendingField`, `pendingFields`, `fieldScopes`, ветка полей и параметры
  `resolvePASClassTargets`) удалена; комментарий у `indexerSharedState` приведён
  к «методов с отсутствующими классами» (замечание F1 прошлого ревью закрыто).
  `BuildPASFieldLookupKey` осознанно сохранён (test-only), зафиксировано в task 1.2.
- **D2 индекс + bump.** В DDL рядом с PAS-индексами добавлен
  `CREATE INDEX IF NOT EXISTS idx_pas_classes_unit_id ON pas_classes(unit_id)`;
  `CurrentSchemaVersion` v10→v11. Миграция срабатывает через полный DDL-проход
  `InitSchema` и подтверждена тестом и живой БД.
- **Не тронуто (как планировалось):** DFM-привязка полей
  (`FindPASFieldDFMLinkCandidates`/`BatchUpdatePASFieldDFMComponent`), pending
  классов (DFM-формы) и методов (привязка к классу), COPY-вставка полей.
- **Тесты:** 5 функций — создание индекса InitSchema, миграция v10 + read-only
  канарейка, EXPLAIN при `enable_seqscan=off`, эквивалентность (class_id поля,
  символы, каскад при Update), страховка нерезолвнутого поля (замечание F4
  прошлого ревью закрыто тестом 3.2).

## Регресс: отсутствует

- Данные эквивалентны baseline по всем зафиксированным счётчикам и PAS-инвариантам
  (см. «Что проверено»); `class_id IS NULL = 0` подтверждает, что удалённый
  pending-field не был единственным «ремонтным» путём для полей.
- Единственный потребитель удалённого запроса (регистрация pending-field) доказано
  недостижим; `fieldID` нигде более не использовался — удаление не меняет
  поведение ни на одном входе.
- `FindPASClassIDsByUnit` возвращает тот же результат/порядок, но план теперь
  index scan (`0.02 мс`), стоимость не зависит от размера таблицы.
- DFM-привязка полей и прочие pending-ветки не менялись → их поведение сохранено.

## Замечания

### F1. [Низкая, правка в рабочем дереве] BOM в `cmd/root.go`

Диф `cmd/root.go` содержит лишнее изменение кодировки: в начало файла добавлен
UTF-8 BOM (`package cmd` → `﻿package cmd`). Go BOM в начале файла допускает,
`go build`/`go vet`/тесты проходят, поэтому дефекта поведения нет. Но это
непреднамеренный артефакт редактирования (ровно тот класс порчи файлов, о котором
предупреждает AGENTS.md про PowerShell). Рекомендация: убрать BOM, чтобы диф
содержал только bump `buildNumber` 1749→1751.

### F2. [Низкая, пробел в доказательной базе] Пустая секция `SPOT_FILES` в срезе приёмки

В `Tests/Temp/pas-select-back-accept-20261210.txt` секция `===SPOT_FILES===`
содержит только заголовок, **0 строк** (файл заканчивается на шапке). Причина —
точный фильтр `f.rel_path IN ('fa-factoring/.../FctPS_PreCalc_F.pas', 'fa-administrator/.../SMRepStream.pas')`
в `pas-select-back-accept.sql` не совпал с фактическими `rel_path`. При этом
implementation-report (строки 67-68) приводит spot-значения `0/15/0` и `0/27/0`.
То есть числа spot-сверки **не воспроизводимы из приложенного артефакта**. Основная
эквивалентность (счётчики таблиц и PAS-инварианты) подтверждена полностью, поэтому
на вердикт это не влияет. Рекомендация: переснять spot-запрос с корректным
фильтром (например, `rel_path LIKE '%FctPS_PreCalc_F.pas'`) или явно указать в
отчёте, из какого запроса взяты spot-числа.

### F3. [Nit, тест] Глобальные счётчики после `Update` в `TestInitIndexesPASFieldsWithoutSelectBack`

После повторной индексации тест проверяет `SELECT count(*), count(*) FILTER (WHERE class_id = $1) FROM pas_fields`
**без фильтра `file_id`** (ожидает 3/3). Сейчас проходит (доказывает, что старые
строки поколения удалены каскадом), но утверждение неявно опирается на то, что в
временной БД только этот файл и одна генерация. Для устойчивости и читаемости
лучше явно проверять по `file_id` нового поколения плюс отдельно — отсутствие
строк прошлой генерации. Не блокер.

### N1. [Наблюдение] Прогноз D3 (4.7–5.0 тыс. c) не подтвердился по wall

Факт 6875 c (−3.0%) против прогноза −2.0-2.4 тыс. c. Причина корректно
классифицирована в отчёте (walk COPY-bound, серверные ожидания перекрывались)
и согласуется с оговоркой part-3 о неаддитивности pg_stat; цели ветки 3 (снятие
O(N²), независимость от размера таблиц, нулевой дифф, штатная миграция) достигнуты.
Кодовых действий не требует.

## Рекомендации

1. F1 — убрать BOM из `cmd/root.go` (оставить только bump buildNumber).
2. F2 — переснять spot-сверку с корректным `rel_path`-фильтром либо уточнить
   источник чисел в implementation-report.
3. F3 — (опционально) заскоупить проверку полей по `file_id` в интеграционном тесте.

F1–F2 стоит закрыть до архивации change; на рабочий результат они не влияют.

---

## Реакция на замечания (2026-12-10)

Обработаны F1–F3; N1 принят как наблюдение без действий. Отклонённых пунктов нет.

| Пункт | Статус | Что сделано |
|---|---|---|
| F1 | Принято | BOM удалён из `cmd/root.go` (файл переписан без BOM, содержимое не менялось), `buildNumber = "1751"` сохранён; `go build ./...` — зелёный. Дополнительно проверены все файлы, тронутые change'ем, — BOM более нигде нет. Бинарник 1751 собран с BOM-версией файла — поведенчески идентичен (Go допускает BOM в начале файла), пересборка не требуется. |
| F2 | Принято (с уточнением причины) | Причина пустой секции — не фильтр: запрос с `rel_path IN (...)` при прямом запуске возвращает обе строки. Секция оборвана конвейером съёма (`psql \| Tee-Object \| Select-Object -First 100` остановил psql до выводода строк — в файле не было даже строки `(0 rows)`). В артефакт дописаны строки секции (сняты тем же запросом из `pas-select-back-accept.sql` отдельно) и примечание о причине; в implementation-report указан источник spot-чисел. Попутный урок: первая попытка аппенда через PowerShell испортила кириллицу — хвост откачен, секция дописана UTF-8-безопасным способом. |
| F3 | Принято | Проверка после `Update` разбита на две явные: (1) поля **нового поколения** по `file_id` — 3/3 с привязкой к классу; (2) отдельная проверка `pas_fields WHERE file_id <> $1` = 0 — каскадное удаление строк прошлых поколений. Утверждение больше не опирается на состав временной БД. Тест перезапущен (`-tags integration`) — зелёный. |
| N1 | Принято, без действий | Наблюдение о несостоявшемся wall-прогнозе D3 корректно; классификация и причина зафиксированы в implementation-report (walk COPY-bound, неаддитивность pg_stat). |
