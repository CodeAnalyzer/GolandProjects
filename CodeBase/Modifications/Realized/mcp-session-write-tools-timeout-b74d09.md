# Таймаут MCP-инструментов хранения сессий (`trc_delete`, `trc_prune`, `rti_delete`, `rti_prune`) — через `parse_timeout_sec` секций `[trc]` / `[rti]`

`timeoutForTool` относит инструменты записи хранилища сессий к ветке «все остальные» — `query_timeout_sec` (30 с), рассчитанной на read-only запросы. Удаление сессии стоит примерно столько же, сколько её parse + сохранение, поэтому четырём инструментам удаления назначается тот же бюджет, что и parse: `parse_timeout_sec` соответствующей секции анализатора. Без новых параметров конфигурации.

Связанный отчёт: `Bug-reports/BUG-trc-delete-partial-session-mcp-timeout-20261220.md` (вариант A).
Статус: Реализован в рамках CodeBase\openspec\changes\archive\2026-12-21-fix-session-delete-atomicity-and-timeouts.

## Контекст проблемы

`internal/mcp/server.go:119–135`, `timeoutForTool`:

```go
timeout := secOrDefault(cfg.MCP.QueryTimeoutSec, 30)   // ветка по умолчанию
switch toolName {
case "codebase_review_sql":        timeout = secOrDefault(cfg.MCP.ReviewTimeoutSec, 120)
case "codebase_review_sql_batch":  timeout = 0   // комментарий: «default-ветка дала бы 30с и обрезала пакет»
case "codebase_trc_parse":         timeout = secOrDefault(cfg.TRC.ParseTimeoutSec, 300)
case "codebase_rti_parse":         timeout = secOrDefault(cfg.RTI.ParseTimeoutSec, 300)
}
```

`codebase_trc_delete`, `codebase_trc_prune`, `codebase_rti_delete`, `codebase_rti_prune` (и `dsinfo_parse`) исключений не имеют → 30 с. Спека (`mcp-server/mcp-transport-tools`, «Таймауты tool-вызовов»: «Все остальные инструменты — `query_timeout_sec`») это закрепляет, то есть поведение соответствует спеке — дефект в самой классификации операций.

**Факты (домашний ПК, 2026-12-20, сессия `big.trc` — 1 325 655 событий):**

| Операция | Время | Бюджет |
|---|---|---|
| `codebase_trc_parse` | 612.8 с (19.12) / 169–224 с (20.12) | `[trc] parse_timeout_sec = 900` |
| `codebase_trc_delete --hard` через MCP | оборван на **30.128 с** | `query_timeout_sec = 30` |
| тот же `trc delete --hard` через CLI | **252.9 с** (+ ~30 с первой попытки) | без лимита |

Удаление ≈ 1.3–1.7 × parse той же сессии (обслуживание 7 индексов + случайные чтения). Порог «не уложиться в 30 с» на этом диске — уже ~150 тыс. событий. Последствие обрыва — сессия частично удалена, строка на месте, `total_events` прежний, reuse по хешу возвращает усечённые данные (подробности — в отчёте).

**Почему тот же параметр, а не новый:** бюджет, достаточный для parse+save, по построению достаточен и для удаления; трёх-state семантика `parse_timeout_sec` (отсутствует → 300, явный 0 → без таймаута, отрицательное → ошибка `Load`) достаётся автоматически; у каждого анализатора уже есть своя секция. Альтернатива — `storage_timeout_sec` в `[mcp]` — отклонена: ещё одна ручка той же величины, смешивает транспортный и анализаторный уровни (тот же аргумент, что в design change `2026-09-03-add-parse-timeout-config`, «Решение 1»).

## Затронутые файлы

| Файл | Действие |
|---|---|
| `internal/mcp/server.go` | `timeoutForTool` (119–135): группы `codebase_trc_parse/_delete/_prune` → `[trc] parse_timeout_sec`, `codebase_rti_parse/_delete/_prune` → `[rti] parse_timeout_sec` |
| `internal/mcp/server_test.go` | новый тест на write-инструменты; расширение списков в `TestTimeoutForTool_ZeroDisablesTimeout`, `…_AbsentParamsResolveDefaultsViaLoad`, `…_ExplicitZeroDisablesViaLoad` |
| `internal/config/config.go` | комментарии полей `ParseTimeoutSec` (81, 89): «таймаут MCP parse/delete/prune» |
| `codebase.toml` | комментарии (74, 81): список инструментов у параметра |
| `README.md` | таблица «Таймауты tool-вызовов» (1619–1627), пример конфига (149, 156) |
| `Tests/TEST_CASES_TRC.md`, `Tests/TEST_CASES_RTI.md` | новые каталоги кейсов профилей анализаторов: кейсы таймаута для delete/prune (`Tests/TEST_CASES_MCP.md` — каталог query-профиля, не затрагивается) |
| `openspec/specs/mcp-server/mcp-transport-tools/spec.md` | дельта к «Таймауты tool-вызовов» (338–409) |
| `openspec/specs/infrastructure/configuration/spec.md` | дельта к «Настройки RTI и TRC» (134) и «Настройки MCP» (176) |

Схема БД, сервисный слой (`trcsvc`/`rtisvc`), CLI — не затрагиваются. Новых ключей конфигурации нет → миграция конфигов не нужна.

## План (4 шага)

### Шаг 1: Классификация таймаутов в `timeoutForTool`

`internal/mcp/server.go`:

```go
func timeoutForTool(toolName string, cfg *config.Config) time.Duration {
	timeout := secOrDefault(cfg.MCP.QueryTimeoutSec, 30)
	switch toolName {
	case "codebase_review_sql":
		timeout = secOrDefault(cfg.MCP.ReviewTimeoutSec, 120)
	case "codebase_review_sql_batch":
		timeout = 0
	case "codebase_trc_parse", "codebase_trc_delete", "codebase_trc_prune":
		// Операции хранения TRC-сессий: удаление стоит сопоставимо с parse+save
		// (1.33 млн событий: 283 с против 169–224 с), поэтому общий бюджет.
		timeout = secOrDefault(cfg.TRC.ParseTimeoutSec, 300)
	case "codebase_rti_parse", "codebase_rti_delete", "codebase_rti_prune":
		timeout = secOrDefault(cfg.RTI.ParseTimeoutSec, 300)
	}
	return time.Duration(timeout) * time.Second
}
```

Обёртка контекста (100–105) не меняется: `timeout > 0` → `context.WithTimeout`, `0` → без ограничения. `dsinfo_parse` остаётся в ветке по умолчанию (см. «Сознательно не входит»).

### Шаг 2: Комментарии конфигурации и документация

- `internal/config/config.go:81` — `// таймаут MCP codebase_rti_parse / codebase_rti_delete / codebase_rti_prune; nil = 300, явный 0 = без таймаута`; строка 89 — аналогично для TRC.
- `codebase.toml:74` — `parse_timeout_sec = 300  # Таймаут MCP codebase_rti_parse / codebase_rti_delete / codebase_rti_prune (секунды, 0 = без таймаута)`; строка 81 — для TRC.
- `README.md`, таблица «Таймауты tool-вызовов»:

  | Инструмент | Источник таймаута | По умолчанию |
  |------------|-------------------|--------------|
  | `codebase_trc_parse`, `codebase_trc_delete`, `codebase_trc_prune` | `[trc] parse_timeout_sec` | 300 сек |
  | `codebase_rti_parse`, `codebase_rti_delete`, `codebase_rti_prune` | `[rti] parse_timeout_sec` | 300 сек |
  | Остальные инструменты | `[mcp] query_timeout_sec` | 30 сек |

  Абзац под таблицей дополнить: «…для тяжёлых операций с сессиями — парсинга, удаления и очистки; удаление большой сессии стоит сопоставимо с её парсингом». Пример конфига (149, 156) — те же комментарии, что в `codebase.toml`.

### Шаг 3: Спеки (дельты будущего change)

- `mcp-server/mcp-transport-tools`, «Таймауты tool-вызовов» (MODIFIED, 338–346): маркеры `codebase_trc_parse` → «`codebase_trc_parse`, `codebase_trc_delete`, `codebase_trc_prune` — `parse_timeout_sec` из `[trc]»; аналогично RTI; «Все остальные инструменты (включая `dsinfo_parse`) — `query_timeout_sec`». Новые сценарии: «Write-инструменты TRC используют parse-таймаут» (`GIVEN` `[trc] parse_timeout_sec = 900`, `[rti] parse_timeout_sec = 450`, `query_timeout_sec = 30` → `codebase_trc_delete` получает 900с, `codebase_rti_prune` — 450с); «Таймаут удаления отключён» (`[trc] parse_timeout_sec = 0` → `context.WithTimeout` для `codebase_trc_delete` не создаётся). Существующий сценарий «Не-parse TRC инструмент использует query-таймаут» (на `codebase_trc_summary`) остаётся в силе.
- `infrastructure/configuration` (MODIFIED): «Настройки RTI и TRC» (134) — параметр «задаёт таймаут … для MCP-инструментов `codebase_rti_parse`, `codebase_rti_delete`, `codebase_rti_prune` и `codebase_trc_parse`, `codebase_trc_delete`, `codebase_trc_prune` соответственно»; «Настройки MCP» (176) — перечень исключений из `query_timeout_sec` дополняется четырьмя write-инструментами.

### Шаг 4: Тесты

`internal/mcp/server_test.go` — значения секций различны, чтобы поймать перепутывание `[trc]` ↔ `[rti]`:

```go
func TestTimeoutForTool_SessionWriteToolsUseParseTimeout(t *testing.T) {
	cfg := &config.Config{
		MCP: config.MCPConfig{QueryTimeoutSec: intSec(30), ReviewTimeoutSec: intSec(120)},
		TRC: config.TRCConfig{ParseTimeoutSec: intSec(900)},
		RTI: config.RTIConfig{ParseTimeoutSec: intSec(450)},
	}
	cases := map[string]time.Duration{
		"codebase_trc_parse":  900 * time.Second,
		"codebase_trc_delete": 900 * time.Second,
		"codebase_trc_prune":  900 * time.Second,
		"codebase_rti_parse":  450 * time.Second,
		"codebase_rti_delete": 450 * time.Second,
		"codebase_rti_prune":  450 * time.Second,
		"dsinfo_parse":        30 * time.Second, // остаётся под query-таймаутом
	}
	for name, want := range cases {
		if got := timeoutForTool(name, cfg); got != want {
			t.Errorf("%s: got %v, want %v", name, got, want)
		}
	}
}
```

Дополнить существующие: `TestTimeoutForTool_ZeroDisablesTimeout` (830) — добавить четыре write-инструмента в список; `TestTimeoutForTool_AbsentParamsResolveDefaultsViaLoad` (878) и `TestTimeoutForTool_ExplicitZeroDisablesViaLoad` (907) — добавить по ассерту для `codebase_trc_delete` / `codebase_rti_prune`. Кейсы (новые каталоги профилей анализаторов `Tests/TEST_CASES_TRC.md`/`Tests/TEST_CASES_RTI.md`): delete/prune при `parse_timeout_sec = 900` завершаются; при `parse_timeout_sec = 0` — без лимита; при `query_timeout_sec = 1` — не влияют на delete.

## Сознательно не входит

- **`dsinfo_parse`** — остаётся под `query_timeout_sec`: по логам MCP (8 вызовов) медиана 61 мс, среднее 1.4 с, максимум 4.3 с — с 30 с запас семикратный. Если профили вырастут — отдельным изменением (у dsinfo нет своей секции таймаута).
- **Динамический таймаут prune** (`parse_timeout_sec × N`, где N — число сессий под удалением, по образцу `review_sql_batch`): prune удаляет сессии последовательно, и бюджет распространяется на весь вызов целиком — при `900` с и ~170 с на большую сессию за один вызов уходит до ~5 таких сессий. Кандидат-последователь: требует разделить «выбор id» и «удаление» в `PruneSessions`. Пока — документированное ограничение: `0` (без лимита) либо повторный вызов (prune идемпотентен — удалённые сессии уже отсутствуют).
- **Защита от частичного состояния при отмене** (пометка «удаляется», guard в reuse, возобновляемость — вариант C отчёта): отдельное изменение; после шага 1 остаётся актуальной для отмен по иным причинам (Ctrl+C, обрыв клиента, shutdown).

## Проверка

1. `go build ./...`; `go vet ./internal/mcp/... ./internal/config/...` — чисто.
2. `go test ./internal/mcp/... ./internal/config/... -count=1` — PASS, включая новые ассерты.
3. E2E MCP, большая сессия (порядка 1.3 млн событий): `codebase_trc_delete {session_id, hard: true}` → `deleted: true`; в `codebase_YYYYMMDD.log` строка `tool=codebase_trc_delete … duration_ms>30000 status=success`.
4. E2E механизма: временный конфиг `[trc] parse_timeout_sec = 1` → тот же вызов отменяется через ~1 с (`pq: canceling statement due to user request`) — таймаутом управляет именно этот параметр.
5. RTI: `codebase_rti_prune` на тестовых сессиях под `[rti] parse_timeout_sec` — без обрыва; unit-тест шага 4 покрывает маршрутизацию.
6. После оформления change — `openspec validate <change>`.

## Откат

Один switch в `timeoutForTool` + комментарии/README/тесты. Возврат к одному инструменту на ветку восстанавливает прежнюю таблицу таймаутов; конфигурация не менялась ни в структуре, ни в значениях.

## Риски

- **Длительный вызов MCP**: delete/prune большой сессии занимает минуты и всё это время держит tool-вызов; клиентские лимиты (если заданы) могут обрывать его раньше параметра — в логах за 19.12 вызов `codebase_trc_parse` на 612 с прошёл без обрыва со стороны клиента.
- **Prune нескольких больших сессий** — см. «Сознательно не входит»: бюджет на вызов, а не на сессию.
- **Имя параметра** (`parse_…` покрывает удаление) — компромисс ради совместимости конфигов; смысловая нагрузка переносится в комментарии и спеки. Переименование отклонено (ломает существующие `codebase.toml`).

## Ожидаемый результат

| Сценарий | Было | Стало |
|---|---|---|
| `codebase_trc_delete` (1.33 млн событий), `[trc] parse_timeout_sec = 900` | обрыв на 30 с, сессия частично удалена | 253–283 с, `deleted: true` |
| `codebase_trc_prune`, одна большая сессия под удалением | обрыв на 30 с | завершается в пределах `[trc] parse_timeout_sec` |
| `codebase_rti_delete` / `codebase_rti_prune` | 30 с (`query_timeout_sec`) | `[rti] parse_timeout_sec` (по умолчанию 300 с) |
| `dsinfo_parse` | 30 с | без изменений |
| `[trc] parse_timeout_sec = 0` | без лимита только parse | без лимита parse + delete + prune |
| CLI `trc delete` / `trc prune` | без таймаута | без изменений |
