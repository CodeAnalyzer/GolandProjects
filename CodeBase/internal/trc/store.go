package trc

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"github.com/codebase/internal/util"
	"strconv"
	"strings"
	"time"

	"github.com/codebase/internal/store"
	"github.com/lib/pq"
)

// analyzeEventsTable обновляет статистику trc_events после успешной загрузки
// сессии (авто-ANALYZE таблиц-приёмников отключён порогами, схема v15):
// планировщик получает актуальные reltuples — после TRUNCATE нулевые
// статистики ведут к seq scan на гигабайтах. Best-effort: ошибка шага
// пишется в лог и НЕ отменяет загрузку — хеш сессии проставляется сервисным
// слоем после возврата из store, и проброс ошибки превратил бы полную
// сессию в «обрывок» без хеша (повторный parse создал бы дубль).
// Переопределяется тестами (имитация ошибки шага).
var analyzeEventsTable = func(ctx context.Context, db *store.DB) error {
	_, err := db.ExecContext(ctx, `ANALYZE trc_events`)
	return err
}

// AnalyzeEventsTableForTest — доступ тестов из других пакетов к seam'у
// шага ANALYZE (в production — ANALYZE trc_events). Только для тестов:
// мутабельный глобал без синхронизации — тесты с ним не параллелить.
func AnalyzeEventsTableForTest(f func(ctx context.Context, db *store.DB) error) (restore func()) {
	prev := analyzeEventsTable
	analyzeEventsTable = f
	return func() { analyzeEventsTable = prev }
}

// analyzeAfterLoad — общий best-effort вызов шага ANALYZE с логом длительности.
func analyzeAfterLoad(ctx context.Context, db *store.DB) {
	if err := ctx.Err(); err != nil {
		// Отмена после успешной загрузки: шаг пропускается с предупреждением
		// (спека: ошибка или отмена шага — предупреждение в лог), сессия
		// считается сохранённой.
		util.Diag.Printf("trc: ANALYZE trc_events after load skipped: %v", err)
		return
	}
	start := time.Now()
	if err := analyzeEventsTable(ctx, db); err != nil {
		util.Diag.Printf("trc: ANALYZE trc_events after load skipped: %v", err)
		return
	}
	util.Diag.Printf("trc: ANALYZE trc_events after load in %s", time.Since(start).Round(time.Millisecond))
}

// SaveSession сохраняет результат разбора .trc файла в БД. Возвращает ID
// созданной сессии.
func SaveSession(ctx context.Context, db *store.DB, result *TRCParseResult, filePath, sessionName string, fileSize int64) (int64, error) {
	var sessionID int64
	h := result.Header
	sourceFormat := result.SourceFormat
	if sourceFormat == "" {
		sourceFormat = "trc_binary"
	}
	err := db.QueryRowContext(ctx,
		`INSERT INTO trc_sessions (file_path, session_name, file_size, total_events, provider_name, server_name, major_version, minor_version, build_number, source_format)
		 VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10) RETURNING id`,
		filePath, sessionName, fileSize, len(result.Events),
		h.ProviderName, h.ServerName, h.MajorVersion, h.MinorVersion, h.BuildNumber,
		sourceFormat,
	).Scan(&sessionID)
	if err != nil {
		return 0, fmt.Errorf("failed to insert trc_sessions: %w", err)
	}

	baseID, err := getBaseID(ctx, db)
	if err != nil {
		return 0, fmt.Errorf("failed to get base id: %w", err)
	}

	if err := insertTRCEvents(ctx, db, result.Events, sessionID, baseID); err != nil {
		return 0, fmt.Errorf("failed to insert trc_events: %w", err)
	}

	if err := syncSequence(ctx, db); err != nil {
		return 0, fmt.Errorf("failed to sync sequence: %w", err)
	}

	analyzeAfterLoad(ctx, db)
	return sessionID, nil
}

// insertTRCEvents батчево вставляет события через pq.CopyIn. Часто
// встречающиеся колонки (SPID, DatabaseID, StartTime, ...) раскладываются в
// отдельные поля trc_events для удобной фильтрации/сортировки; полный набор
// декодированный Columns сохраняется целиком как JSON-текст (TEXT, схема v15;
// ранее JSONB — серверная конвертация при вставке не давала пользы: снимок
// читает только Go через unmarshalColumns). Аналог clientEventPayload в
// internal/rti/store.go — без потери данных для колонок, не вынесенных в
// отдельные поля.
//
// parent_id вычисляется в ComputeParentIDs (tree.go) / IncrementalParentTracker
// (parent_tracker.go) как 0-based индекс родительского события в потоке.
// EventIndex — 0-based порядковый номер события. При COPY IN вставляется явный
// id = baseID + EventIndex, а parent_id = baseID + ParentID (если >= 0, иначе NULL).
// Для completed-only SPID события сначала вставляются оптимистично с NULL/0,
// затем applyParentFixups обновляет только изменившиеся parent_id/depth
// (допустимо только для таких строк; общий post-insert маппинг не выполняется).
// baseID = COALESCE(MAX(id), 0) + 1 определяется перед вставкой. После вставки
// sequence синхронизируется через syncSequence.
//
// Для больших файлов (миллионы событий) insert выполняется батчами по
// trcBatchSize событий: каждый батч — отдельная транзакция с CopyIn.
var trcBatchSize = 50000

// SetBatchSize устанавливает размер батча для insert/delete операций.
func SetBatchSize(size int) {
	if size > 0 {
		trcBatchSize = size
	}
}

func insertTRCEvents(ctx context.Context, db *store.DB, events []TRCEvent, sessionID int64, baseID int64) error {
	return insertTRCEventsTimed(ctx, db, events, sessionID, baseID, nil)
}

// insertTRCEventsTimed — insertTRCEvents с учётом времени фаз записи
// (phases != nil у потребителя конвейера ParseFileToDB; nil — без учёта).
func insertTRCEventsTimed(ctx context.Context, db *store.DB, events []TRCEvent, sessionID int64, baseID int64, phases *loadPhases) error {
	if len(events) == 0 {
		return nil
	}

	// Фаза 1: параллельная JSON-сериализация (CPU-bound, независима между событиями)
	serializeStart := time.Now()
	columnsJSONs := make([][]byte, len(events))
	paramsJSONs := make([]interface{}, len(events))
	if err := serializeParallel(events, columnsJSONs, paramsJSONs); err != nil {
		return fmt.Errorf("serialize trc events: %w", err)
	}
	serializeTime := time.Since(serializeStart)

	// Фаза 2: последовательный COPY IN (pq.CopyIn не потокобезопасен)
	// Батчами по trcBatchSize событий, каждая батч — отдельная транзакция.
	copyStart := time.Now()
	for batchStart := 0; batchStart < len(events); batchStart += trcBatchSize {
		if ctx.Err() != nil {
			return fmt.Errorf("insert trc_events cancelled: %w", ctx.Err())
		}

		batchEnd := batchStart + trcBatchSize
		if batchEnd > len(events) {
			batchEnd = len(events)
		}

		tx, err := db.BeginTx(ctx, nil)
		if err != nil {
			return err
		}

		stmt, err := tx.PrepareContext(ctx, pq.CopyIn("trc_events",
			"id", "session_id", "event_class", "event_name", "text_data", "procedure",
			"spid", "database_id", "database_name", "application_name", "login_name", "host_name",
			"start_time", "end_time", "duration_ms", "cpu", "reads", "writes", "row_counts",
			"object_id", "object_name", "event_sequence", "nest_level", "line_number",
			"error", "severity", "success", "params", "columns",
			"parent_id", "depth",
		))
		if err != nil {
			_ = tx.Rollback()
			return err
		}

		for i := batchStart; i < batchEnd; i++ {
			ev := events[i]
			var parentID interface{}
			if ev.ParentID >= 0 {
				parentID = baseID + int64(ev.ParentID)
			}
			_, err = stmt.Exec(
				baseID+int64(ev.EventIndex),
				sessionID, ev.EventClass, nullableString(ev.EventName), nullableString(strVal(ev.Columns[1])), nullableString(ev.Procedure),
				nullableInt32(ev.Columns[12]), nullableInt32(ev.Columns[3]), nullableString(strVal(ev.Columns[35])),
				nullableString(strVal(ev.Columns[10])), nullableString(strVal(ev.Columns[11])), nullableString(strVal(ev.Columns[8])),
				nullableTime(ev.Columns[14]), nullableTime(ev.Columns[15]), ev.DurationMs,
				nullableInt64(ev.Columns[18]), nullableInt64(ev.Columns[16]), nullableInt64(ev.Columns[17]), nullableInt64(ev.Columns[48]),
				nullableInt64(ev.Columns[22]), nullableString(strVal(ev.Columns[34])), nullableInt64(ev.Columns[51]),
				nullableInt32(ev.Columns[29]), nullableInt32(ev.Columns[5]),
				nullableInt32(ev.Columns[31]), nullableInt32(ev.Columns[20]), nullableInt32(ev.Columns[23]),
				paramsJSONs[i], string(columnsJSONs[i]),
				parentID, ev.Depth,
			)
			if err != nil {
				_ = stmt.Close()
				_ = tx.Rollback()
				return err
			}
		}

		if _, err := stmt.Exec(); err != nil {
			_ = stmt.Close()
			_ = tx.Rollback()
			return err
		}
		stmt.Close()

		if ctx.Err() != nil {
			_ = tx.Rollback()
			return fmt.Errorf("insert trc_events batch cancelled: %w", ctx.Err())
		}

		if err := tx.Commit(); err != nil {
			return err
		}
	}

	phases.addCopy(serializeTime, time.Since(copyStart))
	return nil
}

// applyParentFixupsFn — seam для тестов: позволяет проверить, что финальный
// fixup не вызывается для плоского completed-only и normal-mode трейсов.
// ВАЖНО: мутабельная пакетная переменная без синхронизации — тесты,
// подменяющие её (и соседние с ними), нельзя запускать с t.Parallel.
var applyParentFixupsFn = applyParentFixups

// applyParentFixups обновляет parent_id/depth в trc_events для исправлений
// completed-only SPID (оптимистичная запись -1/0 уже в БД, меняются только
// строки, где интервальный расчёт дал другого родителя/глубину). Реализация:
// TEMP-таблица + COPY исправлений + один UPDATE ... FROM в одной транзакции
// (замер на 1.287M строк: ~18с против ~59с у батчевых UPDATE ... VALUES).
// Возвращает число обновлённых строк.
func applyParentFixups(ctx context.Context, db *store.DB, sessionID, baseID int64, fixups []ParentFixup) (int, error) {
	if len(fixups) == 0 {
		return 0, nil
	}
	if err := ctx.Err(); err != nil {
		return 0, fmt.Errorf("apply trc_events parent fixups cancelled: %w", err)
	}
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return 0, err
	}
	defer tx.Rollback()

	if _, err := tx.ExecContext(ctx,
		`CREATE TEMP TABLE trc_parent_fixups (id BIGINT, parent_id BIGINT, depth INTEGER) ON COMMIT DROP`); err != nil {
		return 0, err
	}
	stmt, err := tx.PrepareContext(ctx, pq.CopyIn("trc_parent_fixups", "id", "parent_id", "depth"))
	if err != nil {
		return 0, err
	}
	for _, f := range fixups {
		var parentID any
		if f.ParentIndex >= 0 {
			parentID = baseID + int64(f.ParentIndex)
		}
		if _, err := stmt.Exec(baseID+int64(f.EventIndex), parentID, f.Depth); err != nil {
			_ = stmt.Close()
			return 0, err
		}
	}
	if _, err := stmt.Exec(); err != nil {
		_ = stmt.Close()
		return 0, err
	}
	if err := stmt.Close(); err != nil {
		return 0, err
	}

	res, err := tx.ExecContext(ctx,
		`UPDATE trc_events AS e SET parent_id = f.parent_id, depth = f.depth
		 FROM trc_parent_fixups AS f
		 WHERE e.id = f.id AND e.session_id = $1`, sessionID)
	if err != nil {
		return 0, err
	}
	n, err := res.RowsAffected()
	if err != nil {
		return 0, err
	}
	if int(n) != len(fixups) {
		return 0, fmt.Errorf("trc_events parent fixup affected %d rows, want %d", n, len(fixups))
	}
	if err := tx.Commit(); err != nil {
		return 0, err
	}
	return int(n), nil
}

// getBaseID возвращает следующий доступный id для trc_events:
// COALESCE(MAX(id), 0) + 1. Используется перед COPY IN с явными id.
func getBaseID(ctx context.Context, db *store.DB) (int64, error) {
	var baseID int64
	err := db.QueryRowContext(ctx, `SELECT COALESCE(MAX(id), 0) + 1 FROM trc_events`).Scan(&baseID)
	if err != nil {
		return 0, err
	}
	return baseID, nil
}

// syncSequence синхронизирует trc_events_id_seq с MAX(id) после вставки
// с явными id, чтобы future nextval() не конфликтовал с существующими строками.
func syncSequence(ctx context.Context, db *store.DB) error {
	_, err := db.ExecContext(ctx, `SELECT setval('trc_events_id_seq', (SELECT MAX(id) FROM trc_events))`)
	return err
}

// jsonColumn — сериализуемое представление одной декодированной колонки
// события (используется для JSON-снапшота всех колонок в trc_events.columns
// и для восстановления через LoadEvents).
type jsonColumn struct {
	Type  string `json:"type"`
	Value any    `json:"value"`
}

// marshalColumns сериализует map[int]any в JSON с явным тегом типа для
// каждого значения, чтобы UnmarshalColumns мог восстановить исходный Go-тип
// ([]byte/SystemTime/int32/int64/string), а не общий float64/string,
// который даёт encoding/json по умолчанию.
func marshalColumns(columns map[int]any) ([]byte, error) {
	out := make(map[string]jsonColumn, len(columns))
	for id, v := range columns {
		key := strconv.Itoa(id)
		switch val := v.(type) {
		case string:
			// PostgreSQL не принимает нулевые байты (0x00) в текстовых значениях
			// — в том числе внутри JSON-текста params/columns.
			out[key] = jsonColumn{"string", strings.ReplaceAll(val, "\x00", "")}
		case int32:
			out[key] = jsonColumn{"int32", val}
		case int64:
			out[key] = jsonColumn{"int64", val}
		case SystemTime:
			out[key] = jsonColumn{"systemtime", val}
		case []byte:
			out[key] = jsonColumn{"binary", val}
		default:
			out[key] = jsonColumn{"unknown", val}
		}
	}
	return json.Marshal(out)
}

// unmarshalColumns — обратная операция к marshalColumns.
func unmarshalColumns(data []byte) (map[int]any, error) {
	var raw map[string]struct {
		Type  string          `json:"type"`
		Value json.RawMessage `json:"value"`
	}
	if err := json.Unmarshal(data, &raw); err != nil {
		return nil, err
	}
	columns := make(map[int]any, len(raw))
	for key, entry := range raw {
		id, err := strconv.Atoi(key)
		if err != nil {
			continue
		}
		switch entry.Type {
		case "string":
			var s string
			if err := json.Unmarshal(entry.Value, &s); err == nil {
				columns[id] = s
			}
		case "int32":
			var n int32
			if err := json.Unmarshal(entry.Value, &n); err == nil {
				columns[id] = n
			}
		case "int64":
			var n int64
			if err := json.Unmarshal(entry.Value, &n); err == nil {
				columns[id] = n
			}
		case "systemtime":
			var st SystemTime
			if err := json.Unmarshal(entry.Value, &st); err == nil {
				columns[id] = st
			}
		case "binary":
			var b []byte
			if err := json.Unmarshal(entry.Value, &b); err == nil {
				columns[id] = b
			}
		}
	}
	return columns, nil
}

func strVal(v any) string {
	s, _ := v.(string)
	return s
}

func nullableString(s string) interface{} {
	if s == "" {
		return nil
	}
	// PostgreSQL text/varchar не принимает нулевые байты (0x00).
	// XEL-события могут содержать бинарный мусор в строковых полях.
	s = strings.ReplaceAll(s, "\x00", "")
	if s == "" {
		return nil
	}
	return s
}

func nullableInt32(v any) interface{} {
	if n, ok := v.(int32); ok {
		return n
	}
	return nil
}

func nullableInt64(v any) interface{} {
	switch n := v.(type) {
	case int64:
		return n
	case int32:
		return int64(n)
	default:
		return nil
	}
}

func nullableTime(v any) interface{} {
	st, ok := v.(SystemTime)
	if !ok {
		return nil
	}
	t, ok := st.ToTime()
	if !ok {
		return nil
	}
	return t
}

// ListSessions возвращает список сессий из БД.
func ListSessions(ctx context.Context, db *store.DB, limit int) ([]TRCSession, error) {
	if limit <= 0 {
		limit = 20
	}
	rows, err := db.QueryContext(ctx,
		`SELECT id, file_path, session_name, file_size, parsed_at, total_events, provider_name, server_name, major_version, minor_version, build_number, use_count, deleting_since
		 FROM trc_sessions ORDER BY parsed_at DESC LIMIT $1`,
		limit,
	)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var sessions []TRCSession
	for rows.Next() {
		var s TRCSession
		var provider, server sql.NullString
		var deletingSince sql.NullTime
		if err := rows.Scan(&s.ID, &s.FilePath, &s.SessionName, &s.FileSize, &s.ParsedAt, &s.TotalEvents,
			&provider, &server, &s.MajorVersion, &s.MinorVersion, &s.BuildNumber, &s.UseCount, &deletingSince); err != nil {
			return nil, err
		}
		s.ProviderName = provider.String
		s.ServerName = server.String
		if deletingSince.Valid {
			t := deletingSince.Time
			s.DeletingSince = &t
			s.Deleting = true
		}
		sessions = append(sessions, s)
	}
	return sessions, rows.Err()
}

// GetSession возвращает информацию о сессии по ID.
func GetSession(ctx context.Context, db *store.DB, sessionID int64) (*TRCSession, error) {
	var s TRCSession
	var provider, server sql.NullString
	var deletingSince sql.NullTime
	var fileHash sql.NullString
	err := db.QueryRowContext(ctx,
		`SELECT id, file_path, session_name, file_size, parsed_at, total_events, provider_name, server_name, major_version, minor_version, build_number, use_count, deleting_since, file_hash
		 FROM trc_sessions WHERE id = $1`,
		sessionID,
	).Scan(&s.ID, &s.FilePath, &s.SessionName, &s.FileSize, &s.ParsedAt, &s.TotalEvents,
		&provider, &server, &s.MajorVersion, &s.MinorVersion, &s.BuildNumber, &s.UseCount, &deletingSince, &fileHash)
	if err != nil {
		return nil, err
	}
	s.ProviderName = provider.String
	s.ServerName = server.String
	s.FileHash = fileHash.String
	if deletingSince.Valid {
		t := deletingSince.Time
		s.DeletingSince = &t
		s.Deleting = true
	}
	return &s, nil
}

// GetLatestSessionID возвращает ID последней сессии.
func GetLatestSessionID(ctx context.Context, db *store.DB) (int64, error) {
	var id int64
	err := db.QueryRowContext(ctx, `SELECT id FROM trc_sessions ORDER BY parsed_at DESC LIMIT 1`).Scan(&id)
	return id, err
}

// AcquireSessionByHash атомарно находит сессию для пары (file_hash,
// parser_version) и инкрементирует её use_count (найти-и-инкрементнуть одним
// statement). Возвращает ID сессии и актуальный use_count или (0, 0, nil),
// если такой сессии нет. Сессии с NULL file_hash (legacy, прерванные) и
// помеченные как удаляемые (deleting_since) не находятся.
func AcquireSessionByHash(ctx context.Context, db *store.DB, fileHash string, parserVersion int) (int64, int, error) {
	var sessionID int64
	var useCount int
	err := db.QueryRowContext(ctx,
		`UPDATE trc_sessions SET use_count = use_count + 1
		 WHERE file_hash = $1 AND parser_version = $2 AND deleting_since IS NULL
		 RETURNING id, use_count`,
		fileHash, parserVersion,
	).Scan(&sessionID, &useCount)
	if err == sql.ErrNoRows {
		return 0, 0, nil
	}
	if err != nil {
		return 0, 0, fmt.Errorf("failed to acquire trc session by hash: %w", err)
	}
	return sessionID, useCount, nil
}

// SetSessionHash проставляет хеш и версию парсера успешно разобранной сессии
// и одновременно инкрементирует use_count (первый парсинг: 0 → 1).
// При гонке параллельных разборов одного файла упирается в unique violation
// (idx_trc_sessions_file_hash) — вызывающая сторона решает конфликт.
func SetSessionHash(ctx context.Context, db *store.DB, sessionID int64, fileHash string, parserVersion int) error {
	_, err := db.ExecContext(ctx,
		`UPDATE trc_sessions SET file_hash = $2, parser_version = $3, use_count = use_count + 1 WHERE id = $1`,
		sessionID, fileHash, parserVersion,
	)
	if err != nil {
		return fmt.Errorf("failed to set trc session hash: %w", err)
	}
	return nil
}

// ReleaseSession декрементирует use_count сессии при use_count > 1
// (одним атомарным statement). Возвращает оставшееся значение и true, если
// декремент произошёл. При false сессию нужно удалить окончательно
// (use_count <= 1, либо она не существует, либо помечена как удаляемая —
// декремент к помеченной не применяется, удаление продолжается).
func ReleaseSession(ctx context.Context, db *store.DB, sessionID int64) (int, bool, error) {
	var remaining int
	err := db.QueryRowContext(ctx,
		`UPDATE trc_sessions SET use_count = use_count - 1
		 WHERE id = $1 AND use_count > 1 AND deleting_since IS NULL
		 RETURNING use_count`,
		sessionID,
	).Scan(&remaining)
	if err == sql.ErrNoRows {
		return 0, false, nil
	}
	if err != nil {
		return 0, false, fmt.Errorf("failed to release trc session: %w", err)
	}
	return remaining, true, nil
}

// SetSessionName обновляет имя сессии (например, при reuse с явно заданным именем).
func SetSessionName(ctx context.Context, db *store.DB, sessionID int64, name string) error {
	_, err := db.ExecContext(ctx,
		`UPDATE trc_sessions SET session_name = $2 WHERE id = $1`,
		sessionID, name,
	)
	if err != nil {
		return fmt.Errorf("failed to set trc session name: %w", err)
	}
	return nil
}

// FindSessionIDsByName возвращает ID всех сессий с точным совпадением имени.
func FindSessionIDsByName(ctx context.Context, db *store.DB, name string) ([]int64, error) {
	rows, err := db.QueryContext(ctx,
		`SELECT id FROM trc_sessions WHERE session_name = $1 ORDER BY id`,
		name,
	)
	if err != nil {
		return nil, fmt.Errorf("failed to find trc sessions by name: %w", err)
	}
	defer rows.Close()

	var ids []int64
	for rows.Next() {
		var id int64
		if err := rows.Scan(&id); err != nil {
			return nil, err
		}
		ids = append(ids, id)
	}
	return ids, rows.Err()
}

// batchDeleteSize — размер батча для построчного удаления событий.
// Использует trcBatchSize (настраивается через SetBatchSize).

// DeleteSession удаляет сессию по ID. Сначала сессия помечается «удаляется»
// (deleting_since + освобождение ключа reuse), затем батчами удаляются
// trc_events (чтобы избежать длительного удаления миллионов строк в одной
// транзакции), затем удаляется сама сессия. FK trc_events → trc_sessions
// снят (схема v15): порядок «события раньше сессии» — ответственность
// приложения. Прерывание оставляет сессию помеченной: повторный вызов
// идемпотентно продолжает удаление.
func DeleteSession(ctx context.Context, db *store.DB, sessionID int64) error {
	return deleteSessionIDs(ctx, db, []int64{sessionID})
}

// DeleteSessionIDs удаляет набор сессий тем же порядком, что и DeleteSession.
// Экспорт для сервисного слоя: количество целей считается до удаления
// (MCP-бюджет parse_timeout_sec × N), исполнение идемпотентно.
func DeleteSessionIDs(ctx context.Context, db *store.DB, ids []int64) error {
	return deleteSessionIDs(ctx, db, ids)
}

// deleteSessionIDs удаляет набор сессий, последовательно очищая события тем же
// порядком, что и DeleteSession.
func deleteSessionIDs(ctx context.Context, db *store.DB, ids []int64) error {
	return deleteSessionIDsProgress(ctx, db, ids, nil)
}

// deleteSessionIDsProgress — deleteSessionIDs с callback onSession перед
// удалением каждой сессии (idx 1..total); onSession может быть nil.
func deleteSessionIDsProgress(ctx context.Context, db *store.DB, ids []int64, onSession func(idx, total int, id int64)) error {
	total := len(ids)
	for i, sessionID := range ids {
		if onSession != nil {
			onSession(i+1, total, sessionID)
		}
		if err := deleteSessionData(ctx, db, sessionID); err != nil {
			return err
		}
	}
	return nil
}

// markDeleting ставит метку возобновляемого удаления и освобождает ключ reuse:
// помеченная сессия не переиспользуется по хешу (file_hash/parser_version
// обнуляются — иначе partial unique index не даст создать новую сессию при
// повторном parse), но остаётся видимой в list/summary со статусом deleting.
// COALESCE сохраняет исходный момент при возобновлении; отсутствие строки
// (гонка с параллельным удалением) не ошибка.
func markDeleting(ctx context.Context, db *store.DB, sessionID int64) error {
	_, err := db.ExecContext(ctx,
		`UPDATE trc_sessions
		 SET deleting_since = COALESCE(deleting_since, NOW()),
		     file_hash = NULL, parser_version = NULL
		 WHERE id = $1`,
		sessionID,
	)
	if err != nil {
		// Метка не установлена: состояние неопределённо, текст «сессия
		// помечена» не добавляем; повторный вызов идемпотентен.
		return fmt.Errorf("mark trc session %d deleting: %w", sessionID, err)
	}
	return nil
}

// deletionInterrupted оборачивает ошибку, случившуюся после установки метки:
// сессия остаётся помеченной «удаляется», удаление можно продолжить.
func deletionInterrupted(sessionID int64, err error) error {
	return fmt.Errorf("trc delete session %d interrupted, session is marked as deleting (retry trc delete or trc prune to finish): %w", sessionID, err)
}

func deleteSessionData(ctx context.Context, db *store.DB, sessionID int64) error {
	// v16: пометка до первого батча — прерванное удаление оставляет сессию
	// в явном возобновляемом состоянии.
	if err := markDeleting(ctx, db, sessionID); err != nil {
		return err
	}
	// Пакетное удаление событий из trc_events
	for {
		res, err := db.ExecContext(ctx,
			`DELETE FROM trc_events WHERE session_id = $1 AND id IN (
				SELECT id FROM trc_events WHERE session_id = $1 LIMIT $2
			)`,
			sessionID, trcBatchSize,
		)
		if err != nil {
			return deletionInterrupted(sessionID, fmt.Errorf("batch delete trc_events for session %d: %w", sessionID, err))
		}
		n, _ := res.RowsAffected()
		if n == 0 {
			break
		}
	}
	// Удаление сессии (события уже удалены батчами выше; FK нет)
	if _, err := db.ExecContext(ctx, `DELETE FROM trc_sessions WHERE id = $1`, sessionID); err != nil {
		return deletionInterrupted(sessionID, fmt.Errorf("delete trc_sessions %d: %w", sessionID, err))
	}
	return nil
}

// PruneSessions удаляет старые сессии, оставляя только последние N.
// При keepLast=0 используется TRUNCATE (мгновенная очистка независимо от
// объёма данных, помеченные удаляются вместе со всеми). При keepLast>0 —
// пакетное удаление событий с последующим удалением сессий; помеченные
// как удаляемые добираются независимо от окна (не занимают слоты keep_last).
func PruneSessions(ctx context.Context, db *store.DB, keepLast int) (int64, error) {
	return PruneSessionsProgress(ctx, db, keepLast, nil)
}

// PruneSessionsProgress — вариант PruneSessions с callback onSession(idx,
// total, id), вызываемым перед удалением каждой сессии (idx 1..total).
// При keepLast=0 (TRUNCATE) callback не вызывается. VACUUM ANALYZE остаётся
// внутри store; путь prune единый для CLI и MCP.
func PruneSessionsProgress(ctx context.Context, db *store.DB, keepLast int, onSession func(idx, total int, id int64)) (int64, error) {
	if keepLast == 0 {
		// Подсчитать количество сессий до TRUNCATE
		var count int64
		if err := db.QueryRowContext(ctx, `SELECT count(*) FROM trc_sessions`).Scan(&count); err != nil {
			return 0, fmt.Errorf("count trc_sessions: %w", err)
		}
		// TRUNCATE мгновенно очищает таблицы без построчного удаления
		if _, err := db.ExecContext(ctx, `TRUNCATE trc_events, trc_sessions RESTART IDENTITY CASCADE`); err != nil {
			return 0, fmt.Errorf("truncate trc tables: %w", err)
		}
		// VACUUM ANALYZE после массового удаления (ошибка не критична)
		_, _ = db.ExecContext(ctx, `VACUUM ANALYZE trc_events, trc_sessions`)
		return count, nil
	}

	ids, err := FindPruneSessionIDs(ctx, db, keepLast)
	if err != nil {
		return 0, err
	}

	if err := deleteSessionIDsProgress(ctx, db, ids, onSession); err != nil {
		return 0, err
	}
	// VACUUM ANALYZE после массового удаления (ошибка не критична)
	_, _ = db.ExecContext(ctx, `VACUUM ANALYZE trc_events, trc_sessions`)
	return int64(len(ids)), nil
}

// FindPruneSessionIDs возвращает ID сессий под удаление для prune --keep-last:
// все сессии вне «последних N непомеченных» плюс все помеченные как удаляемые
// (deleting_since) независимо от окна — помеченные не занимают слоты keep_last.
func FindPruneSessionIDs(ctx context.Context, db *store.DB, keepLast int) ([]int64, error) {
	rows, err := db.QueryContext(ctx,
		`SELECT id FROM trc_sessions
		 WHERE id NOT IN (
			SELECT id FROM trc_sessions WHERE deleting_since IS NULL ORDER BY parsed_at DESC LIMIT $1
		 ) OR deleting_since IS NOT NULL
		 ORDER BY id`,
		keepLast,
	)
	if err != nil {
		return nil, fmt.Errorf("select trc_sessions to delete: %w", err)
	}
	defer rows.Close()

	var ids []int64
	for rows.Next() {
		var id int64
		if err := rows.Scan(&id); err != nil {
			return nil, err
		}
		ids = append(ids, id)
	}
	return ids, rows.Err()
}

// PruneSessionsOlderThan удаляет сессии с parsed_at < cutoff, а также все
// помеченные как удаляемые (deleting_since) независимо от cutoff.
func PruneSessionsOlderThan(ctx context.Context, db *store.DB, cutoff time.Time) (int64, error) {
	return PruneSessionsOlderThanProgress(ctx, db, cutoff, nil)
}

// PruneSessionsOlderThanProgress — вариант PruneSessionsOlderThan с callback
// onSession(idx, total, id) перед удалением каждой сессии.
func PruneSessionsOlderThanProgress(ctx context.Context, db *store.DB, cutoff time.Time, onSession func(idx, total int, id int64)) (int64, error) {
	ids, err := FindPruneSessionIDsOlderThan(ctx, db, cutoff)
	if err != nil {
		return 0, err
	}

	if err := deleteSessionIDsProgress(ctx, db, ids, onSession); err != nil {
		return 0, err
	}
	// VACUUM ANALYZE после массового удаления (ошибка не критична)
	_, _ = db.ExecContext(ctx, `VACUUM ANALYZE trc_events, trc_sessions`)
	return int64(len(ids)), nil
}

// FindPruneSessionIDsOlderThan возвращает ID сессий под удаление для prune
// --keep-hours: сессии старше cutoff плюс все помеченные как удаляемые.
func FindPruneSessionIDsOlderThan(ctx context.Context, db *store.DB, cutoff time.Time) ([]int64, error) {
	rows, err := db.QueryContext(ctx,
		`SELECT id FROM trc_sessions
		 WHERE parsed_at < $1 OR deleting_since IS NOT NULL
		 ORDER BY id`,
		cutoff,
	)
	if err != nil {
		return nil, fmt.Errorf("select trc_sessions older than cutoff: %w", err)
	}
	defer rows.Close()

	var ids []int64
	for rows.Next() {
		var id int64
		if err := rows.Scan(&id); err != nil {
			return nil, err
		}
		ids = append(ids, id)
	}
	return ids, rows.Err()
}

// LoadEvents загружает события сессии из БД, восстанавливая полный набор
// декодированных Columns из JSON-снапшота (см. marshalColumns).
func LoadEvents(ctx context.Context, db *store.DB, sessionID int64) ([]TRCEvent, error) {
	rows, err := db.QueryContext(ctx,
		`SELECT id, event_class, event_name, procedure, duration_ms, params, columns,
		        parent_id, depth
		 FROM trc_events WHERE session_id = $1 ORDER BY id`,
		sessionID,
	)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var events []TRCEvent
	for rows.Next() {
		ev, err := scanEventRow(rows)
		if err != nil {
			return nil, err
		}
		events = append(events, ev)
	}
	return events, rows.Err()
}

// scanEventRow scans a single event row from the common column set.
// Первая колонка выборки — id строки (StoreID); все запросы, питающие
// scanEventRow, обязаны включать её в проекцию.
func scanEventRow(rows *sql.Rows) (TRCEvent, error) {
	var ev TRCEvent
	var eventName, procedure sql.NullString
	var paramsJSON, columnsJSON sql.NullString
	var parentID sql.NullInt64
	if err := rows.Scan(&ev.StoreID, &ev.EventClass, &eventName, &procedure, &ev.DurationMs,
		&paramsJSON, &columnsJSON, &parentID, &ev.Depth); err != nil {
		return ev, err
	}
	ev.EventName = eventName.String
	ev.Procedure = procedure.String
	if parentID.Valid {
		ev.ParentID = int(parentID.Int64) // real row id of parent
	} else {
		ev.ParentID = -1
	}

	if columnsJSON.Valid && columnsJSON.String != "" {
		cols, err := unmarshalColumns([]byte(columnsJSON.String))
		if err != nil {
			return ev, fmt.Errorf("unmarshal columns (event class %d): %w", ev.EventClass, err)
		}
		ev.Columns = cols
	} else {
		ev.Columns = map[int]any{}
	}
	if paramsJSON.Valid && paramsJSON.String != "" {
		if err := json.Unmarshal([]byte(paramsJSON.String), &ev.Params); err != nil {
			return ev, fmt.Errorf("unmarshal params (event class %d): %w", ev.EventClass, err)
		}
	}
	return ev, nil
}

// TRCEventFilter — единая модель серверной фильтрации событий: списки SPID и
// имён событий, точное имя процедуры, временной полуинтервал [TimeFrom; TimeTo),
// минимальная длительность и опциональный keyset-курсор AfterID (id последнего
// события предыдущей страницы). Пустые SPIDs/EventNames означают отсутствие
// соответствующего фильтра; AfterID nil — отсутствие курсора (первая страница).
// Курсор не участвует в вычислении filtered_count.
type TRCEventFilter struct {
	SPIDs         []int
	Procedure     string
	EventNames    []string
	TimeFrom      *time.Time
	TimeTo        *time.Time
	MinDurationMs *int64
	AfterID       *int64
}

// buildEventFilterWhere строит WHERE по пользовательским фильтрам (без курсора):
// spid = ANY, procedure =, event_name = ANY, start_time >= / <, duration_ms >=.
func buildEventFilterWhere(sessionID int64, f TRCEventFilter) (string, []interface{}) {
	where := "session_id = $1"
	args := []interface{}{sessionID}
	argIdx := 2
	if len(f.SPIDs) > 0 {
		where += fmt.Sprintf(" AND spid = ANY($%d)", argIdx)
		args = append(args, pq.Array(f.SPIDs))
		argIdx++
	}
	if f.Procedure != "" {
		where += fmt.Sprintf(" AND procedure = $%d", argIdx)
		args = append(args, f.Procedure)
		argIdx++
	}
	if len(f.EventNames) > 0 {
		where += fmt.Sprintf(" AND event_name = ANY($%d)", argIdx)
		args = append(args, pq.Array(f.EventNames))
		argIdx++
	}
	if f.TimeFrom != nil {
		where += fmt.Sprintf(" AND start_time >= $%d", argIdx)
		args = append(args, *f.TimeFrom)
		argIdx++
	}
	if f.TimeTo != nil {
		where += fmt.Sprintf(" AND start_time < $%d", argIdx)
		args = append(args, *f.TimeTo)
		argIdx++
	}
	if f.MinDurationMs != nil {
		where += fmt.Sprintf(" AND duration_ms >= $%d", argIdx)
		args = append(args, *f.MinDurationMs)
	}
	return where, args
}

// appendCursorWhere добавляет keyset-условие id > after к WHERE-части.
func appendCursorWhere(where string, args []interface{}, after int64) (string, []interface{}) {
	where += fmt.Sprintf(" AND id > $%d", len(args)+1)
	return where, append(args, after)
}

// EventsPage — страница событий с keyset-метаданными: HasMore=true означает,
// что после текущей страницы есть совпадающие события; NextAfterID — курсор
// (id) последнего возвращённого события, 0 при HasMore=false или пустой странице.
type EventsPage struct {
	Events      []TRCEvent
	HasMore     bool
	NextAfterID int64
}

// LoadEventsFiltered загружает страницу событий с серверной фильтрацией,
// keyset-пагинацией (id > AfterID) и лимитом: запрашивает limit+1 строку,
// чтобы определить HasMore без дополнительного запроса.
func LoadEventsFiltered(ctx context.Context, db *store.DB, sessionID int64, f TRCEventFilter, limit int) (*EventsPage, error) {
	if limit <= 0 {
		limit = 100
	}
	if limit > 1000 {
		limit = 1000
	}
	where, args := buildEventFilterWhere(sessionID, f)
	if f.AfterID != nil {
		where, args = appendCursorWhere(where, args, *f.AfterID)
	}
	query := `SELECT id, event_class, event_name, procedure, duration_ms, params, columns,
	                 parent_id, depth FROM trc_events WHERE ` + where
	query += fmt.Sprintf(" ORDER BY id LIMIT $%d", len(args)+1)
	args = append(args, limit+1)

	rows, err := db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("failed to load filtered events: %w", err)
	}
	defer rows.Close()

	var events []TRCEvent
	for rows.Next() {
		ev, err := scanEventRow(rows)
		if err != nil {
			return nil, err
		}
		events = append(events, ev)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return finishPage(events, limit), nil
}

// TRCEventRow — компактное представление события, прочитанное только из
// выделенных колонок trc_events (без params/columns). SPID=0 означает
// NULL spid. Используется для short-формата списка событий.
type TRCEventRow struct {
	ID         int64
	EventClass int
	EventName  string
	SPID       int
	Procedure  string
	StartTime  *time.Time
	EndTime    *time.Time
	DurationMs int64
}

// EventRowsPage — страница short-строк с keyset-метаданными.
type EventRowsPage struct {
	Rows        []TRCEventRow
	HasMore     bool
	NextAfterID int64
}

// LoadEventRowsFiltered загружает страницу short-строк (только выделенные
// колонки, без чтения params/columns) с той же фильтрацией, keyset-курсором
// и семантикой limit+1, что и LoadEventsFiltered.
func LoadEventRowsFiltered(ctx context.Context, db *store.DB, sessionID int64, f TRCEventFilter, limit int) (*EventRowsPage, error) {
	if limit <= 0 {
		limit = 100
	}
	if limit > 1000 {
		limit = 1000
	}
	where, args := buildEventFilterWhere(sessionID, f)
	if f.AfterID != nil {
		where, args = appendCursorWhere(where, args, *f.AfterID)
	}
	query := `SELECT id, event_class, event_name, spid, procedure, start_time, end_time, duration_ms
		FROM trc_events WHERE ` + where
	query += fmt.Sprintf(" ORDER BY id LIMIT $%d", len(args)+1)
	args = append(args, limit+1)

	rows, err := db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("failed to load filtered event rows: %w", err)
	}
	defer rows.Close()

	var result []TRCEventRow
	for rows.Next() {
		var r TRCEventRow
		var eventName, procedure sql.NullString
		var spid sql.NullInt64
		var startTS, endTS sql.NullTime
		if err := rows.Scan(&r.ID, &r.EventClass, &eventName, &spid, &procedure, &startTS, &endTS, &r.DurationMs); err != nil {
			return nil, err
		}
		r.EventName = eventName.String
		r.Procedure = procedure.String
		if spid.Valid {
			r.SPID = int(spid.Int64)
		}
		if startTS.Valid {
			t := startTS.Time
			r.StartTime = &t
		}
		if endTS.Valid {
			t := endTS.Time
			r.EndTime = &t
		}
		result = append(result, r)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}

	page := &EventRowsPage{Rows: result}
	if len(result) > limit {
		page.Rows = result[:limit]
		page.HasMore = true
	}
	if page.HasMore && len(page.Rows) > 0 {
		page.NextAfterID = page.Rows[len(page.Rows)-1].ID
	}
	return page, nil
}

// finishPage обрезает страницу до limit (лишняя строка limit+1 — признак
// HasMore) и вычисляет курсор последнего события (только при HasMore).
func finishPage(events []TRCEvent, limit int) *EventsPage {
	page := &EventsPage{Events: events}
	if len(events) > limit {
		page.Events = events[:limit]
		page.HasMore = true
	}
	if page.HasMore && len(page.Events) > 0 {
		page.NextAfterID = page.Events[len(page.Events)-1].StoreID
	}
	return page
}

// LoadEventCountFiltered возвращает число событий, совпадающих с фильтрами
// (без limit и без курсора).
func LoadEventCountFiltered(ctx context.Context, db *store.DB, sessionID int64, f TRCEventFilter) (int, error) {
	where, args := buildEventFilterWhere(sessionID, f)
	var count int
	if err := db.QueryRowContext(ctx, `SELECT count(*) FROM trc_events WHERE `+where, args...).Scan(&count); err != nil {
		return 0, fmt.Errorf("failed to count filtered events: %w", err)
	}
	return count, nil
}

// LoadSlowEvents загружает самые медленные события сессии.
func LoadSlowEvents(ctx context.Context, db *store.DB, sessionID int64, thresholdMs int, limit int) ([]TRCEvent, error) {
	if limit <= 0 {
		limit = 100
	}
	if limit > 1000 {
		limit = 1000
	}
	rows, err := db.QueryContext(ctx,
		`SELECT id, event_class, event_name, procedure, duration_ms, params, columns,
		        parent_id, depth
		 FROM trc_events
		 WHERE session_id = $1 AND duration_ms >= $2
		 ORDER BY duration_ms DESC LIMIT $3`,
		sessionID, thresholdMs, limit,
	)
	if err != nil {
		return nil, fmt.Errorf("failed to load slow events: %w", err)
	}
	defer rows.Close()

	var events []TRCEvent
	for rows.Next() {
		ev, err := scanEventRow(rows)
		if err != nil {
			return nil, err
		}
		events = append(events, ev)
	}
	return events, rows.Err()
}

// LoadErrorEvents загружает события с ненулевым Error.
func LoadErrorEvents(ctx context.Context, db *store.DB, sessionID int64, limit int) ([]TRCEvent, error) {
	if limit <= 0 {
		limit = 100
	}
	if limit > 1000 {
		limit = 1000
	}
	rows, err := db.QueryContext(ctx,
		`SELECT id, event_class, event_name, procedure, duration_ms, params, columns,
		        parent_id, depth
		 FROM trc_events
		 WHERE session_id = $1 AND error IS NOT NULL AND error <> 0
		 ORDER BY id LIMIT $2`,
		sessionID, limit,
	)
	if err != nil {
		return nil, fmt.Errorf("failed to load error events: %w", err)
	}
	defer rows.Close()

	var events []TRCEvent
	for rows.Next() {
		ev, err := scanEventRow(rows)
		if err != nil {
			return nil, err
		}
		events = append(events, ev)
	}
	return events, rows.Err()
}

// LoadEventsByProcedure загружает события конкретной процедуры.
func LoadEventsByProcedure(ctx context.Context, db *store.DB, sessionID int64, procName string, limit int) ([]TRCEvent, error) {
	if limit <= 0 {
		limit = 100
	}
	if limit > 1000 {
		limit = 1000
	}
	rows, err := db.QueryContext(ctx,
		`SELECT id, event_class, event_name, procedure, duration_ms, params, columns,
		        parent_id, depth
		 FROM trc_events
		 WHERE session_id = $1 AND procedure = $2
		 ORDER BY id LIMIT $3`,
		sessionID, procName, limit,
	)
	if err != nil {
		return nil, fmt.Errorf("failed to load events by procedure: %w", err)
	}
	defer rows.Close()

	var events []TRCEvent
	for rows.Next() {
		ev, err := scanEventRow(rows)
		if err != nil {
			return nil, err
		}
		events = append(events, ev)
	}
	return events, rows.Err()
}

// LoadEventCount возвращает количество событий в сессии без их загрузки.
func LoadEventCount(ctx context.Context, db *store.DB, sessionID int64) (int, error) {
	var count int
	err := db.QueryRowContext(ctx,
		`SELECT count(*) FROM trc_events WHERE session_id = $1`,
		sessionID,
	).Scan(&count)
	return count, err
}

// AggregateOptions — единые параметры агрегации процедур (SQL и file-mode):
// EventNames nil → только SP:Completed (текущее поведение); SPIDs nil → все
// SPID; GroupBySPID — группировка (spid, procedure) с исключением событий с
// NULL spid; SortBy: total_ms (default), avg_ms, max_ms, count с secondary
// сортировкой procedure, затем spid; Top: 0 = без ограничения, иначе 1..1000
// и применяется после агрегации.
type AggregateOptions struct {
	EventNames  []string
	SPIDs       []int
	GroupBySPID bool
	SortBy      string
	Top         int
}

// AggregateEventNames возвращает набор агрегируемых имён событий с default.
func (o AggregateOptions) AggregateEventNames() []string {
	if len(o.EventNames) == 0 {
		return []string{"SP:Completed"}
	}
	return o.EventNames
}

// aggregateSortColumn отображает SortBy в колонку сортировки SQL-агрегата.
func aggregateSortColumn(sortBy string) string {
	switch sortBy {
	case "avg_ms":
		return "avg_ms"
	case "max_ms":
		return "max_ms"
	case "count":
		return "cnt"
	default:
		return "total_ms"
	}
}

// LoadProceduresAggregated агрегирует статистику по процедурам на стороне БД:
// фильтры (spids, event_names), группировка procedure или (spid, procedure),
// детерминированная сортировка и top выполняются в PostgreSQL.
func LoadProceduresAggregated(ctx context.Context, db *store.DB, sessionID int64, opts AggregateOptions) ([]TRCProcAgg, error) {
	where := "session_id = $1 AND event_name = ANY($2) AND procedure IS NOT NULL AND procedure <> ''"
	args := []interface{}{sessionID, pq.Array(opts.AggregateEventNames())}
	if len(opts.SPIDs) > 0 {
		where += fmt.Sprintf(" AND spid = ANY($%d)", len(args)+1)
		args = append(args, pq.Array(opts.SPIDs))
	}
	groupCols := "procedure"
	selectCols := "procedure"
	scanSPID := false
	if opts.GroupBySPID {
		where += " AND spid IS NOT NULL"
		groupCols = "spid, procedure"
		selectCols = "spid, procedure"
		scanSPID = true
	}
	orderBy := aggregateSortColumn(opts.SortBy) + " DESC, procedure ASC"
	if opts.GroupBySPID {
		orderBy += ", spid ASC"
	}
	query := fmt.Sprintf(
		`SELECT %s,
		        count(*) AS cnt,
		        COALESCE(sum(duration_ms), 0) AS total_ms,
		        COALESCE(min(duration_ms), 0) AS min_ms,
		        COALESCE(max(duration_ms), 0) AS max_ms,
		        COALESCE(avg(duration_ms), 0) AS avg_ms
		 FROM trc_events
		 WHERE %s
		 GROUP BY %s
		 ORDER BY %s`,
		selectCols, where, groupCols, orderBy,
	)
	if opts.Top > 0 {
		query += fmt.Sprintf(" LIMIT $%d", len(args)+1)
		args = append(args, opts.Top)
	}

	rows, err := db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("failed to load aggregated procedures: %w", err)
	}
	defer rows.Close()

	var aggs []TRCProcAgg
	for rows.Next() {
		var a TRCProcAgg
		var spid sql.NullInt64
		var dest []interface{}
		if scanSPID {
			dest = []interface{}{&spid, &a.Procedure, &a.Count, &a.TotalMs, &a.MinMs, &a.MaxMs, &a.AvgMs}
		} else {
			dest = []interface{}{&a.Procedure, &a.Count, &a.TotalMs, &a.MinMs, &a.MaxMs, &a.AvgMs}
		}
		if err := rows.Scan(dest...); err != nil {
			return nil, err
		}
		if scanSPID {
			a.SPID = int(spid.Int64)
		}
		aggs = append(aggs, a)
	}
	return aggs, rows.Err()
}

// LoadEventsForTree загружает события для построения дерева через recursive CTE.
// parent_id в trc_events хранит реальный id родительской строки. Recursive CTE
// использует прямой JOIN по parent_id без промежуточного numbered CTE.
// spid: 0 = выбрать SPID с наибольшим числом событий.
// maxDepth: 0 = без ограничения глубины.
// maxNodes: 0 = без ограничения количества узлов.
// procedure: если не пустой — anchor CTE ищет события с этой процедурой
// вместо parent_id IS NULL, и дерево строится только от них.
func LoadEventsForTree(ctx context.Context, db *store.DB, sessionID int64, spid, maxDepth, maxNodes int, procedure string) ([]TRCEvent, error) {
	// Если SPID не указан, выбираем SPID с наибольшим числом событий.
	if spid <= 0 {
		var err error
		if procedure != "" {
			err = db.QueryRowContext(ctx,
				`SELECT spid FROM trc_events
				 WHERE session_id = $1 AND procedure = $2 AND spid IS NOT NULL
				 GROUP BY spid ORDER BY count(*) DESC LIMIT 1`,
				sessionID, procedure,
			).Scan(&spid)
		} else {
			err = db.QueryRowContext(ctx,
				`SELECT spid FROM trc_events
				 WHERE session_id = $1 AND parent_id IS NULL AND spid IS NOT NULL
				   AND (event_name LIKE '%Starting' OR event_name LIKE '%Completed')
				 GROUP BY spid ORDER BY count(*) DESC LIMIT 1`,
				sessionID,
			).Scan(&spid)
		}
		if err != nil {
			return nil, nil // нет событий
		}
	}

	// Recursive CTE: прямой JOIN по parent_id (реальный id строки)
	// без промежуточного numbered CTE.
	// Если procedure задан, anchor ищет события с этой процедурой
	// вместо parent_id IS NULL — дерево строится только от них.
	anchorWhere := "e.session_id = $1 AND e.spid = $2 AND e.parent_id IS NULL AND (e.event_name LIKE '%Starting' OR e.event_name LIKE '%Completed')"
	args := []interface{}{sessionID, spid, maxDepth}
	if procedure != "" {
		anchorWhere = "e.session_id = $1 AND e.spid = $2 AND e.procedure = $4"
		args = append(args, procedure)
	}

	query := `WITH RECURSIVE tree AS (
		SELECT e.event_class, e.event_name, e.procedure, e.duration_ms,
		       e.params, e.columns, e.parent_id, e.depth, e.id, 1 AS tree_depth
		FROM trc_events e
		WHERE ` + anchorWhere + `
		UNION ALL
		SELECT c.event_class, c.event_name, c.procedure, c.duration_ms,
		       c.params, c.columns, c.parent_id, c.depth, c.id, t.tree_depth + 1
		FROM trc_events c
		JOIN tree t ON c.parent_id = t.id
		WHERE c.session_id = $1 AND c.spid = $2 AND ($3 = 0 OR t.tree_depth < $3)
	)
	SELECT id, event_class, event_name, procedure, duration_ms, params, columns,
	       parent_id, depth
	FROM tree`

	if maxNodes > 0 {
		paramIdx := "$4"
		if procedure != "" {
			paramIdx = "$5"
		}
		query += ` LIMIT ` + paramIdx
		args = append(args, maxNodes)
	}

	rows, err := db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("failed to load tree events: %w", err)
	}
	defer rows.Close()

	var events []TRCEvent
	for rows.Next() {
		ev, err := scanEventRow(rows)
		if err != nil {
			return nil, err
		}
		events = append(events, ev)
	}
	return events, rows.Err()
}
