//go:build integration

package store_test

import (
	"context"
	"database/sql"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/codebase/internal/store"
	"github.com/codebase/internal/store/testutil"
)

// Поблочная миграция таблиц сессий RTI/TRC в состояние схемы v15 (change
// speedup-session-load, задачи 1.1–1.5): UNLOGGED, TEXT-снимки trc_events,
// снятие FK trc_events → trc_sessions, пороги автовааккума таблиц-приёмников.

var v15SessionTables = []string{
	"trc_sessions", "trc_events",
	"rti_sessions", "rti_calls", "rti_params", "rti_checkpoints",
	"rti_blog_blocks", "rti_blog_tables", "rti_client_events",
}

var v15DataTables = []string{
	"trc_events", "rti_calls", "rti_params", "rti_checkpoints",
	"rti_blog_blocks", "rti_blog_tables", "rti_client_events",
}

// TestInitSchema_SessionTablesV15FreshSchema — задача 1.1: на свежей БД
// девять таблиц сессий создаются UNLOGGED, таблицы-приёмники несут пороги
// автовааккума (без переопределения порогов по мёртвым строкам), снимки
// trc_events — TEXT, FK trc_events → trc_sessions отсутствует, FK внутри
// RTI-сессии на месте и связывают UNLOGGED с UNLOGGED.
func TestInitSchema_SessionTablesV15FreshSchema(t *testing.T) {
	db := testutil.Open(t)
	assertSessionTablesV15State(t, db)
	// Свежая БД: таблицы созданы DDL-списком, поблочная миграция не выполнялась.
	var markers int
	if err := db.QueryRow(`SELECT count(*) FROM schema_migrations WHERE version LIKE 'session_tables_v15_%'`).Scan(&markers); err != nil {
		t.Fatalf("count markers: %v", err)
	}
	if markers != 0 {
		t.Fatalf("на свежей БД записаны маркеры поблочной миграции (%d), want 0", markers)
	}
}

// assertSessionTablesV15State — целевое состояние девяти таблиц.
func assertSessionTablesV15State(t *testing.T, db *store.DB) {
	t.Helper()
	for _, name := range v15SessionTables {
		var persistence string
		if err := db.QueryRow(`SELECT relpersistence FROM pg_class WHERE oid = to_regclass($1)`, name).Scan(&persistence); err != nil {
			t.Fatalf("%s: read relpersistence: %v", name, err)
		}
		if persistence != "u" {
			t.Fatalf("%s: relpersistence = %q, want 'u' (UNLOGGED)", name, persistence)
		}
	}
	for _, name := range v15DataTables {
		var opts sql.NullString
		if err := db.QueryRow(`SELECT reloptions FROM pg_class WHERE oid = to_regclass($1)`, name).Scan(&opts); err != nil {
			t.Fatalf("%s: read reloptions: %v", name, err)
		}
		for _, want := range []string{
			"autovacuum_vacuum_insert_threshold=10000000",
			"autovacuum_vacuum_insert_scale_factor=1.0",
			"autovacuum_analyze_threshold=10000000",
			"autovacuum_analyze_scale_factor=1.0",
		} {
			if !strings.Contains(opts.String, want) {
				t.Fatalf("%s: reloptions %q не содержат %s", name, opts.String, want)
			}
		}
		if strings.Contains(opts.String, "autovacuum_vacuum_scale_factor") || strings.Contains(opts.String, "autovacuum_vacuum_threshold=") {
			t.Fatalf("%s: пороги вакуума мёртвых строк переопределены: %q", name, opts.String)
		}
	}
	for _, name := range []string{"trc_sessions", "rti_sessions"} {
		var opts sql.NullString
		if err := db.QueryRow(`SELECT reloptions FROM pg_class WHERE oid = to_regclass($1)`, name).Scan(&opts); err != nil {
			t.Fatalf("%s: read reloptions: %v", name, err)
		}
		if strings.Contains(opts.String, "autovacuum_vacuum_insert_threshold") {
			t.Fatalf("%s: таблица сессий не должна нести пороги таблиц-приёмников: %q", name, opts.String)
		}
	}
	for _, col := range []string{"columns", "params"} {
		var dataType string
		if err := db.QueryRow(`SELECT data_type FROM information_schema.columns WHERE table_schema = current_schema() AND table_name = 'trc_events' AND column_name = $1`, col).Scan(&dataType); err != nil {
			t.Fatalf("trc_events.%s: read data_type: %v", col, err)
		}
		if dataType != "text" {
			t.Fatalf("trc_events.%s: data_type = %q, want text", col, dataType)
		}
	}
	var trcFKs int
	if err := db.QueryRow(`SELECT count(*) FROM pg_constraint WHERE contype = 'f' AND conrelid = to_regclass('trc_events') AND confrelid = to_regclass('trc_sessions')`).Scan(&trcFKs); err != nil {
		t.Fatalf("count trc FKs: %v", err)
	}
	if trcFKs != 0 {
		t.Fatalf("FK trc_events → trc_sessions присутствует (%d), want 0", trcFKs)
	}
	// 9 FK внутри RTI-сессии: calls→sessions; params/checkpoints→calls;
	// blog_blocks/blog_tables → sessions и calls; client_events → sessions и calls (SET NULL).
	var rtiFKs, loggedTargets int
	if err := db.QueryRow(`
		SELECT count(*), count(*) FILTER (WHERE p.relpersistence <> 'u')
		FROM pg_constraint c
		JOIN pg_class p ON p.oid = c.confrelid
		WHERE c.contype = 'f' AND c.conrelid IN (
			to_regclass('rti_calls'), to_regclass('rti_params'), to_regclass('rti_checkpoints'),
			to_regclass('rti_blog_blocks'), to_regclass('rti_blog_tables'), to_regclass('rti_client_events'))`).Scan(&rtiFKs, &loggedTargets); err != nil {
		t.Fatalf("count rti FKs: %v", err)
	}
	if rtiFKs != 9 || loggedTargets != 0 {
		t.Fatalf("FK RTI-сессии: %d (want 9), из них на logged-таблицы: %d (want 0)", rtiFKs, loggedTargets)
	}
}

// createLegacySessionTablesV15 создаёт БД «до изменения» (схема v14): девять
// logged-таблиц сессий с FK, trc_events.columns/params типа jsonb, маркер
// v14 в schema_migrations; в trc_events — rows событий.
func createLegacySessionTablesV15(t *testing.T, db *store.DB, rows int) {
	t.Helper()
	statements := []string{
		store.SchemaMigrationsDDL(),
		`INSERT INTO schema_migrations (version) VALUES ('codebase_schema_v14')`,
		`CREATE TABLE rti_sessions (
			id BIGSERIAL PRIMARY KEY, file_path TEXT NOT NULL, file_size BIGINT NOT NULL DEFAULT 0,
			parsed_at TIMESTAMPTZ NOT NULL DEFAULT NOW(), total_calls INTEGER NOT NULL DEFAULT 0,
			errors_count INTEGER NOT NULL DEFAULT 0, max_nest_level INTEGER NOT NULL DEFAULT 0,
			unparsed_lines INTEGER NOT NULL DEFAULT 0)`,
		`CREATE TABLE rti_calls (
			id BIGSERIAL PRIMARY KEY,
			session_id BIGINT NOT NULL REFERENCES rti_sessions(id) ON DELETE CASCADE,
			procedure TEXT NOT NULL, enter_line INTEGER NOT NULL DEFAULT 0, exit_line INTEGER NOT NULL DEFAULT 0,
			enter_time TIMESTAMPTZ, exit_time TIMESTAMPTZ, elapsed_ms INTEGER NOT NULL DEFAULT 0,
			nest_level INTEGER NOT NULL DEFAULT 0, module_id INTEGER NOT NULL DEFAULT 0, module_name TEXT,
			tran_count INTEGER NOT NULL DEFAULT 0, begin_cnt INTEGER NOT NULL DEFAULT 0, ret_val INTEGER,
			ret_val_context TEXT, parent_id BIGINT, spid INTEGER NOT NULL DEFAULT 0)`,
		`CREATE TABLE rti_params (
			id BIGSERIAL PRIMARY KEY, call_id BIGINT NOT NULL REFERENCES rti_calls(id) ON DELETE CASCADE,
			name TEXT NOT NULL, type TEXT NOT NULL, value TEXT)`,
		`CREATE TABLE rti_checkpoints (
			id BIGSERIAL PRIMARY KEY, call_id BIGINT NOT NULL REFERENCES rti_calls(id) ON DELETE CASCADE,
			label TEXT NOT NULL, timestamp TIMESTAMPTZ, elapsed_ms INTEGER NOT NULL DEFAULT 0, line_no INTEGER NOT NULL DEFAULT 0)`,
		`CREATE TABLE rti_blog_blocks (
			id BIGSERIAL PRIMARY KEY,
			session_id BIGINT NOT NULL REFERENCES rti_sessions(id) ON DELETE CASCADE,
			call_id BIGINT REFERENCES rti_calls(id) ON DELETE CASCADE,
			block_name TEXT NOT NULL, enter_time TIMESTAMPTZ, exit_time TIMESTAMPTZ,
			elapsed_ms INTEGER NOT NULL DEFAULT 0, enter_line INTEGER NOT NULL DEFAULT 0, exit_line INTEGER NOT NULL DEFAULT 0)`,
		`CREATE TABLE rti_blog_tables (
			id BIGSERIAL PRIMARY KEY,
			session_id BIGINT NOT NULL REFERENCES rti_sessions(id) ON DELETE CASCADE,
			call_id BIGINT REFERENCES rti_calls(id) ON DELETE CASCADE,
			table_name TEXT NOT NULL, columns_header TEXT, row_count INTEGER NOT NULL DEFAULT 0,
			rows_data TEXT, enter_line INTEGER NOT NULL DEFAULT 0)`,
		`CREATE TABLE trc_sessions (
			id BIGSERIAL PRIMARY KEY, file_path TEXT NOT NULL, file_size BIGINT NOT NULL DEFAULT 0,
			parsed_at TIMESTAMPTZ NOT NULL DEFAULT NOW(), total_events INTEGER NOT NULL DEFAULT 0)`,
		`CREATE TABLE trc_events (
			id BIGSERIAL PRIMARY KEY,
			session_id BIGINT NOT NULL REFERENCES trc_sessions(id) ON DELETE CASCADE,
			event_class INTEGER NOT NULL DEFAULT 0, event_name TEXT, text_data TEXT, procedure TEXT, spid INTEGER,
			duration_ms BIGINT NOT NULL DEFAULT 0, error INTEGER, parent_id BIGINT,
			params JSONB, columns JSONB)`,
		`CREATE TABLE rti_client_events (
			id BIGSERIAL PRIMARY KEY,
			session_id BIGINT NOT NULL REFERENCES rti_sessions(id) ON DELETE CASCADE,
			parent_id BIGINT, timestamp TIMESTAMPTZ, level TEXT, category TEXT, class_name TEXT,
			method_name TEXT, pid INTEGER NOT NULL DEFAULT 0, seq_no INTEGER NOT NULL DEFAULT 0,
			line_no INTEGER NOT NULL DEFAULT 0, kind TEXT NOT NULL, elapsed_ms INTEGER NOT NULL DEFAULT 0,
			payload JSONB, server_call_id BIGINT REFERENCES rti_calls(id) ON DELETE SET NULL)`,
		`INSERT INTO trc_sessions (file_path, total_events) VALUES ('/legacy/trace.trc', ` + strconv.Itoa(rows) + `)`,
		`INSERT INTO trc_events (session_id, event_class, event_name, text_data, spid, duration_ms, params, columns)
		 SELECT 1, 10, 'SP:Completed', md5(g::text), 1 + (g % 50), g, '{"p":1}'::jsonb,
		        ('{"1":{"type":"string","value":"v' || g || '"}}')::jsonb
		 FROM generate_series(1, ` + strconv.Itoa(rows) + `) g`,
	}
	for _, stmt := range statements {
		if _, err := db.Exec(stmt); err != nil {
			t.Fatalf("legacy DDL failed: %v\n%s", err, stmt)
		}
	}
}

// TestInitSchema_SessionTablesV15Migration — задача 1.2: БД предыдущей
// версии (logged, jsonb, FK, 100 тыс. событий) одним проходом InitSchemaCtx
// приводится к целевому состоянию; данные прежних строк сохраняются и
// читаются; на каждую таблицу записан маркер поблочной миграции; повторный
// проход (даже после сброса общего маркера версии) таблицы не переписывает.
func TestInitSchema_SessionTablesV15Migration(t *testing.T) {
	db := testutil.OpenEmpty(t)
	createLegacySessionTablesV15(t, db, 100000)

	var relfilenodeBefore int64
	if err := db.QueryRow(`SELECT relfilenode FROM pg_class WHERE oid = to_regclass('trc_events')`).Scan(&relfilenodeBefore); err != nil {
		t.Fatalf("relfilenode before: %v", err)
	}

	if err := db.InitSchemaCtx(context.Background()); err != nil {
		t.Fatalf("InitSchemaCtx (миграция v15): %v", err)
	}
	assertSessionTablesV15State(t, db)

	var total, typed int
	if err := db.QueryRow(`SELECT count(*), count(*) FILTER (WHERE columns::jsonb->'1'->>'type' = 'string' AND params::jsonb->>'p' = '1') FROM trc_events`).Scan(&total, &typed); err != nil {
		t.Fatalf("read legacy rows: %v", err)
	}
	if total != 100000 || typed != 100000 {
		t.Fatalf("после миграции trc_events: строк %d (want 100000), с восстановимым JSON-содержимым %d (want 100000)", total, typed)
	}

	var markers int
	if err := db.QueryRow(`SELECT count(*) FROM schema_migrations WHERE version LIKE 'session_tables_v15_%'`).Scan(&markers); err != nil {
		t.Fatalf("count markers: %v", err)
	}
	if markers != len(v15SessionTables) {
		t.Fatalf("маркеров поблочной миграции %d, want %d", markers, len(v15SessionTables))
	}
	var current bool
	if err := db.QueryRow(`SELECT EXISTS(SELECT 1 FROM schema_migrations WHERE version = $1)`, store.CurrentSchemaVersion).Scan(&current); err != nil || !current {
		t.Fatalf("общий маркер версии не записан (exists=%v, err=%v)", current, err)
	}
	var relfilenodeAfter int64
	if err := db.QueryRow(`SELECT relfilenode FROM pg_class WHERE oid = to_regclass('trc_events')`).Scan(&relfilenodeAfter); err != nil {
		t.Fatalf("relfilenode after: %v", err)
	}
	if relfilenodeAfter == relfilenodeBefore {
		t.Fatal("trc_events не переписана миграцией (relfilenode не изменился)")
	}

	// Повторный проход после сброса общего маркера: поблочная миграция — no-op
	// по маркерам таблиц, переписывания нет.
	testutil.ResetSchemaVersion(t, db)
	if err := db.InitSchemaCtx(context.Background()); err != nil {
		t.Fatalf("повторный InitSchemaCtx: %v", err)
	}
	var relfilenodeAgain int64
	if err := db.QueryRow(`SELECT relfilenode FROM pg_class WHERE oid = to_regclass('trc_events')`).Scan(&relfilenodeAgain); err != nil {
		t.Fatalf("relfilenode again: %v", err)
	}
	if relfilenodeAgain != relfilenodeAfter {
		t.Fatalf("повторный проход переписал trc_events (relfilenode %d → %d)", relfilenodeAfter, relfilenodeAgain)
	}
}

// TestInitSchema_SessionTablesV15MigrationCancel — задача 1.4: отмена
// контекста на четвёртой таблице сохраняет первые три переведёнными с
// маркерами, четвёртую оставляет в исходном состоянии, общий маркер версии
// не записывается; повторный запуск продолжает с четвёртой.
func TestInitSchema_SessionTablesV15MigrationCancel(t *testing.T) {
	db := testutil.OpenEmpty(t)
	createLegacySessionTablesV15(t, db, 20000)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	store.SessionTablesMigrationHook = func(table string) {
		if table == "rti_blog_tables" { // четвёртая по порядку
			cancel()
		}
	}
	defer func() { store.SessionTablesMigrationHook = nil }()

	err := db.InitSchemaCtx(ctx)
	if err == nil || !strings.Contains(err.Error(), "context canceled") {
		t.Fatalf("InitSchemaCtx с отменой на 4-й таблице: err = %v, want context canceled", err)
	}

	// Порядок: rti_params, rti_checkpoints, rti_client_events, rti_blog_tables, ...
	for i, name := range []string{"rti_params", "rti_checkpoints", "rti_client_events", "rti_blog_tables"} {
		var persistence string
		if err := db.QueryRow(`SELECT relpersistence FROM pg_class WHERE oid = to_regclass($1)`, name).Scan(&persistence); err != nil {
			t.Fatalf("%s: relpersistence: %v", name, err)
		}
		var marker bool
		if err := db.QueryRow(`SELECT EXISTS(SELECT 1 FROM schema_migrations WHERE version = $1)`, "session_tables_v15_"+name).Scan(&marker); err != nil {
			t.Fatalf("%s: marker: %v", name, err)
		}
		if i < 3 && (persistence != "u" || !marker) {
			t.Fatalf("%s (переведена до отмены): relpersistence=%q marker=%v, want 'u'/true", name, persistence, marker)
		}
		if i == 3 && (persistence != "p" || marker) {
			t.Fatalf("%s (отменена): relpersistence=%q marker=%v, want 'p'/false", name, persistence, marker)
		}
	}
	var current bool
	if err := db.QueryRow(`SELECT EXISTS(SELECT 1 FROM schema_migrations WHERE version = $1)`, store.CurrentSchemaVersion).Scan(&current); err != nil || current {
		t.Fatalf("общий маркер версии записан при отменённой миграции (exists=%v, err=%v)", current, err)
	}
	var dataType string
	if err := db.QueryRow(`SELECT data_type FROM information_schema.columns WHERE table_name = 'trc_events' AND column_name = 'columns'`).Scan(&dataType); err != nil || dataType != "jsonb" {
		t.Fatalf("trc_events.columns до завершения миграции: %s (want jsonb), err=%v", dataType, err)
	}

	// Повторный запуск продолжает с четвёртой таблицы.
	store.SessionTablesMigrationHook = nil
	if err := db.InitSchemaCtx(context.Background()); err != nil {
		t.Fatalf("InitSchemaCtx после отмены: %v", err)
	}
	assertSessionTablesV15State(t, db)
	var markers int
	if err := db.QueryRow(`SELECT count(*) FROM schema_migrations WHERE version LIKE 'session_tables_v15_%'`).Scan(&markers); err != nil || markers != len(v15SessionTables) {
		t.Fatalf("маркеров после продолжения: %d (want %d), err=%v", markers, len(v15SessionTables), err)
	}
}

// TestInitSchema_SessionTablesV15MigrationDiskSpace — задача 1.4: при
// нехватке свободного места инициализация завершается ошибкой с требуемым
// объёмом до изменений данных; с достаточным местом — проходит.
func TestInitSchema_SessionTablesV15MigrationDiskSpace(t *testing.T) {
	db := testutil.OpenEmpty(t)
	createLegacySessionTablesV15(t, db, 1000)

	original := store.DiskFreeBytes
	store.DiskFreeBytes = func(string) (uint64, error) { return 1, nil }
	defer func() { store.DiskFreeBytes = original }()

	err := db.InitSchemaCtx(context.Background())
	if err == nil || !strings.Contains(err.Error(), "свободного места") {
		t.Fatalf("InitSchemaCtx при нехватке места: err = %v, want ошибка с требуемым местом", err)
	}
	var persistence string
	if err := db.QueryRow(`SELECT relpersistence FROM pg_class WHERE oid = to_regclass('trc_events')`).Scan(&persistence); err != nil || persistence != "p" {
		t.Fatalf("trc_events изменена при нехватке места: relpersistence=%q err=%v", persistence, err)
	}
	var markers int
	if err := db.QueryRow(`SELECT count(*) FROM schema_migrations WHERE version LIKE 'session_tables_v15_%'`).Scan(&markers); err != nil || markers != 0 {
		t.Fatalf("маркеры записаны при нехватке места: %d, err=%v", markers, err)
	}

	store.DiskFreeBytes = original
	if err := db.InitSchemaCtx(context.Background()); err != nil {
		t.Fatalf("InitSchemaCtx с достаточным местом: %v", err)
	}
	assertSessionTablesV15State(t, db)
}

// TestInitSchema_SessionTablesV15MigrationSingleConnection — code-review
// speedup-session-load S2: поблочная миграция и DDL выполняются на том же
// выделенном соединении, что и advisory lock, — при max_open_conns = 1
// полный проход (миграция 9 таблиц + DDL-список) не зависает.
func TestInitSchema_SessionTablesV15MigrationSingleConnection(t *testing.T) {
	db := testutil.OpenEmpty(t)
	db.SetMaxOpenConns(1)
	createLegacySessionTablesV15(t, db, 20000)

	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer cancel()
	if err := db.InitSchemaCtx(ctx); err != nil {
		t.Fatalf("InitSchemaCtx с max_open_conns=1: %v", err)
	}
	assertSessionTablesV15State(t, db)
	var markers int
	if err := db.QueryRow(`SELECT count(*) FROM schema_migrations WHERE version LIKE 'session_tables_v15_%'`).Scan(&markers); err != nil || markers != len(v15SessionTables) {
		t.Fatalf("маркеров %d (want %d), err=%v", markers, len(v15SessionTables), err)
	}
	// Блокировка не «залипла» на соединении пула: повторный проход (после
	// сброса общего маркера) проходит на том же единственном соединении.
	testutil.ResetSchemaVersion(t, db)
	if err := db.InitSchemaCtx(ctx); err != nil {
		t.Fatalf("повторный InitSchemaCtx с max_open_conns=1: %v", err)
	}
}

// TestInitSchema_SessionTablesV15StubWithoutSnapshotColumns — задача 1.5:
// заготовка trc_events без columns/params (как в TestInitSchema_AddsMissingColumns,
// БД без schema_migrations) не ломает миграцию: смена типа пропущена guard'ом,
// FK снят по каталогу, недостающие колонки добавлены текущим DDL с типом text.
func TestInitSchema_SessionTablesV15StubWithoutSnapshotColumns(t *testing.T) {
	db := testutil.OpenEmpty(t)
	for _, stmt := range []string{
		`CREATE TABLE trc_sessions (
			id BIGSERIAL PRIMARY KEY, file_path TEXT NOT NULL, file_size BIGINT NOT NULL DEFAULT 0,
			parsed_at TIMESTAMPTZ NOT NULL DEFAULT NOW(), total_events INTEGER NOT NULL DEFAULT 0)`,
		`CREATE TABLE trc_events (
			id BIGSERIAL PRIMARY KEY,
			session_id BIGINT NOT NULL REFERENCES trc_sessions(id) ON DELETE CASCADE,
			event_class INTEGER NOT NULL DEFAULT 0, event_name TEXT, procedure TEXT, spid INTEGER,
			duration_ms BIGINT NOT NULL DEFAULT 0, error INTEGER, parent_id BIGINT)`,
	} {
		if _, err := db.Exec(stmt); err != nil {
			t.Fatalf("stub DDL: %v", err)
		}
	}
	if err := db.InitSchemaCtx(context.Background()); err != nil {
		t.Fatalf("InitSchemaCtx after stub: %v", err)
	}
	for _, name := range []string{"trc_sessions", "trc_events"} {
		var persistence string
		if err := db.QueryRow(`SELECT relpersistence FROM pg_class WHERE oid = to_regclass($1)`, name).Scan(&persistence); err != nil || persistence != "u" {
			t.Fatalf("%s: relpersistence=%q (want 'u'), err=%v", name, persistence, err)
		}
	}
	for _, col := range []string{"columns", "params"} {
		var dataType string
		if err := db.QueryRow(`SELECT data_type FROM information_schema.columns WHERE table_name = 'trc_events' AND column_name = $1`, col).Scan(&dataType); err != nil || dataType != "text" {
			t.Fatalf("trc_events.%s: data_type=%q (want text), err=%v", col, dataType, err)
		}
	}
	var fks int
	if err := db.QueryRow(`SELECT count(*) FROM pg_constraint WHERE contype = 'f' AND conrelid = to_regclass('trc_events') AND confrelid = to_regclass('trc_sessions')`).Scan(&fks); err != nil || fks != 0 {
		t.Fatalf("FK trc_events → trc_sessions на заготовке: %d (want 0), err=%v", fks, err)
	}
}
