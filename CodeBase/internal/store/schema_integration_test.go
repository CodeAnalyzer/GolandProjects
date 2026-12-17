//go:build integration

package store_test

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"github.com/codebase/internal/store"
	"github.com/codebase/internal/store/testutil"
)

func TestInitSchema_IdempotentAndHasRequiredObjects(t *testing.T) {
	db := testutil.Open(t)
	if err := db.InitSchemaCtx(context.Background()); err != nil {
		t.Fatalf("second InitSchema: %v", err)
	}
	var migrationExists bool
	if err := db.QueryRow(`SELECT EXISTS(SELECT 1 FROM schema_migrations WHERE version = 'spec_search_vectors_weighted_v1')`).Scan(&migrationExists); err != nil {
		t.Fatalf("check weighted migration: %v", err)
	}
	if !migrationExists {
		t.Fatal("weighted search vector migration is not recorded")
	}
	var currentMarkerExists bool
	if err := db.QueryRow(`SELECT EXISTS(SELECT 1 FROM schema_migrations WHERE version = $1)`, store.CurrentSchemaVersion).Scan(&currentMarkerExists); err != nil {
		t.Fatalf("check current schema marker: %v", err)
	}
	if !currentMarkerExists {
		t.Fatal("current schema marker is not recorded")
	}

	requiredTables := []string{
		"scan_runs", "files", "symbols", "sql_procedures", "relations",
		"rti_sessions", "trc_sessions", "api_contracts", "ds_return_codes",
		"memory_tables",
		"schema_migrations", "spec_configs", "spec_capabilities", "spec_requirements", "spec_scenarios",
		"spec_usecases", "spec_usecase_steps", "spec_changes", "spec_change_delta",
		"spec_code_mentions", "spec_vocab", "spec_embeddings",
		"desc_vocab", "desc_embeddings",
		"dsinfo", "dsinfo_products", "dsinfo_modules", "dsinfo_procedures", "dsinfo_state",
		"ds_products_branch",
	}
	for _, table := range requiredTables {
		var exists bool
		if err := db.QueryRow(`SELECT EXISTS(SELECT 1 FROM pg_tables WHERE schemaname='public' AND tablename=$1)`, table).Scan(&exists); err != nil {
			t.Fatalf("check table %s: %v", table, err)
		}
		if !exists {
			t.Fatalf("missing table %s", table)
		}
	}

	requiredColumns := []struct{ table, column string }{
		{"rti_sessions", "file_hash"},
		{"rti_sessions", "parser_version"},
		{"rti_sessions", "session_name"},
		{"trc_sessions", "file_hash"},
		{"trc_sessions", "parser_version"},
		{"trc_sessions", "session_name"},
		{"files", "ds_product_branch_id"},
	}
	for _, col := range requiredColumns {
		var exists bool
		if err := db.QueryRow(`SELECT EXISTS(SELECT 1 FROM information_schema.columns WHERE table_schema='public' AND table_name=$1 AND column_name=$2)`, col.table, col.column).Scan(&exists); err != nil {
			t.Fatalf("check column %s.%s: %v", col.table, col.column, err)
		}
		if !exists {
			t.Fatalf("missing column %s.%s", col.table, col.column)
		}
	}

	requiredIndexes := []string{
		"idx_api_contracts_lower_name_kind",
		"idx_symbols_symbol_name_type_lower",
		"idx_rti_calls_session_proc",
		"idx_trc_events_session_proc",
		"idx_trc_events_session_spid_id",
		"idx_spec_capabilities_name_lower",
		"idx_spec_capabilities_config_name_unique",
		"idx_spec_capabilities_config",
		"idx_spec_capabilities_parent",
		"idx_spec_requirements_cap",
		"idx_spec_scenarios_req",
		"idx_spec_usecases_config",
		"idx_spec_usecase_steps_file_id",
		"idx_spec_usecase_steps_uc",
		"idx_spec_changes_config_name_unique",
		"idx_spec_changes_config_name",
		"idx_spec_change_delta_change",
		"idx_spec_code_mentions_name_lower",
		"idx_spec_code_mentions_source",
		"idx_spec_vocab_term",
		"idx_spec_embeddings_spec",
		"idx_spec_capabilities_fts",
		"idx_spec_requirements_fts",
		"idx_spec_scenarios_fts",
		"idx_spec_usecases_fts",
		"idx_spec_scenarios_text_trgm",
		"idx_spec_usecases_text_trgm",
		"idx_spec_code_mentions_name_trgm",
		"idx_relations_relation_type_id",
		"idx_relations_source_type_relation_id",
		"idx_rti_sessions_file_hash",
		"idx_trc_sessions_file_hash",
		"idx_dsinfo_file_hash",
		"idx_dsinfo_parsed_at",
		"idx_dsinfo_products_profile",
		"idx_dsinfo_modules_profile",
		"idx_dsinfo_modules_module",
		"idx_dsinfo_procedures_profile",
		"idx_dsinfo_procedures_object",
		"idx_dsinfo_procedures_packet",
		"idx_dsinfo_procedures_module",
		"uniq_ds_products_branch_product_key",
		"uniq_ds_products_branch_path",
		"idx_ds_products_branch_product",
		"idx_files_ds_product_branch_id",
		"idx_sql_index_definitions_table_name_lower",
	}
	for _, idx := range requiredIndexes {
		var exists bool
		if err := db.QueryRow(`SELECT EXISTS(SELECT 1 FROM pg_indexes WHERE indexname=$1)`, idx).Scan(&exists); err != nil {
			t.Fatalf("check index %s: %v", idx, err)
		}
		if !exists {
			t.Fatalf("missing index %s", idx)
		}
	}

	for _, idx := range []string{"idx_spec_capabilities_config_name_unique", "idx_spec_changes_config_name_unique", "idx_rti_sessions_file_hash", "idx_trc_sessions_file_hash", "idx_dsinfo_file_hash", "uniq_ds_products_branch_product_key", "uniq_ds_products_branch_path"} {
		var unique bool
		if err := db.QueryRow(`
			SELECT i.indisunique
			FROM pg_index i
			JOIN pg_class c ON c.oid = i.indexrelid
			WHERE c.relname = $1
		`, idx).Scan(&unique); err != nil {
			t.Fatalf("check unique index %s: %v", idx, err)
		}
		if !unique {
			t.Fatalf("index is not unique: %s", idx)
		}
	}

	dropped := []string{
		"idx_relations_relation_type",
		"idx_rti_calls_session_id",
		"idx_trc_events_session_id",
		"idx_trc_events_session_spid",
		"idx_api_contracts_name_kind",
		"idx_symbols_symbol_name_lower",
	}
	for _, idx := range dropped {
		var exists bool
		if err := db.QueryRow(`SELECT EXISTS(SELECT 1 FROM pg_indexes WHERE indexname=$1)`, idx).Scan(&exists); err != nil {
			t.Fatalf("check dropped index %s: %v", idx, err)
		}
		if exists {
			t.Fatalf("dropped index still exists: %s", idx)
		}
	}
}

func TestInitSchema_BackfillsSessionName(t *testing.T) {
	db := testutil.Open(t)
	ctx := context.Background()

	var rtiID, trcID int64
	if err := db.QueryRowContext(ctx, `
		INSERT INTO rti_sessions (file_path, session_name) VALUES ($1, '') RETURNING id
	`, `D:\logs\trace.rti`).Scan(&rtiID); err != nil {
		t.Fatalf("insert legacy rti session: %v", err)
	}
	if err := db.QueryRowContext(ctx, `
		INSERT INTO trc_sessions (file_path, session_name) VALUES ($1, '') RETURNING id
	`, `C:\logs\trace.trc`).Scan(&trcID); err != nil {
		t.Fatalf("insert legacy trc session: %v", err)
	}

	// Легаси-БД предыдущей версии: сбрасываем маркер, иначе fast-path
	// пропустит проход и backfill не выполнится.
	testutil.ResetSchemaVersion(t, db)

	if err := db.InitSchemaCtx(ctx); err != nil {
		t.Fatalf("InitSchemaCtx: %v", err)
	}

	var rtiName, trcName string
	if err := db.QueryRowContext(ctx, `SELECT session_name FROM rti_sessions WHERE id = $1`, rtiID).Scan(&rtiName); err != nil {
		t.Fatalf("read rti session name: %v", err)
	}
	if rtiName != "trace.rti" {
		t.Fatalf("rti session_name = %q, want %q", rtiName, "trace.rti")
	}
	if err := db.QueryRowContext(ctx, `SELECT session_name FROM trc_sessions WHERE id = $1`, trcID).Scan(&trcName); err != nil {
		t.Fatalf("read trc session name: %v", err)
	}
	if trcName != "trace.trc" {
		t.Fatalf("trc session_name = %q, want %q", trcName, "trace.trc")
	}

	if _, err := db.ExecContext(ctx, `UPDATE rti_sessions SET session_name = 'custom' WHERE id = $1`, rtiID); err != nil {
		t.Fatalf("set custom name: %v", err)
	}
	if err := db.InitSchemaCtx(ctx); err != nil {
		t.Fatalf("second InitSchemaCtx: %v", err)
	}
	if err := db.QueryRowContext(ctx, `SELECT session_name FROM rti_sessions WHERE id = $1`, rtiID).Scan(&rtiName); err != nil {
		t.Fatalf("read rti session name after second init: %v", err)
	}
	if rtiName != "custom" {
		t.Fatalf("filled session_name changed by backfill: %q", rtiName)
	}
}

func TestInitSchema_WeightedMigrationRunsOnce(t *testing.T) {
	db := testutil.Open(t)
	var scanRunID, fileID, configID, capabilityID int64
	if err := db.QueryRow(`INSERT INTO scan_runs (root_path, status) VALUES ('repo', 'done') RETURNING id`).Scan(&scanRunID); err != nil {
		t.Fatalf("insert scan run: %v", err)
	}
	if err := db.QueryRow(`
		INSERT INTO files (scan_run_id, path, rel_path, extension, hash_sha256, modified_at)
		VALUES ($1, 'repo/spec.md', 'spec.md', '.md', 'hash', NOW()) RETURNING id`, scanRunID).Scan(&fileID); err != nil {
		t.Fatalf("insert file: %v", err)
	}
	if err := db.QueryRow(`INSERT INTO spec_configs (file_id, product_name) VALUES ($1, 'product') RETURNING id`, fileID).Scan(&configID); err != nil {
		t.Fatalf("insert config: %v", err)
	}
	if err := db.QueryRow(`
		INSERT INTO spec_capabilities (file_id, spec_config_id, capability_name, title)
		VALUES ($1, $2, 'sentinel-capability', 'Sentinel') RETURNING id`, fileID, configID).Scan(&capabilityID); err != nil {
		t.Fatalf("insert capability: %v", err)
	}
	if _, err := db.Exec(`UPDATE spec_capabilities SET search_vector = to_tsvector('simple', 'sentinel') WHERE id = $1`, capabilityID); err != nil {
		t.Fatalf("set sentinel vector: %v", err)
	}
	if err := db.InitSchemaCtx(context.Background()); err != nil {
		t.Fatalf("second InitSchema: %v", err)
	}
	var vectorText string
	if err := db.QueryRow(`SELECT search_vector::text FROM spec_capabilities WHERE id = $1`, capabilityID).Scan(&vectorText); err != nil {
		t.Fatalf("read sentinel vector: %v", err)
	}
	if !strings.Contains(vectorText, "sentinel") {
		t.Fatalf("sentinel vector was overwritten: %q", vectorText)
	}
}

func TestWeightedSpecRequirementRankPrefersName(t *testing.T) {
	db := testutil.Open(t)
	var scanRunID, fileID, configID, capabilityID int64
	if err := db.QueryRow(`INSERT INTO scan_runs (root_path, status) VALUES ('repo', 'done') RETURNING id`).Scan(&scanRunID); err != nil {
		t.Fatalf("insert scan run: %v", err)
	}
	if err := db.QueryRow(`
		INSERT INTO files (scan_run_id, path, rel_path, extension, hash_sha256, modified_at)
		VALUES ($1, 'repo/spec.md', 'spec.md', '.md', 'hash', NOW()) RETURNING id`, scanRunID).Scan(&fileID); err != nil {
		t.Fatalf("insert file: %v", err)
	}
	if err := db.QueryRow(`INSERT INTO spec_configs (file_id, product_name) VALUES ($1, 'product') RETURNING id`, fileID).Scan(&configID); err != nil {
		t.Fatalf("insert config: %v", err)
	}
	if err := db.QueryRow(`
		INSERT INTO spec_capabilities (file_id, spec_config_id, capability_name, title)
		VALUES ($1, $2, 'weighted-capability', 'Weighted') RETURNING id`, fileID, configID).Scan(&capabilityID); err != nil {
		t.Fatalf("insert capability: %v", err)
	}
	var nameID, bodyID int64
	if err := db.QueryRow(`
		INSERT INTO spec_requirements (file_id, capability_id, requirement_name, body_text)
		VALUES ($1, $2, 'арест', 'обычный текст') RETURNING id`, fileID, capabilityID).Scan(&nameID); err != nil {
		t.Fatalf("insert name requirement: %v", err)
	}
	if err := db.QueryRow(`
		INSERT INTO spec_requirements (file_id, capability_id, requirement_name, body_text)
		VALUES ($1, $2, 'обычное требование', 'арест') RETURNING id`, fileID, capabilityID).Scan(&bodyID); err != nil {
		t.Fatalf("insert body requirement: %v", err)
	}
	if err := db.BackfillSearchVectors(context.Background()); err != nil {
		t.Fatalf("BackfillSearchVectors: %v", err)
	}
	var nameRank, bodyRank float64
	if err := db.QueryRow(`
		SELECT ts_rank(search_vector, plainto_tsquery('russian', 'арест'))
		FROM spec_requirements WHERE id = $1`, nameID).Scan(&nameRank); err != nil {
		t.Fatalf("name rank: %v", err)
	}
	if err := db.QueryRow(`
		SELECT ts_rank(search_vector, plainto_tsquery('russian', 'арест'))
		FROM spec_requirements WHERE id = $1`, bodyID).Scan(&bodyRank); err != nil {
		t.Fatalf("body rank: %v", err)
	}
	if nameRank <= bodyRank {
		t.Fatalf("name rank = %v, body rank = %v, want name > body", nameRank, bodyRank)
	}
}

func TestInitSchema_LSAGenerationSchema(t *testing.T) {
	db := testutil.Open(t)
	for _, tc := range []struct {
		table string
	}{
		{table: "spec_vocab"},
		{table: "spec_embeddings"},
	} {
		var columnDefault, isNullable string
		if err := db.QueryRow(`
			SELECT column_default, is_nullable
			FROM information_schema.columns
			WHERE table_name = $1 AND column_name = 'generation'`, tc.table).Scan(&columnDefault, &isNullable); err != nil {
			t.Fatalf("generation column %s: %v", tc.table, err)
		}
		if !strings.Contains(columnDefault, "legacy") || isNullable != "NO" {
			t.Fatalf("generation column %s: default=%q nullable=%q", tc.table, columnDefault, isNullable)
		}
	}

	for _, tc := range []struct {
		name string
		want string
	}{
		{name: "idx_spec_vocab_term", want: "(generation, term)"},
		{name: "idx_spec_embeddings_spec", want: "(generation, spec_id, embed_level)"},
	} {
		var definition string
		if err := db.QueryRow(`SELECT indexdef FROM pg_indexes WHERE indexname = $1`, tc.name).Scan(&definition); err != nil {
			t.Fatalf("index %s: %v", tc.name, err)
		}
		if !strings.Contains(definition, tc.want) {
			t.Fatalf("index %s definition = %q, want %q", tc.name, definition, tc.want)
		}
	}
}

func TestInitSchema_AddsMissingColumns(t *testing.T) {
	db := testutil.OpenEmpty(t)
	if _, err := db.Exec(`
		CREATE TABLE rti_sessions (
			id BIGSERIAL PRIMARY KEY,
			file_path TEXT NOT NULL,
			file_size BIGINT NOT NULL DEFAULT 0,
			parsed_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
			total_calls INTEGER NOT NULL DEFAULT 0,
			errors_count INTEGER NOT NULL DEFAULT 0,
			max_nest_level INTEGER NOT NULL DEFAULT 0,
			unparsed_lines INTEGER NOT NULL DEFAULT 0
		)
	`); err != nil {
		t.Fatalf("create stub rti_sessions: %v", err)
	}
	if _, err := db.Exec(`
		CREATE TABLE trc_sessions (
			id BIGSERIAL PRIMARY KEY,
			file_path TEXT NOT NULL,
			file_size BIGINT NOT NULL DEFAULT 0,
			parsed_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
			total_events INTEGER NOT NULL DEFAULT 0
		)
	`); err != nil {
		t.Fatalf("create stub trc_sessions: %v", err)
	}
	if _, err := db.Exec(`
		CREATE TABLE trc_events (
			id BIGSERIAL PRIMARY KEY,
			session_id BIGINT NOT NULL REFERENCES trc_sessions(id) ON DELETE CASCADE,
			event_class INTEGER NOT NULL DEFAULT 0,
			event_name TEXT,
			procedure TEXT,
			spid INTEGER,
			duration_ms BIGINT NOT NULL DEFAULT 0,
			error INTEGER,
			parent_id BIGINT
		)
	`); err != nil {
		t.Fatalf("create stub trc_events: %v", err)
	}
	if err := db.InitSchemaCtx(context.Background()); err != nil {
		t.Fatalf("InitSchema after stubs: %v", err)
	}

	var clientEventsExists bool
	if err := db.QueryRow(`
		SELECT EXISTS(
			SELECT 1 FROM information_schema.columns
			WHERE table_name='rti_sessions' AND column_name='client_events_count'
		)
	`).Scan(&clientEventsExists); err != nil {
		t.Fatalf("check client_events_count: %v", err)
	}
	if !clientEventsExists {
		t.Fatal("rti_sessions.client_events_count was not added")
	}

	for _, col := range []string{"parent_id", "depth"} {
		var exists bool
		if err := db.QueryRow(`
			SELECT EXISTS(
				SELECT 1 FROM information_schema.columns
				WHERE table_name='trc_events' AND column_name=$1
			)
		`, col).Scan(&exists); err != nil {
			t.Fatalf("check trc_events.%s: %v", col, err)
		}
		if !exists {
			t.Fatalf("trc_events.%s was not added", col)
		}
	}
}

func TestInitSchema_BackfillsSpecUsecaseStepFileID(t *testing.T) {
	db := testutil.Open(t)
	var scanRunID, fileID, configID, usecaseID int64
	if err := db.QueryRow(`INSERT INTO scan_runs (root_path, status) VALUES ('repo', 'completed') RETURNING id`).Scan(&scanRunID); err != nil {
		t.Fatalf("insert scan run: %v", err)
	}
	if err := db.QueryRow(`
		INSERT INTO files (scan_run_id, path, rel_path, extension, hash_sha256, modified_at)
		VALUES ($1, 'repo/openspec/usecases/a.md', 'openspec/usecases/a.md', '.md', 'hash', NOW())
		RETURNING id
	`, scanRunID).Scan(&fileID); err != nil {
		t.Fatalf("insert file: %v", err)
	}
	if err := db.QueryRow(`INSERT INTO spec_configs (file_id, product_name) VALUES ($1, 'product') RETURNING id`, fileID).Scan(&configID); err != nil {
		t.Fatalf("insert spec config: %v", err)
	}
	if err := db.QueryRow(`
		INSERT INTO spec_usecases (file_id, spec_config_id, usecase_name)
		VALUES ($1, $2, 'uc') RETURNING id
	`, fileID, configID).Scan(&usecaseID); err != nil {
		t.Fatalf("insert usecase: %v", err)
	}
	if _, err := db.Exec(`ALTER TABLE spec_usecase_steps DROP COLUMN file_id CASCADE`); err != nil {
		t.Fatalf("drop legacy-missing file_id: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO spec_usecase_steps (usecase_id, step_text) VALUES ($1, 'step')`, usecaseID); err != nil {
		t.Fatalf("insert legacy step: %v", err)
	}

	// Легаси-БД предыдущей версии: сбрасываем маркер (см. fast-path InitSchemaCtx).
	testutil.ResetSchemaVersion(t, db)

	if err := db.InitSchemaCtx(context.Background()); err != nil {
		t.Fatalf("InitSchema migration: %v", err)
	}
	var gotFileID int64
	if err := db.QueryRow(`SELECT file_id FROM spec_usecase_steps WHERE usecase_id = $1`, usecaseID).Scan(&gotFileID); err != nil {
		t.Fatalf("select backfilled file_id: %v", err)
	}
	if gotFileID != fileID {
		t.Fatalf("backfilled file_id = %d, want %d", gotFileID, fileID)
	}
	var notNull, cascade bool
	if err := db.QueryRow(`
		SELECT a.attnotnull
		FROM pg_attribute a
		WHERE a.attrelid = 'spec_usecase_steps'::regclass AND a.attname = 'file_id'
	`).Scan(&notNull); err != nil {
		t.Fatalf("check file_id not null: %v", err)
	}
	if err := db.QueryRow(`
		SELECT EXISTS(
			SELECT 1 FROM pg_constraint
			WHERE conrelid = 'spec_usecase_steps'::regclass
			  AND conname = 'spec_usecase_steps_file_id_fkey'
			  AND confdeltype = 'c'
		)
	`).Scan(&cascade); err != nil {
		t.Fatalf("check file_id cascade FK: %v", err)
	}
	if !notNull || !cascade {
		t.Fatalf("invalid file_id migration: notNull=%v cascade=%v", notNull, cascade)
	}
}

// TestTRCEventsSpidIDIndexSupportsKeysetPagination — индекс
// idx_trc_events_session_spid_id (session_id, spid, id) существует и
// обслуживает keyset-пагинацию по SPID (план запроса использует индекс).
func TestTRCEventsSpidIDIndexSupportsKeysetPagination(t *testing.T) {
	db := testutil.Open(t)

	var sessionID int64
	if err := db.QueryRow(`INSERT INTO trc_sessions (file_path, file_size, total_events) VALUES ('idx-test.trc', 10, 0) RETURNING id`).Scan(&sessionID); err != nil {
		t.Fatalf("insert session: %v", err)
	}
	defer func() {
		_, _ = db.Exec(`DELETE FROM trc_sessions WHERE id = $1`, sessionID)
	}()

	// Объёмная вставка (500K событий; SPID 728/700 — по ~0.4%, «фоновый» SPID 999
	// — остальные), чтобы keyset-фильтр по SPID был выборочным и планировщик
	// выбирал индекс по статистике.
	if _, err := db.Exec(`
		INSERT INTO trc_events (session_id, event_class, event_name, spid, procedure, duration_ms)
		SELECT $1, 10, 'SP:Completed',
		       CASE WHEN g % 250 = 0 THEN 728 WHEN g % 250 = 1 THEN 700 ELSE 999 END,
		       'Proc', 1
		FROM generate_series(1, 500000) AS g
	`, sessionID); err != nil {
		t.Fatalf("bulk insert events: %v", err)
	}
	if _, err := db.Exec(`ANALYZE trc_events`); err != nil {
		t.Fatalf("analyze: %v", err)
	}

	// Проверка структуры индекса: (session_id, spid, id)
	var cols string
	if err := db.QueryRow(`
		SELECT string_agg(a.attname, ',' ORDER BY x.ord)
		FROM pg_index i
		JOIN pg_class c ON c.oid = i.indexrelid
		JOIN LATERAL unnest(i.indkey) WITH ORDINALITY AS x(attnum, ord) ON true
		JOIN pg_attribute a ON a.attrelid = i.indrelid AND a.attnum = x.attnum
		WHERE c.relname = 'idx_trc_events_session_spid_id'
		GROUP BY i.indexrelid
	`).Scan(&cols); err != nil {
		t.Fatalf("read index definition: %v", err)
	}
	if cols != "session_id,spid,id" {
		t.Fatalf("index columns = %q, want session_id,spid,id", cols)
	}

	// Keyset-запросы пагинации в реальной проекции short-строки: один SPID
	// (индекс даёт порядок по id напрямую) и несколько SPID.
	const projection = `id, event_class, event_name, spid, procedure, start_time, end_time, duration_ms`
	queries := []string{
		fmt.Sprintf(`SELECT %s FROM trc_events WHERE session_id = %d AND spid = 728 AND id > 0 ORDER BY id LIMIT 1001`, projection, sessionID),
		fmt.Sprintf(`SELECT %s FROM trc_events WHERE session_id = %d AND spid = ANY(ARRAY[728,700]) AND id > 0 ORDER BY id LIMIT 1001`, projection, sessionID),
	}
	for _, query := range queries {
		rows, err := db.Query(`EXPLAIN (FORMAT TEXT) ` + query)
		if err != nil {
			t.Fatalf("explain: %v", err)
		}
		var plan strings.Builder
		for rows.Next() {
			var line string
			if err := rows.Scan(&line); err != nil {
				rows.Close()
				t.Fatalf("scan plan line: %v", err)
			}
			plan.WriteString(line)
			plan.WriteString("\n")
		}
		rows.Close()
		if err := rows.Err(); err != nil {
			t.Fatalf("explain rows: %v", err)
		}
		if !strings.Contains(plan.String(), "idx_trc_events_session_spid_id") {
			t.Fatalf("plan does not use idx_trc_events_session_spid_id: %s", plan.String())
		}
	}
}

// TestSpecProfileDirectoriesAreScopedToConfigRoot — детекция audit/adr по
// корню конфигурации (change optimize-spec-profiles-detection): корень берётся
// из LoadAllSpecConfigsForProfile (сохранённый root_dir либо каталог
// config.yaml по rel_path), область — файлы под корнем независимо от
// scan_run_id; изоляция корней и сегментность regex.
func TestSpecProfileDirectoriesAreScopedToConfigRoot(t *testing.T) {
	db := testutil.Open(t)
	ctx := context.Background()
	var scanRunID int64
	if err := db.QueryRow(`INSERT INTO scan_runs (root_path, status) VALUES ('repo', 'completed') RETURNING id`).Scan(&scanRunID); err != nil {
		t.Fatalf("insert scan run: %v", err)
	}
	insertFile := func(relPath string) int64 {
		t.Helper()
		var id int64
		if err := db.QueryRow(`
			INSERT INTO files (scan_run_id, path, rel_path, extension, hash_sha256, modified_at)
			VALUES ($1, $2, $2, '.md', $2, NOW()) RETURNING id
		`, scanRunID, relPath).Scan(&id); err != nil {
			t.Fatalf("insert file %s: %v", relPath, err)
		}
		return id
	}
	configAFileID := insertFile("products/a/openspec/config.yaml")
	configBFileID := insertFile("products/b/openspec/config.yaml")
	configCFileID := insertFile("products/c/openspec/config.yaml")
	insertFile("products/a/openspec/audit/report.md")
	insertFile("products/a/openspec/docs/adr/0001.md")
	insertFile("products/a/openspec/specs/auditor/spec.md")
	insertFile("products/c/openspec/audit/x.md")
	insertFile("products/c/openspec/docs/adr/y.md")
	// b: только подстроки — оба признака false.
	insertFile("products/b/openspec/specs/auditor/spec.md")
	insertFile("products/b/openspec/docs/adr-spec/x.md")
	// a и b — без root_dir (корень выводится из пути config.yaml); c —
	// сохранённый root_dir с обратными слэшами и хвостовым '/'.
	if _, err := db.Exec(`INSERT INTO spec_configs (file_id, product_name) VALUES ($1, 'a')`, configAFileID); err != nil {
		t.Fatalf("insert config a: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO spec_configs (file_id, product_name) VALUES ($1, 'b')`, configBFileID); err != nil {
		t.Fatalf("insert config b: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO spec_configs (file_id, product_name, root_dir) VALUES ($1, 'c', 'products\c\openspec\')`, configCFileID); err != nil {
		t.Fatalf("insert config c: %v", err)
	}

	configs, err := db.LoadAllSpecConfigsForProfile(ctx)
	if err != nil {
		t.Fatalf("LoadAllSpecConfigsForProfile: %v", err)
	}
	byFile := map[int64]*store.SpecConfigProfileRow{}
	for _, c := range configs {
		byFile[c.FileID] = c
	}
	for _, tc := range []struct {
		name     string
		fileID   int64
		wantRoot string
		wantA    bool
		wantD    bool
	}{
		{"a: root from config.yaml path, audit and adr segments", configAFileID, "products/a/openspec", true, true},
		{"b: substring-only (auditor, adr-spec)", configBFileID, "products/b/openspec", false, false},
		{"c: stored root_dir with backslashes and trailing slash", configCFileID, "products/c/openspec", true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg, ok := byFile[tc.fileID]
			if !ok {
				t.Fatalf("config for file %d not loaded", tc.fileID)
			}
			if cfg.RootDir != tc.wantRoot {
				t.Fatalf("RootDir = %q, want %q", cfg.RootDir, tc.wantRoot)
			}
			gotA, gotD, err := db.DetectSpecDirectories(ctx, cfg.RootDir)
			if err != nil {
				t.Fatal(err)
			}
			if gotA != tc.wantA || gotD != tc.wantD {
				t.Fatalf("audit=%v adr=%v, want %v/%v", gotA, gotD, tc.wantA, tc.wantD)
			}
		})
	}
}

// TestInitSchema_MemoryTablesV7 — миграция v6→v7: на БД с устаревшим маркером
// повторный InitSchemaCtx создаёт memory_tables и её индексы.
func TestInitSchema_MemoryTablesV7(t *testing.T) {
	db := testutil.Open(t)

	// Легаси-БД версии v6: маркер текущей версии отсутствует.
	testutil.ResetSchemaVersion(t, db)

	if err := db.InitSchemaCtx(context.Background()); err != nil {
		t.Fatalf("InitSchema migration v7: %v", err)
	}

	var tableExists bool
	if err := db.QueryRow(`SELECT EXISTS(SELECT 1 FROM pg_tables WHERE schemaname='public' AND tablename='memory_tables')`).Scan(&tableExists); err != nil {
		t.Fatalf("check memory_tables: %v", err)
	}
	if !tableExists {
		t.Fatal("memory_tables was not created by v7 migration")
	}

	for _, idx := range []string{"idx_memory_tables_table", "idx_memory_tables_file_id"} {
		var exists bool
		if err := db.QueryRow(`SELECT EXISTS(SELECT 1 FROM pg_indexes WHERE schemaname='public' AND indexname=$1)`, idx).Scan(&exists); err != nil {
			t.Fatalf("check index %s: %v", idx, err)
		}
		if !exists {
			t.Fatalf("index %s was not created by v7 migration", idx)
		}
	}

	// Каскад: удаление файла удаляет его записи признака.
	var scanRunID, fileID int64
	if err := db.QueryRow(`INSERT INTO scan_runs (root_path, status) VALUES ('repo', 'completed') RETURNING id`).Scan(&scanRunID); err != nil {
		t.Fatalf("insert scan run: %v", err)
	}
	if err := db.QueryRow(`
		INSERT INTO files (scan_run_id, path, rel_path, extension, hash_sha256, modified_at)
		VALUES ($1, 'repo/ModuleTableInMemory.lst', 'ModuleTableInMemory.lst', '.lst', 'hash', NOW())
		RETURNING id
	`, scanRunID).Scan(&fileID); err != nil {
		t.Fatalf("insert file: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO memory_tables (file_id, product_name, module_name, table_name, line_number) VALUES ($1, 'fa-gaap', 'GAAP', 'pRuleDoc_QtyStack', 26)`, fileID); err != nil {
		t.Fatalf("insert memory_tables: %v", err)
	}
	if _, err := db.Exec(`DELETE FROM files WHERE id = $1`, fileID); err != nil {
		t.Fatalf("delete file: %v", err)
	}
	var remaining int
	if err := db.QueryRow(`SELECT COUNT(*) FROM memory_tables`).Scan(&remaining); err != nil {
		t.Fatalf("count memory_tables: %v", err)
	}
	if remaining != 0 {
		t.Fatalf("memory_tables rows survived file deletion: %d", remaining)
	}
}

// TestInitSchema_IndexDefinitionsLowerV8 — миграция v7→v8+: на БД без
// lower-индекса sql_index_definitions (и без маркера актуальной версии)
// повторный InitSchemaCtx создаёт индекс по выражению LOWER(table_name).
func TestInitSchema_IndexDefinitionsLowerV8(t *testing.T) {
	db := testutil.Open(t)

	// Легаси-БД версии v7: индекса ещё нет, маркер актуальной версии отсутствует.
	if _, err := db.Exec(`DROP INDEX IF EXISTS idx_sql_index_definitions_table_name_lower`); err != nil {
		t.Fatalf("drop index (emulate v7): %v", err)
	}
	testutil.ResetSchemaVersion(t, db)

	if err := db.InitSchemaCtx(context.Background()); err != nil {
		t.Fatalf("InitSchema migration to %s: %v", store.CurrentSchemaVersion, err)
	}

	var indexDef string
	if err := db.QueryRow(`SELECT indexdef FROM pg_indexes WHERE schemaname='public' AND indexname=$1`,
		"idx_sql_index_definitions_table_name_lower").Scan(&indexDef); err != nil {
		t.Fatalf("index idx_sql_index_definitions_table_name_lower was not created by schema migration: %v", err)
	}
	// pg_indexes приводит выражение индекса к нижнему регистру: lower(table_name).
	if !strings.Contains(strings.ToLower(indexDef), "lower(table_name)") {
		t.Fatalf("indexdef = %q, want expression index on LOWER(table_name)", indexDef)
	}

	var marker bool
	if err := db.QueryRow(`SELECT EXISTS(SELECT 1 FROM schema_migrations WHERE version = $1)`, store.CurrentSchemaVersion).Scan(&marker); err != nil {
		t.Fatalf("check schema marker: %v", err)
	}
	if !marker {
		t.Fatalf("schema marker %s not written by schema migration", store.CurrentSchemaVersion)
	}
}
