//go:build integration

package store_test

import (
	"testing"

	"github.com/codebase/internal/store"
	"github.com/codebase/internal/store/testutil"
)

// TestScanRunsOutcomeColumnsMigration — сценарий «Существующая БД получает
// колонки исхода» (change reduce-incremental-update-dead-tuples): БД
// предыдущей версии схемы с историей scan_runs после InitSchema получает
// колонки files_added/files_updated/files_deleted и маркер v13, записи
// предыдущих прогонов сохраняются с нулями; повторный InitSchema
// идемпотентен (ADD COLUMN IF NOT EXISTS, fast-path по маркеру).
func TestScanRunsOutcomeColumnsMigration(t *testing.T) {
	db := testutil.OpenEmpty(t)

	// Старая форма scan_runs (v12) — без колонок исхода.
	if _, err := db.Exec(`
		CREATE TABLE scan_runs (
			id BIGSERIAL PRIMARY KEY,
			root_path TEXT NOT NULL,
			started_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
			finished_at TIMESTAMPTZ,
			status TEXT NOT NULL,
			files_scanned INTEGER NOT NULL DEFAULT 0,
			files_indexed INTEGER NOT NULL DEFAULT 0,
			errors_count INTEGER NOT NULL DEFAULT 0,
			encoding_refined INTEGER NOT NULL DEFAULT 0,
			xml_skipped INTEGER NOT NULL DEFAULT 0
		)`); err != nil {
		t.Fatalf("create legacy scan_runs: %v", err)
	}
	if _, err := db.Exec(`
		INSERT INTO scan_runs (root_path, status, files_scanned, files_indexed)
		VALUES ('repo-old', 'completed', 7, 5)`); err != nil {
		t.Fatalf("insert legacy scan_run: %v", err)
	}
	// Маркер предыдущей версии схемы — как на реальной БД v12: fast-path
	// InitSchemaCtx не срабатывает и выполняется полный проход DDL.
	if _, err := db.Exec(`
		CREATE TABLE schema_migrations (
			version TEXT PRIMARY KEY,
			applied_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
		)`); err != nil {
		t.Fatalf("create schema_migrations: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO schema_migrations (version) VALUES ('codebase_schema_v12')`); err != nil {
		t.Fatalf("insert v12 marker: %v", err)
	}

	if err := db.InitSchema(); err != nil {
		t.Fatalf("InitSchema: %v", err)
	}

	var cnt int
	if err := db.QueryRow(`
		SELECT count(*) FROM information_schema.columns
		WHERE table_name = 'scan_runs'
		  AND column_name IN ('files_added', 'files_updated', 'files_deleted')`).Scan(&cnt); err != nil {
		t.Fatalf("read columns: %v", err)
	}
	if cnt != 3 {
		t.Fatalf("outcome columns = %d, want 3", cnt)
	}

	var scanned, indexed, added, updated, deleted int
	var status string
	if err := db.QueryRow(`
		SELECT files_scanned, files_indexed, files_added, files_updated, files_deleted, status
		FROM scan_runs WHERE root_path = 'repo-old'`).
		Scan(&scanned, &indexed, &added, &updated, &deleted, &status); err != nil {
		t.Fatalf("read legacy row: %v", err)
	}
	if scanned != 7 || indexed != 5 || added != 0 || updated != 0 || deleted != 0 || status != "completed" {
		t.Fatalf("legacy row changed: scanned=%d indexed=%d added=%d updated=%d deleted=%d status=%s",
			scanned, indexed, added, updated, deleted, status)
	}

	var marker bool
	if err := db.QueryRow(`SELECT EXISTS (SELECT 1 FROM schema_migrations WHERE version = $1)`,
		store.CurrentSchemaVersion).Scan(&marker); err != nil {
		t.Fatalf("read marker: %v", err)
	}
	if !marker {
		t.Fatalf("schema marker %s not found after InitSchema", store.CurrentSchemaVersion)
	}
	// Маркер предыдущей версии сохраняется рядом с новым.
	if err := db.QueryRow(`SELECT EXISTS (SELECT 1 FROM schema_migrations WHERE version = 'codebase_schema_v12')`).Scan(&marker); err != nil {
		t.Fatalf("read v12 marker: %v", err)
	}
	if !marker {
		t.Fatal("v12 marker must survive the v13 migration")
	}

	// Идемпотентность: fast-path по маркеру — повторный вызов без ошибок.
	if err := db.InitSchema(); err != nil {
		t.Fatalf("second InitSchema: %v", err)
	}
}
