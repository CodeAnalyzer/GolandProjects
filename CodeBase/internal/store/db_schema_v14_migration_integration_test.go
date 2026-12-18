//go:build integration

package store_test

import (
	"testing"

	"github.com/codebase/internal/store"
	"github.com/codebase/internal/store/testutil"
)

// TestInitSchema_SpecMentionsPendingMigration (change
// spec-mentions-incremental-resolve, задача 1.1): БД предыдущей версии схемы
// (колонки scan_runs.spec_mentions_pending и четырёх индексов нет) получает
// их штатной миграцией; записи предыдущих прогонов после миграции имеют
// pending = TRUE — первый прогон после апгрейда выполняет полный резолв.
func TestInitSchema_SpecMentionsPendingMigration(t *testing.T) {
	db := testutil.Open(t)

	// Легаси-состояние v13: колонки и индексов нет.
	if _, err := db.Exec(`ALTER TABLE scan_runs DROP COLUMN IF EXISTS spec_mentions_pending`); err != nil {
		t.Fatalf("drop legacy column: %v", err)
	}
	for _, idx := range []string{
		"idx_spec_code_mentions_file_id",
		"idx_spec_scenarios_file_id",
		"idx_spec_usecases_file_id",
		"idx_api_contract_tables_lower_table_name",
	} {
		if _, err := db.Exec(`DROP INDEX IF EXISTS ` + idx); err != nil {
			t.Fatalf("drop legacy index %s: %v", idx, err)
		}
	}
	// Два завершённых прогона предыдущих версий — история без колонки.
	for i := 0; i < 2; i++ {
		if _, err := db.Exec(`INSERT INTO scan_runs (root_path, status) VALUES ('/legacy', 'completed')`); err != nil {
			t.Fatalf("insert legacy scan_run: %v", err)
		}
	}
	testutil.ResetSchemaVersion(t, db)

	if err := db.InitSchema(); err != nil {
		t.Fatalf("InitSchema (миграция %s): %v", store.CurrentSchemaVersion, err)
	}

	var exists bool
	if err := db.QueryRow(`
		SELECT EXISTS (
			SELECT 1 FROM information_schema.columns
			WHERE table_name = 'scan_runs' AND column_name = 'spec_mentions_pending'
		)
	`).Scan(&exists); err != nil || !exists {
		t.Fatalf("колонка scan_runs.spec_mentions_pending отсутствует после миграции (exists=%v, err=%v)", exists, err)
	}

	for _, idx := range []string{
		"idx_spec_code_mentions_file_id",
		"idx_spec_scenarios_file_id",
		"idx_spec_usecases_file_id",
		"idx_api_contract_tables_lower_table_name",
	} {
		var indexdef string
		if err := db.QueryRow(`SELECT indexdef FROM pg_indexes WHERE indexname = $1`, idx).Scan(&indexdef); err != nil {
			t.Fatalf("индекс %s не создан миграцией: %v", idx, err)
		}
	}

	// Записи предыдущих прогонов получают DEFAULT TRUE.
	var pending, total int
	if err := db.QueryRow(`SELECT count(*) FILTER (WHERE spec_mentions_pending), count(*) FROM scan_runs`).Scan(&pending, &total); err != nil {
		t.Fatalf("count pending: %v", err)
	}
	if total != 2 || pending != 2 {
		t.Fatalf("после миграции pending=%d из %d, want 2 из 2 (первый прогон — полный)", pending, total)
	}

	// Идемпотентность повторного InitSchema.
	if err := db.InitSchema(); err != nil {
		t.Fatalf("повторный InitSchema: %v", err)
	}

	// Новая запись прогона создаётся с TRUE.
	var runID int64
	if err := db.QueryRow(`INSERT INTO scan_runs (root_path, status) VALUES ('/r', 'running') RETURNING id`).Scan(&runID); err != nil {
		t.Fatalf("insert scan_run: %v", err)
	}
	var isPending bool
	if err := db.QueryRow(`SELECT spec_mentions_pending FROM scan_runs WHERE id = $1`, runID).Scan(&isPending); err != nil {
		t.Fatalf("read pending: %v", err)
	}
	if !isPending {
		t.Fatalf("новая запись scan_runs имеет spec_mentions_pending = FALSE, want TRUE")
	}
}
