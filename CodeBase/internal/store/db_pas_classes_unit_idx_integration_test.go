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

// seedPasClassesForUnit наполняет pas_classes несколькими классами одного
// юнита и возвращает id юнита (для EXPLAIN-проверки индекса по unit_id).
func seedPasClassesForUnit(t *testing.T, db *store.DB) int64 {
	t.Helper()
	var scanID int64
	if err := db.QueryRow(`INSERT INTO scan_runs (root_path, status) VALUES ('/seed', 'done') RETURNING id`).Scan(&scanID); err != nil {
		t.Fatalf("insert scan run: %v", err)
	}
	var fileID int64
	if err := db.QueryRow(`
		INSERT INTO files (scan_run_id, path, rel_path, extension, hash_sha256, modified_at, encoding, language)
		VALUES ($1, '/seed/UnitA.pas', '/seed/UnitA.pas', '.pas', 'h', NOW(), '', '')
		RETURNING id
	`, scanID).Scan(&fileID); err != nil {
		t.Fatalf("insert file: %v", err)
	}
	var unitID int64
	if err := db.QueryRow(`INSERT INTO pas_units (file_id, unit_name, line_start, line_end) VALUES ($1, 'UnitA', 1, 100) RETURNING id`, fileID).Scan(&unitID); err != nil {
		t.Fatalf("insert unit: %v", err)
	}
	for i := 0; i < 5; i++ {
		if _, err := db.Exec(`
			INSERT INTO pas_classes (file_id, unit_id, class_name, line_start)
			VALUES ($1, $2, $3, $4)
		`, fileID, unitID, fmt.Sprintf("TClass%d", i), 10+i); err != nil {
			t.Fatalf("insert class %d: %v", i, err)
		}
	}
	return unitID
}

// TestIdxPasClassesUnitID_CreatedByInitSchema (change pas-select-back-cleanup,
// задача 2.1): InitSchema создаёт idx_pas_classes_unit_id на pas_classes(unit_id).
func TestIdxPasClassesUnitID_CreatedByInitSchema(t *testing.T) {
	db := testutil.Open(t)

	if _, err := db.Exec(`DROP INDEX IF EXISTS idx_pas_classes_unit_id`); err != nil {
		t.Fatalf("drop index: %v", err)
	}
	testutil.ResetSchemaVersion(t, db)
	if err := db.InitSchema(); err != nil {
		t.Fatalf("InitSchema (v11): %v", err)
	}

	var indexdef string
	err := db.QueryRow(`
		SELECT indexdef FROM pg_indexes
		WHERE indexname = 'idx_pas_classes_unit_id' AND tablename = 'pas_classes'
	`).Scan(&indexdef)
	if err != nil {
		t.Fatalf("idx_pas_classes_unit_id не создан InitSchema: %v", err)
	}
	if !strings.Contains(strings.ToLower(indexdef), "(unit_id)") {
		t.Fatalf("indexdef = %q, want (unit_id)", indexdef)
	}
}

// TestIdxPasClassesUnitID_MigrationAndReadOnly (задача 2.2): на БД предыдущей
// версии схемы (маркер сброшен, индекс удалён — эмуляция v10) до ближайшего
// update read-only-проверка требует обновления схемы, InitSchema применяет
// миграцию и возвращает CheckSchemaVersion в норму.
func TestIdxPasClassesUnitID_MigrationAndReadOnly(t *testing.T) {
	db := testutil.Open(t)

	if _, err := db.Exec(`DROP INDEX IF EXISTS idx_pas_classes_unit_id`); err != nil {
		t.Fatalf("drop index: %v", err)
	}
	testutil.ResetSchemaVersion(t, db)

	if err := db.CheckSchemaVersion(context.Background()); err == nil {
		t.Fatal("CheckSchemaVersion после сброса маркера: err = nil, want ошибка необходимости обновления схемы")
	}
	if err := db.InitSchema(); err != nil {
		t.Fatalf("InitSchema (миграция v11): %v", err)
	}
	if err := db.CheckSchemaVersion(context.Background()); err != nil {
		t.Fatalf("CheckSchemaVersion после миграции: %v", err)
	}

	var count int
	if err := db.QueryRow(`
		SELECT count(*) FROM pg_indexes
		WHERE tablename = 'pas_classes' AND indexname = 'idx_pas_classes_unit_id'
	`).Scan(&count); err != nil {
		t.Fatalf("count index: %v", err)
	}
	if count != 1 {
		t.Fatalf("idx_pas_classes_unit_id: count = %d, want 1", count)
	}
}

// TestFindPASClassIDsByUnit_ExplainUsesIndex (задача 2.3): структурная
// EXPLAIN-проверка выборки классов юнита при enable_seqscan=off — предикат
// unit_id обслуживается idx_pas_classes_unit_id (доступность индекса
// планировщику, а не выбор по стоимости на малых данных).
func TestFindPASClassIDsByUnit_ExplainUsesIndex(t *testing.T) {
	db := testutil.Open(t)
	unitID := seedPasClassesForUnit(t, db)

	if _, err := db.Exec(`SET enable_seqscan = off`); err != nil {
		t.Fatalf("SET enable_seqscan: %v", err)
	}
	defer func() { _, _ = db.Exec(`SET enable_seqscan = on`) }()

	plan := explainQuery(t, db, fmt.Sprintf(
		`SELECT id, class_name, line_start FROM pas_classes WHERE unit_id = %d ORDER BY id DESC`, unitID))
	if !strings.Contains(plan, "idx_pas_classes_unit_id") {
		t.Fatalf("план выборки классов юнита не использует idx_pas_classes_unit_id:\n%s", plan)
	}
}
