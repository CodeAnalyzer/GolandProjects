//go:build integration

package indexer

import (
	"context"
	"log"
	"os"
	"path/filepath"
	"testing"

	"github.com/codebase/internal/config"
	"github.com/codebase/internal/store/testutil"
)

type scanRunOutcomeRow struct {
	FilesScanned int
	FilesIndexed int
	FilesAdded   int
	FilesUpdated int
	FilesDeleted int
	Status       string
}

// lastScanRunOutcome читает исход последнего прогона из scan_runs.
func lastScanRunOutcome(t *testing.T, idx *Indexer) scanRunOutcomeRow {
	t.Helper()
	var row scanRunOutcomeRow
	if err := idx.db.QueryRow(`
		SELECT files_scanned, files_indexed, files_added, files_updated, files_deleted, status
		FROM scan_runs ORDER BY id DESC LIMIT 1`).
		Scan(&row.FilesScanned, &row.FilesIndexed, &row.FilesAdded, &row.FilesUpdated, &row.FilesDeleted, &row.Status); err != nil {
		t.Fatalf("read last scan_run: %v", err)
	}
	return row
}

// TestScanRunOutcome_InitAndUpdate — сценарий «Инкрементальный прогон
// фиксирует исход по файлам» (change reduce-incremental-update-dead-tuples):
// init записывает files_added = files_indexed (переиндексаций и удалений
// нет), update — добавленные, переиндексированные и удалённые по факту.
func TestScanRunOutcome_InitAndUpdate(t *testing.T) {
	db := testutil.Open(t)
	root := t.TempDir()
	idx := &Indexer{
		db: db,
		config: &config.Config{Indexer: config.IndexerConfig{
			Parallel:        1,
			BatchSize:       100,
			IncludePatterns: []string{"*.sql"},
		}},
		errorLogger: log.New(os.Stderr, "", 0),
		shared:      newIndexerSharedState(),
	}
	write := func(rel, content string) {
		t.Helper()
		if err := os.WriteFile(filepath.Join(root, rel), []byte(content), 0o644); err != nil {
			t.Fatalf("write %s: %v", rel, err)
		}
	}
	ctx := context.Background()

	write("a.sql", "CREATE TABLE ta (a INT)\n")
	write("b.sql", "CREATE TABLE tb (a INT, b INT)\n")
	if _, err := idx.InitCtx(ctx, root, 1); err != nil {
		t.Fatalf("InitCtx: %v", err)
	}
	row := lastScanRunOutcome(t, idx)
	if row.FilesIndexed != 2 || row.FilesAdded != 2 || row.FilesUpdated != 0 || row.FilesDeleted != 0 {
		t.Fatalf("init outcome = %+v, want indexed=added=2, updated=deleted=0", row)
	}
	if row.Status != "completed" {
		t.Fatalf("init status = %s, want completed", row.Status)
	}

	// a.sql изменён (другая длина — не отсекается pre-filter по mtime+size),
	// c.sql добавлен, b.sql исчез из источника.
	write("a.sql", "CREATE TABLE ta (a INT, c INT)\n")
	write("c.sql", "CREATE TABLE tc (a INT)\n")
	if err := os.Remove(filepath.Join(root, "b.sql")); err != nil {
		t.Fatalf("remove b.sql: %v", err)
	}
	if _, err := idx.UpdateCtx(ctx, root, true, 1); err != nil {
		t.Fatalf("UpdateCtx: %v", err)
	}
	row = lastScanRunOutcome(t, idx)
	if row.FilesIndexed != 2 || row.FilesAdded != 1 || row.FilesUpdated != 1 || row.FilesDeleted != 1 {
		t.Fatalf("update outcome = %+v, want indexed=2 added=1 updated=1 deleted=1", row)
	}
	if row.Status != "completed" {
		t.Fatalf("update status = %s, want completed", row.Status)
	}
}
