//go:build integration

package indexer

import (
	"context"
	"io"
	"log"
	"testing"

	"github.com/codebase/internal/config"
	"github.com/codebase/internal/store/testutil"
)

// specProfileConfigRow читает сохранённые признаки конфигурации.
func specProfileConfigRow(t *testing.T, idx *Indexer, productName string) (hasAudit, hasADR bool) {
	t.Helper()
	if err := idx.db.QueryRow(`SELECT has_audit, has_adr FROM spec_configs WHERE product_name = $1`, productName).
		Scan(&hasAudit, &hasADR); err != nil {
		t.Fatalf("read spec_config %s: %v", productName, err)
	}
	return hasAudit, hasADR
}

// insertSpecProfileFile вставляет файл конкретного прогона (scan_run_id).
func insertSpecProfileFile(t *testing.T, idx *Indexer, runID int64, relPath string) int64 {
	t.Helper()
	var id int64
	if err := idx.db.QueryRow(`
		INSERT INTO files (scan_run_id, path, rel_path, extension, hash_sha256, modified_at)
		VALUES ($1, $2, $2, '.md', $2, NOW()) RETURNING id`, runID, relPath).Scan(&id); err != nil {
		t.Fatalf("insert file %s: %v", relPath, err)
	}
	return id
}

// TestSpecProductProfiles_DirectoryScopeIndependentOfRuns — сценарии
// «Каталог, добавленный после индексации config.yaml, распознаётся»,
// «Переиндексация config.yaml в малом прогоне не сбрасывает признаки» и
// «Не более одного запроса детекции на конфигурацию» (change
// optimize-spec-profiles-detection) через postProcessSpecProductProfiles.
func TestSpecProductProfiles_DirectoryScopeIndependentOfRuns(t *testing.T) {
	db := testutil.Open(t)
	idx := &Indexer{
		db:          db,
		config:      &config.Config{Indexer: config.IndexerConfig{BatchSize: 100}},
		errorLogger: log.New(io.Discard, "", 0),
		shared:      newIndexerSharedState(),
	}
	ctx := context.Background()
	var run1, run2, run3 int64
	for _, id := range []*int64{&run1, &run2, &run3} {
		if err := db.QueryRow(`INSERT INTO scan_runs (root_path, status) VALUES ('repo', 'completed') RETURNING id`).Scan(id); err != nil {
			t.Fatalf("insert scan run: %v", err)
		}
	}
	const root = "products/a/openspec"
	configFileID := insertSpecProfileFile(t, idx, run1, root+"/config.yaml")
	if _, err := db.Exec(`INSERT INTO spec_configs (file_id, product_name) VALUES ($1, 'a')`, configFileID); err != nil {
		t.Fatalf("insert config: %v", err)
	}
	// config.yaml без корня пути (файл в корне root_path) — RootDir пуст.
	bareFileID := insertSpecProfileFile(t, idx, run1, "config.yaml")
	if _, err := db.Exec(`INSERT INTO spec_configs (file_id, product_name) VALUES ($1, 'bare')`, bareFileID); err != nil {
		t.Fatalf("insert bare config: %v", err)
	}

	// Прогон 1: в корне нет audit/adr.
	idx.postProcessSpecProductProfiles(ctx, &statsCollector{})
	if a, d := specProfileConfigRow(t, idx, "a"); a || d {
		t.Fatalf("run 1: audit=%v adr=%v, want false/false", a, d)
	}

	// Каталоги добавлены позже (run2), config.yaml не менялся (scan_run_id = run1).
	insertSpecProfileFile(t, idx, run2, root+"/audit/x.md")
	insertSpecProfileFile(t, idx, run2, root+"/docs/adr/y.md")
	idx.postProcessSpecProductProfiles(ctx, &statsCollector{})
	if a, d := specProfileConfigRow(t, idx, "a"); !a || !d {
		t.Fatalf("run 2: audit=%v adr=%v, want true/true (late files of another run must be visible)", a, d)
	}

	// Малый прогон переиндексировал только config.yaml: строка файла получает
	// scan_run_id = run3 (файлы корня остались с run1/run2).
	if _, err := db.Exec(`UPDATE files SET scan_run_id = $1 WHERE id = $2`, run3, configFileID); err != nil {
		t.Fatalf("re-index config.yaml: %v", err)
	}
	idx.postProcessSpecProductProfiles(ctx, &statsCollector{})
	if a, d := specProfileConfigRow(t, idx, "a"); !a || !d {
		t.Fatalf("run 3 (config.yaml re-indexed alone): audit=%v adr=%v, want true/true", a, d)
	}

	// Конфигурация без корня — признаки false (детекция без SQL).
	if a, d := specProfileConfigRow(t, idx, "bare"); a || d {
		t.Fatalf("bare config: audit=%v adr=%v, want false/false", a, d)
	}
}
