//go:build integration

package indexer

import (
	"context"
	"errors"
	"io"
	"log"
	"os"
	"path/filepath"
	"testing"

	"github.com/codebase/internal/config"
	"github.com/codebase/internal/fswalk"
	"github.com/codebase/internal/model"
	"github.com/codebase/internal/parser/openspecmd"
	"github.com/codebase/internal/store"
	"github.com/codebase/internal/store/testutil"
)

// specCorpusFile — контент spec.md минимальной валидной структуры.
func specCorpusFile(name string) []byte {
	return []byte("# " + name + "\n\n## Purpose\n\nPurpose " + name + ".\n\n## Requirements\n\n### Requirement: " + name + "\nSystem SHALL support " + name + ".\n\n#### Scenario: Main\n- **WHEN** action\n- **THEN** result\n")
}

// TestWalkRoundtrip_BackfillVectorsAfterInit (change
// walk-phase-roundtrip-cleanup, задачи 2.3/2.4): после полного Init
// векторы всех сущностей заполнены единым проходом после фазы обхода
// (sql_procedures, spec_capabilities); повторный проход идемпотентен —
// заполненные векторы не перезаписываются.
func TestWalkRoundtrip_BackfillVectorsAfterInit(t *testing.T) {
	idx, root := newTestIndexer(t)
	idx.config.Indexer.IncludePatterns = []string{"*.sql", "*.js", "*.xml", "*.h", "*.smf", "*.md", "*.yaml"}

	specDir := filepath.Join(root, "openspec", "specs")
	if err := os.MkdirAll(filepath.Join(specDir, "first"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(specDir, "second"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(root, "openspec", "config.yaml"), []byte("schema: spec-driven\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(specDir, "first", "spec.md"), specCorpusFile("First"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(specDir, "second", "spec.md"), specCorpusFile("Second"), 0o644); err != nil {
		t.Fatal(err)
	}

	stats, err := idx.Init(root, 1)
	if err != nil {
		t.Fatalf("Init: %v", err)
	}
	if stats.Errors != 0 {
		t.Fatalf("Init errors = %d, want 0", stats.Errors)
	}

	// Все процедуры и capabilities получили вектор единым проходом.
	for table := range map[string]struct{}{"sql_procedures": {}, "spec_capabilities": {}} {
		var nullVectors int
		if err := idx.db.QueryRow(`
			SELECT count(*) FROM ` + table + ` WHERE search_vector IS NULL`).Scan(&nullVectors); err != nil {
			t.Fatalf("count NULL vectors in %s: %v", table, err)
		}
		if nullVectors != 0 {
			t.Fatalf("%s: строк без вектора = %d, want 0", table, nullVectors)
		}
	}

	// Текст spec.md находится полнотекстовым запросом (вектор заполнен).
	var found int
	if err := idx.db.QueryRow(`
		SELECT count(*) FROM spec_capabilities
		WHERE search_vector @@ plainto_tsquery('russian', 'first')`).Scan(&found); err != nil {
		t.Fatalf("spec FTS match: %v", err)
	}
	if found == 0 {
		t.Fatal("capability не находится полнотекстовым запросом после бэкфилла")
	}

	// Идемпотентность: sentinel не перезаписывается повторным проходом.
	if _, err := idx.db.Exec(`UPDATE spec_capabilities SET search_vector = to_tsvector('simple', 'sentinel') WHERE capability_name = 'first'`); err != nil {
		t.Fatalf("set sentinel vector: %v", err)
	}
	if err := idx.db.BackfillSearchVectors(context.Background()); err != nil {
		t.Fatalf("second BackfillSearchVectors: %v", err)
	}
	var vectorText string
	if err := idx.db.QueryRow(`SELECT search_vector::text FROM spec_capabilities WHERE capability_name = 'first'`).Scan(&vectorText); err != nil {
		t.Fatalf("read sentinel vector: %v", err)
	}
	if vectorText != "'sentinel':1" {
		t.Fatalf("sentinel vector was overwritten: %q", vectorText)
	}
}

// TestWalkRoundtrip_SpecConfigCachePendingTx (задачи 1.1/1.2):
// отложенная фиксация кеша spec-конфигураций на интеграционном уровне:
// промах транзакции публикуется после COMMIT, shared-хит не создаёт
// новых строк, инвалидация сбрасывает кеш, полный resolve внутри
// откаченной транзакции не оставляет конфигурацию в БД.
func TestWalkRoundtrip_SpecConfigCachePendingTx(t *testing.T) {
	db := testutil.Open(t)
	idx := &Indexer{
		db: db,
		config: &config.Config{Indexer: config.IndexerConfig{
			Parallel:        1,
			BatchSize:       100,
			IncludePatterns: []string{"*.md", "*.yaml"},
		}},
		errorLogger: log.New(io.Discard, "", 0),
		shared:      newIndexerSharedState(),
	}
	ctx := context.Background()

	var scanID, fileID int64
	if err := db.QueryRow(`INSERT INTO scan_runs (root_path, status) VALUES ('/seed', 'done') RETURNING id`).Scan(&scanID); err != nil {
		t.Fatalf("insert scan run: %v", err)
	}
	if err := db.QueryRow(`
		INSERT INTO files (scan_run_id, path, rel_path, extension, hash_sha256, modified_at)
		VALUES ($1, 'D:/repo/openspec/specs/first/spec.md', 'openspec/specs/first/spec.md', '.md', 'h', NOW())
		RETURNING id`, scanID).Scan(&fileID); err != nil {
		t.Fatalf("insert file: %v", err)
	}
	file := fswalk.FileInfo{Path: "D:/repo/openspec/specs/first/spec.md", RelPath: "openspec/specs/first/spec.md"}
	key := specConfigKey{dsProductID: 0, rootDir: openspecmd.ClassifyPath(file.RelPath).RootDir}
	if key.rootDir == "" {
		t.Fatal("ClassifyPath не распознал spec-путь")
	}

	specConfigCount := func() int {
		var n int
		if err := db.QueryRow(`SELECT count(*) FROM spec_configs`).Scan(&n); err != nil {
			t.Fatalf("count spec_configs: %v", err)
		}
		return n
	}
	clone := func(pending *specConfigPending, db *store.DB) *Indexer {
		return &Indexer{db: db, config: idx.config, errorLogger: idx.errorLogger, shared: idx.shared, specConfigPending: pending}
	}

	// 1. Промах: полный путь создаёт конфиг; publish делает ключ видимым.
	pending1 := newSpecConfigPending()
	id1, err := clone(pending1, db).resolveSpecConfigID(ctx, file, fileID)
	if err != nil {
		t.Fatalf("resolveSpecConfigID (промах): %v", err)
	}
	if id1 == 0 {
		t.Fatal("resolveSpecConfigID (промах): id = 0")
	}
	if got := specConfigCount(); got != 1 {
		t.Fatalf("spec_configs после промаха = %d, want 1", got)
	}
	idx.shared.publishSpecConfigPending(pending1)
	if got, ok := idx.shared.lookupSpecConfig(key); !ok || got != id1 {
		t.Fatalf("lookup после publish = (%d, %v), want (%d, true)", got, ok, id1)
	}

	// 2. Shared-хит: без создания новой строки (count не растёт).
	pending2 := newSpecConfigPending()
	id2, err := clone(pending2, db).resolveSpecConfigID(ctx, file, fileID)
	if err != nil {
		t.Fatalf("resolveSpecConfigID (хит): %v", err)
	}
	if id2 != id1 {
		t.Fatalf("хит вернул id = %d, want %d", id2, id1)
	}
	if got := specConfigCount(); got != 1 {
		t.Fatalf("spec_configs после кеш-хита = %d, want 1 (хит не создаёт строк)", got)
	}
	if len(pending2.misses) != 0 {
		t.Fatalf("кеш-хит записал промах: %v", pending2.misses)
	}
	if len(pending2.used) != 1 {
		t.Fatalf("кеш-хит не отметил used: %v", pending2.used)
	}

	// 3. Инвалидация: сбрасывает ключ (сценарий «удалена в середине»).
	idx.shared.invalidateSpecConfigPending(pending2)
	if _, ok := idx.shared.lookupSpecConfig(key); ok {
		t.Fatal("lookup после инвалидации = hit, want miss")
	}

	// 4. Полный resolve внутри откаченной транзакции (сценарий «откат
	// файла, создавшего конфигурацию»): строка не остаётся в БД.
	if _, err := db.Exec(`DELETE FROM spec_configs`); err != nil {
		t.Fatalf("delete spec_configs: %v", err)
	}
	pending3 := newSpecConfigPending()
	txErr := idx.db.WithBatchTxCtx(ctx, func(txdb *store.DB) error {
		if _, err := clone(pending3, txdb).resolveSpecConfigID(ctx, file, fileID); err != nil {
			return err
		}
		return errors.New("forced failure after spec config create")
	})
	if txErr == nil || txErr.Error() != "forced failure after spec config create" {
		t.Fatalf("WithBatchTxCtx: err = %v, want forced failure", txErr)
	}
	if got := specConfigCount(); got != 0 {
		t.Fatalf("spec_configs после отката = %d, want 0", got)
	}
	// Откаченный промах не публикуется: publish прошёл бы молча — ключ
	// остаётся miss, следующий полный resolve пересоздаёт конфиг.
	if _, ok := idx.shared.lookupSpecConfig(key); ok {
		t.Fatal("lookup после отката = hit, want miss (промах не опубликован)")
	}
	pending4 := newSpecConfigPending()
	id4, err := clone(pending4, db).resolveSpecConfigID(ctx, file, fileID)
	if err != nil {
		t.Fatalf("resolveSpecConfigID (пересоздание): %v", err)
	}
	if id4 == 0 || specConfigCount() != 1 {
		t.Fatalf("пересоздание: id = %d, count = %d, want id>0 и 1", id4, specConfigCount())
	}

	// 5. FK-кейс (C1 ревью): конфигурация удалена внешне после публикации
	// в кеш — вставка capability по протухшему id даёт FK-ошибку (23503,
	// constraint spec_*_spec_config_id_fkey), которую isSpecConfigError
	// обязан распознать, чтобы инвалидировать кеш.
	idx.shared.publishSpecConfigPending(pending4)
	if got, ok := idx.shared.lookupSpecConfig(key); !ok || got != id4 {
		t.Fatalf("lookup перед FK-кейсом = (%d, %v), want (%d, true)", got, ok, id4)
	}
	if _, err := db.Exec(`DELETE FROM spec_configs WHERE id = $1`, id4); err != nil {
		t.Fatalf("delete spec config: %v", err)
	}
	fkErr := db.BatchInsertSpecCapabilities(ctx, []*model.SpecCapability{{
		FileID:         fileID,
		SpecConfigID:   id4,
		CapabilityName: "stale-config",
		Title:          "Stale",
		LineStart:      1,
		LineEnd:        1,
	}}, 100)
	if fkErr == nil {
		t.Fatal("вставка capability по удалённому spec_config прошла без ошибки")
	}
	if !isSpecConfigError(fkErr) {
		t.Fatalf("FK-ошибка не распознана как spec_config: %v", fkErr)
	}
}
