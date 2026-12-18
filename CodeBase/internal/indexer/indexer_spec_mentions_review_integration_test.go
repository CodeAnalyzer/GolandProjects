//go:build integration

package indexer

import (
	"bytes"
	"context"
	"io"
	"log"
	"path/filepath"
	"strings"
	"testing"

	"github.com/codebase/internal/config"
	"github.com/codebase/internal/store/testutil"
)

// TestInit_PipelineForcesFullSpecMentions (ревью S1): init-пайплайн
// помечает прогон полным (design D1/D2, спека «Полный резолв SHALL
// выполняться в init») — в логе `mode=full reason=init`, не
// `mode=incremental` со всеми файлами корпуса в touchedCode.
func TestInit_PipelineForcesFullSpecMentions(t *testing.T) {
	db := testutil.Open(t)
	root := t.TempDir()
	if err := osWriteFile(filepath.Join(root, "openspec", "config.yaml"), "schema: spec-driven\n"); err != nil {
		t.Fatalf("write config.yaml: %v", err)
	}
	if err := osWriteFile(filepath.Join(root, "openspec", "specs", "demo", "spec.md"),
		"# Demo\n\n## Purpose\n\nДемо.\n\n## Requirements\n\n### Requirement: R\n\nСистема SHALL вызывать `Demo_Proc`.\n\n#### Scenario: S\n\n- **WHEN** вызов\n- **THEN** результат\n"); err != nil {
		t.Fatalf("write spec.md: %v", err)
	}
	if err := osWriteFile(filepath.Join(root, "p1.sql"), "CREATE PROCEDURE Demo_Proc AS RETURN 0\n"); err != nil {
		t.Fatalf("write p1.sql: %v", err)
	}
	var logBuf bytes.Buffer
	idx := &Indexer{
		db:          db,
		config:      &config.Config{Indexer: config.IndexerConfig{Parallel: 1, BatchSize: 100, IncludePatterns: []string{"*.md", "*.yaml", "*.sql"}}},
		errorLogger: log.New(&logBuf, "", 0),
		shared:      newIndexerSharedState(),
	}
	if _, err := idx.Init(root, 1); err != nil {
		t.Fatalf("Init: %v", err)
	}
	if !strings.Contains(logBuf.String(), "Spec mentions affected: mode=full reason=init") {
		t.Fatalf("init не помечен полным резолвом; лог:\n%s", logBuf.String())
	}
	var pending int
	if err := db.QueryRow(`SELECT count(*) FROM scan_runs WHERE spec_mentions_pending`).Scan(&pending); err != nil || pending != 0 {
		t.Fatalf("после init pending = %d, %v; want 0", pending, err)
	}
	var refs int
	if err := db.QueryRow(`SELECT count(*) FROM relations WHERE relation_type = 'references_code' AND target_type = 'sql_procedure'`).Scan(&refs); err != nil || refs != 1 {
		t.Fatalf("references_code → sql_procedure после init = %d, %v; want 1", refs, err)
	}
}

// TestReconcile_OldNamesErrorForcesFull (ревью M2): ошибка сбора имён старых
// поколений — не «лог и продолжить с неполным S₃», а полный резолв прогона.
func TestReconcile_OldNamesErrorForcesFull(t *testing.T) {
	db := testutil.Open(t)
	idx := &Indexer{
		db:          db,
		config:      &config.Config{Indexer: config.IndexerConfig{BatchSize: 100}},
		errorLogger: log.New(io.Discard, "", 0),
		shared:      newIndexerSharedState(),
	}
	idx.beginSpecMentionsRun(1)
	if err := db.Close(); err != nil {
		t.Fatalf("close db: %v", err)
	}
	result := &relationsReconcileResult{}
	if names := idx.collectOldGenerationNames(context.Background(), []int64{1}, result); names != nil {
		t.Fatalf("names = %v, want nil при ошибке", names)
	}
	if !idx.specMentions.ForceFull || idx.specMentions.ForceFullReason != "old generation names unavailable" {
		t.Fatalf("ошибка сбора имён не перевела прогон в полный режим: %+v", idx.specMentions)
	}
	plan := assembleSpecMentionAffected(specMentionAffectedInput{HasRunState: true, ForceFull: true, ForceFullReason: idx.specMentions.ForceFullReason})
	if !plan.Full {
		t.Fatalf("план не полный после ошибки сбора имён")
	}
}

// TestDiscovery_FailedUpsertProductNotDefaultMarked (ревью M3): продукт, все
// upsert'ы линий которого завершились ошибкой (uniq_ds_products_branch_product_key
// занят свежей строкой с другим путём), не получает SetDefaultBranch —
// ложной «смены default» и полного резолва нет.
func TestDiscovery_FailedUpsertProductNotDefaultMarked(t *testing.T) {
	if !gitAvailable() {
		t.Skip("git is not in PATH")
	}
	ctx := context.Background()
	root := t.TempDir()
	seedGitSource(t, root, "fa-x", "fa-x", "develop", "CREATE PROCEDURE P AS RETURN 0\n")
	idx := newDiscoveryIndexer(t, []string{"*.sql"})
	productID, err := idx.db.GetOrCreateDSProductIDByName(ctx, "fa-x")
	if err != nil {
		t.Fatalf("product: %v", err)
	}
	// Свежая строка линии с тем же (product, branch_key), но другим путём:
	// UpsertDSProductBranch освобождает только строки с indexed_at < cutoff
	// (cutoff — момент старта discovery), поэтому строка «из будущего»
	// остаётся и upsert падает на уникальном индексе.
	var branchID int64
	if err := idx.db.QueryRow(`
		INSERT INTO ds_products_branch (ds_product_id, branch_name, branch_key, path, commit_sha, indexed_at)
		VALUES ($1, 'develop', 'develop', '/elsewhere/fa-x', 'sha', NOW() + interval '1 hour') RETURNING id
	`, productID).Scan(&branchID); err != nil {
		t.Fatalf("pre-insert branch: %v", err)
	}
	idx.beginSpecMentionsRun(0)
	idx.discoverGitSources(ctx, root, newGitDetector(), 1, &statsCollector{})

	var isDefault bool
	if err := idx.db.QueryRow(`SELECT is_default FROM ds_products_branch WHERE id = $1`, branchID).Scan(&isDefault); err != nil {
		t.Fatalf("read branch: %v", err)
	}
	if isDefault {
		t.Fatalf("SetDefaultBranch выполнен для продукта с упавшими upsert'ами — ложная смена default")
	}
	if idx.specMentions.DefaultBranchChanged {
		t.Fatalf("продукт с упавшими upsert'ами вызвал полный резолв")
	}
}
