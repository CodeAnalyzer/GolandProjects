//go:build integration

package indexer

import (
	"context"
	"io"
	"log"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/codebase/internal/config"
	"github.com/codebase/internal/specfts"
	"github.com/codebase/internal/store"
	"github.com/codebase/internal/store/testutil"
)

func newTestIndexer(t *testing.T) (*Indexer, string) {
	t.Helper()
	db := testutil.Open(t)
	root := t.TempDir()
	src := filepath.Join("testdata", "mini")
	if err := copyTree(src, root); err != nil {
		t.Fatalf("copy testdata: %v", err)
	}
	idx := &Indexer{
		db: db,
		config: &config.Config{Indexer: config.IndexerConfig{
			Parallel:        1,
			BatchSize:       100,
			IncludePatterns: []string{"*.sql", "*.js", "*.xml", "*.h", "*.smf"},
		}},
		errorLogger: log.New(io.Discard, "", 0),
		shared:      newIndexerSharedState(),
	}
	return idx, root
}

func copyTree(src, dst string) error {
	return filepath.Walk(src, func(path string, info os.FileInfo, err error) error {
		if err != nil {
			return err
		}
		rel, err := filepath.Rel(src, path)
		if err != nil {
			return err
		}
		target := filepath.Join(dst, rel)
		if info.IsDir() {
			return os.MkdirAll(target, 0755)
		}
		data, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		if err := os.MkdirAll(filepath.Dir(target), 0755); err != nil {
			return err
		}
		return os.WriteFile(target, data, 0644)
	})
}

func countRelation(t *testing.T, idx *Indexer, relType, sourceType string) int {
	t.Helper()
	var n int
	q := `SELECT count(*) FROM relations WHERE relation_type=$1`
	args := []interface{}{relType}
	if sourceType != "" {
		q += ` AND source_type=$2`
		args = append(args, sourceType)
	}
	if err := idx.db.QueryRow(q, args...).Scan(&n); err != nil {
		t.Fatalf("count %s/%s: %v", relType, sourceType, err)
	}
	return n
}

func TestInitMiniTree_BuildsCallsAndCallbacks(t *testing.T) {
	idx, root := newTestIndexer(t)
	stats, err := idx.Init(root, 1)
	if err != nil {
		t.Fatalf("Init: %v", err)
	}
	if stats.Errors != 0 {
		t.Fatalf("Init errors = %d", stats.Errors)
	}

	ids, err := idx.db.FindLatestSQLProcedureIDsByNames(context.Background(), []string{"CallerA", "CalleeB"}, store.LookupScope{})
	if err != nil {
		t.Fatalf("lookup procs: %v", err)
	}
	if ids["callera"] == 0 || ids["calleeb"] == 0 {
		t.Fatalf("missing procedures: %#v", ids)
	}
	if got := countRelation(t, idx, "calls_procedure", "sql_procedure"); got != 1 {
		t.Fatalf("sql calls_procedure = %d, want 1", got)
	}
	if got := countRelation(t, idx, "calls_procedure", "js_function"); got != 1 {
		t.Fatalf("js calls_procedure = %d, want 1", got)
	}
	if got := countRelation(t, idx, "subscribes_to_event", ""); got != 1 {
		t.Fatalf("subscribes_to_event = %d, want 1", got)
	}

	var msg string
	if err := idx.db.QueryRow(`SELECT message FROM ds_return_codes WHERE ret_code=10001`).Scan(&msg); err != nil {
		t.Fatalf("retcode: %v", err)
	}
	if msg != "Test error message" {
		t.Fatalf("retcode message = %q, want resolved define", msg)
	}
}

func TestUpdateOnlyModified_RebuildsStableRelations(t *testing.T) {
	idx, root := newTestIndexer(t)
	if _, err := idx.Init(root, 1); err != nil {
		t.Fatalf("Init: %v", err)
	}
	sqlCalls := countRelation(t, idx, "calls_procedure", "sql_procedure")
	jsCalls := countRelation(t, idx, "calls_procedure", "js_function")
	callbacks := countRelation(t, idx, "subscribes_to_event", "")

	if _, err := idx.Update(root, true, 1); err != nil {
		t.Fatalf("Update unchanged: %v", err)
	}
	if got := countRelation(t, idx, "calls_procedure", "sql_procedure"); got != sqlCalls {
		t.Fatalf("sql calls after noop update = %d, want %d", got, sqlCalls)
	}
	if got := countRelation(t, idx, "calls_procedure", "js_function"); got != jsCalls {
		t.Fatalf("js calls after noop update = %d, want %d", got, jsCalls)
	}
	if got := countRelation(t, idx, "subscribes_to_event", ""); got != callbacks {
		t.Fatalf("callbacks after noop update = %d, want %d", got, callbacks)
	}

	aPath := filepath.Join(root, "a.sql")
	if err := os.WriteFile(aPath, []byte("create procedure CallerA\nas\nbegin\n\texec CalleeB\n\tselect 1\nend\n"), 0644); err != nil {
		t.Fatalf("rewrite a.sql: %v", err)
	}
	if _, err := idx.Update(root, true, 1); err != nil {
		t.Fatalf("Update modified: %v", err)
	}
	ids2, err := idx.db.FindLatestSQLProcedureIDsByNames(context.Background(), []string{"CallerA"}, store.LookupScope{})
	if err != nil {
		t.Fatalf("lookup after modify: %v", err)
	}
	newCallerID := ids2["callera"]
	if newCallerID == 0 {
		t.Fatal("CallerA not found after modify")
	}
	var newCallExists bool
	if err := idx.db.QueryRow(
		`SELECT EXISTS(SELECT 1 FROM relations WHERE source_type='sql_procedure' AND source_id=$1 AND relation_type='calls_procedure')`,
		newCallerID,
	).Scan(&newCallExists); err != nil {
		t.Fatalf("check new call relation: %v", err)
	}
	if !newCallExists {
		t.Fatal("new CallerA must have calls_procedure relation")
	}

	if err := os.Remove(filepath.Join(root, "c.js")); err != nil {
		t.Fatalf("remove c.js: %v", err)
	}
	if _, err := idx.Update(root, true, 1); err != nil {
		t.Fatalf("Update after delete: %v", err)
	}
	var jsFuncExists bool
	if err := idx.db.QueryRow(`SELECT EXISTS(SELECT 1 FROM js_functions WHERE function_name='CallCallee')`).Scan(&jsFuncExists); err != nil {
		t.Fatalf("check js function: %v", err)
	}
	if jsFuncExists {
		t.Fatal("CallCallee js function must be deleted after file removal")
	}
}

func TestInitMiniTree_ParallelMatchesSerial(t *testing.T) {
	serial, root1 := newTestIndexer(t)
	if _, err := serial.Init(root1, 1); err != nil {
		t.Fatalf("serial Init: %v", err)
	}
	parallel, root2 := newTestIndexer(t)
	if _, err := parallel.Init(root2, 4); err != nil {
		t.Fatalf("parallel Init: %v", err)
	}
	for _, rel := range []struct {
		kind, src string
	}{
		{"calls_procedure", "sql_procedure"},
		{"calls_procedure", "js_function"},
		{"subscribes_to_event", ""},
	} {
		want := countRelation(t, serial, rel.kind, rel.src)
		got := countRelation(t, parallel, rel.kind, rel.src)
		if got != want {
			t.Fatalf("%s/%s serial=%d parallel=%d", rel.kind, rel.src, want, got)
		}
	}
}

func TestInitMiniTree_SMFInstrumentInSymbols(t *testing.T) {
	idx, root := newTestIndexer(t)
	if _, err := idx.Init(root, 1); err != nil {
		t.Fatalf("Init: %v", err)
	}

	// Task 2.1: SMF instrument appears in symbols with correct type fields.
	var symbolName, symbolType, entityType, signature string
	var entityID int64
	err := idx.db.QueryRow(`
		SELECT symbol_name, symbol_type, entity_type, entity_id, signature
		FROM symbols
		WHERE symbol_type = 'smf_instrument'
		LIMIT 1
	`).Scan(&symbolName, &symbolType, &entityType, &entityID, &signature)
	if err != nil {
		t.Fatalf("SMF instrument not found in symbols: %v", err)
	}
	if symbolName != "CreditMassOperation" {
		t.Fatalf("symbol_name = %q, want CreditMassOperation", symbolName)
	}
	if symbolType != "smf_instrument" || entityType != "smf" {
		t.Fatalf("types = %q/%q, want smf_instrument/smf", symbolType, entityType)
	}
	if signature != "instrument_model" {
		t.Fatalf("signature = %q, want instrument_model", signature)
	}
	if entityID == 0 {
		t.Fatal("entity_id must be non-zero (resolved from smf_instruments)")
	}

	// Task 2.2: SearchSymbol without type filter returns both SMF instrument and
	// a same-named SQL procedure (if one exists) with different symbol_type.
	// Verify the SMF instrument is findable by name alongside other symbol types.
	var smfCount int
	if err := idx.db.QueryRow(`
		SELECT count(*) FROM symbols WHERE symbol_name = 'CreditMassOperation'
	`).Scan(&smfCount); err != nil {
		t.Fatalf("count symbols by name: %v", err)
	}
	if smfCount < 1 {
		t.Fatalf("expected at least 1 symbol named CreditMassOperation, got %d", smfCount)
	}

	// Verify filtering by symbol_type works: only smf_instrument rows match.
	var filteredCount int
	if err := idx.db.QueryRow(`
		SELECT count(*) FROM symbols WHERE symbol_name = 'CreditMassOperation' AND symbol_type = 'smf_instrument'
	`).Scan(&filteredCount); err != nil {
		t.Fatalf("count filtered symbols: %v", err)
	}
	if filteredCount != 1 {
		t.Fatalf("filtered count = %d, want 1", filteredCount)
	}
}

func TestUpdateDeletesSpecBeforeLSAPublication(t *testing.T) {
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
	content := func(name string) []byte {
		return []byte("# " + name + "\n\n## Purpose\n\nPurpose " + name + ".\n\n## Requirements\n\n### Requirement: " + name + "\nSystem SHALL support " + name + ".\n\n#### Scenario: Main\n- **WHEN** action\n- **THEN** result\n")
	}
	firstPath := filepath.Join(specDir, "first", "spec.md")
	secondPath := filepath.Join(specDir, "second", "spec.md")
	if err := os.WriteFile(firstPath, content("First"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(secondPath, content("Second"), 0o644); err != nil {
		t.Fatal(err)
	}

	enableSpecLSATestConfig(t, root, 1, 0)
	var spawned []spawnedRetrain
	idx.spawnLSARetrain = func(model string, jobID int64) error {
		spawned = append(spawned, spawnedRetrain{model: model, jobID: jobID})
		return nil
	}

	if _, err := idx.Init(root, 1); err != nil {
		t.Fatalf("Init: %v", err)
	}
	var initialCapabilities int
	if err := idx.db.QueryRow(`SELECT count(*) FROM spec_capabilities`).Scan(&initialCapabilities); err != nil {
		t.Fatalf("initial capability count: %v", err)
	}
	if initialCapabilities != 2 {
		t.Fatalf("initial capabilities = %d, want 2", initialCapabilities)
	}

	if err := os.Remove(firstPath); err != nil {
		t.Fatal(err)
	}
	if _, err := idx.Update(root, true, 1); err != nil {
		t.Fatalf("Update after spec deletion: %v", err)
	}
	var remainingCapabilities int
	if err := idx.db.QueryRow(`SELECT count(*) FROM spec_capabilities`).Scan(&remainingCapabilities); err != nil {
		t.Fatalf("remaining capability count: %v", err)
	}
	if remainingCapabilities != 1 {
		t.Fatalf("remaining capabilities = %d, want 1", remainingCapabilities)
	}
	var firstExists bool
	if err := idx.db.QueryRow(`SELECT EXISTS(SELECT 1 FROM spec_capabilities WHERE capability_name LIKE '%first%')`).Scan(&firstExists); err != nil {
		t.Fatalf("check deleted capability: %v", err)
	}
	if firstExists {
		t.Fatal("deleted capability remains after update")
	}

	// Обучение теперь фоновое (change lsa-retrain-off-critical-path): update
	// поставил задачу по актуальному корпусу, публикацию доводит обработчик фона.
	ctx := context.Background()
	active, err := idx.db.ActiveLSARetrainJob(ctx, store.LSARetrainModelSpec)
	if err != nil || active == nil {
		t.Fatalf("active retrain job after update = %+v, err=%v", active, err)
	}
	if len(spawned) < 2 || spawned[len(spawned)-1].jobID != active.ID {
		t.Fatalf("spawned retrain jobs = %+v, want init + update job %d", spawned, active.ID)
	}
	if err := RunLSARetrainJob(ctx, idx.db, config.Get(), active.ID, io.Discard); err != nil {
		t.Fatalf("RunLSARetrainJob: %v", err)
	}
	job, err := idx.db.GetLSARetrainJob(ctx, active.ID)
	if err != nil || job == nil || job.Status != store.LSARetrainStatusCompleted {
		t.Fatalf("job after publish = %+v, err=%v", job, err)
	}

	model, err := specfts.LoadLSAModel(config.SpecLSAModelPath())
	if err != nil {
		t.Fatalf("load published model: %v", err)
	}
	if model.Generation != active.Fingerprint {
		t.Fatalf("published generation = %q, want fingerprint %q", model.Generation, active.Fingerprint)
	}
	var embeddingCount int
	if err := idx.db.QueryRow(`SELECT count(*) FROM spec_embeddings WHERE generation = $1`, model.Generation).Scan(&embeddingCount); err != nil {
		t.Fatalf("count current embeddings: %v", err)
	}
	if embeddingCount != 1 {
		t.Fatalf("current generation embeddings = %d, want 1", embeddingCount)
	}
}

// TestInitUpdateRunAnalyze — после успешного init/update выполняется ANALYZE
// таблиц кодовой базы (change optimize-query-search-bottlenecks, требование
// ANALYZE после прогона; в bug-репорте не нумерован — B6 там про пробы
// warmup): last_analyze устанавливается у таблиц списка (pg_stat обновляется
// асинхронно), повторный no-op update проходит штатно.
func TestInitUpdateRunAnalyze(t *testing.T) {
	idx, root := newTestIndexer(t)
	ctx := context.Background()

	if _, err := idx.InitCtx(ctx, root, 1); err != nil {
		t.Fatalf("InitCtx: %v", err)
	}

	deadline := time.Now().Add(3 * time.Second)
	for {
		var analyzed bool
		if err := idx.db.QueryRow(`
			SELECT last_analyze IS NOT NULL FROM pg_stat_all_tables WHERE relname = 'symbols'
		`).Scan(&analyzed); err != nil {
			t.Fatalf("read pg_stat_all_tables: %v", err)
		}
		if analyzed {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("last_analyze not set for symbols after init pipeline (within 3s)")
		}
		time.Sleep(100 * time.Millisecond)
	}

	// No-op update с хуком ANALYZE в хвосте — штатно завершается.
	stats, err := idx.UpdateCtx(ctx, root, true, 1)
	if err != nil {
		t.Fatalf("UpdateCtx: %v", err)
	}
	if stats == nil || stats.Errors != 0 {
		t.Fatalf("update stats = %+v, err = %v", stats, err)
	}
}
