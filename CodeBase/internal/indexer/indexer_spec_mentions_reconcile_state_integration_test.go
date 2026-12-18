//go:build integration

package indexer

import (
	"context"
	"io"
	"log"
	"testing"

	"github.com/codebase/internal/config"
	"github.com/codebase/internal/store"
	"github.com/codebase/internal/store/testutil"
)

// seedSpecMentionFixture — spec-файл с capability и упоминанием формы,
// ребро references_code к форме старого поколения DFM-файла; возвращает
// id источника, старого/нового поколения DFM-файла и id старой формы.
type specMentionReconcileFixture struct {
	idx     *Indexer
	root    string
	capID   int64
	oldFile int64
	newFile int64
	oldForm int64
}

func seedSpecMentionReconcileFixture(t *testing.T, dfmPath string) *specMentionReconcileFixture {
	t.Helper()
	db := testutil.Open(t)
	idx := &Indexer{
		db:          db,
		config:      &config.Config{Indexer: config.IndexerConfig{BatchSize: 100}},
		errorLogger: log.New(io.Discard, "", 0),
		shared:      newIndexerSharedState(),
	}
	ctx := context.Background()
	runID, err := db.CreateScanRun(ctx, "/repo")
	if err != nil {
		t.Fatalf("CreateScanRun: %v", err)
	}
	idx.beginSpecMentionsRun(runID)

	insertFile := func(path string) int64 {
		t.Helper()
		var id int64
		if err := db.QueryRow(`INSERT INTO files (scan_run_id, path, rel_path, extension, hash_sha256, modified_at) VALUES ($1, $2, $2, 'dfm', 'h', NOW()) RETURNING id`, runID, path).Scan(&id); err != nil {
			t.Fatalf("insert file %s: %v", path, err)
		}
		return id
	}
	specFile := insertFile("/repo/openspec/specs/demo/spec.md")
	var cfgID int64
	if err := db.QueryRow(`INSERT INTO spec_configs (file_id, product_name) VALUES ($1, 'p') RETURNING id`, specFile).Scan(&cfgID); err != nil {
		t.Fatalf("insert config: %v", err)
	}
	var capID int64
	if err := db.QueryRow(`INSERT INTO spec_capabilities (file_id, spec_config_id, capability_name) VALUES ($1, $2, 'demo') RETURNING id`, specFile, cfgID).Scan(&capID); err != nil {
		t.Fatalf("insert capability: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO spec_code_mentions (file_id, source_type, source_id, mention_name, mention_kind, line_number) VALUES ($1, 'spec_capability', $2, 'Frm_Old', 'form', 5)`, specFile, capID); err != nil {
		t.Fatalf("insert mention: %v", err)
	}

	fx := &specMentionReconcileFixture{idx: idx, root: "/repo", capID: capID}
	fx.oldFile = insertFile(dfmPath)
	if err := db.QueryRow(`INSERT INTO dfm_forms (file_id, form_name, form_class) VALUES ($1, 'Frm_Old', 'TFrmOld') RETURNING id`, fx.oldFile).Scan(&fx.oldForm); err != nil {
		t.Fatalf("insert old form: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO relations (source_type, source_id, target_type, target_id, relation_type, confidence, line_number) VALUES ('spec_capability', $1, 'dfm_form', $2, 'references_code', 'spec_mention', 5)`, capID, fx.oldForm); err != nil {
		t.Fatalf("insert edge: %v", err)
	}
	// Два поколения одного пути: для основного reconcile новое поколение
	// «уже вставлено» (keep id), для safety-net — зависший дубль.
	fx.newFile = insertFile(dfmPath)
	if _, err := db.Exec(`INSERT INTO dfm_forms (file_id, form_name, form_class) VALUES ($1, 'Frm_Renamed', 'TFrmNew')`, fx.newFile); err != nil {
		t.Fatalf("insert new form: %v", err)
	}
	return fx
}

func assertSpecMentionsState(t *testing.T, fx *specMentionReconcileFixture, label string) {
	t.Helper()
	st := fx.idx.specMentions
	if st == nil {
		t.Fatalf("%s: состояние прогона не создано", label)
	}
	if len(st.OldGenerationIDs) != 1 || st.OldGenerationIDs[0] != fx.oldFile {
		t.Fatalf("%s: OldGenerationIDs = %v, want [%d]", label, st.OldGenerationIDs, fx.oldFile)
	}
	if st.OldGenerationNames == nil {
		t.Fatalf("%s: имена старых поколений не собраны", label)
	}
	if _, ok := st.OldGenerationNames.Forms["frm_old"]; !ok {
		t.Fatalf("%s: имена форм старого поколения = %v, want frm_old", label, st.OldGenerationNames.Forms)
	}
	if _, ok := st.OldGenerationNames.Forms["frm_renamed"]; ok {
		t.Fatalf("%s: имена нового поколения попали в старые: %v", label, st.OldGenerationNames.Forms)
	}
	want := store.SpecSourceRef{Type: "spec_capability", ID: fx.capID}
	found := false
	for _, ref := range st.DeletedEdgeSources {
		if ref == want {
			found = true
		}
	}
	if !found {
		t.Fatalf("%s: DeletedEdgeSources = %v, want содержать %v", label, st.DeletedEdgeSources, want)
	}
}

// TestReconcile_RecordsSpecMentionsState (change
// spec-mentions-incremental-resolve, задачи 2.3/2.4): основной reconcile
// (изменённый путь — новое поколение) собирает oldIDs, имена старого
// поколения до удаления строк и источники удалённых references_code-рёбер.
func TestReconcile_RecordsSpecMentionsState(t *testing.T) {
	fx := seedSpecMentionReconcileFixture(t, "/repo/forms/frm.dfm")
	ctx := context.Background()

	result, err := fx.idx.reconcileRelations(ctx, []string{"/repo/forms/frm.dfm"}, map[string]int64{"/repo/forms/frm.dfm": fx.newFile}, nil)
	if err != nil {
		t.Fatalf("reconcileRelations: %v", err)
	}
	if result.DeletedUnresolved["dfm_form"] != 1 {
		t.Fatalf("deleted_unresolved = %#v, want dfm_form=1 (dfm_form не remap-ится)", result.DeletedUnresolved)
	}
	if result.TouchedNames == "" {
		t.Fatalf("touched_names не заполнен в результате reconcile")
	}
	assertSpecMentionsState(t, fx, "reconcile")
}

// TestSafetyNet_RecordsSpecMentionsState: safety-net (дубли поколений — оба
// rows живы, старое удаляется) передаёт те же данные в состояние прогона.
func TestSafetyNet_RecordsSpecMentionsState(t *testing.T) {
	fx := seedSpecMentionReconcileFixture(t, "/repo/forms/frm.dfm")
	ctx := context.Background()

	fx.idx.reconcileStaleFileGenerations(ctx, "/repo")
	assertSpecMentionsState(t, fx, "safety-net")
	// Старое поколение удалено safety-net'ом вместе с формой.
	var n int
	if err := fx.idx.db.QueryRow(`SELECT count(*) FROM dfm_forms WHERE id = $1`, fx.oldForm).Scan(&n); err != nil {
		t.Fatalf("count: %v", err)
	}
	if n != 0 {
		t.Fatalf("форма старого поколения не удалена safety-net'ом")
	}
}
