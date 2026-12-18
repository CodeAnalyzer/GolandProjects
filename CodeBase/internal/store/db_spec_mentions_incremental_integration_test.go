//go:build integration

package store_test

import (
	"context"
	"strings"
	"testing"

	"github.com/codebase/internal/store"
	"github.com/codebase/internal/store/testutil"
	"github.com/lib/pq"
)

// seedSpecFile вставляет scan_run, spec-файл с config/capability и (опционально)
// требованием со сценарием; возвращает fileID и id сущностей-источников.
type seedSpecFileResult struct {
	fileID int64
	runID  int64
	capID  int64
	reqID  int64
	scenID int64
	ucID   int64
}

func seedSpecFile(t *testing.T, db *store.DB, path string, withReq, withScenario, withUsecase bool) seedSpecFileResult {
	t.Helper()
	ctx := context.Background()
	var r seedSpecFileResult
	runID, err := db.CreateScanRun(ctx, "/repo")
	if err != nil {
		t.Fatalf("CreateScanRun: %v", err)
	}
	r.runID = runID
	if err := db.QueryRow(`INSERT INTO files (scan_run_id, path, rel_path, extension, hash_sha256, modified_at) VALUES ($1, $2, $2, 'md', 'h', NOW()) RETURNING id`, runID, path).Scan(&r.fileID); err != nil {
		t.Fatalf("insert file %s: %v", path, err)
	}
	var cfgID int64
	if err := db.QueryRow(`INSERT INTO spec_configs (file_id, product_name) VALUES ($1, 'p') RETURNING id`, r.fileID).Scan(&cfgID); err != nil {
		t.Fatalf("insert config: %v", err)
	}
	if err := db.QueryRow(`INSERT INTO spec_capabilities (file_id, spec_config_id, capability_name) VALUES ($1, $2, $3) RETURNING id`, r.fileID, cfgID, path).Scan(&r.capID); err != nil {
		t.Fatalf("insert capability: %v", err)
	}
	if withReq {
		if err := db.QueryRow(`INSERT INTO spec_requirements (file_id, capability_id, requirement_name, body_text) VALUES ($1, $2, 'R', 'body') RETURNING id`, r.fileID, r.capID).Scan(&r.reqID); err != nil {
			t.Fatalf("insert requirement: %v", err)
		}
		if withScenario {
			if err := db.QueryRow(`INSERT INTO spec_scenarios (file_id, requirement_id, scenario_name) VALUES ($1, $2, 'S') RETURNING id`, r.fileID, r.reqID).Scan(&r.scenID); err != nil {
				t.Fatalf("insert scenario: %v", err)
			}
		}
	}
	if withUsecase {
		if err := db.QueryRow(`INSERT INTO spec_usecases (file_id, spec_config_id, usecase_name) VALUES ($1, $2, 'U') RETURNING id`, r.fileID, cfgID).Scan(&r.ucID); err != nil {
			t.Fatalf("insert usecase: %v", err)
		}
	}
	return r
}

// TestSpecSourceIDsByFileIDs (change spec-mentions-incremental-resolve,
// задача 2.1): источники выбираются по собственному file_id каждой таблицы
// сущностей; capability без упоминаний входит; план — индексы *_file_id.
func TestSpecSourceIDsByFileIDs(t *testing.T) {
	db := testutil.Open(t)
	ctx := context.Background()
	a := seedSpecFile(t, db, "/repo/a/spec.md", true, true, true)
	b := seedSpecFile(t, db, "/repo/b/spec.md", false, false, false) // только capability, без упоминаний
	c := seedSpecFile(t, db, "/repo/c/spec.md", true, false, false)  // вне запроса

	refs, err := db.SpecSourceIDsByFileIDs(ctx, []int64{a.fileID, b.fileID})
	if err != nil {
		t.Fatalf("SpecSourceIDsByFileIDs: %v", err)
	}
	got := map[string]bool{}
	for _, ref := range refs {
		got[ref.Key()] = true
	}
	for _, want := range []store.SpecSourceRef{
		{Type: "spec_capability", ID: a.capID},
		{Type: "spec_requirement", ID: a.reqID},
		{Type: "spec_scenario", ID: a.scenID},
		{Type: "spec_usecase", ID: a.ucID},
		{Type: "spec_capability", ID: b.capID},
	} {
		if !got[want.Key()] {
			t.Fatalf("источник %s отсутствует в результате %v", want.Key(), refs)
		}
	}
	if len(refs) != 5 {
		t.Fatalf("источников = %d (%v), want 5 (файл c вне запроса)", len(refs), refs)
	}
	if got[store.SpecSourceRef{Type: "spec_capability", ID: c.capID}.Key()] {
		t.Fatalf("источник файла вне запроса попал в результат")
	}

	if _, err := db.Exec(`SET enable_seqscan = off`); err != nil {
		t.Fatalf("SET enable_seqscan: %v", err)
	}
	defer func() { _, _ = db.Exec(`SET enable_seqscan = on`) }()
	plan := explainPlanParams(t, db, `SELECT id FROM spec_scenarios WHERE file_id = ANY($1)`, pq.Array([]int64{a.fileID}))
	if strings.Contains(plan, "Seq Scan on spec_scenarios") {
		t.Fatalf("план выборки сценариев — Seq Scan:\n%s", plan)
	}
}

// TestSpecFileIDsByScanRuns (задача 2.2): spec-файлы только заданных
// прогонов; файл без сущностей спек не входит; план — idx_files_scan_run_id.
func TestSpecFileIDsByScanRuns(t *testing.T) {
	db := testutil.Open(t)
	ctx := context.Background()
	a := seedSpecFile(t, db, "/repo/a/spec.md", false, false, false)
	b := seedSpecFile(t, db, "/repo/b/spec.md", false, false, false)
	// Кода-файл того же прогона, что и b — не spec-файл.
	if _, err := db.Exec(`INSERT INTO files (scan_run_id, path, rel_path, extension, hash_sha256, modified_at) VALUES ($1, '/repo/b/proc.sql', 'b/proc.sql', 'sql', 'h', NOW())`, b.runID); err != nil {
		t.Fatalf("insert code file: %v", err)
	}

	ids, err := db.SpecFileIDsByScanRuns(ctx, []int64{b.runID})
	if err != nil {
		t.Fatalf("SpecFileIDsByScanRuns: %v", err)
	}
	if len(ids) != 1 || ids[0] != b.fileID {
		t.Fatalf("spec files of run %d = %v, want [%d]", b.runID, ids, b.fileID)
	}
	ids, err = db.SpecFileIDsByScanRuns(ctx, []int64{a.runID, b.runID})
	if err != nil {
		t.Fatalf("SpecFileIDsByScanRuns (both): %v", err)
	}
	if len(ids) != 2 {
		t.Fatalf("spec files of both runs = %v, want 2", ids)
	}

	if _, err := db.Exec(`SET enable_seqscan = off`); err != nil {
		t.Fatalf("SET enable_seqscan: %v", err)
	}
	defer func() { _, _ = db.Exec(`SET enable_seqscan = on`) }()
	plan := explainPlanParams(t, db, store.SpecFileIDsByScanRunsSQL, pq.Array([]int64{b.runID}))
	if !strings.Contains(plan, "idx_files_scan_run_id") {
		t.Fatalf("план выборки spec-файлов прогона не использует idx_files_scan_run_id:\n%s", plan)
	}
}

// TestSpecMentionFileIDsBySources (задача 2.2): файлы упоминаний источников
// берутся по idx_spec_code_mentions_source.
func TestSpecMentionFileIDsBySources(t *testing.T) {
	db := testutil.Open(t)
	ctx := context.Background()
	a := seedSpecFile(t, db, "/repo/a/spec.md", true, false, false)
	b := seedSpecFile(t, db, "/repo/b/spec.md", false, false, false)
	for _, m := range []struct {
		file int64
		src  store.SpecSourceRef
	}{
		{a.fileID, store.SpecSourceRef{Type: "spec_capability", ID: a.capID}},
		{a.fileID, store.SpecSourceRef{Type: "spec_requirement", ID: a.reqID}},
		{b.fileID, store.SpecSourceRef{Type: "spec_capability", ID: b.capID}},
	} {
		if _, err := db.Exec(`INSERT INTO spec_code_mentions (file_id, source_type, source_id, mention_name, mention_kind, line_number) VALUES ($1, $2, $3, 'Proc', 'procedure', 1)`, m.file, m.src.Type, m.src.ID); err != nil {
			t.Fatalf("insert mention: %v", err)
		}
	}
	ids, err := db.SpecMentionFileIDsBySources(ctx, []store.SpecSourceRef{{Type: "spec_requirement", ID: a.reqID}})
	if err != nil {
		t.Fatalf("SpecMentionFileIDsBySources: %v", err)
	}
	if len(ids) != 1 || ids[0] != a.fileID {
		t.Fatalf("files of requirement source = %v, want [%d]", ids, a.fileID)
	}
}

// TestEntityNamesByFileIDs (задача 2.3): имена по видам для файлов двух
// поколений различаются; api_table-имена собираются через api_contracts.file_id.
func TestEntityNamesByFileIDs(t *testing.T) {
	db := testutil.Open(t)
	ctx := context.Background()
	runID, err := db.CreateScanRun(ctx, "/repo")
	if err != nil {
		t.Fatalf("CreateScanRun: %v", err)
	}
	insertEntityFile := func(path string) int64 {
		t.Helper()
		var id int64
		if err := db.QueryRow(`INSERT INTO files (scan_run_id, path, rel_path, extension, hash_sha256, modified_at) VALUES ($1, $2, $2, 'sql', 'h', NOW()) RETURNING id`, runID, path).Scan(&id); err != nil {
			t.Fatalf("insert file %s: %v", path, err)
		}
		return id
	}
	oldFile := insertEntityFile("/repo/old/gen.sql")
	newFile := insertEntityFile("/repo/new/gen.sql")
	exec := func(q string, args ...interface{}) {
		t.Helper()
		if _, err := db.Exec(q, args...); err != nil {
			t.Fatalf("exec %s: %v", q, err)
		}
	}
	exec(`INSERT INTO sql_procedures (file_id, proc_name) VALUES ($1, 'Old_Proc')`, oldFile)
	exec(`INSERT INTO sql_tables (file_id, table_name, context) VALUES ($1, 't_Old', 'select')`, oldFile)
	exec(`INSERT INTO dfm_forms (file_id, form_name, form_class) VALUES ($1, 'Frm_Old', 'T1')`, oldFile)
	exec(`INSERT INTO api_contracts (file_id, contract_name, contract_kind) VALUES ($1, 'API_Old', 'service')`, oldFile)
	exec(`INSERT INTO sql_procedures (file_id, proc_name) VALUES ($1, 'New_Proc')`, newFile)
	exec(`INSERT INTO report_forms (file_id, report_name, report_type) VALUES ($1, 'Rpt_New', 'tpr')`, newFile)
	var contractID int64
	if err := db.QueryRow(`INSERT INTO api_contracts (file_id, contract_name, contract_kind) VALUES ($1, 'CON_New', 'service') RETURNING id`, newFile).Scan(&contractID); err != nil {
		t.Fatalf("insert contract: %v", err)
	}
	exec(`INSERT INTO api_contract_tables (contract_id, direction, table_name) VALUES ($1, 'input', 'pAPI_New')`, contractID)
	exec(`INSERT INTO pas_methods (file_id, method_name) VALUES ($1, 'Mtd_New')`, newFile)
	exec(`INSERT INTO smf_instruments (file_id, instrument_name) VALUES ($1, 'Smf_New')`, newFile)

	oldNames, err := db.EntityNamesByFileIDs(ctx, []int64{oldFile})
	if err != nil {
		t.Fatalf("EntityNamesByFileIDs (old): %v", err)
	}
	for name := range oldNames.Procedures {
		if name != "old_proc" {
			t.Fatalf("old procedures = %v, want [old_proc]", oldNames.Procedures)
		}
	}
	if _, ok := oldNames.Tables["t_old"]; !ok {
		t.Fatalf("old tables = %v, want t_old", oldNames.Tables)
	}
	if _, ok := oldNames.Forms["frm_old"]; !ok {
		t.Fatalf("old forms = %v, want frm_old", oldNames.Forms)
	}
	if _, ok := oldNames.API["api_old"]; !ok {
		t.Fatalf("old api = %v, want api_old", oldNames.API)
	}
	if oldNames.IsEmpty() {
		t.Fatalf("old names must be non-empty")
	}

	newNames, err := db.EntityNamesByFileIDs(ctx, []int64{newFile})
	if err != nil {
		t.Fatalf("EntityNamesByFileIDs (new): %v", err)
	}
	if _, ok := newNames.Procedures["new_proc"]; !ok {
		t.Fatalf("new procedures = %v, want new_proc", newNames.Procedures)
	}
	if len(newNames.Tables) != 0 {
		t.Fatalf("new tables = %v, want none", newNames.Tables)
	}
	if _, ok := newNames.Reports["rpt_new"]; !ok {
		t.Fatalf("new reports = %v, want rpt_new", newNames.Reports)
	}
	if _, ok := newNames.APITables["papi_new"]; !ok {
		t.Fatalf("new api tables = %v, want papi_new (join через api_contracts.file_id)", newNames.APITables)
	}
	if _, ok := newNames.API["con_new"]; !ok {
		t.Fatalf("new api = %v, want con_new", newNames.API)
	}
	if _, ok := newNames.Methods["mtd_new"]; !ok {
		t.Fatalf("new methods = %v, want mtd_new", newNames.Methods)
	}
	if _, ok := newNames.SMF["smf_new"]; !ok {
		t.Fatalf("new smf = %v, want smf_new", newNames.SMF)
	}
	summary := newNames.Summary()
	if !strings.Contains(summary, "procedure=1") || !strings.Contains(summary, "api_table=1") {
		t.Fatalf("summary = %q, want counts by kind", summary)
	}
}
