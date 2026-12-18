//go:build integration

package indexer

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log"
	"strings"
	"testing"

	"github.com/codebase/internal/config"
	"github.com/codebase/internal/store"
	"github.com/codebase/internal/store/testutil"
)

// stageFixture — фикстура стадии spec-mentions с состоянием текущего прогона
// (change spec-mentions-incremental-resolve): файлы/сущности вставляются
// напрямую, стадия вызывается изолированно.
type stageFixture struct {
	t     *testing.T
	idx   *Indexer
	ctx   context.Context
	runID int64 // текущий прогон (spec_mentions_pending = TRUE)
	n     int
}

func newStageFixture(t *testing.T) *stageFixture {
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
	return &stageFixture{t: t, idx: idx, ctx: ctx, runID: runID}
}

// newRun — новый текущий прогон (прежний остаётся завершённым с pending = FALSE).
func (fx *stageFixture) newRun() {
	fx.t.Helper()
	if _, err := fx.idx.db.Exec(`UPDATE scan_runs SET spec_mentions_pending = FALSE WHERE id = $1`, fx.runID); err != nil {
		fx.t.Fatalf("clear previous run pending: %v", err)
	}
	runID, err := fx.idx.db.CreateScanRun(fx.ctx, "/repo")
	if err != nil {
		fx.t.Fatalf("CreateScanRun: %v", err)
	}
	fx.runID = runID
	fx.idx.beginSpecMentionsRun(runID)
}

// prevRun — завершённый предыдущий прогон (pending = FALSE) для «старого»
// состояния индекса.
func (fx *stageFixture) prevRun() int64 {
	fx.t.Helper()
	var id int64
	if err := fx.idx.db.QueryRow(`INSERT INTO scan_runs (root_path, status) VALUES ('/repo', 'completed') RETURNING id`).Scan(&id); err != nil {
		fx.t.Fatalf("insert prev run: %v", err)
	}
	if _, err := fx.idx.db.Exec(`UPDATE scan_runs SET spec_mentions_pending = FALSE WHERE id = $1`, id); err != nil {
		fx.t.Fatalf("clear prev run pending: %v", err)
	}
	return id
}

func (fx *stageFixture) insertFile(runID, productID, branchID int64, path, ext string) int64 {
	fx.t.Helper()
	fx.n++
	var id int64
	if err := fx.idx.db.QueryRow(`
		INSERT INTO files (scan_run_id, ds_product_id, ds_product_branch_id, path, rel_path, extension, hash_sha256, modified_at)
		VALUES ($1, NULLIF($2, 0), NULLIF($3, 0), $4, $4, $5, $6, NOW()) RETURNING id
	`, runID, productID, branchID, path, ext, "h").Scan(&id); err != nil {
		fx.t.Fatalf("insert file %s: %v", path, err)
	}
	return id
}

// specFile — spec-файл с config и capability; возвращает fileID и capID.
func (fx *stageFixture) specFile(runID, productID, branchID int64, path string) (int64, int64) {
	fx.t.Helper()
	fileID := fx.insertFile(runID, productID, branchID, path, "md")
	var cfgID, capID int64
	if err := fx.idx.db.QueryRow(`INSERT INTO spec_configs (file_id, product_name) VALUES ($1, 'p') RETURNING id`, fileID).Scan(&cfgID); err != nil {
		fx.t.Fatalf("insert spec_config: %v", err)
	}
	if err := fx.idx.db.QueryRow(`INSERT INTO spec_capabilities (file_id, spec_config_id, capability_name) VALUES ($1, $2, $3) RETURNING id`, fileID, cfgID, path).Scan(&capID); err != nil {
		fx.t.Fatalf("insert capability: %v", err)
	}
	return fileID, capID
}

func (fx *stageFixture) mention(fileID, capID int64, name, kind string, line int) {
	fx.t.Helper()
	if _, err := fx.idx.db.Exec(`INSERT INTO spec_code_mentions (file_id, source_type, source_id, mention_name, mention_kind, line_number) VALUES ($1, 'spec_capability', $2, $3, $4, $5)`, fileID, capID, name, kind, line); err != nil {
		fx.t.Fatalf("insert mention %s: %v", name, err)
	}
}

func (fx *stageFixture) proc(fileID int64, name string) int64 {
	fx.t.Helper()
	var id int64
	if err := fx.idx.db.QueryRow(`INSERT INTO sql_procedures (file_id, proc_name) VALUES ($1, $2) RETURNING id`, fileID, name).Scan(&id); err != nil {
		fx.t.Fatalf("insert proc %s: %v", name, err)
	}
	return id
}

func (fx *stageFixture) table(fileID int64, name string) int64 {
	fx.t.Helper()
	var id int64
	if err := fx.idx.db.QueryRow(`INSERT INTO sql_tables (file_id, table_name, context) VALUES ($1, $2, 'create') RETURNING id`, fileID, name).Scan(&id); err != nil {
		fx.t.Fatalf("insert table %s: %v", name, err)
	}
	return id
}

func (fx *stageFixture) form(fileID int64, name string) int64 {
	fx.t.Helper()
	var id int64
	if err := fx.idx.db.QueryRow(`INSERT INTO dfm_forms (file_id, form_name, form_class) VALUES ($1, $2, 'TFrm') RETURNING id`, fileID, name).Scan(&id); err != nil {
		fx.t.Fatalf("insert form %s: %v", name, err)
	}
	return id
}

func (fx *stageFixture) contractWithTable(fileID int64, contractName, tableName string) int64 {
	fx.t.Helper()
	var id int64
	if err := fx.idx.db.QueryRow(`INSERT INTO api_contracts (file_id, contract_name, contract_kind) VALUES ($1, $2, 'service') RETURNING id`, fileID, contractName).Scan(&id); err != nil {
		fx.t.Fatalf("insert contract %s: %v", contractName, err)
	}
	if _, err := fx.idx.db.Exec(`INSERT INTO api_contract_tables (contract_id, direction, table_name) VALUES ($1, 'input', $2)`, id, tableName); err != nil {
		fx.t.Fatalf("insert contract table %s: %v", tableName, err)
	}
	return id
}

func (fx *stageFixture) product(name string) (int64, int64) {
	fx.t.Helper()
	productID, err := fx.idx.db.GetOrCreateDSProductIDByName(fx.ctx, name)
	if err != nil {
		fx.t.Fatalf("product %s: %v", name, err)
	}
	var branchID int64
	if err := fx.idx.db.QueryRow(`INSERT INTO ds_products_branch (ds_product_id, branch_name, branch_key, path, is_default) VALUES ($1, 'develop', 'develop', $2, TRUE) RETURNING id`, productID, "/repo/"+name).Scan(&branchID); err != nil {
		fx.t.Fatalf("branch %s: %v", name, err)
	}
	return productID, branchID
}

// run выполняет стадию и возвращает заметку под-стадии.
func (fx *stageFixture) run() string {
	fx.t.Helper()
	collector := &statsCollector{}
	fx.idx.postProcessSpecCodeMentions(fx.ctx, collector)
	for _, st := range collector.SubstageTimings() {
		if string(st.ID) == "spec-mentions" {
			return st.Note
		}
	}
	return ""
}

// runFull выполняет стадию в режиме полного резолва (вне пайплайна —
// состояние прогона снято на время вызова): посев «старого» состояния
// индекса файлами предыдущих прогонов.
func (fx *stageFixture) runFull() string {
	fx.t.Helper()
	saved := fx.idx.specMentions
	fx.idx.specMentions = nil
	defer func() { fx.idx.specMentions = saved }()
	return fx.run()
}

func (fx *stageFixture) countRefs() int {
	fx.t.Helper()
	var n int
	if err := fx.idx.db.QueryRow(`SELECT count(*) FROM relations WHERE relation_type = 'references_code'`).Scan(&n); err != nil {
		fx.t.Fatalf("count refs: %v", err)
	}
	return n
}

func (fx *stageFixture) pendingRuns() int {
	fx.t.Helper()
	var n int
	if err := fx.idx.db.QueryRow(`SELECT count(*) FROM scan_runs WHERE spec_mentions_pending`).Scan(&n); err != nil {
		fx.t.Fatalf("count pending: %v", err)
	}
	return n
}

func (fx *stageFixture) xmin(sourceID int64, targetType string, targetID int64) int64 {
	fx.t.Helper()
	var xmin int64
	if err := fx.idx.db.QueryRow(`SELECT xmin::text::bigint FROM relations WHERE relation_type = 'references_code' AND source_id = $1 AND target_type = $2 AND target_id = $3`, sourceID, targetType, targetID).Scan(&xmin); err != nil {
		fx.t.Fatalf("xmin %s/%d from %d: %v", targetType, targetID, sourceID, err)
	}
	return xmin
}

// TestSpecMentions_IncrementalEquivalentToFull (задача 3.4): инкрементальный
// резолв после правки спек даёт то же множество, что полный; рёбра
// нетронутых источников не перевставляются (xmin); последующий полный
// резолв сообщает unchanged.
func TestSpecMentions_IncrementalEquivalentToFull(t *testing.T) {
	fx := newStageFixture(t)
	productID, branchID := fx.product("fa-a")
	prev := fx.prevRun()

	// Старое состояние: spec A упоминает P1 (P1 проиндексирована).
	fileA, capA := fx.specFile(prev, productID, branchID, "/repo/a/spec.md")
	fx.mention(fileA, capA, "P1", "procedure", 3)
	procFile := fx.insertFile(prev, productID, branchID, "/repo/a/p1.sql", "sql")
	p1 := fx.proc(procFile, "P1")
	note := fx.runFull()
	if !strings.Contains(note, "affected sources=ALL, replaced (1 rows)") {
		t.Fatalf("first run note = %q", note)
	}
	xminA := fx.xmin(capA, "sql_procedure", p1)

	// Прогон 2: новый spec B (P1, P2) и новая процедура P2.
	fx.newRun()
	fileB, capB := fx.specFile(fx.runID, productID, branchID, "/repo/b/spec.md")
	fx.mention(fileB, capB, "P1", "procedure", 3)
	fx.mention(fileB, capB, "P2", "procedure", 4)
	p2 := fx.proc(fx.insertFile(fx.runID, productID, branchID, "/repo/b/p2.sql", "sql"), "P2")
	note = fx.run()
	if !strings.Contains(note, "affected sources=1/2, replaced (2 rows)") {
		t.Fatalf("incremental note = %q", note)
	}
	if fx.countRefs() != 3 {
		t.Fatalf("refs = %d, want 3 (A→P1, B→P1, B→P2)", fx.countRefs())
	}
	if got := fx.xmin(capA, "sql_procedure", p1); got != xminA {
		t.Fatalf("ребро нетронутого источника A перевставлено: xmin %d -> %d", xminA, got)
	}
	if countMentionRelations(t, fx.idx, "sql_procedure", p2) != 1 {
		t.Fatalf(" ребро B→P2 отсутствует")
	}
	if fx.pendingRuns() != 0 {
		t.Fatalf("после успешной стадии pending = %d, want 0", fx.pendingRuns())
	}
	_ = fileA
	_ = capA

	// Полный резолв (вне пайплайна) на том же состоянии — unchanged.
	note = fx.runFull()
	if !strings.Contains(note, "affected sources=ALL, unchanged (3 rows)") {
		t.Fatalf("full recompute note = %q, want unchanged (3 rows)", note)
	}
}

// TestSpecMentions_SpecFileLeftWithoutMentions (задача 3.4(б)): spec-файл
// прогона без упоминаний — рёбра его capability (стабильный id) удалены,
// прочие не затронуты.
func TestSpecMentions_SpecFileLeftWithoutMentions(t *testing.T) {
	fx := newStageFixture(t)
	productID, branchID := fx.product("fa-a")
	prev := fx.prevRun()
	fileA, capA := fx.specFile(prev, productID, branchID, "/repo/a/spec.md")
	fx.mention(fileA, capA, "P1", "procedure", 3)
	p1 := fx.proc(fx.insertFile(prev, productID, branchID, "/repo/a/p1.sql", "sql"), "P1")
	fileB, capB := fx.specFile(prev, productID, branchID, "/repo/b/spec.md")
	fx.mention(fileB, capB, "P1", "procedure", 3)
	fx.runFull()
	xminB := fx.xmin(capB, "sql_procedure", p1)

	// Прогон 2: файл A переиндексирован (новое поколение в files, capability
	// стабильна, упоминаний больше нет).
	fx.newRun()
	if _, err := fx.idx.db.Exec(`UPDATE files SET scan_run_id = $1 WHERE id = $2`, fx.runID, fileA); err != nil {
		fx.t.Fatalf("move file A to current run: %v", err)
	}
	if _, err := fx.idx.db.Exec(`DELETE FROM spec_code_mentions WHERE file_id = $1`, fileA); err != nil {
		fx.t.Fatalf("delete mentions of A: %v", err)
	}
	note := fx.run()
	if !strings.Contains(note, "affected sources=1/2, replaced (0 rows)") {
		t.Fatalf("note = %q", note)
	}
	if countMentionRelations(t, fx.idx, "sql_procedure", p1) != 1 {
		t.Fatalf("refs = %d, want 1 (только B→P1)", countMentionRelations(t, fx.idx, "sql_procedure", p1))
	}
	var capAEdges int
	if err := fx.idx.db.QueryRow(`SELECT count(*) FROM relations WHERE source_type = 'spec_capability' AND source_id = $1`, capA).Scan(&capAEdges); err != nil || capAEdges != 0 {
		t.Fatalf("рёбра capability A = %d, %v; want 0", capAEdges, err)
	}
	if got := fx.xmin(capB, "sql_procedure", p1); got != xminB {
		t.Fatalf("ребро B перевставлено: xmin %d -> %d", xminB, got)
	}
}

// TestSpecMentions_EmptyAffectedAndEqualSet (задача 3.4(в, г)): пустое S —
// 0 lookup'ов, признак снят, заметка untouched; равенство множеств — 0
// записей (xmin), признак снят.
func TestSpecMentions_EmptyAffectedAndEqualSet(t *testing.T) {
	fx := newStageFixture(t)
	productID, branchID := fx.product("fa-a")
	prev := fx.prevRun()
	fileA, capA := fx.specFile(prev, productID, branchID, "/repo/a/spec.md")
	fx.mention(fileA, capA, "P1", "procedure", 3)
	p1 := fx.proc(fx.insertFile(prev, productID, branchID, "/repo/a/p1.sql", "sql"), "P1")
	fx.runFull()
	xminA := fx.xmin(capA, "sql_procedure", p1)

	// (в) прогон без изменений: кода-файл с никем не упомянутой процедурой.
	fx.newRun()
	fx.proc(fx.insertFile(fx.runID, productID, branchID, "/repo/c/other.sql", "sql"), "Unrelated")
	counting := &countingResolver{DB: fx.idx.db}
	fx.idx.specLookups = counting
	note := fx.run()
	if !strings.Contains(note, "affected sources=0, untouched (1 rows)") {
		t.Fatalf("no-op note = %q", note)
	}
	if counting.calls != 0 {
		t.Fatalf("no-op выполнил %d lookup'ов, want 0", counting.calls)
	}
	if fx.pendingRuns() != 0 {
		t.Fatalf("no-op: pending = %d, want 0", fx.pendingRuns())
	}

	// (г) файл A переиндексирован без изменения упоминаний: S₁ = {capA},
	// производное множество равно БД — без записи.
	if _, err := fx.idx.db.Exec(`UPDATE files SET scan_run_id = $1 WHERE id = $2`, fx.runID, fileA); err != nil {
		fx.t.Fatalf("move file A: %v", err)
	}
	counting.calls = 0
	note = fx.run()
	if !strings.Contains(note, "affected sources=1/1, unchanged (1 rows)") {
		t.Fatalf("equal set note = %q", note)
	}
	if got := fx.xmin(capA, "sql_procedure", p1); got != xminA {
		t.Fatalf("равное множество перевставлено: xmin %d -> %d", xminA, got)
	}
	if counting.calls == 0 {
		t.Fatalf("equal set: lookup'ы не выполнялись, хотя источник затронут")
	}
	if fx.pendingRuns() != 0 {
		t.Fatalf("equal set: pending = %d, want 0", fx.pendingRuns())
	}
}

// TestSpecMentions_StuckPendingRunForcesFull (задачи 3.4(д), 3.7): запись
// предыдущего прогона с pending = TRUE (в т.ч. legacy-записи после
// апгрейда) → полный резолв с причиной в заметке, после успеха все признаки
// сняты.
func TestSpecMentions_StuckPendingRunForcesFull(t *testing.T) {
	fx := newStageFixture(t)
	productID, _ := fx.product("fa-a")
	// Два «legacy» завершённых прогона с pending = TRUE (DEFAULT после миграции).
	stuck := fx.idx.db.QueryRow(`INSERT INTO scan_runs (root_path, status) VALUES ('/repo', 'completed') RETURNING id`)
	var stuckID int64
	if err := stuck.Scan(&stuckID); err != nil {
		fx.t.Fatalf("insert stuck run: %v", err)
	}
	if _, err := fx.idx.db.Exec(`INSERT INTO scan_runs (root_path, status) VALUES ('/repo', 'completed')`); err != nil {
		fx.t.Fatalf("insert legacy run: %v", err)
	}
	fileA, capA := fx.specFile(stuckID, productID, 0, "/repo/a/spec.md")
	fx.mention(fileA, capA, "P1", "procedure", 3)
	p1 := fx.proc(fx.insertFile(stuckID, productID, 0, "/repo/a/p1.sql", "sql"), "P1")
	// Ребро отсутствует (прерванный прогон) — полный резолв восстанавливает.
	note := fx.run()
	if !strings.Contains(note, "affected sources=ALL, full: pending run #"+fmt.Sprintf("%d", stuckID)) || !strings.Contains(note, "replaced (1 rows)") {
		t.Fatalf("stuck run note = %q", note)
	}
	if countMentionRelations(t, fx.idx, "sql_procedure", p1) != 1 {
		t.Fatalf("полный резолв не восстановил ребро")
	}
	if fx.pendingRuns() != 0 {
		t.Fatalf("после полного резолва pending = %d, want 0", fx.pendingRuns())
	}

	// Повторно: застрявших нет → инкрементальный пустой путь.
	fx.newRun()
	note = fx.run()
	if !strings.Contains(note, "affected sources=0, untouched (1 rows)") {
		t.Fatalf("after recovery note = %q", note)
	}
}

// TestSpecMentions_LookupErrorWritesNothing (задача 3.5): ошибка lookup'а
// (заглушка seam) — стадия возвращает ошибку, ни DELETE, ни COPY не вызваны
// (рёбра до/после идентичны по xmin), признак остаётся TRUE.
func TestSpecMentions_LookupErrorWritesNothing(t *testing.T) {
	fx := newStageFixture(t)
	productID, branchID := fx.product("fa-a")
	prev := fx.prevRun()
	fileA, capA := fx.specFile(prev, productID, branchID, "/repo/a/spec.md")
	fx.mention(fileA, capA, "P1", "procedure", 3)
	p1 := fx.proc(fx.insertFile(prev, productID, branchID, "/repo/a/p1.sql", "sql"), "P1")
	fx.runFull()
	xminA := fx.xmin(capA, "sql_procedure", p1)

	fx.newRun()
	fileB, capB := fx.specFile(fx.runID, productID, branchID, "/repo/b/spec.md")
	fx.mention(fileB, capB, "P1", "procedure", 3)
	_ = fileB
	// Файл A тоже в прогоне — его ребро подлежало бы замене.
	if _, err := fx.idx.db.Exec(`UPDATE files SET scan_run_id = $1 WHERE id = $2`, fx.runID, fileA); err != nil {
		fx.t.Fatalf("move file A: %v", err)
	}
	fx.idx.specLookups = &failingResolver{DB: fx.idx.db, failKind: "procedures"}
	collector := &statsCollector{}
	fx.idx.postProcessSpecCodeMentions(fx.ctx, collector)
	if collector.Snapshot().Errors != 1 {
		t.Fatalf("Errors = %d, want 1 (ошибка стадии)", collector.Snapshot().Errors)
	}
	note := ""
	for _, st := range collector.SubstageTimings() {
		if string(st.ID) == "spec-mentions" {
			note = st.Note
		}
	}
	if !strings.Contains(note, "failed") {
		t.Fatalf("note = %q, want failed", note)
	}
	if got := fx.xmin(capA, "sql_procedure", p1); got != xminA {
		t.Fatalf("ошибка lookup'а изменила рёбра: xmin %d -> %d", xminA, got)
	}
	if fx.pendingRuns() != 1 {
		t.Fatalf("pending = %d, want 1 (признак текущего прогона остаётся)", fx.pendingRuns())
	}
}

// TestSpecMentions_DeletedEdgeSourcesRule4 (задача 4.3): источник ребра,
// удалённого reconcile как unresolved, пересчитан, даже если имя не входит в
// затронутые новых поколений (состояние прогона → правило 4).
func TestSpecMentions_DeletedEdgeSourcesRule4(t *testing.T) {
	fx := newStageFixture(t)
	productID, branchID := fx.product("fa-a")
	prev := fx.prevRun()
	fileA, capA := fx.specFile(prev, productID, branchID, "/repo/a/spec.md")
	fx.mention(fileA, capA, "P1", "procedure", 3)
	p1 := fx.proc(fx.insertFile(prev, productID, branchID, "/repo/a/p1.sql", "sql"), "P1")
	fx.runFull()
	xminA := fx.xmin(capA, "sql_procedure", p1)

	// Reconcile удалил ребро (цель исчезла); новая копия P1 появилась в том
	// же прогоне в другом файле (ремап не сработал бы — файл другой).
	fx.newRun()
	if _, err := fx.idx.db.Exec(`DELETE FROM relations WHERE relation_type = 'references_code' AND source_id = $1`, capA); err != nil {
		fx.t.Fatalf("delete edge: %v", err)
	}
	fx.idx.specMentions.DeletedEdgeSources = append(fx.idx.specMentions.DeletedEdgeSources, store.SpecSourceRef{Type: "spec_capability", ID: capA})
	counting := &countingResolver{DB: fx.idx.db}
	fx.idx.specLookups = counting
	note := fx.run()
	if !strings.Contains(note, "affected sources=1/1, replaced (1 rows)") {
		t.Fatalf("rule 4 note = %q", note)
	}
	if countMentionRelations(t, fx.idx, "sql_procedure", p1) != 1 {
		t.Fatalf("ребро источника не восстановлено")
	}
	if got := fx.xmin(capA, "sql_procedure", p1); got == xminA {
		t.Fatalf("ребро не перевставлено (xmin неизменен) — источник не был пересчитан")
	}
}

// TestSpecMentions_FallbackKindsSimple (задача 4.4): api_table и method с
// фолбэком идут по simple-правилу — все источники с затронутым именем.
func TestSpecMentions_FallbackKindsSimple(t *testing.T) {
	fx := newStageFixture(t)
	productID, branchID := fx.product("fa-a")
	prev := fx.prevRun()
	fileA, capA := fx.specFile(prev, productID, branchID, "/repo/a/spec.md")
	fx.mention(fileA, capA, "pAPI_New", "api_table", 3)
	fx.mention(fileA, capA, "RPPortfolio_f", "method", 4)
	fx.runFull()
	if fx.countRefs() != 0 {
		t.Fatalf("до появления целей рёбер быть не должно, got %d", fx.countRefs())
	}

	// Прогон: новый XML-контракт с таблицей pAPI_New и DFM-форма RPPortfolio_f.
	fx.newRun()
	xmlFile := fx.insertFile(fx.runID, productID, branchID, "/repo/c/api.xml", "xml")
	contractID := fx.contractWithTable(xmlFile, "CON_New", "pAPI_New")
	dfmFile := fx.insertFile(fx.runID, productID, branchID, "/repo/c/f.dfm", "dfm")
	formID := fx.form(dfmFile, "RPPortfolio_f")
	note := fx.run()
	if !strings.Contains(note, "affected sources=1/1, replaced (2 rows)") {
		t.Fatalf("fallback kinds note = %q", note)
	}
	if countMentionRelations(t, fx.idx, "api_contract", contractID) != 1 {
		t.Fatalf("api_table-упоминание не резолвлено в новый контракт")
	}
	if countMentionRelations(t, fx.idx, "dfm_form", formID) != 1 {
		t.Fatalf("method-упоминание не резолвлено фолбэком в форму")
	}
}

// TestSpecMentions_PreciseRules (задача 4.2): precise отбирает источник при
// появлении лучшей копии (правило 3) и не трогает при появлении худшей /
// исключённой ярусами копии; источник с двумя упоминаниями отбирается
// точечно (правило 1).
func TestSpecMentions_PreciseRules(t *testing.T) {
	fx := newStageFixture(t)
	productID, branchID := fx.product("fa-a")
	prev := fx.prevRun()
	fileA, capA := fx.specFile(prev, productID, branchID, "/repo/a/spec.md")
	fx.mention(fileA, capA, "T_Shared", "table", 3)     // резолвится
	fx.mention(fileA, capA, "T_Unresolved", "table", 4) // пока нет
	fileB, capB := fx.specFile(prev, productID, branchID, "/repo/b/spec.md")
	fx.mention(fileB, capB, "T_Shared", "table", 3) // только разрешённое имя
	otherProductID, otherBranchID := fx.product("fa-other")
	otherFile := fx.insertFile(prev, otherProductID, otherBranchID, "/repo/fa-other/t.sql", "sql")
	tSharedOther := fx.table(otherFile, "T_Shared")
	fx.runFull()
	xminSharedA := fx.xmin(capA, "sql_table", tSharedOther)
	xminSharedB := fx.xmin(capB, "sql_table", tSharedOther)

	// Прогон 2: в своей ветке появляется T_Shared (лучшая копия: тот же
	// not_generated, но branch_match/product_match выше) и T_Unresolved.
	fx.newRun()
	ownFile := fx.insertFile(fx.runID, productID, branchID, "/repo/fa-a/t.sql", "sql")
	tSharedOwn := fx.table(ownFile, "T_Shared")
	tUnresolved := fx.table(ownFile, "T_Unresolved")
	counting := &countingResolver{DB: fx.idx.db}
	fx.idx.specLookups = counting
	note := fx.run()
	if !strings.Contains(note, "affected sources=2/2, replaced (3 rows)") {
		t.Fatalf("precise note = %q", note)
	}
	if countMentionRelations(t, fx.idx, "sql_table", tSharedOwn) != 2 {
		t.Fatalf("лучшая копия не стала целью: refs to own copy = %d, want 2 (A и B)", countMentionRelations(t, fx.idx, "sql_table", tSharedOwn))
	}
	if countMentionRelations(t, fx.idx, "sql_table", tSharedOther) != 0 {
		t.Fatalf("старая цель осталась: refs to other copy = %d, want 0", countMentionRelations(t, fx.idx, "sql_table", tSharedOther))
	}
	if countMentionRelations(t, fx.idx, "sql_table", tUnresolved) != 1 {
		t.Fatalf("неразрешённое упоминание не резолвилось (правило 1)")
	}
	_ = xminSharedA
	_ = xminSharedB

	// Прогон 3: в чужом продукте появляется ещё одна копия T_Shared — не
	// лучше текущих целей (branch/product match проигрывает) → источники не
	// отобраны, lookup'ов нет, рёбра не тронуты.
	fx.newRun()
	xminA2 := fx.xmin(capB, "sql_table", tSharedOwn)
	thirdFile := fx.insertFile(fx.runID, otherProductID, otherBranchID, "/repo/fa-other/t2.sql", "sql")
	tSharedThird := fx.table(thirdFile, "T_Shared")
	counting.calls = 0
	note = fx.run()
	if !strings.Contains(note, "affected sources=0, untouched (3 rows)") {
		t.Fatalf("worse copy note = %q", note)
	}
	if counting.calls != 0 {
		t.Fatalf("худшая копия вызвала %d lookup'ов, want 0", counting.calls)
	}
	if countMentionRelations(t, fx.idx, "sql_table", tSharedThird) != 0 {
		t.Fatalf("худшая копия стала целью")
	}
	if got := fx.xmin(capB, "sql_table", tSharedOwn); got != xminA2 {
		t.Fatalf("рёбра перевставлены без изменения результата: xmin %d -> %d", xminA2, got)
	}
}

// countingResolver — seam-обёртка над *store.DB, считающая вызовы lookup'ов.
type countingResolver struct {
	*store.DB
	calls int
}

func (c *countingResolver) FindLatestSQLProcedureIDsByNames(ctx context.Context, names []string, scope store.LookupScope) (map[string]int64, error) {
	c.calls++
	return c.DB.FindLatestSQLProcedureIDsByNames(ctx, names, scope)
}

func (c *countingResolver) FindLatestSQLTableIDsByNames(ctx context.Context, names []string, scope store.LookupScope) (map[string]int64, error) {
	c.calls++
	return c.DB.FindLatestSQLTableIDsByNames(ctx, names, scope)
}

func (c *countingResolver) FindDFMFormIDsByNames(ctx context.Context, names []string, scope store.LookupScope) (map[string]int64, error) {
	c.calls++
	return c.DB.FindDFMFormIDsByNames(ctx, names, scope)
}

func (c *countingResolver) FindSMFInstrumentIDsByNames(ctx context.Context, names []string, scope store.LookupScope) (map[string]int64, error) {
	c.calls++
	return c.DB.FindSMFInstrumentIDsByNames(ctx, names, scope)
}

func (c *countingResolver) FindPASMethodIDsByNames(ctx context.Context, names []string, scope store.LookupScope) (map[string]int64, error) {
	c.calls++
	return c.DB.FindPASMethodIDsByNames(ctx, names, scope)
}

func (c *countingResolver) FindAPIContractIDsByNames(ctx context.Context, names []string, scope store.LookupScope) (map[string]int64, error) {
	c.calls++
	return c.DB.FindAPIContractIDsByNames(ctx, names, scope)
}

func (c *countingResolver) FindReportFormIDsByNames(ctx context.Context, names []string, scope store.LookupScope) (map[string]int64, error) {
	c.calls++
	return c.DB.FindReportFormIDsByNames(ctx, names, scope)
}

func (c *countingResolver) FindAPIContractIDsByTableNames(ctx context.Context, names []string) (map[string][]int64, error) {
	c.calls++
	return c.DB.FindAPIContractIDsByTableNames(ctx, names)
}

// failingResolver — seam-заглушка: ошибка на выбранном lookup'е, остальные
// делегируются *store.DB.
type failingResolver struct {
	*store.DB
	failKind string
}

func (f *failingResolver) fail(kind string) error {
	if kind == f.failKind {
		return errors.New("injected lookup failure: " + kind)
	}
	return nil
}

func (f *failingResolver) FindLatestSQLProcedureIDsByNames(ctx context.Context, names []string, scope store.LookupScope) (map[string]int64, error) {
	if err := f.fail("procedures"); err != nil {
		return nil, err
	}
	return f.DB.FindLatestSQLProcedureIDsByNames(ctx, names, scope)
}

func (f *failingResolver) FindLatestSQLTableIDsByNames(ctx context.Context, names []string, scope store.LookupScope) (map[string]int64, error) {
	if err := f.fail("tables"); err != nil {
		return nil, err
	}
	return f.DB.FindLatestSQLTableIDsByNames(ctx, names, scope)
}

func (f *failingResolver) FindDFMFormIDsByNames(ctx context.Context, names []string, scope store.LookupScope) (map[string]int64, error) {
	if err := f.fail("forms"); err != nil {
		return nil, err
	}
	return f.DB.FindDFMFormIDsByNames(ctx, names, scope)
}

func (f *failingResolver) FindSMFInstrumentIDsByNames(ctx context.Context, names []string, scope store.LookupScope) (map[string]int64, error) {
	if err := f.fail("smf"); err != nil {
		return nil, err
	}
	return f.DB.FindSMFInstrumentIDsByNames(ctx, names, scope)
}

func (f *failingResolver) FindPASMethodIDsByNames(ctx context.Context, names []string, scope store.LookupScope) (map[string]int64, error) {
	if err := f.fail("methods"); err != nil {
		return nil, err
	}
	return f.DB.FindPASMethodIDsByNames(ctx, names, scope)
}

func (f *failingResolver) FindAPIContractIDsByNames(ctx context.Context, names []string, scope store.LookupScope) (map[string]int64, error) {
	if err := f.fail("api/event"); err != nil {
		return nil, err
	}
	return f.DB.FindAPIContractIDsByNames(ctx, names, scope)
}

func (f *failingResolver) FindReportFormIDsByNames(ctx context.Context, names []string, scope store.LookupScope) (map[string]int64, error) {
	if err := f.fail("reports"); err != nil {
		return nil, err
	}
	return f.DB.FindReportFormIDsByNames(ctx, names, scope)
}

func (f *failingResolver) FindAPIContractIDsByTableNames(ctx context.Context, names []string) (map[string][]int64, error) {
	if err := f.fail("api tables"); err != nil {
		return nil, err
	}
	return f.DB.FindAPIContractIDsByTableNames(ctx, names)
}
