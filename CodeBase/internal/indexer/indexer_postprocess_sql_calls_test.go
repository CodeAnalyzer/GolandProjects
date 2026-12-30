package indexer

import (
	"fmt"
	"reflect"
	"strings"
	"testing"

	"github.com/codebase/internal/model"
)

// Тесты SQL-calls на компактной проекции накопителя (change
// indexer-memory-footprint, design D3): ожидаемые результаты те же, что на
// полных model.SQLProcedure, — проекция меняет хранение, не резолв.

func TestCollectUniqueSQLCallCalleeNames(t *testing.T) {
	pending := []*PendingSQLCallFile{
		{
			Calls: []pendingCallRef{
				{Callee: " ProcA "},
				{Callee: "proca"},
				{Callee: "ProcB"},
				{Callee: ""},
			},
		},
		nil,
	}

	got := collectUniqueSQLCallCalleeNames(pending)
	want := []string{"ProcA", "ProcB"}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("callee names = %#v, want %#v", got, want)
	}
}

func TestBuildSQLProcedureCallRelationsWithTargetIDs(t *testing.T) {
	pending := []*PendingSQLCallFile{
		nil,
		{
			Procs: []pendingProcRef{
				{Name: "CallerA", ID: 101, LineStart: 1, LineEnd: 20},
				{Name: "CallerB", ID: 102, LineStart: 21, LineEnd: 40},
			},
			Calls: []pendingCallRef{
				{Caller: "CallerA", Callee: "TargetA", LineNumber: 10},
				{Caller: "CallerA", Callee: "targeta", LineNumber: 10},
				{Caller: "CallerB", Callee: "TargetB", LineNumber: 30},
				{Caller: "CallerB", Callee: "Missing", LineNumber: 31},
				{Caller: "", Callee: "NoSource", LineNumber: 100},
			},
		},
	}
	targetIDs := map[string]int64{
		"targeta": 201,
		"targetb": 202,
	}
	progress := 0

	relations := buildSQLProcedureCallRelationsWithTargetIDs(pending, targetIDs, func(count int) {
		progress += count
	})

	if progress != 2 {
		t.Fatalf("progress = %d, want 2", progress)
	}
	if len(relations) != 2 {
		t.Fatalf("relations count = %d, want 2: %+v", len(relations), relations)
	}
	if relations[0].SourceType != "sql_procedure" || relations[0].SourceID != 101 || relations[0].TargetType != "sql_procedure" || relations[0].TargetID != 201 || relations[0].RelationType != "calls_procedure" || relations[0].LineNumber != 10 {
		t.Fatalf("unexpected first relation: %+v", relations[0])
	}
	if relations[1].SourceID != 102 || relations[1].TargetID != 202 || relations[1].LineNumber != 30 {
		t.Fatalf("unexpected second relation: %+v", relations[1])
	}
}

func TestBuildSQLProcedureCallRelationsParallelDedups(t *testing.T) {
	pending := []*PendingSQLCallFile{
		{
			Procs: []pendingProcRef{{Name: "CallerA", ID: 101, LineStart: 1, LineEnd: 20}},
			Calls: []pendingCallRef{{Caller: "CallerA", Callee: "TargetA", LineNumber: 10}},
		},
		{
			Procs: []pendingProcRef{{Name: "CallerA", ID: 101, LineStart: 1, LineEnd: 20}},
			Calls: []pendingCallRef{{Caller: "CallerA", Callee: "TargetA", LineNumber: 10}},
		},
	}

	relations := buildSQLProcedureCallRelationsParallel(pending, map[string]int64{"targeta": 201}, 4, nil)
	if len(relations) != 1 {
		t.Fatalf("relations count = %d, want 1", len(relations))
	}
}

func TestRelationDedupKey(t *testing.T) {
	relation := &model.Relation{SourceType: "a", SourceID: 1, TargetType: "b", TargetID: 2, RelationType: "rel", LineNumber: 3}
	if got := relationDedupKey(relation); got != "a|1|b|2|rel|3" {
		t.Fatalf("dedup key = %q", got)
	}
}

// TestAddPendingSQLCalls_Projection — регистрация строит проекцию: имя через
// интерн (копия вне буфера-источника), id из карты по ключу lower(trim(name)),
// границы строк и вызовы сохранены, nil-элементы пропущены. Description и
// Params в накопителе нет по типу — удержание исключено компилятором.
func TestAddPendingSQLCalls_Projection(t *testing.T) {
	idx := &Indexer{shared: newIndexerSharedState()}
	source := strings.Repeat("z", 64) + " CallerA " + strings.Repeat("z", 64)
	procName := source[64 : 64+len(" CallerA ")]
	procedures := []*model.SQLProcedure{
		nil,
		{ProcName: procName, LineStart: 1, LineEnd: 20, Description: "описание ≤ 8 КБ", Params: []model.SQLParam{{Name: "@p"}}},
		{ProcName: "NoID", LineStart: 21, LineEnd: 40},
	}
	procedureIDs := map[string]int64{"callera": 101}
	calls := []*model.SQLProcedureCall{
		nil,
		{CallerName: procName, CalleeName: "TargetA", LineNumber: 10},
	}
	idx.addPendingSQLCalls(7, "a.sql", procedures, procedureIDs, calls)
	idx.addPendingSQLCalls(8, "b.sql", procedures, procedureIDs, nil) // без вызовов — не регистрируется

	pending := idx.snapshotPendingSQLCalls()
	if len(pending) != 1 {
		t.Fatalf("pending files = %d, want 1", len(pending))
	}
	got := pending[0]
	if got.FileID != 7 || got.FilePath != "a.sql" {
		t.Fatalf("file identity changed: %+v", got)
	}
	if len(got.Procs) != 2 || got.Procs[0].Name != " CallerA " || got.Procs[0].ID != 101 || got.Procs[0].LineStart != 1 || got.Procs[0].LineEnd != 20 {
		t.Fatalf("projection of first proc = %+v", got.Procs)
	}
	if got.Procs[1].ID != 0 {
		t.Fatalf("proc without map entry must keep zero id: %+v", got.Procs[1])
	}
	if len(got.Calls) != 1 || got.Calls[0].Caller != " CallerA " || got.Calls[0].Callee != "TargetA" || got.Calls[0].LineNumber != 10 {
		t.Fatalf("projection of calls = %+v", got.Calls)
	}
	srcStart := dataAddr(source)
	srcEnd := srcStart + uintptr(len(source))
	for name, s := range map[string]string{"proc": got.Procs[0].Name, "caller": got.Calls[0].Caller} {
		if p := dataAddr(s); p >= srcStart && p < srcEnd {
			t.Fatalf("%s name still points into the parser-owned buffer", name)
		}
	}
	if dataAddr(got.Procs[0].Name) != dataAddr(got.Calls[0].Caller) {
		t.Fatal("same name in proc and call must share one interned instance")
	}
}

// TestSQLCallsProjection_EquivalentToFullProcedures — файл с двумя процедурами
// и вызовом вне диапазонов (межпроцедурный, CallerName пуст): резолв по проекции
// совпадает с прежним правилом на полных model.SQLProcedure (findProcedureForLine
// + карта имён); вызов вне диапазонов не даёт relation. Ожидание зафиксировано:
// A→B@10, A→A@15 (по диапазону), B→A@5 (по имени без регистра).
func TestSQLCallsProjection_EquivalentToFullProcedures(t *testing.T) {
	procs := []*model.SQLProcedure{
		{ProcName: "ProcA", LineStart: 1, LineEnd: 20, Description: "d"},
		{ProcName: "ProcB", LineStart: 21, LineEnd: 40},
	}
	ids := map[string]int64{"proca": 101, "procb": 102}
	calls := []*model.SQLProcedureCall{
		{CallerName: "ProcA", CalleeName: "ProcB", LineNumber: 10},
		{CallerName: "", CalleeName: "ProcA", LineNumber: 15},
		{CallerName: "", CalleeName: "ProcB", LineNumber: 50},
		{CallerName: "procb", CalleeName: "ProcA", LineNumber: 5},
	}
	targetIDs := map[string]int64{"proca": 201, "procb": 202}

	// Прежнее правило — на полных структурах.
	var want []*model.Relation
	seen := map[string]struct{}{}
	for _, call := range calls {
		src := findProcedureForLine(procs, call.LineNumber, call.CallerName)
		if src == nil {
			continue
		}
		srcID := ids[strings.ToLower(strings.TrimSpace(src.ProcName))]
		tgtID := targetIDs[strings.ToLower(strings.TrimSpace(call.CalleeName))]
		if srcID == 0 || tgtID == 0 {
			continue
		}
		key := fmt.Sprintf("sql_procedure|%d|sql_procedure|%d|calls_procedure|%d", srcID, tgtID, call.LineNumber)
		if _, dup := seen[key]; dup {
			continue
		}
		seen[key] = struct{}{}
		want = append(want, &model.Relation{SourceType: "sql_procedure", SourceID: srcID, TargetType: "sql_procedure", TargetID: tgtID, RelationType: "calls_procedure", Confidence: "regex", LineNumber: call.LineNumber})
	}

	// Проекция — через накопитель.
	idx := &Indexer{shared: newIndexerSharedState()}
	idx.addPendingSQLCalls(1, "f.sql", procs, ids, calls)
	got := buildSQLProcedureCallRelationsWithTargetIDs(idx.snapshotPendingSQLCalls(), targetIDs, nil)
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("projection result differs from full-structure rule:\ngot  %+v\nwant %+v", got, want)
	}
	type edge struct{ src, tgt int64 }
	fixed := []edge{{101, 202}, {101, 201}, {102, 201}}
	if len(got) != len(fixed) {
		t.Fatalf("edges = %d, want %d: %+v", len(got), len(fixed), got)
	}
	for i, e := range fixed {
		if got[i].SourceID != e.src || got[i].TargetID != e.tgt {
			t.Fatalf("edge %d = (%d→%d), want (%d→%d)", i, got[i].SourceID, got[i].TargetID, e.src, e.tgt)
		}
	}
}
