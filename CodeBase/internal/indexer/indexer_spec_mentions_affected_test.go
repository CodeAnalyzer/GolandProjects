package indexer

import (
	"testing"

	"github.com/codebase/internal/model"
	"github.com/codebase/internal/store"
)

func src(t string, id int64) store.SpecSourceRef { return store.SpecSourceRef{Type: t, ID: id} }

// TestAssembleSpecMentionAffected (change spec-mentions-incremental-resolve,
// задача 3.1): чистая сборка пересчитываемого множества — ALL при
// застрявшем прогоне / смене default / отсутствии состояния, иначе
// S₁ ∪ S₃ с дедупликацией.
func TestAssembleSpecMentionAffected(t *testing.T) {
	// No-op: пустые входы → пустое множество, не ALL.
	plan := assembleSpecMentionAffected(specMentionAffectedInput{HasRunState: true})
	if plan.Full || plan.Sources.Len() != 0 {
		t.Fatalf("no-op: full=%v len=%d, want incremental empty", plan.Full, plan.Sources.Len())
	}

	// Правка spec-файла: источники файла → S₁.
	plan = assembleSpecMentionAffected(specMentionAffectedInput{
		HasRunState: true, S1Files: 1,
		S1Sources: []store.SpecSourceRef{src("spec_capability", 10), src("spec_requirement", 11)},
	})
	if plan.Full || plan.Sources.Len() != 2 || !plan.Sources.Has(src("spec_requirement", 11)) {
		t.Fatalf("spec change: full=%v sources=%v, want {cap 10, req 11}", plan.Full, plan.Sources.Refs())
	}
	if plan.Counters.NewInS1 != 2 {
		t.Fatalf("NewInS1 = %d, want 2", plan.Counters.NewInS1)
	}

	// Реатрибуция spec-файла: его источники входят как S₁ (тот же вход).
	plan = assembleSpecMentionAffected(specMentionAffectedInput{
		HasRunState: true, S1Files: 1, S1Sources: []store.SpecSourceRef{src("spec_capability", 20)},
		SimpleSources: []store.SpecSourceRef{src("spec_capability", 20), src("spec_capability", 21)},
	})
	if !plan.Sources.Has(src("spec_capability", 20)) || !plan.Sources.Has(src("spec_capability", 21)) {
		t.Fatalf("reattribution: sources = %v, want cap 20 and 21", plan.Sources.Refs())
	}
	if plan.Counters.NewInS1 != 0 || plan.Counters.NewInSimple != 2 {
		t.Fatalf("dedup counters: %+v, want simple added 2, s1 added 0", plan.Counters)
	}

	// Затронутое имя: источники с упоминанием (simple/precise) + правило 4.
	plan = assembleSpecMentionAffected(specMentionAffectedInput{
		HasRunState: true, TouchedNames: 3,
		SimpleSources:      []store.SpecSourceRef{src("spec_scenario", 30)},
		PreciseSources:     []store.SpecSourceRef{src("spec_requirement", 31)},
		DeletedEdgeSources: []store.SpecSourceRef{src("spec_capability", 32)},
	})
	if plan.Sources.Len() != 3 || plan.Counters.TouchedNames != 3 {
		t.Fatalf("touched names: sources=%v counters=%+v", plan.Sources.Refs(), plan.Counters)
	}

	// Застрявший прогон → ALL независимо от состава файлов.
	plan = assembleSpecMentionAffected(specMentionAffectedInput{
		HasRunState: true, StuckPendingRunID: 186,
		SimpleSources: []store.SpecSourceRef{src("spec_capability", 40)},
	})
	if !plan.Full || plan.FullReason != "pending run #186" || plan.Sources.Len() != 0 {
		t.Fatalf("stuck run: full=%v reason=%q, want ALL pending run #186", plan.Full, plan.FullReason)
	}

	// Смена default-ветки → ALL.
	plan = assembleSpecMentionAffected(specMentionAffectedInput{HasRunState: true, DefaultBranchChanged: true, S1Sources: []store.SpecSourceRef{src("spec_capability", 50)}})
	if !plan.Full || plan.FullReason != "default branch changed" {
		t.Fatalf("default change: full=%v reason=%q", plan.Full, plan.FullReason)
	}

	// Вне пайплайна (нет состояния) → ALL.
	plan = assembleSpecMentionAffected(specMentionAffectedInput{})
	if !plan.Full || plan.FullReason != "no run state" {
		t.Fatalf("no state: full=%v reason=%q", plan.Full, plan.FullReason)
	}
}

// TestAssembleSpecMentionAffected_ForceFull (ревью S1/M2): init/полная
// пересборка и неполное состояние (ошибка сбора имён старых поколений) —
// ALL с причиной, независимо от файлов; источники вне семейства в S не входят.
func TestAssembleSpecMentionAffected_ForceFull(t *testing.T) {
	plan := assembleSpecMentionAffected(specMentionAffectedInput{
		HasRunState: true, ForceFull: true, ForceFullReason: "init",
		S1Sources: []store.SpecSourceRef{src("spec_capability", 1)},
	})
	if !plan.Full || plan.FullReason != "init" || plan.Sources.Len() != 0 {
		t.Fatalf("init: full=%v reason=%q len=%d, want ALL init empty", plan.Full, plan.FullReason, plan.Sources.Len())
	}
	plan = assembleSpecMentionAffected(specMentionAffectedInput{
		HasRunState: true, ForceFull: true, ForceFullReason: "old generation names unavailable",
		StuckPendingRunID: 0,
	})
	if !plan.Full || plan.FullReason != "old generation names unavailable" {
		t.Fatalf("incomplete state: full=%v reason=%q", plan.Full, plan.FullReason)
	}

	// Граница семейства (ревью M1): spec_change-источник и сирота (id 0) из S₃
	// отфильтрованы, четвёрка spec-типов остаётся.
	plan = assembleSpecMentionAffected(specMentionAffectedInput{
		HasRunState: true,
		SimpleSources: []store.SpecSourceRef{
			src("spec_change", 5), src("spec_capability", 0), src("spec_requirement", 7),
		},
		PreciseSources:     []store.SpecSourceRef{src("spec_scenario", 9), src("sql_procedure", 11)},
		DeletedEdgeSources: []store.SpecSourceRef{src("spec_usecase", 13)},
	})
	if plan.Sources.Len() != 3 || !plan.Sources.Has(src("spec_requirement", 7)) ||
		!plan.Sources.Has(src("spec_scenario", 9)) || !plan.Sources.Has(src("spec_usecase", 13)) {
		t.Fatalf("family filter: sources = %v, want req 7, scenario 9, usecase 13 only", plan.Sources.Refs())
	}
}

// TestBuildSpecMentionRelations_FamilyBoundary (ревью M1/N2): сироты
// (source_id = 0) и источники вне четырёх spec-типов ребер не дают ни в
// полном, ни в инкрементальном пути — граница семейства совпадает с
// предикатом полного пути.
func TestBuildSpecMentionRelations_FamilyBoundary(t *testing.T) {
	mentions := []*model.SpecCodeMention{
		{SourceType: "spec_capability", SourceID: 10, MentionName: "P1", MentionKind: "procedure"},
		{SourceType: "spec_capability", SourceID: 0, MentionName: "P1", MentionKind: "procedure"},
		{SourceType: "spec_change", SourceID: 11, MentionName: "P1", MentionKind: "unknown"},
	}
	lookups := map[specMentionScope]*specMentionLookup{
		{}: {Procedures: map[string]int64{"p1": 100}, UnknownProcs: map[string]int64{"p1": 100}},
	}
	relations := buildSpecMentionRelations(mentions, lookups)
	if len(relations) != 1 || relations[0].SourceID != 10 || relations[0].TargetID != 100 {
		t.Fatalf("relations = %+v, want exactly one edge spec_capability/10 → 100", relations)
	}
}

// TestSpecMentionsRunChangedNothing (change spec-mentions-incremental-resolve,
// D8): предикат «отменённый прогон не изменил БД» — нули счётчиков файлов и
// отсутствие побочных эффектов состояния прогона; любое сомнение — false.
func TestSpecMentionsRunChangedNothing(t *testing.T) {
	idx := &Indexer{}
	cases := []struct {
		name  string
		stats model.ScanStats
		state *specMentionsRunState
		want  bool
	}{
		{"no state, zero stats", model.ScanStats{}, nil, true},
		{"files indexed", model.ScanStats{FilesIndexed: 1}, nil, false},
		{"file saved, worker not finished", model.ScanStats{FilesUpdated: 1}, nil, false},
		{"file added", model.ScanStats{FilesAdded: 3}, nil, false},
		{"files deleted", model.ScanStats{FilesDeleted: 2}, nil, false},
		{"clean state", model.ScanStats{}, &specMentionsRunState{RunID: 7}, true},
		{"reattributed spec file", model.ScanStats{}, &specMentionsRunState{ReattributedSpecFiles: []int64{1}}, false},
		{"reattributed code file", model.ScanStats{}, &specMentionsRunState{ReattributedCodeFiles: []int64{1}}, false},
		{"safety-net touched generations", model.ScanStats{}, &specMentionsRunState{OldGenerationIDs: []int64{1}}, false},
		{"reconcile deleted edges", model.ScanStats{}, &specMentionsRunState{DeletedEdgeSources: []store.SpecSourceRef{{Type: "spec_capability", ID: 1}}}, false},
		{"default branch changed", model.ScanStats{}, &specMentionsRunState{DefaultBranchChanged: true}, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			idx.specMentions = tc.state
			if got := idx.specMentionsRunChangedNothing(&tc.stats); got != tc.want {
				t.Fatalf("specMentionsRunChangedNothing = %v, want %v", got, tc.want)
			}
		})
	}
}
