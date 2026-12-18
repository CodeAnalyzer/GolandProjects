//go:build integration

package store_test

import (
	"context"
	"sort"
	"testing"

	"github.com/codebase/internal/store"
)

// TestDeleteUnresolvedRelationTargets_ReturnsSpecReferenceSources (change
// spec-mentions-incremental-resolve, задача 2.4): вариант с RETURNING
// возвращает источники только удалённых рёбер references_code; счётчики
// по target_type идентичны DeleteUnresolvedRelationTargets; прочие
// relation_type в источники не попадают.
func TestDeleteUnresolvedRelationTargets_ReturnsSpecReferenceSources(t *testing.T) {
	f := openReconcileFixture(t)
	ctx := context.Background()

	removedFile := f.fileID(t, "/src/removed.sql")
	removedForm := f.reportFormID(t, removedFile, "Gone")
	liveFile := f.fileID(t, "/src/live.sql")
	liveProc := f.procedureID(t, liveFile, "Live")
	f.relation(t, "spec_requirement", 9, "report_form", removedForm, "references_code", 8)
	f.relation(t, "spec_capability", 5, "report_form", removedForm, "references_code", 7)
	f.relation(t, "sql_procedure", liveProc, "report_form", removedForm, "references_table", 9)

	counts, refs, err := f.db.DeleteUnresolvedRelationTargetsReturning(ctx, []int64{removedFile})
	if err != nil {
		t.Fatalf("DeleteUnresolvedRelationTargetsReturning: %v", err)
	}
	if counts["report_form"] != 3 {
		t.Fatalf("counts = %#v, want report_form=3 (как у DeleteUnresolvedRelationTargets)", counts)
	}
	sort.Slice(refs, func(i, j int) bool { return refs[i].ID < refs[j].ID })
	if len(refs) != 2 || refs[0] != (store.SpecSourceRef{Type: "spec_capability", ID: 5}) || refs[1] != (store.SpecSourceRef{Type: "spec_requirement", ID: 9}) {
		t.Fatalf("refs = %v, want sources of the two references_code edges only", refs)
	}

	// Счётчики совпадают с обычным вариантом на той же форме.
	g := openReconcileFixture(t)
	file2 := g.fileID(t, "/src/removed.sql")
	form2 := g.reportFormID(t, file2, "Gone")
	g.relation(t, "spec_capability", 1, "report_form", form2, "references_code", 1)
	g.relation(t, "spec_capability", 1, "report_form", form2, "references_code", 2)
	plain, err := g.db.DeleteUnresolvedRelationTargets(ctx, []int64{file2})
	if err != nil || plain["report_form"] != 2 {
		t.Fatalf("plain variant = %v, %v; want report_form=2", plain, err)
	}
}
