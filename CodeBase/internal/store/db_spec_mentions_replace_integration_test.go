//go:build integration

package store_test

import (
	"context"
	"strings"
	"testing"

	"github.com/codebase/internal/model"
	"github.com/codebase/internal/store"
	"github.com/codebase/internal/store/testutil"
	"github.com/lib/pq"
)

// TestLoadSpecCodeMentionsByFileIDs_AndScopedOrphans (change
// spec-mentions-incremental-resolve, задача 3.2): загружаются только
// упоминания заданных файлов; сироты source_id = 0 резолвятся в файлах
// прогона и не трогаются вне прогона.
func TestLoadSpecCodeMentionsByFileIDs_AndScopedOrphans(t *testing.T) {
	db := testutil.Open(t)
	ctx := context.Background()
	a := seedSpecFile(t, db, "/repo/a/spec.md", true, false, false)
	b := seedSpecFile(t, db, "/repo/b/spec.md", true, false, false)

	exec := func(q string, args ...interface{}) {
		t.Helper()
		if _, err := db.Exec(q, args...); err != nil {
			t.Fatalf("exec: %v", err)
		}
	}
	// Диапазон строк требования покрывает строку упоминания — сирота
	// резолвится по диапазону (первый критерий), без поиска по тексту.
	exec(`UPDATE spec_requirements SET line_start = 1, line_end = 10 WHERE file_id IN ($1, $2)`, a.fileID, b.fileID)
	// Упоминание с источником + сирота (требование найдётся по диапазону строк).
	exec(`INSERT INTO spec_code_mentions (file_id, source_type, source_id, mention_name, mention_kind, line_number) VALUES ($1, 'spec_capability', $2, 'ProcA', 'procedure', 1)`, a.fileID, a.capID)
	exec(`INSERT INTO spec_code_mentions (file_id, source_type, source_id, mention_name, mention_kind, line_number) VALUES ($1, 'spec_requirement', 0, 'ProcA_Orphan', 'procedure', 1)`, a.fileID)
	exec(`INSERT INTO spec_code_mentions (file_id, source_type, source_id, mention_name, mention_kind, line_number) VALUES ($1, 'spec_requirement', 0, 'ProcB_Orphan', 'procedure', 1)`, b.fileID)

	// Сироты файла прогона (A) чинятся, файл B вне прогона не трогается.
	if err := db.ResolveSpecMentionSourceIDsByFiles(ctx, []int64{a.fileID}); err != nil {
		t.Fatalf("ResolveSpecMentionSourceIDsByFiles: %v", err)
	}
	var orphanA, orphanB int64
	if err := db.QueryRow(`SELECT source_id FROM spec_code_mentions WHERE mention_name = 'ProcA_Orphan'`).Scan(&orphanA); err != nil {
		t.Fatalf("read orphan A: %v", err)
	}
	if err := db.QueryRow(`SELECT source_id FROM spec_code_mentions WHERE mention_name = 'ProcB_Orphan'`).Scan(&orphanB); err != nil {
		t.Fatalf("read orphan B: %v", err)
	}
	if orphanA != a.reqID {
		t.Fatalf("сирота файла прогона не резолвнут: source_id = %d, want %d", orphanA, a.reqID)
	}
	if orphanB != 0 {
		t.Fatalf("сирота вне прогона изменён: source_id = %d, want 0", orphanB)
	}

	loaded, err := db.LoadSpecCodeMentionsByFileIDs(ctx, []int64{a.fileID})
	if err != nil {
		t.Fatalf("LoadSpecCodeMentionsByFileIDs: %v", err)
	}
	if len(loaded) != 2 {
		t.Fatalf("loaded = %d, want 2 (только файл A)", len(loaded))
	}
	for _, m := range loaded {
		if m.FileID != a.fileID {
			t.Fatalf("загружано упоминание чужого файла: %+v", m)
		}
	}
	if m := findByMentionName(loaded, "ProcA_Orphan"); m == nil || m.SourceID != a.reqID {
		t.Fatalf("сирота после резолва не загружен с источником: %+v", loaded)
	}
	// Полный путь чинит и сироту B.
	if err := db.ResolveSpecMentionSourceIDs(ctx); err != nil {
		t.Fatalf("ResolveSpecMentionSourceIDs: %v", err)
	}
	if err := db.QueryRow(`SELECT source_id FROM spec_code_mentions WHERE mention_name = 'ProcB_Orphan'`).Scan(&orphanB); err != nil {
		t.Fatalf("read orphan B: %v", err)
	}
	if orphanB != b.reqID {
		t.Fatalf("полный резолв не починил сироту B: %d, want %d", orphanB, b.reqID)
	}
}

func findByMentionName(mentions []*model.SpecCodeMention, name string) *model.SpecCodeMention {
	for _, m := range mentions {
		if m.MentionName == name {
			return m
		}
	}
	return nil
}

// TestSpecReferenceRelationsBySources (задача 3.3): count/stream/delete по
// источникам затрагивают только их рёбра; план —
// idx_relations_source_type_relation; замена в одной транзакции откатывает
// сбой COPY целиком (прежние рёбра на месте).
func TestSpecReferenceRelationsBySources(t *testing.T) {
	db := testutil.Open(t)
	ctx := context.Background()
	for _, q := range []string{
		`INSERT INTO relations (source_type, source_id, target_type, target_id, relation_type, line_number) VALUES ('spec_capability', 1, 'sql_procedure', 10, 'references_code', 1)`,
		`INSERT INTO relations (source_type, source_id, target_type, target_id, relation_type, line_number) VALUES ('spec_capability', 1, 'sql_procedure', 11, 'references_code', 2)`,
		`INSERT INTO relations (source_type, source_id, target_type, target_id, relation_type, line_number) VALUES ('spec_requirement', 2, 'sql_table', 20, 'references_code', 3)`,
		`INSERT INTO relations (source_type, source_id, target_type, target_id, relation_type, line_number) VALUES ('spec_requirement', 3, 'sql_table', 20, 'references_code', 4)`,
		`INSERT INTO relations (source_type, source_id, target_type, target_id, relation_type, line_number) VALUES ('spec_capability', 1, 'spec_capability', 9, 'depends_on_capability', 0)`,
	} {
		if _, err := db.Exec(q); err != nil {
			t.Fatalf("seed: %v", err)
		}
	}
	sources := []store.SpecSourceRef{{Type: "spec_capability", ID: 1}, {Type: "spec_requirement", ID: 2}}

	if _, err := db.Exec(`SET enable_seqscan = off`); err != nil {
		t.Fatalf("SET enable_seqscan: %v", err)
	}
	defer func() { _, _ = db.Exec(`SET enable_seqscan = on`) }()
	plan := explainPlanParams(t, db, `SELECT count(*) FROM relations WHERE relation_type = 'references_code' AND source_type = $1 AND source_id = ANY($2)`, "spec_capability", pq.Array([]int64{1}))
	if !strings.Contains(plan, "idx_relations_source_type_relation") {
		t.Fatalf("план count по источникам не использует idx_relations_source_type_relation:\n%s", plan)
	}

	n, err := db.CountSpecReferenceRelationsBySources(ctx, sources)
	if err != nil || n != 3 {
		t.Fatalf("count by sources = %d, %v; want 3", n, err)
	}
	var streamed []store.SpecReferenceRelationRow
	if err := db.StreamSpecReferenceRelationsBySources(ctx, sources, func(r store.SpecReferenceRelationRow) error {
		streamed = append(streamed, r)
		return nil
	}); err != nil || len(streamed) != 3 {
		t.Fatalf("stream by sources = %d rows, %v; want 3", len(streamed), err)
	}

	// Замена: производное множество для источников {cap 1, req 2} — 2 ребра.
	derived := []*model.Relation{
		{SourceType: "spec_capability", SourceID: 1, TargetType: "sql_procedure", TargetID: 10, RelationType: "references_code", Confidence: "spec_mention", LineNumber: 1},
		{SourceType: "spec_requirement", SourceID: 2, TargetType: "sql_table", TargetID: 20, RelationType: "references_code", Confidence: "spec_mention", LineNumber: 3},
	}
	if err := db.ReplaceSpecReferenceRelationsBySources(ctx, sources, derived, 100); err != nil {
		t.Fatalf("ReplaceSpecReferenceRelationsBySources: %v", err)
	}
	var total, other int
	if err := db.QueryRow(`SELECT count(*) FILTER (WHERE relation_type = 'references_code'), count(*) FILTER (WHERE relation_type <> 'references_code' OR (source_type = 'spec_requirement' AND source_id = 3)) FROM relations`).Scan(&total, &other); err != nil {
		t.Fatalf("count: %v", err)
	}
	if total != 3 || other != 2 {
		t.Fatalf("после замены: references_code = %d (want 3: 2 заменённых + req 3), прочие = %d (want 2)", total, other)
	}
	var line int
	if err := db.QueryRow(`SELECT line_number FROM relations WHERE source_type = 'spec_capability' AND source_id = 1 AND target_id = 10`).Scan(&line); err != nil || line != 1 {
		t.Fatalf("заменённое ребро cap1→10: line = %d, %v", line, err)
	}
	if exists := db.QueryRow(`SELECT 1 FROM relations WHERE source_type = 'spec_capability' AND source_id = 1 AND target_id = 11`); exists.Scan(new(int)) == nil {
		t.Fatalf("старое ребро cap1→11 не удалено заменой")
	}

	// Сбой COPY в середине: инъекция CHECK-ограничения, отклоняющего
	// «плохой» тип связи во втором батче → rollback: прежние рёбра на месте.
	if _, err := db.Exec(`ALTER TABLE relations ADD CONSTRAINT test_reject_bogus CHECK (relation_type <> 'references_code_bogus') NOT VALID`); err != nil {
		t.Fatalf("add check: %v", err)
	}
	defer func() { _, _ = db.Exec(`ALTER TABLE relations DROP CONSTRAINT IF EXISTS test_reject_bogus`) }()
	bad := []*model.Relation{
		{SourceType: "spec_capability", SourceID: 1, TargetType: "sql_procedure", TargetID: 10, RelationType: "references_code", Confidence: "spec_mention", LineNumber: 1},
		{SourceType: "spec_capability", SourceID: 1, TargetType: "sql_procedure", TargetID: 99, RelationType: "references_code_bogus", Confidence: "spec_mention", LineNumber: 5},
	}
	if err := db.ReplaceSpecReferenceRelationsBySources(ctx, sources, bad, 1); err == nil {
		t.Fatalf("Replace с нарушающим CHECK ребром должен завершиться ошибкой")
	}
	if n, _ := db.CountSpecReferenceRelationsBySources(ctx, sources); n != 2 {
		t.Fatalf("после сбойной замены рёбра источников = %d, want 2 (rollback вернул прежние)", n)
	}
	if exists := db.QueryRow(`SELECT 1 FROM relations WHERE source_type = 'spec_requirement' AND source_id = 2 AND target_id = 20 AND line_number = 3`); exists.Scan(new(int)) != nil {
		t.Fatalf("rollback не вернул ребро req2→20")
	}
}
