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

// relationXmin возвращает xmin ребра references_code к цели: INSERT новой
// версии строки всегда пишет новый xid, поэтому неизменный xmin доказывает,
// что DELETE + INSERT не выполнялись.
func relationXmin(t *testing.T, idx *Indexer, targetType string, targetID int64) int64 {
	t.Helper()
	var xmin int64
	if err := idx.db.QueryRow(
		`SELECT xmin::text::bigint FROM relations
		 WHERE relation_type = 'references_code' AND target_type = $1 AND target_id = $2`,
		targetType, targetID,
	).Scan(&xmin); err != nil {
		t.Fatalf("xmin %s/%d: %v", targetType, targetID, err)
	}
	return xmin
}

// TestSpecReferenceReinsert_Idempotent — сценарии «Прогон без изменений не
// перевставляет рёбра», «Изменение спеки вызывает полную замену», «Прерванная
// перевставка восстанавливается», «Спек не осталось — оставшиеся рёбра
// удаляются» (change reduce-incremental-update-dead-tuples). Постпроцессор
// вызывается изолированно, без общего update: остальные глобальные семейства
// рёбер перевставляются как прежде и критерием не являются.
//
// Change spec-mentions-incremental-resolve (задача 3.6): фикстура вызывает
// стадию без состояния прогона (idx.specMentions = nil) — стадия выполняет
// полный резолв S = ALL (design D1: «вне пайплайна — полный»), поэтому
// «висячий» source_id = 5 без строки spec_capabilities по-прежнему
// резолвится, а ожидания по рёбрам не изменились. Инкрементальный путь
// покрыт TestSpecMentions_* (indexer_spec_mentions_stage_integration_test.go).
func TestSpecReferenceReinsert_Idempotent(t *testing.T) {
	db := testutil.Open(t)
	idx := &Indexer{
		db:          db,
		config:      &config.Config{Indexer: config.IndexerConfig{BatchSize: 100}},
		errorLogger: log.New(io.Discard, "", 0),
		shared:      newIndexerSharedState(),
	}
	ctx := context.Background()
	fileID := insertMentionFile(t, idx)

	var p1, p2 int64
	if err := idx.db.QueryRow(`INSERT INTO sql_procedures (file_id, proc_name) VALUES ($1, 'ProcOne') RETURNING id`, fileID).Scan(&p1); err != nil {
		t.Fatalf("insert p1: %v", err)
	}
	if err := idx.db.QueryRow(`INSERT INTO sql_procedures (file_id, proc_name) VALUES ($1, 'ProcTwo') RETURNING id`, fileID).Scan(&p2); err != nil {
		t.Fatalf("insert p2: %v", err)
	}
	const capID = 5
	insertMention(t, idx, fileID, capID, "ProcOne", "procedure", 10)
	run := func() {
		t.Helper()
		idx.postProcessSpecCodeMentions(ctx, &statsCollector{})
	}

	// Первый вызов: ребро к p1.
	run()
	if countMentionRelations(t, idx, "sql_procedure", p1) != 1 {
		t.Fatal("expected one references_code edge to p1 after first run")
	}
	xmin1 := relationXmin(t, idx, "sql_procedure", p1)

	// (a) повторный вызов без изменений: множество не перевставлялось.
	run()
	if countMentionRelations(t, idx, "sql_procedure", p1) != 1 {
		t.Fatal("edge to p1 lost after unchanged run")
	}
	if got := relationXmin(t, idx, "sql_procedure", p1); got != xmin1 {
		t.Fatalf("unchanged run re-inserted the edge: xmin %d -> %d", xmin1, got)
	}

	// (c) прерванная перевставка: ребро удалено, производное множество
	// отличается по счётчику — полная замена восстанавливает ребро.
	if _, err := idx.db.Exec(`DELETE FROM relations WHERE relation_type = 'references_code'`); err != nil {
		t.Fatalf("delete edges: %v", err)
	}
	run()
	if countMentionRelations(t, idx, "sql_procedure", p1) != 1 {
		t.Fatal("edge to p1 not restored after interrupted reinsert")
	}

	// (b) изменившийся spec-файл: новое упоминание → полная замена, оба
	// ребра присутствуют, старое ребро перевставлено (новой транзакцией).
	xminBefore := relationXmin(t, idx, "sql_procedure", p1)
	insertMention(t, idx, fileID, capID, "ProcTwo", "procedure", 20)
	run()
	if countMentionRelations(t, idx, "sql_procedure", p1) != 1 || countMentionRelations(t, idx, "sql_procedure", p2) != 1 {
		t.Fatal("expected edges to p1 and p2 after spec change")
	}
	if got := relationXmin(t, idx, "sql_procedure", p1); got == xminBefore {
		t.Fatal("spec change must re-insert the whole set (xmin unchanged)")
	}

	// (d) спек не осталось: пустые mentions → оставшиеся рёбра удалены без
	// вставки.
	if _, err := idx.db.Exec(`DELETE FROM spec_code_mentions`); err != nil {
		t.Fatalf("delete mentions: %v", err)
	}
	run()
	if n, _ := db.CountSpecReferenceRelations(ctx); n != 0 {
		t.Fatalf("references_code edges must be removed when no specs left, got %d", n)
	}
	if countMentionRelations(t, idx, "sql_procedure", p1) != 0 || countMentionRelations(t, idx, "sql_procedure", p2) != 0 {
		t.Fatal("edges to p1/p2 must be absent")
	}
	// Повторный вызов на пустом состоянии — тоже без изменений.
	run()
	if n, _ := db.CountSpecReferenceRelations(ctx); n != 0 {
		t.Fatalf("empty state must stay empty, got %d", n)
	}
}

// TestSpecReferencePredicate_SharedByDeleteCountStream — общий предикат:
// count и stream выбирают ровно те строки, которые удаляет
// DeleteSpecReferenceRelations (критерий — по предикату, а не по всей
// таблице relations).
func TestSpecReferencePredicate_SharedByDeleteCountStream(t *testing.T) {
	db := testutil.Open(t)
	ctx := context.Background()
	seed := []string{
		`INSERT INTO relations (source_type, source_id, target_type, target_id, relation_type, line_number) VALUES ('spec_capability', 1, 'sql_procedure', 10, 'references_code', 3)`,
		`INSERT INTO relations (source_type, source_id, target_type, target_id, relation_type, line_number) VALUES ('spec_usecase', 2, 'api_contract', 20, 'references_code', 4)`,
		// Вне предиката: другой relation_type и не-spec источник.
		`INSERT INTO relations (source_type, source_id, target_type, target_id, relation_type, line_number) VALUES ('spec_capability', 1, 'spec_capability', 2, 'depends_on_capability', 0)`,
		`INSERT INTO relations (source_type, source_id, target_type, target_id, relation_type, line_number) VALUES ('query_fragment', 3, 'sql_table', 30, 'references_table', 5)`,
	}
	for _, q := range seed {
		if _, err := db.Exec(q); err != nil {
			t.Fatalf("seed: %v", err)
		}
	}
	n, err := db.CountSpecReferenceRelations(ctx)
	if err != nil || n != 2 {
		t.Fatalf("count = %d, %v; want 2", n, err)
	}
	var streamed []store.SpecReferenceRelationRow
	if err := db.StreamSpecReferenceRelations(ctx, func(r store.SpecReferenceRelationRow) error {
		streamed = append(streamed, r)
		return nil
	}); err != nil {
		t.Fatalf("stream: %v", err)
	}
	if len(streamed) != 2 {
		t.Fatalf("streamed = %+v, want 2 rows", streamed)
	}
	for _, r := range streamed {
		if r.SourceType != "spec_capability" && r.SourceType != "spec_usecase" {
			t.Fatalf("streamed row outside predicate: %+v", r)
		}
	}
	if err := db.DeleteSpecReferenceRelations(ctx); err != nil {
		t.Fatalf("delete: %v", err)
	}
	if n, _ := db.CountSpecReferenceRelations(ctx); n != 0 {
		t.Fatalf("count after delete = %d, want 0", n)
	}
	var rest int
	if err := db.QueryRow(`SELECT count(*) FROM relations`).Scan(&rest); err != nil || rest != 2 {
		t.Fatalf("rows outside predicate = %d, %v; want 2 untouched", rest, err)
	}
}
