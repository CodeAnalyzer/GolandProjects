//go:build integration

package store_test

import (
	"context"
	"testing"

	"github.com/codebase/internal/store/testutil"
)

// TestScanRuns_SpecMentionsPending (change spec-mentions-incremental-resolve,
// задача 1.2): новая запись прогона создаётся с pending = TRUE; непустой
// PendingSpecMentionsRuns (кроме текущего) — признак «застрявшего» прогона;
// ClearSpecMentionsPending снимает признак у всех записей и идемпотентен;
// MarkAllSpecMentionsPending помечает завершённые прогоны (смена default-ветки).
func TestScanRuns_SpecMentionsPending(t *testing.T) {
	db := testutil.Open(t)
	ctx := context.Background()

	insertRun := func(status string) int64 {
		t.Helper()
		var id int64
		if err := db.QueryRow(`INSERT INTO scan_runs (root_path, status) VALUES ('/r', $1) RETURNING id`, status).Scan(&id); err != nil {
			t.Fatalf("insert scan_run: %v", err)
		}
		return id
	}

	prev := insertRun("completed")
	current := insertRun("running")

	// Новая запись создаётся с TRUE.
	for _, id := range []int64{prev, current} {
		var pending bool
		if err := db.QueryRow(`SELECT spec_mentions_pending FROM scan_runs WHERE id = $1`, id).Scan(&pending); err != nil {
			t.Fatalf("read pending %d: %v", id, err)
		}
		if !pending {
			t.Fatalf("новая запись %d имеет spec_mentions_pending = FALSE, want TRUE", id)
		}
	}

	// Незавершённый предыдущий прогон виден из текущего.
	pending, err := db.PendingSpecMentionsRuns(ctx, current)
	if err != nil {
		t.Fatalf("PendingSpecMentionsRuns: %v", err)
	}
	if len(pending) != 1 || pending[0] != prev {
		t.Fatalf("pending runs = %v, want [%d] (текущий %d исключён)", pending, prev, current)
	}

	// Clear снимает у всех; повторный — 0.
	if n, err := db.ClearSpecMentionsPending(ctx); err != nil || n != 2 {
		t.Fatalf("ClearSpecMentionsPending = %d, %v; want 2", n, err)
	}
	if pending, _ := db.PendingSpecMentionsRuns(ctx, current); len(pending) != 0 {
		t.Fatalf("после clear остались pending: %v", pending)
	}
	if n, err := db.ClearSpecMentionsPending(ctx); err != nil || n != 0 {
		t.Fatalf("повторный clear = %d, %v; want 0", n, err)
	}

	// Смена default-ветки: помечаются все записи, включая завершённые.
	if n, err := db.MarkAllSpecMentionsPending(ctx); err != nil || n != 2 {
		t.Fatalf("MarkAllSpecMentionsPending = %d, %v; want 2", n, err)
	}
	if pending, _ := db.PendingSpecMentionsRuns(ctx, current); len(pending) != 1 {
		t.Fatalf("после mark-all pending = %v, want [%d]", pending, prev)
	}
	var cur bool
	if err := db.QueryRow(`SELECT spec_mentions_pending FROM scan_runs WHERE id = $1`, current).Scan(&cur); err != nil || !cur {
		t.Fatalf("текущий прогон после mark-all pending = %v, %v; want true", cur, err)
	}
}
