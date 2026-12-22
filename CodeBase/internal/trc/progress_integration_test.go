//go:build integration

package trc

import (
	"context"
	"testing"

	"github.com/codebase/internal/store/testutil"
)

func TestParseFileToDBProgress_Snapshot(t *testing.T) {
	db := testutil.Open(t)
	ctx := context.Background()

	path, _ := buildSyntheticTrace(t, 100)
	sink := &ProgressSink{}
	sessionID, total, err := ParseFileToDBProgress(ctx, path, "progress", db, sink)
	if err != nil {
		t.Fatalf("ParseFileToDBProgress: %v", err)
	}
	defer func() {
		_, _ = db.Exec(`DELETE FROM trc_events WHERE session_id = $1`, sessionID)
		_, _ = db.Exec(`DELETE FROM trc_sessions WHERE id = $1`, sessionID)
	}()

	s := sink.Snapshot()
	if s.Phase != "analyze" {
		t.Fatalf("Phase = %q, want analyze", s.Phase)
	}
	if s.EventsWritten != total {
		t.Fatalf("EventsWritten = %d, want %d", s.EventsWritten, total)
	}
	if s.FileSize <= 0 || s.BytesRead > s.FileSize {
		t.Fatalf("snapshot FileSize=%d BytesRead=%d", s.FileSize, s.BytesRead)
	}
}

func TestPruneSessionsProgress_Callback(t *testing.T) {
	db := testutil.Open(t)
	ctx := context.Background()

	insert := func(path string) int64 {
		t.Helper()
		var id int64
		if err := db.QueryRow(
			`INSERT INTO trc_sessions (file_path, file_size, total_events, provider_name, server_name, major_version, minor_version, build_number, source_format)
			 VALUES ($1, 10, 0, '', '', 0, 0, 0, 'trc_binary') RETURNING id`, path,
		).Scan(&id); err != nil {
			t.Fatalf("insert session %s: %v", path, err)
		}
		return id
	}
	id1 := insert("p1.trc")
	id2 := insert("p2.trc")
	id3 := insert("p3.trc")
	if _, err := db.Exec(`UPDATE trc_sessions SET parsed_at = NOW() - interval '3 hours' WHERE id = $1`, id1); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`UPDATE trc_sessions SET parsed_at = NOW() - interval '2 hours' WHERE id = $1`, id2); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`UPDATE trc_sessions SET parsed_at = NOW() - interval '1 hour' WHERE id = $1`, id3); err != nil {
		t.Fatal(err)
	}

	type call struct {
		idx, total int
		id         int64
	}
	var calls []call
	deleted, err := PruneSessionsProgress(ctx, db, 1, func(idx, total int, id int64) {
		calls = append(calls, call{idx: idx, total: total, id: id})
	})
	if err != nil {
		t.Fatalf("PruneSessionsProgress: %v", err)
	}
	if deleted != 2 {
		t.Fatalf("deleted = %d, want 2", deleted)
	}
	if len(calls) != 2 {
		t.Fatalf("callback calls = %d, want 2: %+v", len(calls), calls)
	}
	gotIDs := map[int64]bool{}
	for i, c := range calls {
		if c.idx != i+1 || c.total != 2 {
			t.Fatalf("call %d = %+v, want idx=%d total=2", i, c, i+1)
		}
		gotIDs[c.id] = true
	}
	if !gotIDs[id1] || !gotIDs[id2] || gotIDs[id3] {
		t.Fatalf("callback ids = %v, want %d and %d (not %d)", gotIDs, id1, id2, id3)
	}
}

func TestPruneSessionsProgress_TruncateNoCallback(t *testing.T) {
	db := testutil.Open(t)
	ctx := context.Background()

	if _, err := db.Exec(`INSERT INTO trc_sessions (file_path, file_size, total_events, provider_name, server_name, major_version, minor_version, build_number, source_format)
		VALUES ('trunc.trc', 10, 0, '', '', 0, 0, 0, 'trc_binary')`); err != nil {
		t.Fatal(err)
	}
	called := false
	if _, err := PruneSessionsProgress(ctx, db, 0, func(idx, total int, id int64) { called = true }); err != nil {
		t.Fatalf("PruneSessionsProgress(0): %v", err)
	}
	if called {
		t.Fatal("callback must not be called for TRUNCATE path")
	}
}
