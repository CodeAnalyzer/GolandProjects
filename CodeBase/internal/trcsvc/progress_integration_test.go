//go:build integration

package trcsvc

import (
	"context"
	"os"
	"testing"

	"github.com/codebase/internal/store/testutil"
	"github.com/codebase/internal/trc"
)

func TestExecuteParse_ReuseProgressHash(t *testing.T) {
	db := testutil.Open(t)
	ctx := context.Background()
	p := trcTestPath(t)

	if _, err := ExecuteParse(ctx, db, p, ParseOptions{}); err != nil {
		t.Fatalf("first ExecuteParse: %v", err)
	}
	sink := &trc.ProgressSink{}
	res, err := ExecuteParse(ctx, db, p, ParseOptions{Progress: sink})
	if err != nil {
		t.Fatalf("second ExecuteParse: %v", err)
	}
	if res.UseCount < 2 {
		t.Fatalf("UseCount = %d, want >= 2 (reuse)", res.UseCount)
	}
	fi, err := os.Stat(p)
	if err != nil {
		t.Fatal(err)
	}
	s := sink.Snapshot()
	if s.Phase != "hash" {
		t.Fatalf("Phase = %q, want hash on reuse", s.Phase)
	}
	if s.FileSize != fi.Size() || s.BytesRead != fi.Size() {
		t.Fatalf("FileSize=%d BytesRead=%d, want %d", s.FileSize, s.BytesRead, fi.Size())
	}
}

func TestExecuteDelete_ProgressSnapshot(t *testing.T) {
	db := testutil.Open(t)
	ctx := context.Background()
	p := trcTestPath(t)

	res, err := ExecuteParse(ctx, db, p, ParseOptions{})
	if err != nil {
		t.Fatalf("ExecuteParse: %v", err)
	}
	sink := &trc.ProgressSink{}
	if _, err := ExecuteDelete(ctx, db, DeleteParams{SessionID: res.SessionID, Hard: true, Progress: sink}); err != nil {
		t.Fatalf("ExecuteDelete: %v", err)
	}
	s := sink.Snapshot()
	if s.Phase != "delete" || s.SessionID != res.SessionID || s.SessionIndex != 1 || s.SessionTotal != 1 {
		t.Fatalf("snapshot = %+v, want delete session %d (1/1)", s, res.SessionID)
	}
}

func TestExecutePrune_ProgressSnapshot(t *testing.T) {
	db := testutil.Open(t)
	ctx := context.Background()

	insert := func(path string) int64 {
		t.Helper()
		var id int64
		if err := db.QueryRow(
			`INSERT INTO trc_sessions (file_path, file_size, total_events, provider_name, server_name, major_version, minor_version, build_number, source_format)
			 VALUES ($1, 10, 0, '', '', 0, 0, 0, 'trc_binary') RETURNING id`, path,
		).Scan(&id); err != nil {
			t.Fatalf("insert session: %v", err)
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

	keep := 1
	sink := &trc.ProgressSink{}
	res, err := ExecutePrune(ctx, db, PruneParams{KeepLast: &keep, Progress: sink})
	if err != nil {
		t.Fatalf("ExecutePrune: %v", err)
	}
	if res.DeletedCount != 2 {
		t.Fatalf("DeletedCount = %d, want 2", res.DeletedCount)
	}
	s := sink.Snapshot()
	if s.Phase != "delete" || s.SessionTotal != 2 || s.SessionIndex != 2 {
		t.Fatalf("snapshot = %+v, want delete session 2/2", s)
	}
}
