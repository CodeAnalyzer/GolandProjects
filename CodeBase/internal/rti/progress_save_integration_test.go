//go:build integration

package rti

import (
	"context"
	"testing"

	"github.com/codebase/internal/store/testutil"
)

func TestSaveSessionProgress_Snapshot(t *testing.T) {
	db := testutil.Open(t)
	ctx := context.Background()

	sink := &ProgressSink{}
	result := &RTIParseResult{Summary: RTISummary{FilePath: "progress.rti"}}
	id, err := SaveSessionProgress(ctx, db, result, "progress.rti", "progress", sink)
	if err != nil {
		t.Fatalf("SaveSessionProgress: %v", err)
	}
	defer func() {
		_, _ = db.Exec(`DELETE FROM rti_sessions WHERE id = $1`, id)
	}()

	s := sink.Snapshot()
	if s.Phase != "analyze" {
		t.Fatalf("Phase = %q, want analyze", s.Phase)
	}
	if s.SaveStageTotal != 6 {
		t.Fatalf("SaveStageTotal = %d, want 6", s.SaveStageTotal)
	}
	if s.SaveStage != "rti_client_events" || s.SaveStageIndex != 6 {
		t.Fatalf("last stage = %q (%d), want rti_client_events (6)", s.SaveStage, s.SaveStageIndex)
	}
}
