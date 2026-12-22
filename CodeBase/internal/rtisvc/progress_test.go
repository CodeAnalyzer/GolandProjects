package rtisvc

import (
	"context"
	"testing"

	"github.com/codebase/internal/rti"
)

func TestExecuteParse_OfflineProgress(t *testing.T) {
	p := writeTempFile(t, ".rti", rtiSample)
	sink := &rti.ProgressSink{}
	result, err := ExecuteParse(context.Background(), nil, p, ParseOptions{Progress: sink})
	if err != nil {
		t.Fatalf("ExecuteParse offline: %v", err)
	}
	if result.TotalCalls == 0 {
		t.Fatal("expected calls parsed")
	}
	s := sink.Snapshot()
	if s.Phase != "parse" {
		t.Fatalf("Phase = %q, want parse", s.Phase)
	}
	if s.Lines == 0 || s.ContentSize == 0 {
		t.Fatalf("Lines=%d ContentSize=%d, want > 0", s.Lines, s.ContentSize)
	}
	if s.FileSize == 0 || s.BytesRead != int64(s.ContentSize) {
		t.Fatalf("FileSize=%d BytesRead=%d ContentSize=%d", s.FileSize, s.BytesRead, s.ContentSize)
	}

	if _, err := ExecuteParse(context.Background(), nil, p, ParseOptions{}); err != nil {
		t.Fatalf("ExecuteParse nil progress: %v", err)
	}
}
