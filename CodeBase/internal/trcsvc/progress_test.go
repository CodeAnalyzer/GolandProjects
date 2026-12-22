package trcsvc

import (
	"context"
	"os"
	"path/filepath"
	"testing"

	"github.com/codebase/internal/trc"
)

func TestExecuteParse_OfflineProgress(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "sample.xml")
	content := `<?xml version="1.0" encoding="utf-8"?>
<TraceData>
<Header><TraceProvider name="T" MajorVersion="1" MinorVersion="0" BuildNumber="1"/><ServerInformation name="s"/><ProfilerUI><OrderedColumns><ID>1</ID></OrderedColumns><TracedEvents><Event id="10"><EventColumn id="1"/></Event></TracedEvents></ProfilerUI></Header>
<Events><Event id="10" name="RPC:Completed"><Column id="1">exec p</Column></Event></Events>
</TraceData>`
	if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
		t.Fatal(err)
	}

	sink := &trc.ProgressSink{}
	result, err := ExecuteParse(context.Background(), nil, path, ParseOptions{Progress: sink})
	if err != nil {
		t.Fatalf("ExecuteParse offline: %v", err)
	}
	if result.TotalEvents != 1 {
		t.Fatalf("TotalEvents = %d, want 1", result.TotalEvents)
	}
	s := sink.Snapshot()
	if s.Phase != "prepare" {
		t.Fatalf("Phase = %q, want prepare", s.Phase)
	}
	if s.EventsWritten != result.TotalEvents {
		t.Fatalf("EventsWritten = %d, want %d", s.EventsWritten, result.TotalEvents)
	}
	if s.FileSize != int64(len(content)) {
		t.Fatalf("FileSize = %d, want %d", s.FileSize, len(content))
	}

	// nil Progress не меняет поведение.
	if _, err := ExecuteParse(context.Background(), nil, path, ParseOptions{}); err != nil {
		t.Fatalf("ExecuteParse nil progress: %v", err)
	}
}
