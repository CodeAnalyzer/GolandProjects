package trc

import (
	"context"
	"io"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"
)

func TestLoadPipeline_ProgressSnapshot(t *testing.T) {
	SetBatchSize(50)
	defer SetBatchSize(50000)
	p := &loadPhases{started: time.Now()}
	p.beginParse(time.Now())
	sink := &ProgressSink{}
	sink.Update(func(s *LoadProgress) { s.FileSize = 1000 })
	pipe := newLoadPipelineProgress(context.Background(), p, sink)
	pipe.cr = &countingReader{n: 300}
	pipe.parseStart = 0

	var batches int
	produce := func(cb func(ev *TRCEvent) error) error {
		for i := 0; i < 120; i++ {
			ev := TRCEvent{EventClass: 10, Columns: map[int]any{12: int32(1)}}
			if err := cb(&ev); err != nil {
				return err
			}
		}
		return nil
	}
	write := func(batch []TRCEvent) error {
		batches++
		return nil
	}
	if produceErr, writeErr := pipe.run(produce, write); produceErr != nil || writeErr != nil {
		t.Fatalf("run: produceErr=%v writeErr=%v", produceErr, writeErr)
	}
	got := sink.Snapshot()
	if got.EventsWritten != 120 {
		t.Fatalf("EventsWritten = %d, want 120", got.EventsWritten)
	}
	if got.BatchesWritten != batches || got.BatchesWritten != 3 {
		t.Fatalf("BatchesWritten = %d (write calls %d), want 3", got.BatchesWritten, batches)
	}
	if got.EventsDecoded < got.EventsWritten || got.EventsDecoded != 120 {
		t.Fatalf("EventsDecoded = %d, want 120 (>= EventsWritten)", got.EventsDecoded)
	}
	if got.BytesRead != 300 || got.BytesRead > got.FileSize {
		t.Fatalf("BytesRead = %d, want 300 (<= FileSize %d)", got.BytesRead, got.FileSize)
	}
	if got.Phase != "load" {
		t.Fatalf("Phase = %q, want load", got.Phase)
	}
}

func TestLoadPipeline_ProgressUpdatedOnEmptyFinalBatch(t *testing.T) {
	p := &loadPhases{started: time.Now()}
	p.beginParse(time.Now())
	sink := &ProgressSink{}
	sink.Update(func(s *LoadProgress) { s.EventsDecoded = -1 })
	pipe := newLoadPipelineProgress(context.Background(), p, sink)

	produce := func(cb func(ev *TRCEvent) error) error { return nil }
	if produceErr, writeErr := pipe.run(produce, func([]TRCEvent) error { return nil }); produceErr != nil || writeErr != nil {
		t.Fatalf("run: produceErr=%v writeErr=%v", produceErr, writeErr)
	}
	if got := sink.Snapshot().EventsDecoded; got != 0 {
		t.Fatalf("EventsDecoded = %d, want 0 (emit обновляет снимок до early-return)", got)
	}
}

func writeProgressXMLFixture(t *testing.T, dir string) string {
	t.Helper()
	content := `<?xml version="1.0" encoding="utf-8"?>
<TraceData>
<Header>
<TraceProvider name="Test" MajorVersion="1" MinorVersion="0" BuildNumber="1"/>
<ServerInformation name="srv"/>
<ProfilerUI>
<OrderedColumns><ID>1</ID><ID>12</ID></OrderedColumns>
<TracedEvents><Event id="10"><EventColumn id="1"/><EventColumn id="12"/></Event></TracedEvents>
</ProfilerUI>
</Header>
<Events>
<Event id="10" name="RPC:Completed"><Column id="1">exec p1</Column><Column id="12">1</Column></Event>
<Event id="10" name="RPC:Completed"><Column id="1">exec p2</Column><Column id="12">1</Column></Event>
</Events>
</TraceData>`
	path := filepath.Join(dir, "small.xml")
	if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
		t.Fatal(err)
	}
	return path
}

// parseWithCallbackProgressHelper открывает файл и прогоняет parseWithCallback
// с sink (как это делает ParseFileToDBProgress), без БД.
func parseWithCallbackProgressHelper(t *testing.T, path string, sink *ProgressSink) (*TraceHeader, error) {
	t.Helper()
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	fi, err := f.Stat()
	if err != nil {
		return nil, err
	}
	sink.Update(func(s *LoadProgress) { s.FileSize = fi.Size() })
	bufSize := 65536
	chunk := make([]byte, bufSize)
	n, rerr := f.Read(chunk)
	if rerr != nil && rerr != io.EOF {
		return nil, rerr
	}
	headerBuf := append([]byte(nil), chunk[:n]...)
	detected := DetectFormat(headerBuf)
	pipe := newLoadPipelineProgress(context.Background(), &loadPhases{started: time.Now()}, sink)
	return parseWithCallback(f, path, detected, headerBuf, chunk, n, func(*TRCEvent) error { return nil }, pipe)
}

func TestParseWithCallback_ProgressPhases(t *testing.T) {
	dir := t.TempDir()
	xmlPath := writeProgressXMLFixture(t, dir)

	sink := &ProgressSink{}
	if _, err := parseWithCallbackProgressHelper(t, xmlPath, sink); err != nil {
		t.Fatalf("XML parseWithCallback: %v", err)
	}
	s := sink.Snapshot()
	if s.Phase != "load" || s.ParseStart != 0 {
		t.Fatalf("XML snapshot phase=%q parseStart=%d, want load/0", s.Phase, s.ParseStart)
	}
	if s.FileSize <= 0 || s.BytesRead < 0 || s.BytesRead > s.FileSize {
		t.Fatalf("XML snapshot size=%d read=%d", s.FileSize, s.BytesRead)
	}

	binPath := filepath.Join(modificationsDir(t), "DIAPR-391.trc")
	skipIfMissing(t, binPath)
	binSink := &ProgressSink{}
	h, err := parseWithCallbackProgressHelper(t, binPath, binSink)
	if err != nil {
		t.Fatalf("binary parseWithCallback: %v", err)
	}
	bs := binSink.Snapshot()
	if h == nil || bs.ParseStart != int64(h.EventsOffset) || bs.ParseStart <= 0 {
		t.Fatalf("binary snapshot parseStart=%d, EventsOffset=%v", bs.ParseStart, h)
	}
	if bs.FileSize <= 0 || bs.BytesRead > bs.FileSize {
		t.Fatalf("binary snapshot size=%d read=%d", bs.FileSize, bs.BytesRead)
	}

	xelPath := filepath.Join(modificationsDir(t), "STP3_1.xel")
	if _, err := os.Stat(xelPath); err == nil {
		xelSink := &ProgressSink{}
		if _, err := parseWithCallbackProgressHelper(t, xelPath, xelSink); err != nil {
			t.Fatalf("XEL parseWithCallback: %v", err)
		}
		xs := xelSink.Snapshot()
		if xs.Phase != "load" || xs.ParseStart != 0 || xs.BytesRead != xs.FileSize {
			t.Fatalf("XEL snapshot = %+v, want load, parseStart 0, BytesRead==FileSize", xs)
		}
	}
}

func TestParseFileProgress_ParityAndSnapshot(t *testing.T) {
	dir := t.TempDir()
	xmlPath := writeProgressXMLFixture(t, dir)

	binPath := filepath.Join(modificationsDir(t), "DIAPR-391.trc")
	skipIfMissing(t, binPath)

	for _, path := range []string{xmlPath, binPath} {
		t.Run(strings.ToLower(filepath.Ext(path)), func(t *testing.T) {
			want, err := ParseFile(path)
			if err != nil {
				t.Fatalf("ParseFile: %v", err)
			}
			sink := &ProgressSink{}
			got, err := ParseFileProgress(path, sink)
			if err != nil {
				t.Fatalf("ParseFileProgress: %v", err)
			}
			if got.SourceFormat != want.SourceFormat {
				t.Fatalf("SourceFormat = %q, want %q", got.SourceFormat, want.SourceFormat)
			}
			if !reflect.DeepEqual(got.Header, want.Header) {
				t.Fatalf("Header mismatch:\n got  %+v\n want %+v", got.Header, want.Header)
			}
			if len(got.Events) != len(want.Events) {
				t.Fatalf("events len = %d, want %d", len(got.Events), len(want.Events))
			}
			if !reflect.DeepEqual(got.Events, want.Events) {
				t.Fatalf("events mismatch (first %d compared)", len(got.Events))
			}
			s := sink.Snapshot()
			if s.Phase != "prepare" {
				t.Fatalf("snapshot Phase = %q, want prepare", s.Phase)
			}
			if s.EventsWritten != len(got.Events) || s.EventsDecoded != len(got.Events) {
				t.Fatalf("snapshot EventsWritten=%d EventsDecoded=%d, want %d", s.EventsWritten, s.EventsDecoded, len(got.Events))
			}
			if s.FileSize <= 0 || s.BytesRead > s.FileSize {
				t.Fatalf("snapshot FileSize=%d BytesRead=%d", s.FileSize, s.BytesRead)
			}
		})
	}
}
