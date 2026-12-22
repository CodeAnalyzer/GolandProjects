package rti

import (
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"github.com/codebase/internal/encoding"
)

const rtiProgressSample = "04.03.2026 16:59:03.173\tINFO\tTrace.Server.Proc\t\tCons_Get_ProtocolNumber\t349\t357325\t\t0\t245\n" +
	"Enter Cons_Get_ProtocolNumber @@TranCount = 0 @@NestLevel = 1 @@DsSysModuleID = 39\n" +
	"Elapsed, ms: 17\n" +
	"@InterfaceObjectID             : DSIDENTIFIER                   = 161\n" +
	"04.03.2026 16:59:03.203\tINFO\tTrace.Server.Proc\t\tCons_Get_ProtocolNumber\t349\t357327\t\t0\t196\n" +
	"Exit Cons_Get_ProtocolNumber @@TranCount = 0 @@NestLevel = 1@BeginCnt = 0 @@DsSysModuleID = 39\n" +
	"Elapsed, ms: 34\n" +
	"Return 0\n"

func TestParseFileProgress_ParityAndSnapshot(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "sample.rti")
	if err := os.WriteFile(path, []byte(rtiProgressSample), 0o644); err != nil {
		t.Fatal(err)
	}

	want, err := ParseFile(path)
	if err != nil {
		t.Fatalf("ParseFile: %v", err)
	}
	sink := &ProgressSink{}
	got, err := ParseFileProgress(path, sink)
	if err != nil {
		t.Fatalf("ParseFileProgress: %v", err)
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("ParseFileProgress result differs from ParseFile")
	}
	s := sink.Snapshot()
	wantLines := strings.Count(rtiProgressSample, "\n")
	if s.Phase != "parse" {
		t.Fatalf("Phase = %q, want parse", s.Phase)
	}
	if s.Lines != wantLines {
		t.Fatalf("Lines = %d, want %d", s.Lines, wantLines)
	}
	if s.ContentSize != len(rtiProgressSample) {
		t.Fatalf("ContentSize = %d, want %d", s.ContentSize, len(rtiProgressSample))
	}
	if s.BytesRead <= 0 || s.BytesRead > int64(s.ContentSize) {
		t.Fatalf("BytesRead = %d, want in (0, %d]", s.BytesRead, s.ContentSize)
	}
	if s.FileSize != int64(len(rtiProgressSample)) {
		t.Fatalf("FileSize = %d, want %d", s.FileSize, len(rtiProgressSample))
	}
}

func TestReadFileProgress(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "read.rti")
	data := []byte(rtiProgressSample)
	if err := os.WriteFile(path, data, 0o644); err != nil {
		t.Fatal(err)
	}
	sink := &ProgressSink{}
	got, err := readFileProgress(path, sink)
	if err != nil {
		t.Fatalf("readFileProgress: %v", err)
	}
	if string(got) != string(data) {
		t.Fatalf("read data mismatch")
	}
	s := sink.Snapshot()
	if s.Phase != "read" || s.BytesRead != int64(len(data)) {
		t.Fatalf("snapshot = %+v, want read with BytesRead=%d", s, len(data))
	}
}

func TestDecodeDataProgress_CP1251SetsDecodePhase(t *testing.T) {
	// CP1251-байты: "Привет" (невалидный UTF-8 → детектор выбирает WIN1251).
	raw := []byte{0xCF, 0xF0, 0xE8, 0xE2, 0xE5, 0xF2}
	enc := encoding.DetectFromBytes(raw)
	if enc == encoding.UTF8 {
		t.Fatalf("expected non-UTF8 detection, got UTF8")
	}
	sink := &ProgressSink{}
	sink.Update(func(p *LoadProgress) { p.Phase = "read" })
	if _, err := decodeDataProgress(raw, enc, sink); err != nil {
		t.Fatalf("decodeDataProgress: %v", err)
	}
	if got := sink.Snapshot().Phase; got != "decode" {
		t.Fatalf("Phase = %q, want decode", got)
	}

	// UTF-8 фазу decode пропускает.
	utf8Sink := &ProgressSink{}
	utf8Sink.Update(func(p *LoadProgress) { p.Phase = "read" })
	if _, err := decodeDataProgress([]byte("hello"), encoding.UTF8, utf8Sink); err != nil {
		t.Fatalf("decodeDataProgress utf8: %v", err)
	}
	if got := utf8Sink.Snapshot().Phase; got != "read" {
		t.Fatalf("UTF-8 Phase = %q, want read (decode skipped)", got)
	}
}
