package reviewsvc

import (
	"encoding/json"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/codebase/internal/review"
)

func TestReadReviewFileList(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "list.txt")
	content := "\ufeff# comment\r\n\r\n \"a.sql\" \r\n'b.sql'\r\n a.sql \r\nA.SQL\r\n#ignored\r\n"
	if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
		t.Fatalf("write list: %v", err)
	}

	got, err := ReadReviewFileList(path)
	if err != nil {
		t.Fatalf("ReadReviewFileList: %v", err)
	}
	want := []string{"a.sql", "b.sql"}
	if len(got) != 2 || got[0] != want[0] || got[1] != want[1] {
		t.Fatalf("paths = %#v, want %#v", got, want)
	}
}

func TestReadReviewFileList_EmptyAndMissing(t *testing.T) {
	dir := t.TempDir()
	empty := filepath.Join(dir, "empty.txt")
	if err := os.WriteFile(empty, []byte("# only comments\n\n"), 0o644); err != nil {
		t.Fatalf("write empty list: %v", err)
	}
	got, err := ReadReviewFileList(empty)
	if err != nil {
		t.Fatalf("ReadReviewFileList(empty): %v", err)
	}
	if len(got) != 0 {
		t.Fatalf("paths = %#v, want empty", got)
	}

	if _, err := ReadReviewFileList(filepath.Join(dir, "missing.txt")); err == nil {
		t.Fatal("expected error for missing list file")
	}
}

func TestTrimPairedQuotes(t *testing.T) {
	cases := map[string]string{
		`"a.sql"`:   "a.sql",
		`'b.sql'`:   "b.sql",
		`  c.sql  `: "  c.sql  ",
		`"a.sql`:    `"a.sql`,
		`a.sql"`:    `a.sql"`,
	}
	for in, want := range cases {
		if got := trimPairedQuotes(in); got != want {
			t.Fatalf("trimPairedQuotes(%q) = %q, want %q", in, got, want)
		}
	}
}

func TestNewReviewBatchResponse_PartialSuccess(t *testing.T) {
	result := &review.BatchResult{
		Total:     2,
		Succeeded: 1,
		Failed:    1,
		Summary: review.Summary{
			Total:      1,
			ByRule:     map[review.RuleID]int{review.RuleUseSelectAll: 1},
			BySeverity: map[int]int{review.SeverityDeployStopper: 1},
		},
		Findings: []review.Finding{{
			Rule:     review.RuleUseSelectAll,
			Severity: review.SeverityDeployStopper,
			File:     "D:/repo/A.sql",
			Line:     3,
		}},
		Files: []review.BatchFileResult{
			{File: "A.sql", Status: "ok", Count: 1},
			{File: "B.sql", Status: "error", Error: &review.BatchError{Code: "not_indexed", Message: "file is not indexed: B.sql"}},
		},
	}

	resp := NewReviewBatchResponse(result, []string{"useSelectAll"}, review.SeverityFineCode)
	if resp.Success {
		t.Fatal("Success = true, want false")
	}
	if resp.Mode != "batch" || resp.Command != "review" || resp.FormatVersion != "1.0" {
		t.Fatalf("mode/command/format_version = %q/%q/%q", resp.Mode, resp.Command, resp.FormatVersion)
	}
	if resp.Count != 1 || len(resp.Items) != 1 {
		t.Fatalf("count/items = %d/%d, want 1/1", resp.Count, len(resp.Items))
	}
	if resp.Files.Total != 2 || resp.Files.Succeeded != 1 || resp.Files.Failed != 1 {
		t.Fatalf("files = %#v", resp.Files)
	}
	if len(resp.Files.Results) != 2 || resp.Files.Results[1].Error == nil || resp.Files.Results[1].Error.Code != "not_indexed" {
		t.Fatalf("results = %#v", resp.Files.Results)
	}
	if len(resp.Meta.Rules) != 1 || resp.Meta.Rules[0] != "useSelectAll" || resp.Meta.MinSeverity != review.SeverityFineCode {
		t.Fatalf("meta = %#v", resp.Meta)
	}
}

func TestNewReviewBatchResponse_NilSlicesBecomeEmptyArrays(t *testing.T) {
	resp := NewReviewBatchResponse(&review.BatchResult{}, nil, review.SeverityFineCode)
	if resp.Items == nil {
		t.Fatal("Items is nil, want empty slice")
	}
	if resp.Files.Results == nil {
		t.Fatal("Files.Results is nil, want empty slice")
	}
	raw, err := json.Marshal(resp)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	if strings.Contains(string(raw), `"items":null`) || strings.Contains(string(raw), `"results":null`) {
		t.Fatalf("nil slices serialized as null: %s", raw)
	}
}

func TestNewReviewBatchResponse_SingleJSONDocument(t *testing.T) {
	resp := NewReviewBatchResponse(&review.BatchResult{
		Total:     1,
		Succeeded: 1,
		Files:     []review.BatchFileResult{{File: "A.sql", Status: "ok"}},
	}, nil, review.SeverityFineCode)
	raw, err := json.Marshal(resp)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}

	decoder := json.NewDecoder(strings.NewReader(string(raw)))
	var first map[string]any
	if err := decoder.Decode(&first); err != nil {
		t.Fatalf("decode first document: %v", err)
	}
	var extra any
	if err := decoder.Decode(&extra); err != io.EOF {
		t.Fatalf("expected exactly one JSON document, second decode = %v", err)
	}
}

// TestBuildOptions_NormalizesMinSeverity — нормализация min_severity:
// отсутствует/0/отрицательное → SeverityFineCode, явное положительное
// сохраняется; rules нормализуются в meta как есть.
func TestBuildOptions_NormalizesMinSeverity(t *testing.T) {
	cases := []struct {
		input    int
		expected int
	}{
		{0, review.SeverityFineCode},
		{-5, review.SeverityFineCode},
		{1, 1},
		{2, 2},
		{3, review.SeverityFineCode},
	}
	for _, c := range cases {
		opts, raw, err := BuildOptions([]string{"useSelectAll"}, c.input, 0)
		if err != nil {
			t.Fatalf("BuildOptions(min=%d): %v", c.input, err)
		}
		if opts.MinSeverity != c.expected {
			t.Fatalf("BuildOptions(min=%d).MinSeverity = %d, want %d", c.input, opts.MinSeverity, c.expected)
		}
		if len(raw) != 1 || raw[0] != "useSelectAll" {
			t.Fatalf("raw = %#v", raw)
		}
	}

	opts, raw, err := BuildOptions(nil, 0, 0)
	if err != nil {
		t.Fatalf("BuildOptions(nil): %v", err)
	}
	if opts.Rules != nil || raw != nil {
		t.Fatalf("nil rules must stay nil: %#v %#v", opts.Rules, raw)
	}
}

func TestBuildOptions_InvalidRule(t *testing.T) {
	if _, _, err := BuildOptions([]string{"noSuchRule"}, 0, 0); err == nil {
		t.Fatal("expected error for unknown rule")
	}
}

func TestBuildOptions_DsinfoID(t *testing.T) {
	opts, _, err := BuildOptions(nil, 0, 42)
	if err != nil {
		t.Fatalf("BuildOptions: %v", err)
	}
	if opts.DsinfoID != 42 {
		t.Fatalf("opts.DsinfoID = %d, want 42", opts.DsinfoID)
	}
}
