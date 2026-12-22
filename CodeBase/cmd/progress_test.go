package cmd

import (
	"bytes"
	"io"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/codebase/internal/rti"
	"github.com/codebase/internal/trc"
)

func TestFormatBytes(t *testing.T) {
	cases := []struct {
		n    int64
		want string
	}{
		{0, "0 B"},
		{512, "512 B"},
		{1024, "1.00 KB"},
		{612 * 1024 * 1024, "612 MB"},
		{1460288880, "1.36 GB"}, // ~1.36 GiB
	}
	for _, c := range cases {
		if got := formatBytes(c.n); got != c.want {
			t.Errorf("formatBytes(%d) = %q, want %q", c.n, got, c.want)
		}
	}
}

func TestThousands(t *testing.T) {
	cases := []struct {
		n    int64
		want string
	}{
		{0, "0"},
		{999, "999"},
		{1000, "1,000"},
		{1234, "1,234"},
		{687000, "687,000"},
		{1325655, "1,325,655"},
		{-1234, "-1,234"},
	}
	for _, c := range cases {
		if got := thousands(c.n); got != c.want {
			t.Errorf("thousands(%d) = %q, want %q", c.n, got, c.want)
		}
	}
}

func TestPct(t *testing.T) {
	cases := []struct {
		done, total int64
		want        int
	}{
		{0, 0, 0},
		{5, 0, 0},
		{0, 100, 0},
		{50, 100, 50},
		{100, 100, 100},
		{150, 100, 100},
		{-1, 100, 0},
	}
	for _, c := range cases {
		if got := pct(c.done, c.total); got != c.want {
			t.Errorf("pct(%d,%d) = %d, want %d", c.done, c.total, got, c.want)
		}
	}
}

func TestTrcParseLine(t *testing.T) {
	cases := []struct {
		name string
		s    trc.LoadProgress
		want string
	}{
		{
			name: "hash",
			s:    trc.LoadProgress{Phase: "hash", BytesRead: 612 * 1024 * 1024, FileSize: 1360 * 1024 * 1024},
			want: "trc parse | big.trc | hash 612 MB / 1.33 GB (45%)",
		},
		{
			name: "read xel",
			s:    trc.LoadProgress{Phase: "read", BytesRead: 210 * 1024 * 1024, FileSize: 1040 * 1024 * 1024},
			want: "trc parse | big.trc | read 210 MB / 1.02 GB (20%)",
		},
		{
			name: "load without estimate",
			s:    trc.LoadProgress{Phase: "load", BatchesWritten: 0, EventsWritten: 0},
			want: "trc parse | big.trc | load batch 0 events=0",
		},
		{
			name: "load with estimate",
			s: trc.LoadProgress{
				Phase: "load", FileSize: 2000, ParseStart: 0, BytesRead: 1000,
				EventsDecoded: 1350000, EventsWritten: 687000, BatchesWritten: 14,
			},
			want: "trc parse | big.trc | load batch 14 events=687,000 / ~2,700,000 (25%)",
		},
		{
			name: "prepare",
			s:    trc.LoadProgress{Phase: "prepare"},
			want: "trc parse | big.trc | prepare",
		},
		{
			name: "analyze",
			s:    trc.LoadProgress{Phase: "analyze"},
			want: "trc parse | big.trc | analyze",
		},
	}
	for _, c := range cases {
		if got := trcParseLine("|", "D:/tmp/big.trc", c.s); got != c.want {
			t.Errorf("%s:\n got  %q\n want %q", c.name, got, c.want)
		}
	}
	// Деление на ноль не паникует.
	_ = trcParseLine("|", "x.trc", trc.LoadProgress{Phase: "hash"})
}

func TestRtiParseLine(t *testing.T) {
	cases := []struct {
		name string
		s    rti.LoadProgress
		want string
	}{
		{
			name: "hash",
			s:    rti.LoadProgress{Phase: "hash", BytesRead: 512 * 1024 * 1024, FileSize: 1024 * 1024 * 1024},
			want: "rti parse | abs.rti | hash 512 MB / 1.00 GB (50%)",
		},
		{
			name: "read",
			s:    rti.LoadProgress{Phase: "read", BytesRead: 210 * 1024 * 1024, FileSize: 1020 * 1024 * 1024},
			want: "rti parse | abs.rti | read 210 MB / 1020 MB (20%)",
		},
		{
			name: "decode",
			s:    rti.LoadProgress{Phase: "decode"},
			want: "rti parse | abs.rti | decode",
		},
		{
			name: "parse",
			s:    rti.LoadProgress{Phase: "parse", Lines: 1204553, BytesRead: 78, ContentSize: 100},
			want: "rti parse | abs.rti | parse lines=1,204,553 (78%)",
		},
		{
			name: "parse zero content",
			s:    rti.LoadProgress{Phase: "parse", Lines: 0, ContentSize: 0},
			want: "rti parse | abs.rti | parse lines=0 (0%)",
		},
		{
			name: "save",
			s:    rti.LoadProgress{Phase: "save", SaveStage: "rti_params", SaveStageIndex: 2, SaveStageTotal: 6},
			want: "rti parse | abs.rti | save rti_params (stage 2/6)",
		},
		{
			name: "analyze",
			s:    rti.LoadProgress{Phase: "analyze"},
			want: "rti parse | abs.rti | analyze",
		},
	}
	for _, c := range cases {
		if got := rtiParseLine("|", "C:/tmp/abs.rti", c.s); got != c.want {
			t.Errorf("%s:\n got  %q\n want %q", c.name, got, c.want)
		}
	}
}

func TestDeleteLines(t *testing.T) {
	trcLine := trcDeleteLine("/", trc.LoadProgress{SessionID: 42, SessionIndex: 2, SessionTotal: 3})
	if trcLine != "trc delete / | session 42 (2/3) | delete" {
		t.Errorf("trcDeleteLine = %q", trcLine)
	}
	rtiLine := rtiDeleteLine("-", rti.LoadProgress{SessionID: 7, SessionIndex: 1, SessionTotal: 0})
	if rtiLine != "rti delete - | session 7 (1/1) | delete" {
		t.Errorf("rtiDeleteLine = %q", rtiLine)
	}
}

type fakeFileInfo struct {
	os.FileInfo
	mode os.FileMode
}

func (f fakeFileInfo) Mode() os.FileMode { return f.mode }

func TestParseProgressEnabled(t *testing.T) {
	orig := stderrStat
	defer func() { stderrStat = orig }()

	stderrStat = func() (os.FileInfo, error) { return fakeFileInfo{mode: os.ModeCharDevice}, nil }
	if !parseProgressEnabled(false) {
		t.Error("terminal + text: want enabled")
	}
	if parseProgressEnabled(true) {
		t.Error("terminal + --json: want disabled")
	}

	stderrStat = func() (os.FileInfo, error) { return fakeFileInfo{mode: 0}, nil }
	if parseProgressEnabled(false) {
		t.Error("pipe + text: want disabled")
	}

	stderrStat = func() (os.FileInfo, error) { return nil, os.ErrNotExist }
	if parseProgressEnabled(false) {
		t.Error("stat error: want disabled")
	}
}

func TestLineProgress_StopIdempotentAndClearsLine(t *testing.T) {
	r, w, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	orig := os.Stderr
	os.Stderr = w
	defer func() {
		os.Stderr = orig
	}()

	p := startLineProgress(5*time.Millisecond, func(frame string) string {
		return "trc parse " + frame + " x.trc | hash"
	})
	time.Sleep(30 * time.Millisecond)
	p.stop()
	p.stop() // идемпотентен

	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	os.Stderr = orig
	var buf bytes.Buffer
	if _, err := io.Copy(&buf, r); err != nil {
		t.Fatal(err)
	}
	out := buf.String()
	if !strings.Contains(out, "trc parse |") {
		t.Fatalf("expected spinner frame in output, got %q", out)
	}
	if !strings.HasSuffix(out, "\r\033[K") {
		t.Fatalf("expected cleared line at end, got %q", out)
	}
}
