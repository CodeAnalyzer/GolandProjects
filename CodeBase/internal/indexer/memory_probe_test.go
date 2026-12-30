package indexer

import (
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/codebase/internal/model"
)

// Тесты пробы памяти прогона (change indexer-memory-footprint, design D1):
// метка момента, идемпотентный Stop, no-op нулевого коллектора, граница
// индексации, отсутствие утечки горутины.

// waitFor опрашивает условие до таймаута (фоновая проба асинхронна).
func waitFor(t *testing.T, timeout time.Duration, cond func() bool, msg string) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(2 * time.Millisecond)
	}
	t.Fatalf("timeout waiting: %s", msg)
}

// countMemoryProbeGoroutines считает горутины сэмплера по стекам — точнее
// runtime.NumGoroutine, не зависит от чужих горутин параллельных тестов.
func countMemoryProbeGoroutines() int {
	buf := make([]byte, 1<<20)
	n := runtime.Stack(buf, true)
	return strings.Count(string(buf[:n]), "(*memoryProbe).loop")
}

func TestMemoryProbeLabel(t *testing.T) {
	cases := []struct {
		name  string
		stats model.ScanStats
		want  string
	}{
		{"finalizing", model.ScanStats{Phase: model.RunPhaseFinalizing, Stage: "analyze"}, "finalizing"},
		{"post-processing without substages", model.ScanStats{Phase: model.RunPhasePostProcessing}, "post-processing"},
		{"post-processing with parallel substages", model.ScanStats{
			Phase:       model.RunPhasePostProcessing,
			PostRunning: []model.SubstageID{"fts-backfill", "sql-fragments"},
		}, "post-processing/fts-backfill, sql-fragments"},
		{"preparing by stage prefix", model.ScanStats{Stage: "preparing: git detection 1/20"}, "preparing"},
		{"stage without detail", model.ScanStats{Stage: "custom"}, "custom"},
		{"indexing by default", model.ScanStats{}, "indexing"},
	}
	for _, tc := range cases {
		if got := memoryProbeLabel(tc.stats); got != tc.want {
			t.Errorf("%s: memoryProbeLabel = %q, want %q", tc.name, got, tc.want)
		}
	}
}

func TestMemoryProbeZeroCollectorIsNoop(t *testing.T) {
	var c statsCollector
	c.StopMemoryProbe() // не запускалась — no-op, без паники
	c.MarkIndexingEnd() // не запускалась — no-op
	c.StopMemoryProbe() // идемпотентно
	if peaks := c.MemoryPeaks(); peaks.hasPeak || peaks.hasIndexingEnd {
		t.Fatalf("zero collector must not report peaks: %+v", peaks)
	}
	if got := countMemoryProbeGoroutines(); got != 0 {
		t.Fatalf("goroutines after noop = %d, want 0", got)
	}
}

func TestMemoryProbeStopIsIdempotent(t *testing.T) {
	c := &statsCollector{}
	c.StartMemoryProbeInterval(time.Millisecond)
	c.StartMemoryProbeInterval(time.Millisecond) // повторный старт игнорируется
	c.StopMemoryProbe()
	c.StopMemoryProbe()
	c.MarkIndexingEnd() // после Stop — no-op
	if got := countMemoryProbeGoroutines(); got != 0 {
		t.Fatalf("goroutines after stop = %d, want 0", got)
	}
	if peaks := c.MemoryPeaks(); peaks.hasIndexingEnd {
		t.Fatalf("MarkIndexingEnd after stop must be noop: %+v", peaks)
	}
}

func TestMemoryProbePeakAndIndexingEnd(t *testing.T) {
	c := &statsCollector{}
	c.StartMemoryProbeInterval(time.Millisecond)
	defer c.StopMemoryProbe()

	// Аллокация, заметная в целых MiB.
	payload := make([]byte, 32<<20)
	for i := range payload {
		payload[i] = byte(i)
	}
	waitFor(t, 5*time.Second, func() bool {
		return c.MemoryPeaks().peak.heapMB >= 1
	}, "peak heap must reach at least 1 MiB after a 32 MiB allocation")
	if got := c.MemoryPeaks().peak.at; got != "indexing" {
		t.Fatalf("peak label during indexing = %q, want %q", got, "indexing")
	}

	// Метка на пост-обработке: фаза + активные под-стадии в каноническом порядке.
	// Граница индексации фиксируется ДО новой аллокации — иначе граничный сэмпл
	// уже содержит её и, будучи максимумом, забирает метку «indexing», а тики с
	// той же кучей не строго больше (code-review M1: недетерминированное ожидание).
	// Затем аллоцируем ещё столько же: новый максимум берётся уже с меткой фазы.
	c.SetPhase(model.RunPhasePostProcessing)
	doneFts := c.Substage("fts-backfill")
	doneFrag := c.Substage("sql-fragments")
	c.MarkIndexingEnd()
	payload2 := make([]byte, 32<<20)
	for i := range payload2 {
		payload2[i] = byte(i)
	}
	runtime.KeepAlive(payload)
	waitFor(t, 5*time.Second, func() bool {
		return strings.HasPrefix(c.MemoryPeaks().peak.at, "post-processing/")
	}, "peak label must carry post-processing phase with running substages")
	runtime.KeepAlive(payload2)
	peaks := c.MemoryPeaks()
	if peaks.indexingEnd.at != "indexing" {
		t.Errorf("indexingEnd.at = %q, want %q", peaks.indexingEnd.at, "indexing")
	}
	if !strings.Contains(peaks.peak.at, "fts-backfill") || !strings.Contains(peaks.peak.at, "sql-fragments") {
		t.Errorf("peak label must list both running substages in canonical order: %q", peaks.peak.at)
	}
	if peaks.peak.heapMB < peaks.indexingEnd.heapMB {
		t.Errorf("overall peak heap %d < indexing-end heap %d", peaks.peak.heapMB, peaks.indexingEnd.heapMB)
	}
	doneFts()
	doneFrag()
}

func TestMemoryProbeNoGoroutineLeak(t *testing.T) {
	before := countMemoryProbeGoroutines()
	c := &statsCollector{}
	c.StartMemoryProbeInterval(time.Millisecond)
	waitFor(t, 5*time.Second, func() bool { return countMemoryProbeGoroutines() == before+1 },
		"sampler goroutine must be running after start")
	c.StopMemoryProbe()
	waitFor(t, 5*time.Second, func() bool { return countMemoryProbeGoroutines() == before },
		"sampler goroutine must exit after stop")
}
