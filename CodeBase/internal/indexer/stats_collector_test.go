package indexer

import (
	"reflect"
	"sync"
	"testing"
	"time"

	"github.com/codebase/internal/model"
)

// postIDsFor возвращает канонический список под-стадий режима прогона.
func postIDsFor(t *testing.T, isUpdate bool) []model.SubstageID {
	t.Helper()
	c := newStatsCollector(isUpdate)
	c.mu.RLock()
	defer c.mu.RUnlock()
	return append([]model.SubstageID(nil), c.postIDs...)
}

// TestStatsCollectorPostTotalByMode — N и состав под-стадий зависят от
// режима: 15 для update, 13 для init/rebuild (без reconcile и stale-files).
func TestStatsCollectorPostTotalByMode(t *testing.T) {
	wantUpdate := []model.SubstageID{
		"reconcile", "stale-files", "fts-backfill", "include-directives",
		"pas-references", "sql-calls", "callback-events", "retcodes",
		"sql-fragments", "spec-mentions", "spec-deps", "spec-profiles",
		"spec-lsa", "desc-lsa", "cleanup-branches",
	}

	updateIDs := postIDsFor(t, true)
	if got := newStatsCollector(true).Snapshot().PostTotal; got != 15 {
		t.Fatalf("update PostTotal = %d, want 15", got)
	}
	if !reflect.DeepEqual(updateIDs, wantUpdate) {
		t.Fatalf("update substage order = %v, want %v", updateIDs, wantUpdate)
	}

	initIDs := postIDsFor(t, false)
	if got := newStatsCollector(false).Snapshot().PostTotal; got != 13 {
		t.Fatalf("init PostTotal = %d, want 13", got)
	}
	if !reflect.DeepEqual(initIDs, wantUpdate[2:]) {
		t.Fatalf("init substage order = %v, want %v", initIDs, wantUpdate[2:])
	}

	// Нулевое значение — режим init/rebuild: список строится при первом обращении.
	var zero statsCollector
	zero.Substage(substageSpecLSA)()
	if got := zero.Snapshot().PostTotal; got != 13 {
		t.Fatalf("zero-value PostTotal = %d, want 13", got)
	}
	// Под-стадия чужого режима игнорируется и не увеличивает k.
	zero.Substage("reconcile")()
	if got := zero.Snapshot().PostDone; got != 1 {
		t.Fatalf("unknown-mode substage changed PostDone: %d, want 1", got)
	}
}

// TestStatsCollectorParallelSubstages — параллельные begin/end из горутин:
// k монотонен и достигает N, имена активных всегда в каноническом порядке
// независимо от порядка старта (здесь — обратный).
func TestStatsCollectorParallelSubstages(t *testing.T) {
	c := newStatsCollector(true)
	ids := postIDsFor(t, true)
	position := make(map[model.SubstageID]int, len(ids))
	for i, id := range ids {
		position[id] = i
	}

	stopWatch := make(chan struct{})
	watcherDone := make(chan struct{})
	go func() {
		defer close(watcherDone)
		prev := -1
		for {
			select {
			case <-stopWatch:
				return
			default:
			}
			s := c.Snapshot()
			if s.PostDone < prev {
				t.Errorf("PostDone decreased: %d after %d", s.PostDone, prev)
			}
			if s.PostDone > s.PostTotal {
				t.Errorf("PostDone %d > PostTotal %d", s.PostDone, s.PostTotal)
			}
			for j := 1; j < len(s.PostRunning); j++ {
				if position[s.PostRunning[j-1]] >= position[s.PostRunning[j]] {
					t.Errorf("PostRunning not in canonical order: %v", s.PostRunning)
				}
			}
			prev = s.PostDone
		}
	}()

	var wg sync.WaitGroup
	for i := len(ids) - 1; i >= 0; i-- {
		wg.Add(1)
		go func(id model.SubstageID) {
			defer wg.Done()
			end := c.Substage(id)
			time.Sleep(time.Millisecond)
			end()
		}(ids[i])
	}
	wg.Wait()
	close(stopWatch)
	<-watcherDone

	s := c.Snapshot()
	if s.PostDone != 15 || s.PostTotal != 15 {
		t.Fatalf("final done/total = %d/%d, want 15/15", s.PostDone, s.PostTotal)
	}
	if len(s.PostRunning) != 0 {
		t.Fatalf("final PostRunning = %v, want empty", s.PostRunning)
	}

	timings := c.SubstageTimings()
	if len(timings) != 15 {
		t.Fatalf("timings count = %d, want 15", len(timings))
	}
	for i, timing := range timings {
		if timing.ID != ids[i] {
			t.Fatalf("timings[%d] = %s, want %s (canonical order)", i, timing.ID, ids[i])
		}
		if timing.Ms < 0 {
			t.Fatalf("timings[%d] negative: %d", i, timing.Ms)
		}
		if timing.Note != "" {
			t.Fatalf("timings[%d] note = %q, want empty for executed substage", i, timing.Note)
		}
	}
}

// TestStatsCollectorSnapshotIsolation — снапшот, взятый до изменения,
// не меняется: PostRunning публикуется новым срезом (copy-on-write).
func TestStatsCollectorSnapshotIsolation(t *testing.T) {
	c := newStatsCollector(false)
	endSpec := c.Substage(substageSpecLSA)
	c.SubstageDetail(substageSpecLSA, "load corpus")
	before := c.Snapshot()

	endSpec()
	endDesc := c.Substage(substageDescLSA)
	after := c.Snapshot()
	endDesc()

	if before.PostDone != 0 || len(before.PostRunning) != 1 || before.PostRunning[0] != substageSpecLSA || before.PostDetail != "load corpus" {
		t.Fatalf("snapshot taken before change was mutated: %+v", before)
	}
	if after.PostDone != 1 || len(after.PostRunning) != 1 || after.PostRunning[0] != substageDescLSA || after.PostDetail != "" {
		t.Fatalf("unexpected snapshot after change: done=%d running=%v detail=%q", after.PostDone, after.PostRunning, after.PostDetail)
	}
	if before.PostDone != 0 || len(before.PostRunning) != 1 || before.PostRunning[0] != substageSpecLSA {
		t.Fatalf("earlier snapshot changed after later begin/end: %+v", before)
	}
}

// TestStatsCollectorNotesAndSkipped — заметки отчёта, пометка невыполнявшихся
// под-стадий, деталь только активной под-стадии, безопасность повторного end.
func TestStatsCollectorNotesAndSkipped(t *testing.T) {
	c := newStatsCollector(false)
	end := c.Substage(substageSpecLSA)
	c.SubstageNote(substageSpecLSA, "retrained")
	end()
	end() // повторное закрытие безопасно и не увеличивает k

	// Деталь неактивной под-стадии в строку прогресса не попадает.
	c.SubstageDetail(substageSpecLSA, "late detail")
	s := c.Snapshot()
	if s.PostDone != 1 {
		t.Fatalf("PostDone = %d, want 1 after double end", s.PostDone)
	}
	if s.PostDetail != "" {
		t.Fatalf("PostDetail published for inactive substage: %q", s.PostDetail)
	}

	c.SubstageNote(substageDescLSA, "skipped: disabled")
	timings := c.SubstageTimings()
	byID := make(map[model.SubstageID]model.SubstageTiming, len(timings))
	for _, timing := range timings {
		byID[timing.ID] = timing
	}
	if got := byID[substageSpecLSA].Note; got != "retrained" {
		t.Fatalf("spec-lsa note = %q, want retrained", got)
	}
	if got := byID[substageDescLSA].Note; got != "skipped: disabled" {
		t.Fatalf("desc-lsa note = %q, want explicit note of not-run substage", got)
	}
	if got := byID["fts-backfill"].Note; got != skippedNote {
		t.Fatalf("fts-backfill note = %q, want %q", got, skippedNote)
	}
}

// TestStatsCollectorDetailClearedOnEnd — деталь живёт до закрытия своей
// под-стадии и снимается им.
func TestStatsCollectorDetailClearedOnEnd(t *testing.T) {
	c := newStatsCollector(false)
	end := c.Substage(substageSpecLSA)
	c.SubstageDetail(substageSpecLSA, "svd (may take 1-2 min)")
	if got := c.Snapshot().PostDetail; got != "svd (may take 1-2 min)" {
		t.Fatalf("PostDetail = %q", got)
	}
	c.SubstageDetail(substageSpecLSA, "retrained")
	if got := c.Snapshot().PostDetail; got != "retrained" {
		t.Fatalf("PostDetail after finish = %q, want retrained", got)
	}
	end()
	if got := c.Snapshot().PostDetail; got != "" {
		t.Fatalf("PostDetail after end = %q, want empty", got)
	}
}
