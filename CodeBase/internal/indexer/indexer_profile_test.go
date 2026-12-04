package indexer

import (
	"fmt"
	"sync"
	"testing"

	"github.com/codebase/internal/fswalk"
	"github.com/codebase/internal/model"
	"github.com/codebase/internal/store"
)

func testProfileRecord(i int) (fswalk.FileInfo, *store.TxProfile, *model.ScanStats) {
	file := fswalk.FileInfo{
		Path:     fmt.Sprintf(`C:\repo\file%d.sql`, i),
		Language: "SQL",
		Size:     int64(100 + i),
	}
	prof := &store.TxProfile{
		CopyNs:     int64(i),
		QueryNs:    int64(i + 1),
		ExecNs:     int64(i + 2),
		CommitNs:   int64(i + 3),
		ParseNs:    int64(10*i + 100),
		CopyCalls:  1,
		QueryCalls: 2,
		ExecCalls:  3,
	}
	stats := &model.ScanStats{Procedures: 2, Tables: 3}
	return file, prof, stats
}

// TestFileProfileCollector_ConcurrentAdd: конкурентный Add из 12 горутин —
// записи не теряются, агрегаты согласованы.
func TestFileProfileCollector_ConcurrentAdd(t *testing.T) {
	const goroutines = 12
	const perGoroutine = 200

	c := newFileProfileCollector("")
	var wg sync.WaitGroup
	wg.Add(goroutines)
	for g := 0; g < goroutines; g++ {
		go func() {
			defer wg.Done()
			for i := 0; i < perGoroutine; i++ {
				file, prof, stats := testProfileRecord(i)
				c.addRecord(file, prof, stats)
			}
		}()
	}
	wg.Wait()

	s := c.Summary()
	if s == nil {
		t.Fatal("Summary = nil, want non-nil")
	}
	want := goroutines * perGoroutine
	if s.Count != want {
		t.Fatalf("Count = %d, want %d (потеряно %d записей)", s.Count, want, want-s.Count)
	}
	if s.Failed != 0 {
		t.Errorf("Failed = %d, want 0", s.Failed)
	}
	if s.ByLang["SQL"] != want {
		t.Errorf("ByLang[SQL] = %d, want %d", s.ByLang["SQL"], want)
	}
	if got := s.Metrics[profParse].Total; got <= 0 {
		t.Errorf("parse total = %f, want > 0", got)
	}
	if len(s.Top) > TopProfileLimit {
		t.Fatalf("len(Top) = %d, want <= %d", len(s.Top), TopProfileLimit)
	}
	// Записи топа не легче минимума полного набора.
	if len(s.Top) > 0 && s.Top[0].ParseMs < s.Metrics[profParse].Min {
		t.Errorf("top[0].ParseMs = %f < min = %f", s.Top[0].ParseMs, s.Metrics[profParse].Min)
	}
}

// TestFileProfileCollector_TopHeavy: в топ попадают самые тяжёлые файлы.
func TestFileProfileCollector_TopHeavy(t *testing.T) {
	c := newFileProfileCollector("")
	for i := 0; i < TopProfileLimit+10; i++ {
		file, prof, stats := testProfileRecord(i)
		// parse растёт с i: тяжёлые — последние
		c.addRecord(file, prof, stats)
	}
	s := c.Summary()
	if len(s.Top) != TopProfileLimit {
		t.Fatalf("len(Top) = %d, want %d", len(s.Top), TopProfileLimit)
	}
	// Все записи топа — из числа 10 самых тяжёлых (i >= 10).
	for _, rec := range s.Top {
		var found bool
		for i := 10; i < TopProfileLimit+10; i++ {
			if rec.Path == fmt.Sprintf(`C:\repo\file%d.sql`, i) {
				found = true
				break
			}
		}
		if !found {
			t.Errorf("top contains light file %s", rec.Path)
		}
	}
	// Top ранжирован по убыванию parse_ms.
	for i := 1; i < len(s.Top); i++ {
		if s.Top[i-1].ParseMs < s.Top[i].ParseMs {
			t.Errorf("top not sorted desc: [%d]=%f < [%d]=%f", i-1, s.Top[i-1].ParseMs, i, s.Top[i].ParseMs)
		}
	}
}

// TestFileProfileCollector_EmptySummary: пустой коллектор — nil.
func TestFileProfileCollector_EmptySummary(t *testing.T) {
	c := newFileProfileCollector("")
	if s := c.Summary(); s != nil {
		t.Fatalf("Summary = %#v, want nil", s)
	}
	// Close без writer безопасен.
	c.Close()
	if err := c.WriteErr(); err != nil {
		t.Fatalf("WriteErr = %v, want nil", err)
	}
}

// TestFileProfileCollector_FailedRecord: неуспешная запись попадает в сводку.
func TestFileProfileCollector_FailedRecord(t *testing.T) {
	c := newFileProfileCollector("")
	file, prof, stats := testProfileRecord(1)
	prof.Failed = true
	c.addRecord(file, prof, stats)
	s := c.Summary()
	if s.Count != 1 || s.Failed != 1 {
		t.Fatalf("Count=%d Failed=%d, want 1/1", s.Count, s.Failed)
	}
	if !s.Top[0].Failed {
		t.Error("top record Failed = false, want true")
	}
}

// TestScanStatsEntityCount: сумма счётчиков сущностей.
func TestScanStatsEntityCount(t *testing.T) {
	stats := &model.ScanStats{
		Procedures:   2,
		Tables:       1,
		Columns:      10,
		FilesScanned: 7, // не сущность — в сумму не входит
		FilesIndexed: 7,
		Errors:       1,
	}
	if got := scanStatsEntityCount(stats); got != 13 {
		t.Fatalf("scanStatsEntityCount = %d, want 13", got)
	}
}
