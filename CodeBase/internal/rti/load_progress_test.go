package rti

import (
	"sync"
	"testing"
)

func TestProgressSink_NilSafe(t *testing.T) {
	var s *ProgressSink
	s.Update(func(p *LoadProgress) { p.Phase = "read" })
	if got := s.Snapshot(); got != (LoadProgress{}) {
		t.Fatalf("nil sink snapshot = %+v, want zero", got)
	}
}

func TestProgressSink_UpdateSnapshotAndConcurrency(t *testing.T) {
	var s ProgressSink
	s.Update(func(p *LoadProgress) {
		p.Phase = "parse"
		p.Lines = 42
		p.SaveStageTotal = 6
	})
	got := s.Snapshot()
	if got.Phase != "parse" || got.Lines != 42 || got.SaveStageTotal != 6 {
		t.Fatalf("unexpected snapshot: %+v", got)
	}

	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(2)
		go func() {
			defer wg.Done()
			for j := 0; j < 500; j++ {
				s.Update(func(p *LoadProgress) { p.Lines++ })
			}
		}()
		go func() {
			defer wg.Done()
			for j := 0; j < 500; j++ {
				_ = s.Snapshot()
			}
		}()
	}
	wg.Wait()
	if got := s.Snapshot().Lines; got != 42+8*500 {
		t.Fatalf("Lines = %d, want %d", got, 42+8*500)
	}
}
