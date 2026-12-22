package trc

import (
	"sync"
	"testing"
)

func TestLoadProgress_EstimatedTotal(t *testing.T) {
	cases := []struct {
		name string
		p    LoadProgress
		want int
	}{
		{"zero", LoadProgress{}, 0},
		{"no decoded", LoadProgress{FileSize: 100, BytesRead: 10, ParseStart: 0}, 0},
		{"no read", LoadProgress{FileSize: 100, ParseStart: 10, BytesRead: 10, EventsDecoded: 5}, 0},
		{"no file size", LoadProgress{ParseStart: 0, BytesRead: 10, EventsDecoded: 5}, 0},
		{"parse start only", LoadProgress{FileSize: 10, ParseStart: 10, BytesRead: 20, EventsDecoded: 5}, 0},
		{
			"accounts for parse start",
			LoadProgress{FileSize: 1100, ParseStart: 100, BytesRead: 600, EventsDecoded: 50},
			100, // (1100-100)*50/(600-100)
		},
		{
			"simple ratio",
			LoadProgress{FileSize: 1000, BytesRead: 500, EventsDecoded: 100},
			200,
		},
	}
	for _, c := range cases {
		if got := c.p.EstimatedTotal(); got != c.want {
			t.Errorf("%s: got %d, want %d", c.name, got, c.want)
		}
	}
}

func TestLoadProgress_EstimatedTotalMonotonic(t *testing.T) {
	// При стабильном среднем размере события оценка не убывает по мере чтения.
	p := LoadProgress{FileSize: 10000, ParseStart: 500}
	prev := 0
	for read := int64(1000); read <= 9000; read += 1000 {
		decoded := int((read - p.ParseStart) / 10)
		p.BytesRead = read
		p.EventsDecoded = decoded
		est := p.EstimatedTotal()
		if est < prev {
			t.Fatalf("estimate decreased: %d -> %d at read=%d", prev, est, read)
		}
		prev = est
	}
}

func TestProgressSink_NilSafe(t *testing.T) {
	var s *ProgressSink
	s.Update(func(p *LoadProgress) { p.Phase = "hash" })
	if got := s.Snapshot(); got != (LoadProgress{}) {
		t.Fatalf("nil sink snapshot = %+v, want zero", got)
	}
}

func TestProgressSink_UpdateSnapshotAndConcurrency(t *testing.T) {
	var s ProgressSink
	s.Update(func(p *LoadProgress) {
		p.Phase = "load"
		p.EventsDecoded = 10
	})
	if got := s.Snapshot(); got.Phase != "load" || got.EventsDecoded != 10 {
		t.Fatalf("unexpected snapshot: %+v", got)
	}

	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(2)
		go func() {
			defer wg.Done()
			for j := 0; j < 500; j++ {
				s.Update(func(p *LoadProgress) { p.EventsDecoded++ })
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
	if got := s.Snapshot().EventsDecoded; got != 10+8*500 {
		t.Fatalf("EventsDecoded = %d, want %d", got, 10+8*500)
	}
}
