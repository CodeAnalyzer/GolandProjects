package indexer

import (
	"sync"
	"testing"
)

// TestPendingIncludeRefs_ConcurrentAddSnapshot: конкурентное добавление из
// нескольких горутин под pendingMu не теряет записи; снапшот возвращает все
// и очищает pending; повторный снапшот пуст; кандидаты приводятся к поисковой
// нормализации (lower + '\'→'/' + TrimSpace).
func TestPendingIncludeRefs_ConcurrentAddSnapshot(t *testing.T) {
	idx := &Indexer{shared: newIndexerSharedState()}

	const goroutines = 12
	const perGoroutine = 200
	var wg sync.WaitGroup
	for g := 0; g < goroutines; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			for i := 0; i < perGoroutine; i++ {
				idx.addPendingIncludeRef(int64(g*perGoroutine+i), " X.H ", []string{"D:\\A\\B.H"})
			}
		}(g)
	}
	wg.Wait()

	refs := idx.snapshotPendingIncludeRefs()
	if len(refs) != goroutines*perGoroutine {
		t.Fatalf("снапшот = %d записей, want %d", len(refs), goroutines*perGoroutine)
	}
	seen := make(map[int64]struct{}, len(refs))
	for _, ref := range refs {
		seen[ref.DirectiveID] = struct{}{}
		if ref.IncludePath != " X.H " {
			t.Errorf("IncludePath = %q, want сырое значение", ref.IncludePath)
		}
		if len(ref.Candidates) != 1 || ref.Candidates[0] != "d:/a/b.h" {
			t.Errorf("кандидаты = %v, want [d:/a/b.h] (поисковая нормализация)", ref.Candidates)
		}
	}
	if len(seen) != len(refs) {
		t.Fatalf("уникальных DirectiveID = %d, want %d", len(seen), len(refs))
	}

	if again := idx.snapshotPendingIncludeRefs(); len(again) != 0 {
		t.Fatalf("повторный снапшот = %d записей, want 0", len(again))
	}
}
