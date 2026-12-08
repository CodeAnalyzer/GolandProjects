package indexer

import (
	"context"
	"testing"
)

// TestSaveIncludeDirectives_EmptySliceNoDB (задача 3.2): пустой срез —
// без обращения к БД (ранний выход до db — db = nil не паникует).
func TestSaveIncludeDirectives_EmptySliceNoDB(t *testing.T) {
	idx := &Indexer{shared: newIndexerSharedState()} // db намеренно nil
	if err := idx.saveIncludeDirectives(context.Background(), 1, "D:/x.sql", nil); err != nil {
		t.Fatalf("nil-срез: err = %v, want nil (без обращения к БД)", err)
	}
	if err := idx.saveIncludeDirectives(context.Background(), 1, "D:/x.sql", []includeDirectiveLine{}); err != nil {
		t.Fatalf("пустой срез: err = %v, want nil (без обращения к БД)", err)
	}
}
