//go:build integration

package trc

import (
	"context"
	"testing"

	"github.com/codebase/internal/store/testutil"
)

// TestDeleteSession_InterruptedStubLeavesNoEvents — задача 4.1 change
// speedup-session-load: инвариант «события удаляются до сессии» без CASCADE.
// Сессия-обрывок (строка создана ParseFileToDB до событий, часть событий
// вставлена до обрыва) после DeleteSession не оставляет ни событий, ни
// строки сессии.
func TestDeleteSession_InterruptedStubLeavesNoEvents(t *testing.T) {
	db := testutil.Open(t)
	ctx := context.Background()

	var stub int64
	if err := db.QueryRow(`INSERT INTO trc_sessions (file_path, total_events) VALUES ('/x/partial.trc', 0) RETURNING id`).Scan(&stub); err != nil {
		t.Fatalf("insert stub session: %v", err)
	}
	baseID, err := getBaseID(ctx, db)
	if err != nil {
		t.Fatalf("getBaseID: %v", err)
	}
	if err := insertTRCEvents(ctx, db, withEventIndex(makeEventsWithProc(3000)), stub, baseID); err != nil {
		t.Fatalf("insert partial events: %v", err)
	}
	var before int
	if err := db.QueryRow(`SELECT count(*) FROM trc_events WHERE session_id = $1`, stub).Scan(&before); err != nil || before != 3000 {
		t.Fatalf("частичная загрузка: %d событий (want 3000), err=%v", before, err)
	}

	if err := DeleteSession(ctx, db, stub); err != nil {
		t.Fatalf("DeleteSession(stub): %v", err)
	}
	var after int
	if err := db.QueryRow(`SELECT count(*) FROM trc_events WHERE session_id = $1`, stub).Scan(&after); err != nil || after != 0 {
		t.Fatalf("после DeleteSession осталось событий: %d (want 0), err=%v", after, err)
	}
	if _, err := GetSession(ctx, db, stub); err == nil {
		t.Fatal("строка сессии-обрывка осталась после DeleteSession")
	}
}

// TestPruneSessions_TruncateAllWithoutFK — задача 4.1: prune --keep-last 0
// (TRUNCATE … CASCADE) работает и без FK trc_events → trc_sessions — обе
// таблицы пусты.
func TestPruneSessions_TruncateAllWithoutFK(t *testing.T) {
	db := testutil.Open(t)
	ctx := context.Background()

	for i, name := range []string{"a.trc", "b.trc"} {
		if _, err := SaveSession(ctx, db, &TRCParseResult{Header: &TraceHeader{}, Events: withEventIndex(makeEventsWithProc(100))},
			"/x/"+name, name, int64(10+i)); err != nil {
			t.Fatalf("SaveSession %s: %v", name, err)
		}
	}
	deleted, err := PruneSessions(ctx, db, 0)
	if err != nil {
		t.Fatalf("PruneSessions(0): %v", err)
	}
	if deleted != 2 {
		t.Fatalf("PruneSessions(0) deleted = %d, want 2", deleted)
	}
	var events, sessions int
	if err := db.QueryRow(`SELECT (SELECT count(*) FROM trc_events), (SELECT count(*) FROM trc_sessions)`).Scan(&events, &sessions); err != nil {
		t.Fatalf("count after truncate: %v", err)
	}
	if events != 0 || sessions != 0 {
		t.Fatalf("после TRUNCATE: events=%d sessions=%d, want 0/0", events, sessions)
	}
	var fks int
	if err := db.QueryRow(`SELECT count(*) FROM pg_constraint WHERE contype = 'f' AND conrelid = to_regclass('trc_events')`).Scan(&fks); err != nil || fks != 0 {
		t.Fatalf("FK на trc_events: %d (want 0 — TRUNCATE CASCADE не должен на него полагаться), err=%v", fks, err)
	}
}
