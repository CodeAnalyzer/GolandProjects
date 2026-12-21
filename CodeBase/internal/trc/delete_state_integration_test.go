//go:build integration

package trc

import (
	"context"
	"database/sql"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/codebase/internal/store"
	"github.com/codebase/internal/store/testutil"
)

// markSessionDeletingForTest проставляет метку удаления напрямую (эмуляция
// прерванного удаления без запуска батчей).
func markSessionDeletingForTest(t *testing.T, db *store.DB, sessionID int64) {
	t.Helper()
	if _, err := db.Exec(`UPDATE trc_sessions SET deleting_since = NOW(), file_hash = NULL, parser_version = NULL WHERE id = $1`, sessionID); err != nil {
		t.Fatalf("mark deleting: %v", err)
	}
}

func countEventsForTest(t *testing.T, db *store.DB, sessionID int64) int {
	t.Helper()
	var n int
	if err := db.QueryRow(`SELECT count(*) FROM trc_events WHERE session_id = $1`, sessionID).Scan(&n); err != nil {
		t.Fatalf("count trc_events: %v", err)
	}
	return n
}

// TestDeleteSession_InterruptedMarksDeletingAndResumes — задачи 2.1–2.4, 2.7:
// отмена между батчами оставляет сессию помеченной (deleting_since проставлен,
// file_hash/parser_version обнулены, часть событий осталась), ошибка сообщает
// о возобновлении; повторный DeleteSessionIDs завершает удаление.
func TestDeleteSession_InterruptedMarksDeletingAndResumes(t *testing.T) {
	db := testutil.Open(t)
	ctx := context.Background()

	SetBatchSize(50)
	defer SetBatchSize(50000)

	const total = 300
	sessionID, err := SaveSession(ctx, db, &TRCParseResult{Header: &TraceHeader{}, Events: withEventIndex(makeEventsWithProc(total))}, "/x/big.trc", "big.trc", int64(10))
	if err != nil {
		t.Fatalf("SaveSession: %v", err)
	}
	if err := SetSessionHash(ctx, db, sessionID, "hash-delete-state", ParserVersion); err != nil {
		t.Fatalf("SetSessionHash: %v", err)
	}

	// Блокируем вторую порцию строк: первый батч успевает закоммититься,
	// второй стоит на row lock — отмена ctx приходится на середину цикла.
	lockTx, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatalf("begin lock tx: %v", err)
	}
	if _, err := lockTx.Exec(`SELECT id FROM trc_events WHERE session_id = $1 ORDER BY id LIMIT 50 FOR UPDATE`, sessionID); err != nil {
		_ = lockTx.Rollback()
		t.Fatalf("lock first batch rows: %v", err)
	}

	delCtx, cancel := context.WithCancel(ctx)
	errCh := make(chan error, 1)
	go func() { errCh <- DeleteSession(delCtx, db, sessionID) }()

	// Пока lock удерживается, цикл батчей не может завершиться (первый
	// батч либо успевает закоммититься на незаблокированных строках, либо
	// сам стоит на lock) — фиксированной паузы достаточно, чтобы оказаться
	// в середине удаления; отмена ctx прерывает его детерминированно.
	time.Sleep(200 * time.Millisecond)
	cancel()
	delErr := <-errCh
	if delErr == nil {
		t.Fatal("отменённое DeleteSession завершилось без ошибки")
	}
	if !strings.Contains(delErr.Error(), "marked as deleting") || !strings.Contains(delErr.Error(), "retry") {
		t.Fatalf("ошибка не сообщает о возобновлении: %v", delErr)
	}
	if err := lockTx.Rollback(); err != nil {
		t.Fatalf("release lock tx: %v", err)
	}

	// Состояние после прерывания: строка помечена, хеш освобождён, события остались.
	var deletingSince sql.NullTime
	var fileHash sql.NullString
	var parserVersion sql.NullInt64
	if err := db.QueryRow(`SELECT deleting_since, file_hash, parser_version FROM trc_sessions WHERE id = $1`, sessionID).
		Scan(&deletingSince, &fileHash, &parserVersion); err != nil {
		t.Fatalf("session row after interrupt: %v", err)
	}
	if !deletingSince.Valid {
		t.Fatal("deleting_since IS NULL после прерванного удаления")
	}
	if fileHash.Valid {
		t.Fatal("file_hash не обнулён после прерванного удаления")
	}
	if parserVersion.Valid {
		t.Fatal("parser_version не обнулён после прерванного удаления")
	}
	remain := countEventsForTest(t, db, sessionID)
	if remain <= 0 || remain > total {
		t.Fatalf("событий после прерывания = %d, want 1..%d", remain, total)
	}

	// Видимость статуса: GetSession/ListSessions (задача 2.1).
	marked, err := GetSession(ctx, db, sessionID)
	if err != nil {
		t.Fatalf("GetSession marked: %v", err)
	}
	if !marked.Deleting || marked.DeletingSince == nil {
		t.Fatalf("GetSession: Deleting=%v DeletingSince=%v, want true/non-nil", marked.Deleting, marked.DeletingSince)
	}
	healthyID, err := SaveSession(ctx, db, &TRCParseResult{Header: &TraceHeader{}, Events: withEventIndex(makeEventsWithProc(10))}, "/x/ok.trc", "ok.trc", int64(10))
	if err != nil {
		t.Fatalf("SaveSession healthy: %v", err)
	}
	sessions, err := ListSessions(ctx, db, 10)
	if err != nil {
		t.Fatalf("ListSessions: %v", err)
	}
	seenMarked, seenHealthy := false, false
	for _, s := range sessions {
		switch s.ID {
		case sessionID:
			seenMarked = s.Deleting && s.DeletingSince != nil
		case healthyID:
			seenHealthy = !s.Deleting && s.DeletingSince == nil
		}
	}
	if !seenMarked || !seenHealthy {
		t.Fatalf("ListSessions: marked=%v healthy=%v, want true/true", seenMarked, seenHealthy)
	}

	// Возобновление через экспортированный DeleteSessionIDs (задача 2.7).
	if err := DeleteSessionIDs(ctx, db, []int64{sessionID}); err != nil {
		t.Fatalf("DeleteSessionIDs resume: %v", err)
	}
	if n := countEventsForTest(t, db, sessionID); n != 0 {
		t.Fatalf("событий после возобновления = %d, want 0", n)
	}
	if _, err := GetSession(ctx, db, sessionID); !errors.Is(err, sql.ErrNoRows) {
		t.Fatalf("строка сессии после возобновления: err=%v, want sql.ErrNoRows", err)
	}
}

// TestReleaseSession_MarkedSessionNotDecremented — задача 2.4: помеченная
// сессия не декрементируется (guard deleting_since IS NULL).
func TestReleaseSession_MarkedSessionNotDecremented(t *testing.T) {
	db := testutil.Open(t)
	ctx := context.Background()

	sessionID, err := SaveSession(ctx, db, &TRCParseResult{Header: &TraceHeader{}, Events: withEventIndex(makeEventsWithProc(10))}, "/x/shared.trc", "shared.trc", int64(10))
	if err != nil {
		t.Fatalf("SaveSession: %v", err)
	}
	if err := SetSessionHash(ctx, db, sessionID, "hash-shared", ParserVersion); err != nil {
		t.Fatalf("SetSessionHash: %v", err)
	}
	if _, err := db.Exec(`UPDATE trc_sessions SET use_count = 3 WHERE id = $1`, sessionID); err != nil {
		t.Fatalf("set use_count=3: %v", err)
	}
	markSessionDeletingForTest(t, db, sessionID)

	remaining, ok, err := ReleaseSession(ctx, db, sessionID)
	if err != nil {
		t.Fatalf("ReleaseSession marked: %v", err)
	}
	if ok || remaining != 0 {
		t.Fatalf("ReleaseSession marked = (%d, %v), want (0, false)", remaining, ok)
	}
	var useCount int
	if err := db.QueryRow(`SELECT use_count FROM trc_sessions WHERE id = $1`, sessionID).Scan(&useCount); err != nil || useCount != 3 {
		t.Fatalf("use_count помеченной = %d (want 3), err=%v", useCount, err)
	}
}

// TestAcquireSessionByHash_IgnoresMarked — задача 2.5: помеченная сессия не
// находится поиском по хешу (хеш обнулён + guard deleting_since IS NULL).
func TestAcquireSessionByHash_IgnoresMarked(t *testing.T) {
	db := testutil.Open(t)
	ctx := context.Background()

	sessionID, err := SaveSession(ctx, db, &TRCParseResult{Header: &TraceHeader{}, Events: withEventIndex(makeEventsWithProc(10))}, "/x/reuse.trc", "reuse.trc", int64(10))
	if err != nil {
		t.Fatalf("SaveSession: %v", err)
	}
	hash := "hash-acquire-marked"
	if err := SetSessionHash(ctx, db, sessionID, hash, ParserVersion); err != nil {
		t.Fatalf("SetSessionHash: %v", err)
	}
	markSessionDeletingForTest(t, db, sessionID)

	id, useCount, err := AcquireSessionByHash(ctx, db, hash, ParserVersion)
	if err != nil {
		t.Fatalf("AcquireSessionByHash marked: %v", err)
	}
	if id != 0 || useCount != 0 {
		t.Fatalf("AcquireSessionByHash marked = (%d, %d), want (0, 0)", id, useCount)
	}
	var uc int
	if err := db.QueryRow(`SELECT use_count FROM trc_sessions WHERE id = $1`, sessionID).Scan(&uc); err != nil || uc != 1 {
		t.Fatalf("use_count помеченной после acquire = %d (want 1), err=%v", uc, err)
	}
}

// insertSessionForPruneTest создаёт сессию с заданным parsed_at (дни назад).
func insertSessionForPruneTest(t *testing.T, db *store.DB, name string, daysAgo float64) int64 {
	t.Helper()
	var id int64
	if err := db.QueryRow(`INSERT INTO trc_sessions (file_path, session_name, parsed_at) VALUES ($1, $2, NOW() - ($3 || ' days')::interval) RETURNING id`,
		"/x/"+name, name, daysAgo).Scan(&id); err != nil {
		t.Fatalf("insert session %s: %v", name, err)
	}
	return id
}

// TestPruneSessions_MarkedDoNotOccupyKeepSlots — задача 2.6: помеченные
// удаляются независимо от окна keep_last и не занимают слоты оставляемых N.
func TestPruneSessions_MarkedDoNotOccupyKeepSlots(t *testing.T) {
	db := testutil.Open(t)
	ctx := context.Background()

	oldNormal := insertSessionForPruneTest(t, db, "old.trc", 3)
	freshMarked := insertSessionForPruneTest(t, db, "marked.trc", 0)
	markSessionDeletingForTest(t, db, freshMarked)

	deleted, err := PruneSessions(ctx, db, 1)
	if err != nil {
		t.Fatalf("PruneSessions keep_last=1: %v", err)
	}
	if deleted != 1 {
		t.Fatalf("deleted = %d, want 1 (только помеченная)", deleted)
	}
	var existsOld, existsMarked bool
	if err := db.QueryRow(`SELECT EXISTS(SELECT 1 FROM trc_sessions WHERE id = $1)`, oldNormal).Scan(&existsOld); err != nil {
		t.Fatal(err)
	}
	if err := db.QueryRow(`SELECT EXISTS(SELECT 1 FROM trc_sessions WHERE id = $1)`, freshMarked).Scan(&existsMarked); err != nil {
		t.Fatal(err)
	}
	if !existsOld || existsMarked {
		t.Fatalf("после keep_last=1: old=%v marked=%v, want true/false", existsOld, existsMarked)
	}
}

// TestPruneSessions_MarkedAmongNormals — задача 2.6 (keep_last 2): при трёх
// сессиях (помеченная свежая + две обычные) остаются обе обычные, удаляется
// только помеченная.
func TestPruneSessions_MarkedAmongNormals(t *testing.T) {
	db := testutil.Open(t)
	ctx := context.Background()

	marked := insertSessionForPruneTest(t, db, "marked2.trc", 0)
	markSessionDeletingForTest(t, db, marked)
	mid := insertSessionForPruneTest(t, db, "mid.trc", 2)
	old := insertSessionForPruneTest(t, db, "old2.trc", 5)

	deleted, err := PruneSessions(ctx, db, 2)
	if err != nil {
		t.Fatalf("PruneSessions keep_last=2: %v", err)
	}
	if deleted != 1 {
		t.Fatalf("deleted = %d, want 1", deleted)
	}
	var existsMarked, existsMid, existsOld bool
	for _, pair := range []struct {
		id   int64
		flag *bool
	}{
		{marked, &existsMarked}, {mid, &existsMid}, {old, &existsOld},
	} {
		if err := db.QueryRow(`SELECT EXISTS(SELECT 1 FROM trc_sessions WHERE id = $1)`, pair.id).Scan(pair.flag); err != nil {
			t.Fatal(err)
		}
	}
	if existsMarked || !existsMid || !existsOld {
		t.Fatalf("после keep_last=2: marked=%v mid=%v old=%v, want false/true/true", existsMarked, existsMid, existsOld)
	}
}

// TestPruneSessionsOlderThan_IncludesMarked — задача 2.6 (keep_hours):
// сессии старше cutoff удаляются; помеченная удаляется независимо от окна.
func TestPruneSessionsOlderThan_IncludesMarked(t *testing.T) {
	db := testutil.Open(t)
	ctx := context.Background()

	recent := insertSessionForPruneTest(t, db, "recent.trc", 1.0/24) // ~1 час назад
	oldHours := insertSessionForPruneTest(t, db, "oldhours.trc", 2)   // ~48 часов назад
	freshMarked := insertSessionForPruneTest(t, db, "markedh.trc", 0)
	markSessionDeletingForTest(t, db, freshMarked)

	cutoff := time.Now().Add(-24 * time.Hour)
	deleted, err := PruneSessionsOlderThan(ctx, db, cutoff)
	if err != nil {
		t.Fatalf("PruneSessionsOlderThan: %v", err)
	}
	if deleted != 2 {
		t.Fatalf("deleted = %d, want 2 (старая + помеченная)", deleted)
	}
	var existsRecent, existsOld, existsMarked bool
	for _, pair := range []struct {
		id   int64
		flag *bool
	}{
		{recent, &existsRecent}, {oldHours, &existsOld}, {freshMarked, &existsMarked},
	} {
		if err := db.QueryRow(`SELECT EXISTS(SELECT 1 FROM trc_sessions WHERE id = $1)`, pair.id).Scan(pair.flag); err != nil {
			t.Fatal(err)
		}
	}
	if !existsRecent || existsOld || existsMarked {
		t.Fatalf("после keep_hours: recent=%v old=%v marked=%v, want true/false/false", existsRecent, existsOld, existsMarked)
	}
}
