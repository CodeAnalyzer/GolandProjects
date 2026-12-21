//go:build integration

package rti

import (
	"context"
	"database/sql"
	"strings"
	"testing"
	"time"

	"github.com/codebase/internal/store"
	"github.com/codebase/internal/store/testutil"
)

// markRTISessionDeletingForTest проставляет метку удаления напрямую
// (эмуляция прерванного удаления без запуска батчей).
func markRTISessionDeletingForTest(t *testing.T, db *store.DB, sessionID int64) {
	t.Helper()
	if _, err := db.Exec(`UPDATE rti_sessions SET deleting_since = NOW(), file_hash = NULL, parser_version = NULL WHERE id = $1`, sessionID); err != nil {
		t.Fatalf("mark deleting: %v", err)
	}
}

// insertSessionWithEventsForTest создаёт сессию с одним вызовом и n
// клиентскими событиями, ссылающимися на этот вызов (server_call_id), —
// имитация данных с корреляцией для прерываемого удаления.
func insertSessionWithEventsForTest(t *testing.T, db *store.DB, path string, n int) int64 {
	t.Helper()
	var sid int64
	err := db.QueryRow(
		`INSERT INTO rti_sessions (file_path, file_size, total_calls, errors_count, max_nest_level, unparsed_lines, client_events_count)
		 VALUES ($1, 10, 1, 0, 0, 0, $2) RETURNING id`,
		path, n,
	).Scan(&sid)
	if err != nil {
		t.Fatalf("insert session %s: %v", path, err)
	}
	var callID int64
	err = db.QueryRow(
		`INSERT INTO rti_calls (session_id, procedure, enter_line, exit_line, elapsed_ms, nest_level, module_id, tran_count, begin_cnt, spid)
		 VALUES ($1, 'P', 1, 2, 1, 0, 0, 0, 0, 1) RETURNING id`,
		sid,
	).Scan(&callID)
	if err != nil {
		t.Fatalf("insert call for %s: %v", path, err)
	}
	for i := 0; i < n; i++ {
		if _, err := db.Exec(
			`INSERT INTO rti_client_events (session_id, pid, seq_no, line_no, kind, server_call_id)
			 VALUES ($1, 100, $2, $3, 'sql_block', $4)`,
			sid, i+1, i+1, callID,
		); err != nil {
			t.Fatalf("insert client event %d for %s: %v", i, path, err)
		}
	}
	return sid
}

// insertRTISessionForPruneTest создаёт сессию с заданным parsed_at (дни назад).
func insertRTISessionForPruneTest(t *testing.T, db *store.DB, name string, daysAgo float64) int64 {
	t.Helper()
	var id int64
	if err := db.QueryRow(`INSERT INTO rti_sessions (file_path, session_name, parsed_at) VALUES ($1, $2, NOW() - ($3 || ' days')::interval) RETURNING id`,
		"/x/"+name, name, daysAgo).Scan(&id); err != nil {
		t.Fatalf("insert session %s: %v", name, err)
	}
	return id
}

// countRTIClientEventsForTest — число клиентских событий сессии.
func countRTIClientEventsForTest(t *testing.T, db *store.DB, sessionID int64) int {
	t.Helper()
	var n int
	if err := db.QueryRow(`SELECT count(*) FROM rti_client_events WHERE session_id = $1`, sessionID).Scan(&n); err != nil {
		t.Fatalf("count rti_client_events: %v", err)
	}
	return n
}

// TestRTIDeleteSession_InterruptedMarksDeletingAndResumes — задачи 3.1–3.4:
// отмена между батчами rti_client_events оставляет сессию помеченной
// (deleting_since проставлен, file_hash/parser_version обнулены, события
// остались), ошибка сообщает о возобновлении; повторный DeleteSessionIDs
// завершает удаление без ошибок FK (client_events удаляются до calls).
func TestRTIDeleteSession_InterruptedMarksDeletingAndResumes(t *testing.T) {
	db := testutil.Open(t)
	ctx := context.Background()

	SetBatchSize(2)
	defer SetBatchSize(50000)

	const total = 10
	sessionID := insertSessionWithEventsForTest(t, db, "interrupt.rti", total)
	if err := SetSessionHash(ctx, db, sessionID, "hash-rti-delete-state", ParserVersion); err != nil {
		t.Fatalf("SetSessionHash: %v", err)
	}

	// Блокируем первую порцию строк: батч DELETE стоит на row lock — отмена
	// ctx приходится на середину цикла батчей (метка уже установлена).
	lockTx, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatalf("begin lock tx: %v", err)
	}
	if _, err := lockTx.Exec(`SELECT id FROM rti_client_events WHERE session_id = $1 ORDER BY id LIMIT 2 FOR UPDATE`, sessionID); err != nil {
		_ = lockTx.Rollback()
		t.Fatalf("lock first batch rows: %v", err)
	}

	delCtx, cancel := context.WithCancel(ctx)
	errCh := make(chan error, 1)
	go func() { errCh <- DeleteSession(delCtx, db, sessionID) }()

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
	if err := db.QueryRow(`SELECT deleting_since, file_hash, parser_version FROM rti_sessions WHERE id = $1`, sessionID).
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
	remain := countRTIClientEventsForTest(t, db, sessionID)
	if remain <= 0 || remain > total {
		t.Fatalf("клиентских событий после прерывания = %d, want 1..%d", remain, total)
	}

	// Видимость статуса: GetSession/ListSessions (задача 3.1).
	marked, err := GetSession(ctx, db, sessionID)
	if err != nil {
		t.Fatalf("GetSession marked: %v", err)
	}
	if !marked.Deleting || marked.DeletingSince == nil {
		t.Fatalf("GetSession: Deleting=%v DeletingSince=%v, want true/non-nil", marked.Deleting, marked.DeletingSince)
	}
	healthyID := insertPlainSession(t, db, "ok.rti")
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

	// Возобновление через экспортированный DeleteSessionIDs (задача 3.4):
	// оставшиеся события и вызовы удаляются, FK server_call_id не мешает.
	if err := DeleteSessionIDs(ctx, db, []int64{sessionID}); err != nil {
		t.Fatalf("DeleteSessionIDs resume: %v", err)
	}
	if n := countRTIClientEventsForTest(t, db, sessionID); n != 0 {
		t.Fatalf("клиентских событий после возобновления = %d, want 0", n)
	}
	assertSessionGone(t, db, sessionID)
}

// TestRTIReleaseSession_MarkedSessionNotDecremented — задача 3.3: помеченная
// сессия не декрементируется (guard deleting_since IS NULL).
func TestRTIReleaseSession_MarkedSessionNotDecremented(t *testing.T) {
	db := testutil.Open(t)
	ctx := context.Background()

	sessionID := insertPlainSession(t, db, "shared.rti")
	if err := SetSessionHash(ctx, db, sessionID, "hash-rti-shared", ParserVersion); err != nil {
		t.Fatalf("SetSessionHash: %v", err)
	}
	if _, err := db.Exec(`UPDATE rti_sessions SET use_count = 3 WHERE id = $1`, sessionID); err != nil {
		t.Fatalf("set use_count=3: %v", err)
	}
	markRTISessionDeletingForTest(t, db, sessionID)

	remaining, ok, err := ReleaseSession(ctx, db, sessionID)
	if err != nil {
		t.Fatalf("ReleaseSession marked: %v", err)
	}
	if ok || remaining != 0 {
		t.Fatalf("ReleaseSession marked = (%d, %v), want (0, false)", remaining, ok)
	}
	var useCount int
	if err := db.QueryRow(`SELECT use_count FROM rti_sessions WHERE id = $1`, sessionID).Scan(&useCount); err != nil || useCount != 3 {
		t.Fatalf("use_count помеченной = %d (want 3), err=%v", useCount, err)
	}
}

// TestRTIAcquireSessionByHash_IgnoresMarked — задача 3.3: помеченная сессия
// не находится поиском по хешу (guard deleting_since IS NULL).
func TestRTIAcquireSessionByHash_IgnoresMarked(t *testing.T) {
	db := testutil.Open(t)
	ctx := context.Background()

	sessionID := insertPlainSession(t, db, "reuse.rti")
	hash := "hash-rti-acquire-marked"
	if err := SetSessionHash(ctx, db, sessionID, hash, ParserVersion); err != nil {
		t.Fatalf("SetSessionHash: %v", err)
	}
	markRTISessionDeletingForTest(t, db, sessionID)

	id, useCount, err := AcquireSessionByHash(ctx, db, hash, ParserVersion)
	if err != nil {
		t.Fatalf("AcquireSessionByHash marked: %v", err)
	}
	if id != 0 || useCount != 0 {
		t.Fatalf("AcquireSessionByHash marked = (%d, %d), want (0, 0)", id, useCount)
	}
	var uc int
	if err := db.QueryRow(`SELECT use_count FROM rti_sessions WHERE id = $1`, sessionID).Scan(&uc); err != nil || uc != 1 {
		t.Fatalf("use_count помеченной после acquire = %d (want 1), err=%v", uc, err)
	}
}

// TestRTIPruneSessions_MarkedDoNotOccupyKeepSlots — задача 3.3: помеченные
// удаляются независимо от окна keep_last и не занимают слоты оставляемых N.
func TestRTIPruneSessions_MarkedDoNotOccupyKeepSlots(t *testing.T) {
	db := testutil.Open(t)
	ctx := context.Background()

	oldNormal := insertRTISessionForPruneTest(t, db, "old.rti", 3)
	freshMarked := insertRTISessionForPruneTest(t, db, "marked.rti", 0)
	markRTISessionDeletingForTest(t, db, freshMarked)

	deleted, err := PruneSessions(ctx, db, 1)
	if err != nil {
		t.Fatalf("PruneSessions keep_last=1: %v", err)
	}
	if deleted != 1 {
		t.Fatalf("deleted = %d, want 1 (только помеченная)", deleted)
	}
	var existsOld, existsMarked bool
	if err := db.QueryRow(`SELECT EXISTS(SELECT 1 FROM rti_sessions WHERE id = $1)`, oldNormal).Scan(&existsOld); err != nil {
		t.Fatal(err)
	}
	if err := db.QueryRow(`SELECT EXISTS(SELECT 1 FROM rti_sessions WHERE id = $1)`, freshMarked).Scan(&existsMarked); err != nil {
		t.Fatal(err)
	}
	if !existsOld || existsMarked {
		t.Fatalf("после keep_last=1: old=%v marked=%v, want true/false", existsOld, existsMarked)
	}
}

// TestRTIPruneSessions_MarkedAmongNormals — задача 3.3 (keep_last 2): при
// трёх сессиях (помеченная свежая + две обычные) остаются обе обычные,
// удаляется только помеченная.
func TestRTIPruneSessions_MarkedAmongNormals(t *testing.T) {
	db := testutil.Open(t)
	ctx := context.Background()

	marked := insertRTISessionForPruneTest(t, db, "marked2.rti", 0)
	markRTISessionDeletingForTest(t, db, marked)
	mid := insertRTISessionForPruneTest(t, db, "mid.rti", 2)
	old := insertRTISessionForPruneTest(t, db, "old2.rti", 5)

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
		if err := db.QueryRow(`SELECT EXISTS(SELECT 1 FROM rti_sessions WHERE id = $1)`, pair.id).Scan(pair.flag); err != nil {
			t.Fatal(err)
		}
	}
	if existsMarked || !existsMid || !existsOld {
		t.Fatalf("после keep_last=2: marked=%v mid=%v old=%v, want false/true/true", existsMarked, existsMid, existsOld)
	}
}

// TestRTIPruneSessionsOlderThan_IncludesMarked — задача 3.3 (keep_hours):
// сессии старше cutoff удаляются; помеченная удаляется независимо от окна.
func TestRTIPruneSessionsOlderThan_IncludesMarked(t *testing.T) {
	db := testutil.Open(t)
	ctx := context.Background()

	recent := insertRTISessionForPruneTest(t, db, "recent.rti", 1.0/24) // ~1 час назад
	oldHours := insertRTISessionForPruneTest(t, db, "oldhours.rti", 2)  // ~48 часов назад
	freshMarked := insertRTISessionForPruneTest(t, db, "markedh.rti", 0)
	markRTISessionDeletingForTest(t, db, freshMarked)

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
		if err := db.QueryRow(`SELECT EXISTS(SELECT 1 FROM rti_sessions WHERE id = $1)`, pair.id).Scan(pair.flag); err != nil {
			t.Fatal(err)
		}
	}
	if !existsRecent || existsOld || existsMarked {
		t.Fatalf("после keep_hours: recent=%v old=%v marked=%v, want true/false/false", existsRecent, existsOld, existsMarked)
	}
}

// insertRTISessionWithCallsForTest создаёт сессию с n вызовами (без клиентских
// событий) — первый батч-цикл (rti_client_events) проходит мгновенно,
// прерывание попадает в rti_calls.
func insertRTISessionWithCallsForTest(t *testing.T, db *store.DB, path string, n int) int64 {
	t.Helper()
	var sid int64
	if err := db.QueryRow(
		`INSERT INTO rti_sessions (file_path, file_size, total_calls, errors_count, max_nest_level, unparsed_lines)
		 VALUES ($1, 10, $2, 0, 0, 0) RETURNING id`,
		path, n,
	).Scan(&sid); err != nil {
		t.Fatalf("insert session %s: %v", path, err)
	}
	for i := 0; i < n; i++ {
		if _, err := db.Exec(
			`INSERT INTO rti_calls (session_id, procedure, enter_line, exit_line, elapsed_ms, nest_level, module_id, tran_count, begin_cnt, spid)
			 VALUES ($1, 'P', 1, 2, 1, 0, 0, 0, 0, 1)`,
			sid,
		); err != nil {
			t.Fatalf("insert call %d for %s: %v", i, path, err)
		}
	}
	return sid
}

// TestRTIDeleteSession_InterruptedDuringCalls — задача 3.2: прерывание в
// середине батчей rti_calls (не первой дочерней таблицы) — метка установлена,
// вызовы удалены частично, повторный DeleteSessionIDs завершает удаление
// (каскад rti_params/rti_checkpoints вместе с rti_calls не мешает).
func TestRTIDeleteSession_InterruptedDuringCalls(t *testing.T) {
	db := testutil.Open(t)
	ctx := context.Background()

	SetBatchSize(2)
	defer SetBatchSize(50000)

	const total = 10
	sessionID := insertRTISessionWithCallsForTest(t, db, "interrupt-calls.rti", total)

	// Блокируем первую порцию rti_calls: батч-цикл client_events проходит
	// мгновенно, DELETE calls стоит на row lock — отмена приходится на
	// середину второй дочерней таблицы.
	lockTx, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatalf("begin lock tx: %v", err)
	}
	if _, err := lockTx.Exec(`SELECT id FROM rti_calls WHERE session_id = $1 ORDER BY id LIMIT 2 FOR UPDATE`, sessionID); err != nil {
		_ = lockTx.Rollback()
		t.Fatalf("lock first batch rows: %v", err)
	}

	delCtx, cancel := context.WithCancel(ctx)
	errCh := make(chan error, 1)
	go func() { errCh <- DeleteSession(delCtx, db, sessionID) }()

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

	// Метка стоит; вызовы удалены частично; строка сессии на месте.
	var deletingSince sql.NullTime
	if err := db.QueryRow(`SELECT deleting_since FROM rti_sessions WHERE id = $1`, sessionID).Scan(&deletingSince); err != nil || !deletingSince.Valid {
		t.Fatalf("deleting_since после прерывания = %v (want NOT NULL), err=%v", deletingSince, err)
	}
	var calls int
	if err := db.QueryRow(`SELECT count(*) FROM rti_calls WHERE session_id = $1`, sessionID).Scan(&calls); err != nil || calls == 0 || calls > total {
		t.Fatalf("вызовов после прерывания = %d, want 1..%d (err=%v)", calls, total, err)
	}

	// Возобновление завершает удаление без FK-ошибок.
	if err := DeleteSessionIDs(ctx, db, []int64{sessionID}); err != nil {
		t.Fatalf("DeleteSessionIDs resume: %v", err)
	}
	assertSessionGone(t, db, sessionID)
}

// TestRTIFindPruneSessionIDs — задача 3.4: экспортированный выбор целей prune
// для MCP-слоя: keep_last — помеченные не занимают слоты; keep_hours —
// помеченная попадает в выборку независимо от окна.
func TestRTIFindPruneSessionIDs(t *testing.T) {
	db := testutil.Open(t)
	ctx := context.Background()

	marked := insertRTISessionForPruneTest(t, db, "mfp.rti", 0)
	markRTISessionDeletingForTest(t, db, marked)
	fresh := insertRTISessionForPruneTest(t, db, "fp.rti", 0)
	old := insertRTISessionForPruneTest(t, db, "fpo.rti", 4)

	ids, err := FindPruneSessionIDs(ctx, db, 1)
	if err != nil {
		t.Fatalf("FindPruneSessionIDs(1): %v", err)
	}
	// Остаётся последняя обычная (fresh); удаляются помеченная и старая ordinary.
	wantKeepLast := map[int64]bool{marked: true, old: true}
	if len(ids) != len(wantKeepLast) {
		t.Fatalf("FindPruneSessionIDs(1) = %v, want marked=%d old=%d", ids, marked, old)
	}
	for _, id := range ids {
		if !wantKeepLast[id] {
			t.Fatalf("FindPruneSessionIDs(1): неожиданный id %d (want marked=%d old=%d)", id, marked, old)
		}
	}

	older, err := FindPruneSessionIDsOlderThan(ctx, db, time.Now().Add(-24*time.Hour))
	if err != nil {
		t.Fatalf("FindPruneSessionIDsOlderThan: %v", err)
	}
	// Старая + помеченная; fresh не входит.
	want := map[int64]bool{marked: true, old: true}
	if len(older) != len(want) {
		t.Fatalf("FindPruneSessionIDsOlderThan = %v, want marked+old", older)
	}
	for _, id := range older {
		if !want[id] {
			t.Fatalf("FindPruneSessionIDsOlderThan: неожиданный id %d (want marked=%d old=%d)", id, marked, old)
		}
	}
	_ = fresh
}

