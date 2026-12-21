//go:build integration

package mcp

import (
	"context"
	"database/sql"
	"strings"
	"testing"
	"time"

	"github.com/codebase/internal/rtisvc"
	"github.com/codebase/internal/store/testutil"
	"github.com/codebase/internal/trcsvc"
)

// TestSessionWriteHandlers_PlanBudgetExecute — handler'ы trc delete/prune:
// фаза планирования (N) → бюджет → исполнение. Прерывание во время удаления
// возвращает ошибку с текстом о помеченной сессии; list показывает
// deleting=true; повторный delete завершает удаление (задача 5.3).
func TestSessionWriteHandlers_PlanBudgetExecute(t *testing.T) {
	db := testutil.Open(t)
	ctx := context.Background()
	// Бюджет parse_timeout_sec=1 достаточно для малых сессий; прерывание
	// обеспечивается отменой родительского ctx (WithTimeout наследует родителя).
	if _, err := writeMCPTimeoutTestConfig(t, "\n[trc]\nparse_timeout_sec = 1\n\n[rti]\nparse_timeout_sec = 1\n"); err != nil {
		t.Fatalf("Load: %v", err)
	}
	registry := buildToolRegistry(db)

	var sid int64
	if err := db.QueryRow(`INSERT INTO trc_sessions (file_path, session_name, total_events, file_hash, parser_version) VALUES ('/x/mcp.trc', 'mcp.trc', 300, 'hash-mcp-e2e', 1) RETURNING id`).Scan(&sid); err != nil {
		t.Fatalf("insert trc session: %v", err)
	}
	for i := 0; i < 300; i++ {
		if _, err := db.Exec(`INSERT INTO trc_events (session_id, event_class) VALUES ($1, 10)`, sid); err != nil {
			t.Fatalf("insert event: %v", err)
		}
	}

	// Блокируем события: батч DELETE стоит на row lock, отмена родительского
	// ctx прерывает удаление детерминированно.
	lockTx, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatalf("begin lock tx: %v", err)
	}
	if _, err := lockTx.Exec(`SELECT id FROM trc_events WHERE session_id = $1 ORDER BY id LIMIT 50 FOR UPDATE`, sid); err != nil {
		_ = lockTx.Rollback()
		t.Fatalf("lock rows: %v", err)
	}

	delCtx, cancel := context.WithCancel(ctx)
	errCh := make(chan error, 1)
	go func() {
		_, err := registry["codebase_trc_delete"].Handler(delCtx, map[string]interface{}{"session_id": sid, "hard": true})
		errCh <- err
	}()
	time.Sleep(200 * time.Millisecond)
	cancel()
	delErr := <-errCh
	if delErr == nil {
		t.Fatal("отменённый trc delete завершился без ошибки")
	}
	if !strings.Contains(delErr.Error(), "marked as deleting") {
		t.Fatalf("ошибка не сообщает о помеченной сессии: %v", delErr)
	}
	if err := lockTx.Rollback(); err != nil {
		t.Fatalf("release lock tx: %v", err)
	}

	// list показывает статус удаления.
	listRes, err := registry["codebase_trc_list"].Handler(ctx, map[string]interface{}{})
	if err != nil {
		t.Fatalf("trc list: %v", err)
	}
	list, ok := listRes.(*trcsvc.ListResult)
	if !ok {
		t.Fatalf("trc list result type %T", listRes)
	}
	seenDeleting := false
	for _, s := range list.Sessions {
		if s.ID == sid {
			seenDeleting = s.Deleting && s.DeletingSince != nil
		}
	}
	if !seenDeleting {
		t.Fatal("trc list не показывает deleting=true для помеченной сессии")
	}

	// Повторный delete (без lock) завершает удаление.
	if _, err := registry["codebase_trc_delete"].Handler(ctx, map[string]interface{}{"session_id": sid}); err != nil {
		t.Fatalf("resume trc delete: %v", err)
	}
	var n int
	if err := db.QueryRow(`SELECT count(*) FROM trc_sessions WHERE id = $1`, sid).Scan(&n); err != nil || n != 0 {
		t.Fatalf("строка сессии после resume = %d (want 0), err=%v", n, err)
	}

	// rti prune: keep_last=0 удаляет все сессии (TRUNCATE-путь).
	if _, err := db.Exec(`INSERT INTO rti_sessions (file_path, session_name, total_calls) VALUES ('/x/mcp.rti', 'mcp.rti', 1)`); err != nil {
		t.Fatalf("insert rti session: %v", err)
	}
	pruneRes, err := registry["codebase_rti_prune"].Handler(ctx, map[string]interface{}{"keep_last": 0})
	if err != nil {
		t.Fatalf("rti prune: %v", err)
	}
	prune, ok := pruneRes.(*rtisvc.PruneResult)
	if !ok {
		t.Fatalf("rti prune result type %T", pruneRes)
	}
	if prune.DeletedCount != 1 {
		t.Fatalf("rti prune deleted_count = %d, want 1", prune.DeletedCount)
	}
	var rtiCount int
	if err := db.QueryRow(`SELECT count(*) FROM rti_sessions`).Scan(&rtiCount); err != nil || rtiCount != 0 {
		t.Fatalf("rti_sessions после prune = %d (want 0), err=%v", rtiCount, err)
	}
}

// TestSessionWriteHandlers_BudgetExpiresInterrupts — истечение динамического
// бюджета (не ручная отмена): при `[trc] parse_timeout_sec = 1` и зависшем
// на row lock батче WithTimeout отменяет удаление сам; повторный вызов
// завершает. Отличается от PlanBudgetExecute тем, что родительский ctx
// не отменяется — прерывание обеспечивает только write-бюджет.
func TestSessionWriteHandlers_BudgetExpiresInterrupts(t *testing.T) {
	db := testutil.Open(t)
	ctx := context.Background()
	if _, err := writeMCPTimeoutTestConfig(t, "\n[trc]\nparse_timeout_sec = 1\n"); err != nil {
		t.Fatalf("Load: %v", err)
	}
	registry := buildToolRegistry(db)

	var sid int64
	if err := db.QueryRow(`INSERT INTO trc_sessions (file_path, session_name, total_events) VALUES ('/x/budget.trc', 'budget.trc', 300) RETURNING id`).Scan(&sid); err != nil {
		t.Fatalf("insert trc session: %v", err)
	}
	for i := 0; i < 300; i++ {
		if _, err := db.Exec(`INSERT INTO trc_events (session_id, event_class) VALUES ($1, 10)`, sid); err != nil {
			t.Fatalf("insert event: %v", err)
		}
	}

	// Батч DELETE зависает на row lock; бюджет 1с (N=1) истекает сам.
	lockTx, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatalf("begin lock tx: %v", err)
	}
	if _, err := lockTx.Exec(`SELECT id FROM trc_events WHERE session_id = $1 ORDER BY id LIMIT 50 FOR UPDATE`, sid); err != nil {
		_ = lockTx.Rollback()
		t.Fatalf("lock rows: %v", err)
	}

	started := time.Now()
	_, delErr := registry["codebase_trc_delete"].Handler(ctx, map[string]interface{}{"session_id": sid, "hard": true})
	if delErr == nil {
		_ = lockTx.Rollback()
		t.Fatal("trc delete при истёкшем бюджете завершился без ошибки")
	}
	if !strings.Contains(delErr.Error(), "marked as deleting") {
		_ = lockTx.Rollback()
		t.Fatalf("ошибка не сообщает о помеченной сессии: %v", delErr)
	}
	elapsed := time.Since(started)
	if elapsed < time.Second || elapsed > 10*time.Second {
		_ = lockTx.Rollback()
		t.Fatalf("бюджет не отработал как 1с × N=1: elapsed=%s (ошибка=%v)", elapsed, delErr)
	}
	if err := lockTx.Rollback(); err != nil {
		t.Fatalf("release lock tx: %v", err)
	}

	// Сессия помечена; повторный вызов (бюджет вновь 1с, lock снят) завершает.
	var deletingSince sql.NullTime
	if err := db.QueryRow(`SELECT deleting_since FROM trc_sessions WHERE id = $1`, sid).Scan(&deletingSince); err != nil || !deletingSince.Valid {
		t.Fatalf("deleting_since после истечения бюджета = %v (want NOT NULL), err=%v", deletingSince, err)
	}
	if _, err := registry["codebase_trc_delete"].Handler(ctx, map[string]interface{}{"session_id": sid}); err != nil {
		t.Fatalf("resume trc delete: %v", err)
	}
	var n int
	if err := db.QueryRow(`SELECT count(*) FROM trc_sessions WHERE id = $1`, sid).Scan(&n); err != nil || n != 0 {
		t.Fatalf("строка сессии после resume = %d (want 0), err=%v", n, err)
	}
}
