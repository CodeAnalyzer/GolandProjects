//go:build integration

package rti

import (
	"context"
	"database/sql"
	"errors"
	"testing"
	"time"

	"github.com/codebase/internal/store"
	"github.com/codebase/internal/store/testutil"
)

func makeSessionCalls(n int) ([]*RTICall, []*RTIClientEvent) {
	calls := make([]*RTICall, n)
	events := make([]*RTIClientEvent, n)
	for i := 0; i < n; i++ {
		calls[i] = &RTICall{Procedure: "ProcX", EnterLine: i + 1, ExitLine: i + 2, ElapsedMs: 10, NestLevel: 0, SPID: 1}
		events[i] = &RTIClientEvent{PID: 100, SeqNo: i + 1, Line: i + 1, Kind: "sql_block", ElapsedMs: 5}
	}
	return calls, events
}

// TestAnalyzeAfterLoad_BestEffort_RTI — задача 2.2 change speedup-session-load:
// ошибка шага ANALYZE после загрузки не отменяет успешное сохранение сессии;
// в норме шаг обновляет статистику таблиц сессии (rti_calls, rti_client_events).
func TestAnalyzeAfterLoad_BestEffort_RTI(t *testing.T) {
	db := testutil.Open(t)
	ctx := context.Background()

	calls, events := makeSessionCalls(50000)

	prev := analyzeSessionTables
	analyzeSessionTables = func(context.Context, *store.DB) error { return errors.New("forced analyze failure") }
	id, err := SaveSession(ctx, db, &RTIParseResult{Summary: RTISummary{FilePath: "a.rti", FileSize: 10}, Calls: calls, ClientEvents: events}, "a.rti", "a.rti")
	analyzeSessionTables = prev
	if err != nil {
		t.Fatalf("SaveSession with failing ANALYZE step: %v (ошибка шага не должна отменять загрузку)", err)
	}
	if id == 0 {
		t.Fatal("SaveSession with failing ANALYZE step returned session 0")
	}
	var count int
	if err := db.QueryRow(`SELECT count(*) FROM rti_calls WHERE session_id = $1`, id).Scan(&count); err != nil || count != 50000 {
		t.Fatalf("rti_calls после загрузки с ошибкой ANALYZE: %d (want 50000), err=%v", count, err)
	}

	if _, err := SaveSession(ctx, db, &RTIParseResult{Summary: RTISummary{FilePath: "b.rti", FileSize: 10}, Calls: calls, ClientEvents: events}, "b.rti", "b.rti"); err != nil {
		t.Fatalf("SaveSession (normal ANALYZE): %v", err)
	}

	deadline := time.Now().Add(15 * time.Second)
	for _, table := range []string{"rti_calls", "rti_client_events"} {
		for {
			var analyzed sql.NullTime
			var reltuples float64
			err := db.QueryRow(`SELECT s.last_analyze, c.reltuples FROM pg_stat_user_tables s JOIN pg_class c ON c.oid = s.relid WHERE s.relname = $1`, table).Scan(&analyzed, &reltuples)
			if err == nil && analyzed.Valid && reltuples >= 100000 {
				break
			}
			if time.Now().After(deadline) {
				t.Fatalf("статистика %s не обновлена шагом ANALYZE: last_analyze=%v reltuples=%v err=%v", table, analyzed.Time, reltuples, err)
			}
			_, _ = db.Exec(`SELECT pg_stat_force_next_flush()`)
			time.Sleep(250 * time.Millisecond)
		}
	}
}
