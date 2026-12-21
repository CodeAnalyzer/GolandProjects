//go:build integration

package trcsvc

import (
	"context"
	"path/filepath"
	"testing"

	"github.com/codebase/internal/store/testutil"
	"github.com/codebase/internal/trc"
)

// TestExecuteDelete_MarkedSharedDeletedWithoutHard — сценарий дельты
// «Повторное удаление помеченной общей сессии без --hard завершает удаление»:
// ReleaseSession не декрементирует помеченные, удаление продолжается.
func TestExecuteDelete_MarkedSharedDeletedWithoutHard(t *testing.T) {
	db := testutil.Open(t)
	ctx := context.Background()
	p := trcTestPath(t)

	r1, err := ExecuteParse(ctx, db, p, ParseOptions{})
	if err != nil {
		t.Fatalf("first ExecuteParse: %v", err)
	}
	// Общая сессия с прерванным hard-удалением: use_count=3, помечена, хеш обнулён.
	if _, err := db.Exec(`UPDATE trc_sessions SET use_count = 3, deleting_since = NOW(), file_hash = NULL, parser_version = NULL WHERE id = $1`, r1.SessionID); err != nil {
		t.Fatalf("mark shared session: %v", err)
	}

	d, err := ExecuteDelete(ctx, db, DeleteParams{SessionID: r1.SessionID, Hard: false})
	if err != nil {
		t.Fatalf("ExecuteDelete marked shared (no hard): %v", err)
	}
	if !d.Deleted || d.DeletedCount != 1 || d.Decremented || d.UseCount != 0 {
		t.Fatalf("delete marked shared = %+v, want deleted=true decremented=false", d)
	}
	var events int
	if err := db.QueryRow(`SELECT count(*) FROM trc_events WHERE session_id = $1`, r1.SessionID).Scan(&events); err != nil || events != 0 {
		t.Fatalf("событий после удаления помеченной = %d (want 0), err=%v", events, err)
	}
	if _, err := trc.GetSession(ctx, db, r1.SessionID); err == nil {
		t.Fatal("строка помеченной сессии осталась после удаления")
	}
}

// TestExecuteParse_MarkedSessionNotReused — сценарий дельты «Помеченная
// удаляемая сессия не переиспользуется»: повторный parse создаёт новую сессию,
// use_count помеченной не меняется.
func TestExecuteParse_MarkedSessionNotReused(t *testing.T) {
	db := testutil.Open(t)
	ctx := context.Background()
	p := trcTestPath(t)

	r1, err := ExecuteParse(ctx, db, p, ParseOptions{})
	if err != nil {
		t.Fatalf("first ExecuteParse: %v", err)
	}
	if _, err := db.Exec(`UPDATE trc_sessions SET deleting_since = NOW(), file_hash = NULL, parser_version = NULL WHERE id = $1`, r1.SessionID); err != nil {
		t.Fatalf("mark session: %v", err)
	}

	r2, err := ExecuteParse(ctx, db, p, ParseOptions{})
	if err != nil {
		t.Fatalf("ExecuteParse after mark: %v", err)
	}
	if r2.SessionID == r1.SessionID {
		t.Fatalf("помеченная сессия %d переиспользована", r1.SessionID)
	}
	if r2.TotalEvents != r1.TotalEvents {
		t.Fatalf("полный разбор: TotalEvents=%d, want %d", r2.TotalEvents, r1.TotalEvents)
	}
	var markedUse int
	if err := db.QueryRow(`SELECT use_count FROM trc_sessions WHERE id = $1`, r1.SessionID).Scan(&markedUse); err != nil || markedUse != 1 {
		t.Fatalf("use_count помеченной = %d (want 1), err=%v", markedUse, err)
	}
}

// TestExecuteSummary_MetadataAndMarked — сценарии требования «Сводка сессии и
// достоверность total_events»: сессия с хешем — из метаданных; сессия без
// хеша (обрывок) — фактический подсчёт; помеченная — статус без числа.
func TestExecuteSummary_MetadataAndMarked(t *testing.T) {
	db := testutil.Open(t)
	ctx := context.Background()
	p := trcTestPath(t)

	// Здоровая сессия с хешем: total_events из строки, без count(*).
	r1, err := ExecuteParse(ctx, db, p, ParseOptions{})
	if err != nil {
		t.Fatalf("ExecuteParse: %v", err)
	}
	s1, err := ExecuteSummary(ctx, db, SessionSource{SessionID: r1.SessionID})
	if err != nil {
		t.Fatalf("ExecuteSummary healthy: %v", err)
	}
	if s1.TotalEvents == nil || *s1.TotalEvents != r1.TotalEvents {
		t.Fatalf("summary healthy: TotalEvents=%v, want %d", s1.TotalEvents, r1.TotalEvents)
	}
	if s1.Deleting || s1.DeletingSince != nil {
		t.Fatalf("summary healthy: Deleting=%v, want false", s1.Deleting)
	}
	if s1.Session == nil || s1.Session.TotalEvents != r1.TotalEvents {
		t.Fatalf("summary healthy: session.total_events=%v, want %d", s1.Session, r1.TotalEvents)
	}

	// Сессия без хеша (обрывок): total_events занижен в строке (0),
	// фактически — 3 события.
	var orphan int64
	if err := db.QueryRow(`INSERT INTO trc_sessions (file_path, session_name, total_events) VALUES ('/x/orphan.trc', 'orphan.trc', 0) RETURNING id`).Scan(&orphan); err != nil {
		t.Fatalf("insert orphan: %v", err)
	}
	for i := 0; i < 3; i++ {
		if _, err := db.Exec(`INSERT INTO trc_events (session_id, event_class) VALUES ($1, 10)`, orphan); err != nil {
			t.Fatalf("insert orphan event: %v", err)
		}
	}
	s2, err := ExecuteSummary(ctx, db, SessionSource{SessionID: orphan})
	if err != nil {
		t.Fatalf("ExecuteSummary orphan: %v", err)
	}
	if s2.TotalEvents == nil || *s2.TotalEvents != 3 {
		t.Fatalf("summary orphan: TotalEvents=%v, want 3 (фактический подсчёт)", s2.TotalEvents)
	}

	// Помеченная сессия: статус без достоверного числа.
	if _, err := db.Exec(`UPDATE trc_sessions SET total_events = 1000, deleting_since = NOW() WHERE id = $1`, r1.SessionID); err != nil {
		t.Fatalf("mark session: %v", err)
	}
	s3, err := ExecuteSummary(ctx, db, SessionSource{SessionID: r1.SessionID})
	if err != nil {
		t.Fatalf("ExecuteSummary marked: %v", err)
	}
	if s3.TotalEvents != nil {
		t.Fatalf("summary marked: TotalEvents=%v, want nil", s3.TotalEvents)
	}
	if !s3.Deleting || s3.DeletingSince == nil {
		t.Fatalf("summary marked: Deleting=%v DeletingSince=%v, want true/non-nil", s3.Deleting, s3.DeletingSince)
	}
}

// TestExecuteEvents_CountErrorReturnedNotZero — ошибка подсчёта событий
// возвращается ошибкой, а не нулевым total_count/filtered_count.
func TestExecuteEvents_CountErrorReturnedNotZero(t *testing.T) {
	db := testutil.Open(t)
	ctx := context.Background()
	p := trcTestPath(t)

	r1, err := ExecuteParse(ctx, db, p, ParseOptions{})
	if err != nil {
		t.Fatalf("ExecuteParse: %v", err)
	}

	canceled, cancel := context.WithCancel(ctx)
	cancel()
	res, err := ExecuteEvents(canceled, db, EventsParams{Source: SessionSource{SessionID: r1.SessionID}})
	if err == nil {
		t.Fatalf("ExecuteEvents с отменённым ctx = %+v, want error", res)
	}
	if res != nil && res.TotalCount != nil {
		t.Fatalf("ошибка подсчёта подменена значением: total_count=%d", *res.TotalCount)
	}
}

// TestSessionWriteTargetCount_Delete — оценка числа целей удаления для
// MCP-бюджета: по id — 1; по имени — окончательно удаляемые (hard/помеченные/
// use_count<=1), декрементируемые не считаются.
func TestSessionWriteTargetCount_Delete(t *testing.T) {
	db := testutil.Open(t)
	ctx := context.Background()
	p := trcTestPath(t)

	r1, err := ExecuteParse(ctx, db, p, ParseOptions{})
	if err != nil {
		t.Fatalf("ExecuteParse: %v", err)
	}
	r2, err := ExecuteParse(ctx, db, p, ParseOptions{})
	if err != nil {
		t.Fatalf("ExecuteParse reuse: %v", err)
	}
	_ = r2

	n, err := SessionWriteTargetCount(ctx, db, DeleteParams{SessionID: r1.SessionID})
	if err != nil || n != 1 {
		t.Fatalf("count by id = (%d, %v), want (1, nil)", n, err)
	}
	name := filepath.Base(p)
	// Общая сессия без hard: окончательных удалений нет → N=0 (бюджет max(1,N)).
	n, err = SessionWriteTargetCount(ctx, db, DeleteParams{Name: name})
	if err != nil || n != 0 {
		t.Fatalf("count by name shared = (%d, %v), want (0, nil)", n, err)
	}
	// Hard: одна цель.
	n, err = SessionWriteTargetCount(ctx, db, DeleteParams{Name: name, Hard: true})
	if err != nil || n != 1 {
		t.Fatalf("count by name hard = (%d, %v), want (1, nil)", n, err)
	}
	// Смена use_count между планом и исполнением: план N=0 (use_count=2,
	// без hard — только декремент), затем другой держатель снял счётчик до 1;
	// исполнение по имени решает по актуальному состоянию строки и удаляет.
	n, err = SessionWriteTargetCount(ctx, db, DeleteParams{Name: name})
	if err != nil || n != 0 {
		t.Fatalf("plan before race = (%d, %v), want (0, nil)", n, err)
	}
	d1, err := ExecuteDelete(ctx, db, DeleteParams{SessionID: r1.SessionID})
	if err != nil || !d1.Decremented || d1.Deleted {
		t.Fatalf("decrement holder = (%+v, %v), want decremented only", d1, err)
	}
	d2, err := ExecuteDelete(ctx, db, DeleteParams{Name: name})
	if err != nil || !d2.Deleted || d2.DeletedCount != 1 {
		t.Fatalf("execute by name after race = (%+v, %v), want deleted", d2, err)
	}

	// Помеченная: цель даже без hard (новая сессия после удаления).
	r3, err := ExecuteParse(ctx, db, p, ParseOptions{})
	if err != nil {
		t.Fatalf("ExecuteParse after delete: %v", err)
	}
	if _, err := db.Exec(`UPDATE trc_sessions SET deleting_since = NOW() WHERE id = $1`, r3.SessionID); err != nil {
		t.Fatalf("mark: %v", err)
	}
	n, err = SessionWriteTargetCount(ctx, db, DeleteParams{Name: name})
	if err != nil || n != 1 {
		t.Fatalf("count by name marked = (%d, %v), want (1, nil)", n, err)
	}
}

// TestSessionWriteTargetCount_Validation — ошибки параметров считаются до
// обращения к БД.
func TestSessionWriteTargetCount_Validation(t *testing.T) {
	db := testutil.Open(t)
	ctx := context.Background()

	cases := []DeleteParams{
		{SessionID: 1, Name: "x"},
		{},
	}
	for i, p := range cases {
		if _, err := SessionWriteTargetCount(ctx, db, p); err == nil {
			t.Fatalf("case %d: ожидалась ошибка валидации", i)
		}
	}
	badPrune := []PruneParams{
		{KeepLast: intPtrFor(1), KeepHours: intPtrFor(2)},
		{KeepHours: intPtrFor(0)},
		{KeepLast: intPtrFor(-1)},
	}
	for i, p := range badPrune {
		if _, err := PruneTargetCount(ctx, db, p); err == nil {
			t.Fatalf("prune case %d: ожидалась ошибка валидации", i)
		}
	}
}

// TestPruneTargetCount_MarkedIncluded — помеченные входят в число целей prune.
func TestPruneTargetCount_MarkedIncluded(t *testing.T) {
	db := testutil.Open(t)
	ctx := context.Background()

	var old1, fresh int64
	if err := db.QueryRow(`INSERT INTO trc_sessions (file_path, session_name, parsed_at) VALUES ('/x/o1.trc', 'o1.trc', NOW() - INTERVAL '3 days') RETURNING id`).Scan(&old1); err != nil {
		t.Fatalf("insert old: %v", err)
	}
	if err := db.QueryRow(`INSERT INTO trc_sessions (file_path, session_name) VALUES ('/x/f.trc', 'f.trc') RETURNING id`).Scan(&fresh); err != nil {
		t.Fatalf("insert fresh: %v", err)
	}
	if _, err := db.Exec(`UPDATE trc_sessions SET deleting_since = NOW() WHERE id = $1`, fresh); err != nil {
		t.Fatalf("mark fresh: %v", err)
	}

	n, err := PruneTargetCount(ctx, db, PruneParams{KeepLast: intPtrFor(1)})
	if err != nil || n != 1 {
		t.Fatalf("PruneTargetCount keep_last=1 = (%d, %v), want (1, nil) — только помеченная", n, err)
	}
	hours := 1
	n, err = PruneTargetCount(ctx, db, PruneParams{KeepHours: &hours})
	if err != nil || n != 2 {
		t.Fatalf("PruneTargetCount keep_hours=1 = (%d, %v), want (2, nil) — старая + помеченная", n, err)
	}
	_ = old1
}

func intPtrFor(v int) *int { return &v }
