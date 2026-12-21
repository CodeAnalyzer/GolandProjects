//go:build integration

package rtisvc

import (
	"context"
	"path/filepath"
	"testing"

	"github.com/codebase/internal/rti"
	"github.com/codebase/internal/store/testutil"
)

// TestRTIExecuteDelete_MarkedSharedDeletedWithoutHard — сценарий дельты
// «Повторное удаление помеченной общей сессии без --hard завершает удаление»:
// ReleaseSession не декрементирует помеченные, удаление продолжается.
func TestRTIExecuteDelete_MarkedSharedDeletedWithoutHard(t *testing.T) {
	db := testutil.Open(t)
	ctx := context.Background()
	p := writeTempFile(t, ".rti", rtiSample)

	r1, err := ExecuteParse(ctx, db, p, ParseOptions{})
	if err != nil {
		t.Fatalf("first ExecuteParse: %v", err)
	}
	// Общая сессия с прерванным удалением: use_count=3, помечена, хеш обнулён.
	if _, err := db.Exec(`UPDATE rti_sessions SET use_count = 3, deleting_since = NOW(), file_hash = NULL, parser_version = NULL WHERE id = $1`, r1.SessionID); err != nil {
		t.Fatalf("mark shared session: %v", err)
	}

	d, err := ExecuteDelete(ctx, db, DeleteParams{SessionID: r1.SessionID, Hard: false})
	if err != nil {
		t.Fatalf("ExecuteDelete marked shared (no hard): %v", err)
	}
	if !d.Deleted || d.DeletedCount != 1 || d.Decremented || d.UseCount != 0 {
		t.Fatalf("delete marked shared = %+v, want deleted=true decremented=false", d)
	}
	var calls int
	if err := db.QueryRow(`SELECT count(*) FROM rti_calls WHERE session_id = $1`, r1.SessionID).Scan(&calls); err != nil || calls != 0 {
		t.Fatalf("вызовов после удаления помеченной = %d (want 0), err=%v", calls, err)
	}
	if _, err := rti.GetSession(ctx, db, r1.SessionID); err == nil {
		t.Fatal("строка помеченной сессии осталась после удаления")
	}
}

// TestRTIExecuteParse_MarkedSessionNotReused — сценарий дельты «Помеченная
// удаляемая сессия не переиспользуется»: повторный parse создаёт новую
// сессию, use_count помеченной не меняется.
func TestRTIExecuteParse_MarkedSessionNotReused(t *testing.T) {
	db := testutil.Open(t)
	ctx := context.Background()
	p := writeTempFile(t, ".rti", rtiSample)

	r1, err := ExecuteParse(ctx, db, p, ParseOptions{})
	if err != nil {
		t.Fatalf("first ExecuteParse: %v", err)
	}
	if _, err := db.Exec(`UPDATE rti_sessions SET deleting_since = NOW(), file_hash = NULL, parser_version = NULL WHERE id = $1`, r1.SessionID); err != nil {
		t.Fatalf("mark session: %v", err)
	}

	r2, err := ExecuteParse(ctx, db, p, ParseOptions{})
	if err != nil {
		t.Fatalf("ExecuteParse after mark: %v", err)
	}
	if r2.SessionID == r1.SessionID {
		t.Fatalf("помеченная сессия %d переиспользована", r1.SessionID)
	}
	if r2.TotalCalls != r1.TotalCalls {
		t.Fatalf("полный разбор: TotalCalls=%d, want %d", r2.TotalCalls, r1.TotalCalls)
	}
	var markedUse int
	if err := db.QueryRow(`SELECT use_count FROM rti_sessions WHERE id = $1`, r1.SessionID).Scan(&markedUse); err != nil || markedUse != 1 {
		t.Fatalf("use_count помеченной = %d (want 1), err=%v", markedUse, err)
	}
}

// TestRTIExecuteSummary_Marked — сценарий «Сводка RTI-сессии» (задача 4.4):
// помеченная сессия в summary получает deleting=true и deleting_since;
// агрегаты LoadSummary остаются от сессии.
func TestRTIExecuteSummary_Marked(t *testing.T) {
	db := testutil.Open(t)
	ctx := context.Background()
	p := writeTempFile(t, ".rti", rtiSample)

	r1, err := ExecuteParse(ctx, db, p, ParseOptions{})
	if err != nil {
		t.Fatalf("ExecuteParse: %v", err)
	}
	s1, err := ExecuteSummary(ctx, db, SessionSource{SessionID: r1.SessionID})
	if err != nil {
		t.Fatalf("ExecuteSummary healthy: %v", err)
	}
	if s1.Deleting || s1.DeletingSince != nil {
		t.Fatalf("summary healthy: Deleting=%v, want false", s1.Deleting)
	}
	if s1.Session == nil || s1.Session.ID != r1.SessionID {
		t.Fatalf("summary healthy: session=%v, want id %d", s1.Session, r1.SessionID)
	}
	if s1.Summary.TotalCalls != r1.TotalCalls {
		t.Fatalf("summary healthy: TotalCalls=%d, want %d", s1.Summary.TotalCalls, r1.TotalCalls)
	}

	// Помеченная: статус удаления в ответе.
	if _, err := db.Exec(`UPDATE rti_sessions SET deleting_since = NOW(), file_hash = NULL, parser_version = NULL WHERE id = $1`, r1.SessionID); err != nil {
		t.Fatalf("mark session: %v", err)
	}
	s2, err := ExecuteSummary(ctx, db, SessionSource{SessionID: r1.SessionID})
	if err != nil {
		t.Fatalf("ExecuteSummary marked: %v", err)
	}
	if !s2.Deleting || s2.DeletingSince == nil {
		t.Fatalf("summary marked: Deleting=%v DeletingSince=%v, want true/non-nil", s2.Deleting, s2.DeletingSince)
	}
	if s2.Session == nil || s2.Session.Deleting != true {
		t.Fatalf("summary marked: session=%v, want Deleting=true", s2.Session)
	}
}

// TestRTISessionWriteTargetCount_Delete — оценка числа целей удаления для
// MCP-бюджета: по id — 1; по имени — окончательно удаляемые (hard/помеченные/
// use_count<=1), декрементируемые не считаются.
func TestRTISessionWriteTargetCount_Delete(t *testing.T) {
	db := testutil.Open(t)
	ctx := context.Background()
	p := writeTempFile(t, ".rti", rtiSample)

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
	if _, err := db.Exec(`UPDATE rti_sessions SET deleting_since = NOW() WHERE id = $1`, r3.SessionID); err != nil {
		t.Fatalf("mark: %v", err)
	}
	n, err = SessionWriteTargetCount(ctx, db, DeleteParams{Name: name})
	if err != nil || n != 1 {
		t.Fatalf("count by name marked = (%d, %v), want (1, nil)", n, err)
	}
}

// TestRTISessionWriteTargetCount_Validation — ошибки параметров считаются до
// обращения к БД.
func TestRTISessionWriteTargetCount_Validation(t *testing.T) {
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
		{KeepLast: rtiIntPtrFor(1), KeepHours: rtiIntPtrFor(2)},
		{KeepHours: rtiIntPtrFor(0)},
		{KeepLast: rtiIntPtrFor(-1)},
	}
	for i, p := range badPrune {
		if _, err := PruneTargetCount(ctx, db, p); err == nil {
			t.Fatalf("prune case %d: ожидалась ошибка валидации", i)
		}
	}
}

// TestRTIPruneTargetCount_MarkedIncluded — помеченные входят в число целей prune.
func TestRTIPruneTargetCount_MarkedIncluded(t *testing.T) {
	db := testutil.Open(t)
	ctx := context.Background()

	var old1, fresh int64
	if err := db.QueryRow(`INSERT INTO rti_sessions (file_path, session_name, parsed_at) VALUES ('/x/o1.rti', 'o1.rti', NOW() - INTERVAL '3 days') RETURNING id`).Scan(&old1); err != nil {
		t.Fatalf("insert old: %v", err)
	}
	if err := db.QueryRow(`INSERT INTO rti_sessions (file_path, session_name) VALUES ('/x/f.rti', 'f.rti') RETURNING id`).Scan(&fresh); err != nil {
		t.Fatalf("insert fresh: %v", err)
	}
	if _, err := db.Exec(`UPDATE rti_sessions SET deleting_since = NOW() WHERE id = $1`, fresh); err != nil {
		t.Fatalf("mark fresh: %v", err)
	}

	n, err := PruneTargetCount(ctx, db, PruneParams{KeepLast: rtiIntPtrFor(1)})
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

func rtiIntPtrFor(v int) *int { return &v }
