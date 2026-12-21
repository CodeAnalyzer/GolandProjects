package trc

import (
	"testing"
	"time"
)

// makeTestEvent создаёт TRCEvent с заданными EventName и SPID.
func makeTestEvent(eventName string, spid int) TRCEvent {
	return TRCEvent{
		EventClass: 0,
		EventName:  eventName,
		Columns:    map[int]any{12: int32(spid)},
	}
}

// runTrackerAndApply прогоняет события через трекер и применяет исправления
// Finalize к тем же событиям (в БД это делает финальный UPDATE). Возвращает
// список исправлений для проверок.
func runTrackerAndApply(events []TRCEvent) []ParentFixup {
	tracker := NewIncrementalParentTracker()
	for i := range events {
		tracker.Process(&events[i])
	}
	fixups := tracker.Finalize()
	applyParentFixupsToEvents(events, fixups)
	return fixups
}

// applyParentFixupsToEvents применяет ParentFixup к событиям по EventIndex.
func applyParentFixupsToEvents(events []TRCEvent, fixups []ParentFixup) {
	for _, f := range fixups {
		events[f.EventIndex].ParentID = f.ParentIndex
		events[f.EventIndex].Depth = f.Depth
	}
}

// TestIncrementalParentTracker_MatchesComputeParentIDs сравнивает результаты
// IncrementalParentTracker с reference ComputeParentIDs на наборе событий
// с несколькими SPID и вложенными Starting/Completed парами.
func TestIncrementalParentTracker_MatchesComputeParentIDs(t *testing.T) {
	events := []TRCEvent{
		makeTestEvent("RPC:Starting", 51),
		makeTestEvent("SQL:BatchStarting", 51),
		makeTestEvent("SQL:StmtStarting", 51),
		makeTestEvent("SQL:StmtCompleted", 51),
		makeTestEvent("SP:Starting", 51),
		makeTestEvent("SP:StmtStarting", 51),
		makeTestEvent("SP:StmtCompleted", 51),
		makeTestEvent("SP:Completed", 51),
		makeTestEvent("SQL:BatchCompleted", 51),
		makeTestEvent("RPC:Completed", 51),
		// Другой SPID — независимое дерево
		makeTestEvent("SQL:BatchStarting", 60),
		makeTestEvent("SQL:StmtStarting", 60),
		makeTestEvent("SQL:StmtCompleted", 60),
		makeTestEvent("SQL:BatchCompleted", 60),
		// Событие без SPID
		{EventName: "Attention", Columns: map[int]any{}},
		// Ещё один SPID с непарным Starting
		makeTestEvent("RPC:Starting", 70),
		makeTestEvent("RPC:Completed", 70),
		makeTestEvent("SQL:BatchStarting", 70),
		// BatchCompleted без парного Starting (orphan)
		makeTestEvent("SQL:BatchCompleted", 70),
	}

	// Reference: ComputeParentIDs
	ref := make([]TRCEvent, len(events))
	copy(ref, events)
	ComputeParentIDs(ref)

	// Incremental
	inc := make([]TRCEvent, len(events))
	copy(inc, events)
	runTrackerAndApply(inc)

	for i := range events {
		if inc[i].ParentID != ref[i].ParentID {
			t.Errorf("event %d (%s spid=%v): ParentID incremental=%d, reference=%d",
				i, events[i].EventName, events[i].Columns[12], inc[i].ParentID, ref[i].ParentID)
		}
		if inc[i].Depth != ref[i].Depth {
			t.Errorf("event %d (%s spid=%v): Depth incremental=%d, reference=%d",
				i, events[i].EventName, events[i].Columns[12], inc[i].Depth, ref[i].Depth)
		}
		if inc[i].EventIndex != ref[i].EventIndex {
			t.Errorf("event %d: EventIndex incremental=%d, reference=%d",
				i, inc[i].EventIndex, ref[i].EventIndex)
		}
	}
}

// TestIncrementalParentTracker_NoSPID_RootEvent — событие без SPID получает
// ParentID=-1, Depth=0.
func TestIncrementalParentTracker_NoSPID_RootEvent(t *testing.T) {
	tracker := NewIncrementalParentTracker()
	ev := TRCEvent{
		EventName: "Attention",
		Columns:   map[int]any{},
	}
	tracker.Process(&ev)
	if ev.ParentID != -1 {
		t.Errorf("ParentID = %d, want -1", ev.ParentID)
	}
	if ev.Depth != 0 {
		t.Errorf("Depth = %d, want 0", ev.Depth)
	}
	if ev.EventIndex != 0 {
		t.Errorf("EventIndex = %d, want 0", ev.EventIndex)
	}
	if fixups := tracker.Finalize(); len(fixups) != 0 {
		t.Errorf("fixups = %v, want empty", fixups)
	}
}

// TestIncrementalParentTracker_NestedCalls проверяет корректность глубины
// при вложенных вызовах процедур.
func TestIncrementalParentTracker_NestedCalls(t *testing.T) {
	events := []TRCEvent{
		makeTestEvent("RPC:Starting", 51),     // idx=0, depth=0, parent=-1
		makeTestEvent("SP:Starting", 51),      // idx=1, depth=1, parent=0
		makeTestEvent("SP:StmtStarting", 51),  // idx=2, depth=2, parent=1
		makeTestEvent("SP:StmtCompleted", 51), // idx=3, depth=2, parent=1
		makeTestEvent("SP:Completed", 51),     // idx=4, depth=1, parent=0
		makeTestEvent("RPC:Completed", 51),    // idx=5, depth=0, parent=-1
	}

	runTrackerAndApply(events)

	want := []struct {
		parentID int
		depth    int
	}{
		{-1, 0}, // RPC:Starting (root, stack empty → depth=0)
		{0, 1},  // SP:Starting (parent RPC depth=0 → depth=1)
		{1, 2},  // SP:StmtStarting (parent SP depth=1 → depth=2)
		{1, 2},  // SP:StmtCompleted (pop SP:Stmt, parent SP depth=1 → depth=2)
		{0, 1},  // SP:Completed (pop SP, parent RPC depth=0 → depth=1)
		{-1, 0}, // RPC:Completed (pop RPC, stack empty → depth=0)
	}

	for i, w := range want {
		if events[i].ParentID != w.parentID {
			t.Errorf("event %d (%s): ParentID=%d, want %d", i, events[i].EventName, events[i].ParentID, w.parentID)
		}
		if events[i].Depth != w.depth {
			t.Errorf("event %d (%s): Depth=%d, want %d", i, events[i].EventName, events[i].Depth, w.depth)
		}
	}
}

// TestIncrementalParentTracker_CompletedOnlyFallback — SPID с только Completed
// событиями получает ParentID/Depth через интервальный fallback после Finalize.
func TestIncrementalParentTracker_CompletedOnlyFallback(t *testing.T) {
	events := []TRCEvent{
		makeCompletedEventWithTime(11, "RPC:Completed", 88, "ProcA", st(10, 0, 0), st(10, 5, 0)),
		makeCompletedEventWithTime(43, "SP:Completed", 88, "ProcB", st(10, 1, 0), st(10, 4, 0)),
		makeCompletedEventWithTime(45, "SP:StmtCompleted", 88, "ProcC", st(10, 2, 0), st(10, 3, 0)),
	}

	fixups := runTrackerAndApply(events)
	if len(fixups) != 2 {
		t.Fatalf("fixups = %d, want 2 (SP:Completed, SP:StmtCompleted)", len(fixups))
	}

	if events[0].ParentID != -1 || events[0].Depth != 0 {
		t.Errorf("RPC:Completed: ParentID=%d, Depth=%d, want -1/0", events[0].ParentID, events[0].Depth)
	}
	if events[1].ParentID != 0 || events[1].Depth != 1 {
		t.Errorf("SP:Completed: ParentID=%d, Depth=%d, want 0/1", events[1].ParentID, events[1].Depth)
	}
	if events[2].ParentID != 1 || events[2].Depth != 2 {
		t.Errorf("SP:StmtCompleted: ParentID=%d, Depth=%d, want 1/2", events[2].ParentID, events[2].Depth)
	}
}

// TestIncrementalParentTracker_CompletedOnly_RealWorldPattern — паттерн из
// trc-tree-flat.txt: SP:Completed + SP:StmtCompleted с одинаковыми интервалами.
func TestIncrementalParentTracker_CompletedOnly_RealWorldPattern(t *testing.T) {
	events := []TRCEvent{
		makeCompletedEventWithTime(43, "SP:Completed", 122, "MassDoc_Add", st(9, 42, 55), st(9, 43, 24)),
		makeCompletedEventWithTime(45, "SP:StmtCompleted", 122, "MassDoc_Add", st(9, 42, 55), st(9, 43, 24)),
	}

	runTrackerAndApply(events)

	if events[0].ParentID != -1 || events[0].Depth != 0 {
		t.Errorf("SP:Completed: ParentID=%d, Depth=%d, want -1/0", events[0].ParentID, events[0].Depth)
	}
	if events[1].ParentID != 0 || events[1].Depth != 1 {
		t.Errorf("SP:StmtCompleted: ParentID=%d, Depth=%d, want 0/1", events[1].ParentID, events[1].Depth)
	}
}

// TestIncrementalParentTracker_CompletedOnly_SameRankSiblings — одинаковый
// EventClass с одинаковым интервалом → siblings (оба root), исправлений нет.
func TestIncrementalParentTracker_CompletedOnly_SameRankSiblings(t *testing.T) {
	events := []TRCEvent{
		makeCompletedEventWithTime(43, "SP:Completed", 99, "ProcA", st(10, 0, 0), st(10, 5, 0)),
		makeCompletedEventWithTime(43, "SP:Completed", 99, "ProcB", st(10, 0, 0), st(10, 5, 0)),
	}

	fixups := runTrackerAndApply(events)
	if len(fixups) != 0 {
		t.Errorf("fixups = %v, want empty для плоского дерева", fixups)
	}
	if events[0].ParentID != -1 {
		t.Errorf("ProcA: ParentID=%d, want -1 (root)", events[0].ParentID)
	}
	if events[1].ParentID != -1 {
		t.Errorf("ProcB: ParentID=%d, want -1 (root)", events[1].ParentID)
	}
}

// TestIncrementalParentTracker_CompletedOnlyDifferentSPID — события из разных
// SPID не образуют parent-child.
func TestIncrementalParentTracker_CompletedOnlyDifferentSPID(t *testing.T) {
	events := []TRCEvent{
		makeCompletedEventWithTime(43, "SP:Completed", 100, "ProcA", st(10, 0, 0), st(10, 5, 0)),
		makeCompletedEventWithTime(45, "SP:StmtCompleted", 200, "ProcB", st(10, 1, 0), st(10, 4, 0)),
	}

	runTrackerAndApply(events)

	if events[0].ParentID != -1 || events[0].Depth != 0 {
		t.Errorf("SPID 100: ParentID=%d, Depth=%d, want -1/0", events[0].ParentID, events[0].Depth)
	}
	if events[1].ParentID != -1 || events[1].Depth != 0 {
		t.Errorf("SPID 200: ParentID=%d, Depth=%d, want -1/0", events[1].ParentID, events[1].Depth)
	}
}

// TestIncrementalParentTracker_MixedSPID_CompletedAndNormal — один SPID с
// Starting, другой Completed-only. Проверка что fallback применяется только
// к Completed-only SPID.
func TestIncrementalParentTracker_MixedSPID_CompletedAndNormal(t *testing.T) {
	events := []TRCEvent{
		// SPID 50 — normal mode (Starting/Completed pairs)
		makeTestEvent("RPC:Starting", 50),
		makeTestEvent("SP:StmtStarting", 50),
		makeTestEvent("SP:StmtCompleted", 50),
		makeTestEvent("RPC:Completed", 50),
		// SPID 60 — completed-only mode
		makeCompletedEventWithTime(43, "SP:Completed", 60, "ProcX", st(10, 0, 0), st(10, 5, 0)),
		makeCompletedEventWithTime(45, "SP:StmtCompleted", 60, "ProcY", st(10, 1, 0), st(10, 4, 0)),
	}

	runTrackerAndApply(events)

	// SPID 50 — normal mode: RPC:Starting root, SP:StmtStarting child
	if events[0].ParentID != -1 || events[0].Depth != 0 {
		t.Errorf("SPID 50 RPC:Starting: ParentID=%d, Depth=%d, want -1/0", events[0].ParentID, events[0].Depth)
	}
	if events[1].ParentID != 0 || events[1].Depth != 1 {
		t.Errorf("SPID 50 SP:StmtStarting: ParentID=%d, Depth=%d, want 0/1", events[1].ParentID, events[1].Depth)
	}

	// SPID 60 — fallback: SP:Completed root, SP:StmtCompleted child
	if events[4].ParentID != -1 || events[4].Depth != 0 {
		t.Errorf("SPID 60 SP:Completed: ParentID=%d, Depth=%d, want -1/0", events[4].ParentID, events[4].Depth)
	}
	if events[5].ParentID != 4 || events[5].Depth != 1 {
		t.Errorf("SPID 60 SP:StmtCompleted: ParentID=%d, Depth=%d, want 4/1", events[5].ParentID, events[5].Depth)
	}
}

// TestIncrementalParentTracker_CompletedOnly_MatchesComputeParentIDs —
// сравнение IncrementalParentTracker с ComputeParentIDs на Completed-only
// событиях.
func TestIncrementalParentTracker_CompletedOnly_MatchesComputeParentIDs(t *testing.T) {
	events := []TRCEvent{
		makeCompletedEventWithTime(11, "RPC:Completed", 88, "ProcA", st(10, 0, 0), st(10, 5, 0)),
		makeCompletedEventWithTime(43, "SP:Completed", 88, "ProcB", st(10, 1, 0), st(10, 4, 0)),
		makeCompletedEventWithTime(45, "SP:StmtCompleted", 88, "ProcC", st(10, 2, 0), st(10, 3, 0)),
		makeCompletedEventWithTime(43, "SP:Completed", 88, "ProcD", st(10, 1, 0), st(10, 2, 0)),
	}

	// Reference: ComputeParentIDs
	ref := make([]TRCEvent, len(events))
	copy(ref, events)
	ComputeParentIDs(ref)

	// Incremental
	inc := make([]TRCEvent, len(events))
	copy(inc, events)
	runTrackerAndApply(inc)

	for i := range events {
		if inc[i].ParentID != ref[i].ParentID {
			t.Errorf("event %d (%s): ParentID incremental=%d, reference=%d",
				i, events[i].EventName, inc[i].ParentID, ref[i].ParentID)
		}
		if inc[i].Depth != ref[i].Depth {
			t.Errorf("event %d (%s): Depth incremental=%d, reference=%d",
				i, events[i].EventName, inc[i].Depth, ref[i].Depth)
		}
	}
}

// TestIncrementalParentTracker_StartingAfterCompleted — если после
// Completed-only префикса приходит Starting, трекер освобождает метаданные
// SPID и переключается в normal mode; префикс остаётся оптимистично плоским
// (-1/0), как в file-mode, поэтому финальных исправлений для SPID нет.
func TestIncrementalParentTracker_StartingAfterCompleted(t *testing.T) {
	events := []TRCEvent{
		makeCompletedEventWithTime(43, "SP:Completed", 55, "ProcA", st(10, 0, 0), st(10, 1, 0)),
		makeTestEvent("RPC:Starting", 55),
		makeTestEvent("RPC:Completed", 55),
	}

	fixups := runTrackerAndApply(events)
	if len(fixups) != 0 {
		t.Fatalf("fixups = %v, want empty (префикс смешанного SPID плоский, метаданные освобождены)", fixups)
	}

	// SP:Completed из префикса до первого Starting остаётся плоским (-1/0).
	if events[0].ParentID != -1 || events[0].Depth != 0 {
		t.Errorf("SP:Completed: ParentID=%d, Depth=%d, want -1/0", events[0].ParentID, events[0].Depth)
	}
	// RPC:Starting — normal mode, root.
	if events[1].ParentID != -1 || events[1].Depth != 0 {
		t.Errorf("RPC:Starting: ParentID=%d, Depth=%d, want -1/0", events[1].ParentID, events[1].Depth)
	}
	// RPC:Completed — pops RPC, root.
	if events[2].ParentID != -1 || events[2].Depth != 0 {
		t.Errorf("RPC:Completed: ParentID=%d, Depth=%d, want -1/0", events[2].ParentID, events[2].Depth)
	}
}

// TestIncrementalParentTracker_MixedSPID_NestedPrefix — вложенный префикс
// Completed-событий до первого Starting должен совпадать с ComputeParentIDs:
// оба события префикса остаются плоскими (-1/0), метаданные SPID
// освобождаются при первом Starting, финальных исправлений для SPID нет.
func TestIncrementalParentTracker_MixedSPID_NestedPrefix(t *testing.T) {
	events := []TRCEvent{
		makeCompletedEventWithTime(43, "SP:Completed", 55, "ProcA", st(10, 0, 0), st(10, 5, 0)),
		makeCompletedEventWithTime(45, "SP:StmtCompleted", 55, "ProcB", st(10, 1, 0), st(10, 4, 0)),
		makeTestEvent("RPC:Starting", 55),
		makeTestEvent("RPC:Completed", 55),
	}

	ref := make([]TRCEvent, len(events))
	copy(ref, events)
	ComputeParentIDs(ref)

	tracker := NewIncrementalParentTracker()
	for i := range events {
		tracker.Process(&events[i])
	}
	fixups := tracker.Finalize()
	if len(fixups) != 0 {
		t.Fatalf("fixups = %v, want empty (префикс mixed SPID плоский, метаданные освобождены)", fixups)
	}
	if len(tracker.pendingMeta) != 0 {
		t.Errorf("pendingMeta не освобождена при первом Starting: %v", tracker.pendingMeta)
	}
	for i := range events {
		if events[i].ParentID != ref[i].ParentID || events[i].Depth != ref[i].Depth {
			t.Errorf("event %d (%s): tracker=%d/%d, reference=%d/%d",
				i, events[i].EventName, events[i].ParentID, events[i].Depth, ref[i].ParentID, ref[i].Depth)
		}
	}
	if events[0].ParentID != -1 || events[0].Depth != 0 || events[1].ParentID != -1 || events[1].Depth != 0 {
		t.Errorf("префикс должен быть плоским: %d/%d, %d/%d",
			events[0].ParentID, events[0].Depth, events[1].ParentID, events[1].Depth)
	}
}

// TestIncrementalParentTracker_CompletedOnly_NoEndTime — End метаданных
// берётся через eventEndTime: при отсутствии колонки 15 используется
// Start + DurationMs, и результат совпадает с ComputeParentIDs.
func TestIncrementalParentTracker_CompletedOnly_NoEndTime(t *testing.T) {
	parent := TRCEvent{
		EventClass: 43,
		EventName:  "SP:Completed",
		Columns:    map[int]any{12: int32(55), 14: st(10, 0, 0)},
		DurationMs: 60000, // конец 10:01:00
		Procedure:  "ProcA",
	}
	child := TRCEvent{
		EventClass: 45,
		EventName:  "SP:StmtCompleted",
		Columns:    map[int]any{12: int32(55), 14: st(10, 0, 30)},
		DurationMs: 15000, // конец 10:00:45 — внутри родителя
		Procedure:  "ProcB",
	}
	events := []TRCEvent{parent, child}

	ref := make([]TRCEvent, len(events))
	copy(ref, events)
	ComputeParentIDs(ref)

	inc := make([]TRCEvent, len(events))
	copy(inc, events)
	runTrackerAndApply(inc)

	for i := range events {
		if inc[i].ParentID != ref[i].ParentID || inc[i].Depth != ref[i].Depth {
			t.Errorf("event %d (%s): tracker=%d/%d, reference=%d/%d",
				i, events[i].EventName, inc[i].ParentID, inc[i].Depth, ref[i].ParentID, ref[i].Depth)
		}
	}
	if inc[1].ParentID != 0 || inc[1].Depth != 1 {
		t.Errorf("SP:StmtCompleted: ParentID=%d, Depth=%d, want 0/1", inc[1].ParentID, inc[1].Depth)
	}
}

// TestIncrementalParentTracker_CompletedOnly_NoStartTime — событие без
// StartTime остаётся корневым и метаданных не требует.
func TestIncrementalParentTracker_CompletedOnly_NoStartTime(t *testing.T) {
	events := []TRCEvent{
		{
			EventClass: 43,
			EventName:  "SP:Completed",
			Columns:    map[int]any{12: int32(55)},
		},
	}
	fixups := runTrackerAndApply(events)
	if len(fixups) != 0 {
		t.Errorf("fixups = %v, want empty", fixups)
	}
	if events[0].ParentID != -1 || events[0].Depth != 0 {
		t.Errorf("ParentID/Depth = %d/%d, want -1/0", events[0].ParentID, events[0].Depth)
	}
}

// TestIntervalRecords_TimeEqualityAndSorting — проверка общей функции
// computeIntervalParents: при равном start стабильная сортировка сохраняет
// исходный порядок записей и результат совпадает с ComputeParentIDs для
// разных rank/вложенности, причём и для исходного, и для обратного порядка
// потока (порядок tie-break значим и должен быть детерминирован).
func TestIntervalRecords_TimeEqualityAndSorting(t *testing.T) {
	makeEvents := func(reverse bool) []TRCEvent {
		rpc := makeCompletedEventWithTime(11, "RPC:Completed", 1, "ProcRPC", st(10, 0, 0), st(10, 5, 0))
		sp := makeCompletedEventWithTime(43, "SP:Completed", 1, "ProcSP", st(10, 0, 0), st(10, 5, 0))
		stmt := makeCompletedEventWithTime(45, "SP:StmtCompleted", 1, "ProcStmt", st(10, 0, 0), st(10, 5, 0))
		if reverse {
			return []TRCEvent{stmt, sp, rpc}
		}
		return []TRCEvent{rpc, sp, stmt}
	}
	intervalEntriesForTest := func(t *testing.T, events []TRCEvent) []intervalRecord {
		t.Helper()
		entries := make([]intervalRecord, 0, len(events))
		for i := range events {
			ev := &events[i]
			entries = append(entries, intervalRecord{
				idx:   i,
				start: mustStart(t, ev),
				end:   mustEnd(t, ev),
				rank:  eventClassRank(ev.EventClass),
			})
		}
		return entries
	}

	for _, reverse := range []bool{false, true} {
		events := makeEvents(reverse)
		ComputeParentIDs(events)

		entries := intervalEntriesForTest(t, makeEvents(reverse))
		results := computeIntervalParents(entries)
		if len(results) != 3 {
			t.Fatalf("reverse=%v: results = %d, want 3", reverse, len(results))
		}
		for _, r := range results {
			ev := &events[r.idx]
			if r.parentID != ev.ParentID || r.depth != ev.Depth {
				t.Errorf("reverse=%v idx %d: interval=%d/%d, ComputeParentIDs=%d/%d",
					reverse, r.idx, r.parentID, r.depth, ev.ParentID, ev.Depth)
			}
		}
	}

	// Прямой порядок: RPC(root) → SP(child) → Stmt(grandchild).
	direct := makeEvents(false)
	ComputeParentIDs(direct)
	if direct[0].ParentID != -1 || direct[0].Depth != 0 ||
		direct[1].ParentID != 0 || direct[1].Depth != 1 ||
		direct[2].ParentID != 1 || direct[2].Depth != 2 {
		t.Errorf("прямой порядок: %d/%d, %d/%d, %d/%d, want -1/0, 0/1, 1/2",
			direct[0].ParentID, direct[0].Depth, direct[1].ParentID, direct[1].Depth,
			direct[2].ParentID, direct[2].Depth)
	}
	// Обратный порядок при равном start: стабильная сортировка сохраняет
	// порядок потока, поэтому все три записи — корни (нет более раннего rank).
	reversed := makeEvents(true)
	ComputeParentIDs(reversed)
	for i := range reversed {
		if reversed[i].ParentID != -1 || reversed[i].Depth != 0 {
			t.Errorf("обратный порядок idx %d: %d/%d, want -1/0",
				i, reversed[i].ParentID, reversed[i].Depth)
		}
	}
}

func mustStart(t *testing.T, ev *TRCEvent) time.Time {
	t.Helper()
	st, ok := eventStartTime(ev)
	if !ok {
		t.Fatalf("eventStartTime: no start time")
	}
	return st
}

func mustEnd(t *testing.T, ev *TRCEvent) time.Time {
	t.Helper()
	et, ok := eventEndTime(ev)
	if !ok {
		t.Fatalf("eventEndTime: no end time")
	}
	return et
}
