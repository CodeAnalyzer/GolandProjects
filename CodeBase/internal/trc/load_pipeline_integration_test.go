//go:build integration

package trc

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/binary"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/codebase/internal/store"
	"github.com/codebase/internal/store/testutil"
)

// buildSyntheticTrace собирает бинарный трейс: заголовок DIAPR-391.trc (до
// EventsOffset) + n синтетических событий RPC:Starting/RPC:Completed с
// чередующимися SPID (трекер родителя exercised стеком Starting/Completed)
// + блок completed-only SPID 99 с вложенными интервалами (SP:Completed /
// SP:StmtCompleted) — проверяет оба режима в одном трейсе. Возвращает путь
// к файлу и EventsOffset.
func buildSyntheticTrace(t *testing.T, n int) (string, int) {
	t.Helper()
	real := filepath.Join(modificationsDir(t), "DIAPR-391.trc")
	skipIfMissing(t, real)
	data, err := os.ReadFile(real)
	if err != nil {
		t.Fatalf("read %s: %v", real, err)
	}
	h, err := ParseHeader(data)
	if err != nil {
		t.Fatalf("ParseHeader: %v", err)
	}

	var buf bytes.Buffer
	buf.Write(data[:h.EventsOffset])
	int32Bytes := func(v int32) []byte {
		var b [4]byte
		binary.LittleEndian.PutUint32(b[:], uint32(v))
		return b[:]
	}
	int64Bytes := func(v int64) []byte {
		var b [8]byte
		binary.LittleEndian.PutUint64(b[:], uint64(v))
		return b[:]
	}
	// Блоки по 1000 событий на SPID: два Starting подряд (вложенный стек),
	// затем «прочие» события другой семьи (SQL:BatchCompleted — не снимает
	// стек RPC), два RPC:Completed в конце блока. Так дерево имеет глубину
	// ≥ 2 и сравнение parent_id/depth нетривиально.
	const blockSize = 1000
	for i := 0; i < n; i++ {
		inBlock := i % blockSize
		class := 12 // SQL:BatchCompleted — «прочее» событие внутри блока
		switch {
		case inBlock == 0 || inBlock == 1:
			class = 11 // RPC:Starting
		case inBlock == blockSize/2 || inBlock == blockSize-1:
			class = 10 // RPC:Completed
		}
		fields := makeFieldBytes(1, encodeUTF16LE(fmt.Sprintf("exec sp_%d @p=%d", i%97, i)))
		fields = append(fields, makeFieldBytes(12, int32Bytes(int32(1+(i/blockSize)%7)))...)
		fields = append(fields, makeFieldBytes(13, int64Bytes(int64(i)))...)
		buf.Write(makeEventBytes(class, fields))
	}

	// Completed-only SPID 99: вложенные интервалы без Starting.
	appendCompleted := func(class int, spid int32, start, end SystemTime, text string) {
		fields := makeFieldBytes(1, encodeUTF16LE(text))
		fields = append(fields, makeFieldBytes(12, int32Bytes(spid))...)
		fields = append(fields, makeFieldBytes(14, systemTimeValueBytes(start))...)
		fields = append(fields, makeFieldBytes(15, systemTimeValueBytes(end))...)
		buf.Write(makeEventBytes(class, fields))
	}
	appendCompleted(43, 99, st(11, 0, 0), st(11, 0, 5), "-- outer SP:Completed")
	appendCompleted(45, 99, st(11, 0, 1), st(11, 0, 2), "-- inner SP:StmtCompleted")
	appendCompleted(43, 99, st(11, 1, 0), st(11, 1, 1), "-- second SP:Completed")

	path := filepath.Join(t.TempDir(), "synthetic.trc")
	if err := os.WriteFile(path, buf.Bytes(), 0o644); err != nil {
		t.Fatalf("write synthetic trace: %v", err)
	}
	return path, h.EventsOffset
}

// systemTimeValueBytes кодирует SystemTime в 16 байт колонки даты/времени.
func systemTimeValueBytes(s SystemTime) []byte {
	v := []uint16{
		s.Year, s.Month, s.DayOfWeek, s.Day,
		s.Hour, s.Minute, s.Second, s.Milliseconds,
	}
	b := make([]byte, 16)
	for i, u := range v {
		binary.LittleEndian.PutUint16(b[i*2:], u)
	}
	return b
}

// synthEventSpec — описание синтетического события для buildSyntheticEventsTrace.
type synthEventSpec struct {
	class      int
	spid       int32
	hasSPID    bool
	hasStart   bool
	start      SystemTime
	hasEnd     bool
	end        SystemTime
	durationUs int64
	text       string
}

// buildSyntheticEventsTrace собирает бинарный трейс из произвольных
// синтетических событий на заголовке DIAPR-391.trc.
func buildSyntheticEventsTrace(t *testing.T, specs []synthEventSpec) string {
	t.Helper()
	real := filepath.Join(modificationsDir(t), "DIAPR-391.trc")
	skipIfMissing(t, real)
	data, err := os.ReadFile(real)
	if err != nil {
		t.Fatalf("read %s: %v", real, err)
	}
	h, err := ParseHeader(data)
	if err != nil {
		t.Fatalf("ParseHeader: %v", err)
	}
	var buf bytes.Buffer
	buf.Write(data[:h.EventsOffset])
	for _, spec := range specs {
		var fields []byte
		if spec.text != "" {
			fields = append(fields, makeFieldBytes(1, encodeUTF16LE(spec.text))...)
		}
		if spec.hasSPID {
			var b [4]byte
			binary.LittleEndian.PutUint32(b[:], uint32(spec.spid))
			fields = append(fields, makeFieldBytes(12, b[:])...)
		}
		if spec.durationUs != 0 {
			var b [8]byte
			binary.LittleEndian.PutUint64(b[:], uint64(spec.durationUs))
			fields = append(fields, makeFieldBytes(13, b[:])...)
		}
		if spec.hasStart {
			fields = append(fields, makeFieldBytes(14, systemTimeValueBytes(spec.start))...)
		}
		if spec.hasEnd {
			fields = append(fields, makeFieldBytes(15, systemTimeValueBytes(spec.end))...)
		}
		buf.Write(makeEventBytes(spec.class, fields))
	}
	path := filepath.Join(t.TempDir(), "synthetic.trc")
	if err := os.WriteFile(path, buf.Bytes(), 0o644); err != nil {
		t.Fatalf("write synthetic trace: %v", err)
	}
	return path
}

type eventRow struct {
	id                                   int64
	eventClass                           int
	eventName, textData, params, columns sql.NullString
	spid                                 sql.NullInt32
	parentID                             sql.NullInt64
	depth                                int
}

func loadRows(t *testing.T, db *store.DB, sessionID int64) []eventRow {
	t.Helper()
	rows, err := db.Query(`SELECT id, event_class, event_name, text_data, spid, parent_id, depth, params, columns
		FROM trc_events WHERE session_id = $1 ORDER BY id`, sessionID)
	if err != nil {
		t.Fatalf("query session %d: %v", sessionID, err)
	}
	defer rows.Close()
	var out []eventRow
	for rows.Next() {
		var r eventRow
		if err := rows.Scan(&r.id, &r.eventClass, &r.eventName, &r.textData, &r.spid, &r.parentID, &r.depth, &r.params, &r.columns); err != nil {
			t.Fatalf("scan: %v", err)
		}
		out = append(out, r)
	}
	return out
}

// assertSessionMatchesFileMode сверяет parent_id/depth (и базовые атрибуты)
// сохранённой сессии с оракулом ComputeParentIDs из ParseFile (file-mode).
func assertSessionMatchesFileMode(t *testing.T, db *store.DB, sessionID int64, path string) []eventRow {
	t.Helper()
	parsed, err := ParseFile(path)
	if err != nil {
		t.Fatalf("ParseFile: %v", err)
	}
	rows := loadRows(t, db, sessionID)
	if len(rows) != len(parsed.Events) {
		t.Fatalf("строк в БД %d, событий в file-mode %d", len(rows), len(parsed.Events))
	}
	if len(rows) == 0 {
		return rows
	}
	baseID := rows[0].id
	for i, ev := range parsed.Events {
		r := rows[i]
		if r.id != baseID+int64(i) {
			t.Fatalf("строка %d: id=%d, want %d", i, r.id, baseID+int64(i))
		}
		if r.eventClass != ev.EventClass || r.eventName.String != ev.EventName {
			t.Fatalf("строка %d: class/name=%d/%q, want %d/%q", i, r.eventClass, r.eventName.String, ev.EventClass, ev.EventName)
		}
		wantValid := ev.ParentID >= 0
		if r.parentID.Valid != wantValid {
			t.Fatalf("строка %d (%s): parent_id valid=%v (%v), file-mode ParentID=%d",
				i, ev.EventName, r.parentID.Valid, r.parentID, ev.ParentID)
		}
		if wantValid && r.parentID.Int64 != baseID+int64(ev.ParentID) {
			t.Fatalf("строка %d (%s): parent_id=%d, want %d (file-mode ParentID=%d)",
				i, ev.EventName, r.parentID.Int64, baseID+int64(ev.ParentID), ev.ParentID)
		}
		if r.depth != ev.Depth {
			t.Fatalf("строка %d (%s): depth=%d, file-mode Depth=%d", i, ev.EventName, r.depth, ev.Depth)
		}
	}
	return rows
}

// TestParseFileToDB_MatchesComputeParentIDs — оракул parent_id/depth —
// ComputeParentIDs (file-mode), а не прежний последовательный путь с копией
// до Flush. Синтетика 300k событий с normal-mode SPID (стек Starting) и
// completed-only SPID 99 (интервальный fallback).
func TestParseFileToDB_MatchesComputeParentIDs(t *testing.T) {
	db := testutil.Open(t)
	ctx := context.Background()
	const normalEvents = 300000
	path, _ := buildSyntheticTrace(t, normalEvents)
	const totalEvents = normalEvents + 3 // + completed-only блок SPID 99

	parsed, err := ParseFile(path)
	if err != nil {
		t.Fatalf("ParseFile: %v", err)
	}
	if len(parsed.Events) != totalEvents {
		t.Fatalf("ParseFile events = %d, want %d", len(parsed.Events), totalEvents)
	}
	nested := 0
	for _, ev := range parsed.Events {
		if ev.Depth > 0 {
			nested++
		}
	}
	if nested == 0 {
		t.Fatal("синтетика не дала вложенных событий — сравнение parent_id/depth не проверено")
	}

	sessionID, total, err := ParseFileToDB(ctx, path, "synthetic", db)
	if err != nil {
		t.Fatalf("ParseFileToDB: %v", err)
	}
	if total != totalEvents {
		t.Fatalf("ParseFileToDB total = %d, want %d", total, totalEvents)
	}

	rows := assertSessionMatchesFileMode(t, db, sessionID, path)
	// Completed-only SPID 99: дочерний SP:StmtCompleted должен иметь родителя.
	spid99 := make([]eventRow, 0, 3)
	for _, r := range rows {
		if r.spid.Valid && r.spid.Int32 == 99 {
			spid99 = append(spid99, r)
		}
	}
	if len(spid99) != 3 {
		t.Fatalf("SPID 99 rows = %d, want 3", len(spid99))
	}
	if !spid99[1].parentID.Valid || spid99[1].parentID.Int64 != spid99[0].id || spid99[1].depth != 1 {
		t.Fatalf("SPID 99 inner: parent_id=%v depth=%d, want parent=%d depth=1",
			spid99[1].parentID, spid99[1].depth, spid99[0].id)
	}
}

// TestParseFileToDB_CompletedOnlyNestedParentsStored — completed-only SPID с
// вложенными интервалами (сценарий из bug-report/probe): parent/depth в БД
// совпадают с ComputeParentIDs.
func TestParseFileToDB_CompletedOnlyNestedParentsStored(t *testing.T) {
	db := testutil.Open(t)
	ctx := context.Background()
	path := buildSyntheticEventsTrace(t, []synthEventSpec{
		{class: 43, spid: 55, hasSPID: true, hasStart: true, start: st(10, 0, 0), hasEnd: true, end: st(10, 0, 5), text: "-- outer SP:Completed"},
		{class: 45, spid: 55, hasSPID: true, hasStart: true, start: st(10, 0, 1), hasEnd: true, end: st(10, 0, 2), text: "-- inner SP:StmtCompleted"},
		{class: 43, spid: 55, hasSPID: true, hasStart: true, start: st(10, 1, 0), hasEnd: true, end: st(10, 1, 1), text: "-- second SP:Completed"},
	})
	sessionID, total, err := ParseFileToDB(ctx, path, "completed-only", db)
	if err != nil {
		t.Fatalf("ParseFileToDB: %v", err)
	}
	if total != 3 {
		t.Fatalf("total = %d, want 3", total)
	}
	rows := assertSessionMatchesFileMode(t, db, sessionID, path)
	if !rows[1].parentID.Valid || rows[1].parentID.Int64 != rows[0].id || rows[1].depth != 1 {
		t.Fatalf("inner: parent=%v depth=%d, want parent=%d depth=1", rows[1].parentID, rows[1].depth, rows[0].id)
	}
	if rows[2].parentID.Valid || rows[2].depth != 0 {
		t.Fatalf("second: parent=%v depth=%d, want NULL/0", rows[2].parentID, rows[2].depth)
	}
}

// TestParseFileToDB_CompletedOnlyOverThreshold — >5000 событий одного
// completed-only SPID: внешний SP:Completed приходит после первых 5000
// дочерних событий (старый порог 5000 обрезал бы дерево), но распределение
// parent_id/depth должно совпадать с file-mode.
func TestParseFileToDB_CompletedOnlyOverThreshold(t *testing.T) {
	db := testutil.Open(t)
	ctx := context.Background()
	const innerCount = 5999
	specs := make([]synthEventSpec, 0, innerCount+1)
	outerStart := st(10, 0, 0)
	outerEnd := st(12, 0, 0)
	innerAt := func(i int) SystemTime {
		// Секунды нормализуются time.Date при сравнении интервалов.
		return SystemTime{Year: 2026, Month: 1, Day: 1, Hour: 10, Minute: 0, Second: uint16(1 + i)}
	}
	// Первые 5000 inner-событий — до прихода внешнего SP:Completed.
	for i := 0; i < 5000; i++ {
		specs = append(specs, synthEventSpec{
			class: 45, spid: 55, hasSPID: true,
			hasStart: true, start: innerAt(i),
			hasEnd: true, end: innerAt(i),
			text: fmt.Sprintf("inner-%d", i),
		})
	}
	// Внешний SP:Completed — приходит в потоке после первых 5000 inner.
	specs = append(specs, synthEventSpec{
		class: 43, spid: 55, hasSPID: true,
		hasStart: true, start: outerStart,
		hasEnd: true, end: outerEnd,
		text: "outer",
	})
	// Остальные inner-события — после внешнего.
	for i := 5000; i < innerCount; i++ {
		specs = append(specs, synthEventSpec{
			class: 45, spid: 55, hasSPID: true,
			hasStart: true, start: innerAt(i),
			hasEnd: true, end: innerAt(i),
			text: fmt.Sprintf("inner-%d", i),
		})
	}
	path := buildSyntheticEventsTrace(t, specs)

	sessionID, total, err := ParseFileToDB(ctx, path, "completed-only-threshold", db)
	if err != nil {
		t.Fatalf("ParseFileToDB: %v", err)
	}
	if total != innerCount+1 {
		t.Fatalf("total = %d, want %d", total, innerCount+1)
	}
	rows := assertSessionMatchesFileMode(t, db, sessionID, path)
	outerIdx := 5000
	outerRow := rows[outerIdx]
	for i, r := range rows {
		if i == outerIdx {
			if r.parentID.Valid || r.depth != 0 {
				t.Fatalf("outer: parent=%v depth=%d, want NULL/0", r.parentID, r.depth)
			}
			continue
		}
		if !r.parentID.Valid || r.parentID.Int64 != outerRow.id || r.depth != 1 {
			t.Fatalf("строка %d: parent=%v depth=%d, want parent=%d depth=1",
				i, r.parentID, r.depth, outerRow.id)
		}
	}
}

// TestParseFileToDB_MixedSPIDNestedPrefix — вложенный префикс Completed до
// первого Starting остаётся плоским (как в file-mode), метаданные SPID
// освобождаются, финальный fixup не вызывается.
func TestParseFileToDB_MixedSPIDNestedPrefix(t *testing.T) {
	db := testutil.Open(t)
	ctx := context.Background()
	path := buildSyntheticEventsTrace(t, []synthEventSpec{
		{class: 43, spid: 55, hasSPID: true, hasStart: true, start: st(10, 0, 0), hasEnd: true, end: st(10, 0, 5), text: "prefix-outer"},
		{class: 45, spid: 55, hasSPID: true, hasStart: true, start: st(10, 0, 1), hasEnd: true, end: st(10, 0, 2), text: "prefix-inner"},
		{class: 11, spid: 55, hasSPID: true, text: "exec ProcA"},
		{class: 10, spid: 55, hasSPID: true, text: "exec ProcA"},
	})

	prev := applyParentFixupsFn
	calls := 0
	applyParentFixupsFn = func(ctx context.Context, db *store.DB, sessionID, baseID int64, fixups []ParentFixup) (int, error) {
		calls++
		return prev(ctx, db, sessionID, baseID, fixups)
	}
	defer func() { applyParentFixupsFn = prev }()

	sessionID, _, err := ParseFileToDB(ctx, path, "mixed-spid", db)
	if err != nil {
		t.Fatalf("ParseFileToDB: %v", err)
	}
	rows := assertSessionMatchesFileMode(t, db, sessionID, path)
	for i := 0; i < 2; i++ {
		if rows[i].parentID.Valid || rows[i].depth != 0 {
			t.Fatalf("префикс строка %d: parent=%v depth=%d, want NULL/0", i, rows[i].parentID, rows[i].depth)
		}
	}
	if calls != 0 {
		t.Fatalf("fixup вызван %d раз, want 0 (метаданные SPID освобождены при первом Starting)", calls)
	}
}

// TestParseFileToDB_EventsWithoutStartTime — событие completed-only SPID без
// StartTime сохраняется с -1/0, fixup не требуется.
func TestParseFileToDB_EventsWithoutStartTime(t *testing.T) {
	db := testutil.Open(t)
	ctx := context.Background()
	path := buildSyntheticEventsTrace(t, []synthEventSpec{
		{class: 43, spid: 77, hasSPID: true, text: "no-start-time"},
	})

	prev := applyParentFixupsFn
	calls := 0
	applyParentFixupsFn = func(ctx context.Context, db *store.DB, sessionID, baseID int64, fixups []ParentFixup) (int, error) {
		calls++
		return prev(ctx, db, sessionID, baseID, fixups)
	}
	defer func() { applyParentFixupsFn = prev }()

	sessionID, total, err := ParseFileToDB(ctx, path, "no-start-time", db)
	if err != nil {
		t.Fatalf("ParseFileToDB: %v", err)
	}
	if total != 1 {
		t.Fatalf("total = %d, want 1", total)
	}
	rows := assertSessionMatchesFileMode(t, db, sessionID, path)
	if rows[0].parentID.Valid || rows[0].depth != 0 {
		t.Fatalf("parent=%v depth=%d, want NULL/0", rows[0].parentID, rows[0].depth)
	}
	if calls != 0 {
		t.Fatalf("fixup вызван %d раз, want 0", calls)
	}
}

// TestParseFileToDB_CompletedOnlyNoEndTimeDurationFallback — при отсутствии
// колонки 15 (EndTime) используется Start + DurationMs, как в eventEndTime
// file-mode: вложенность интервалов сохраняется и совпадает с ComputeParentIDs.
func TestParseFileToDB_CompletedOnlyNoEndTimeDurationFallback(t *testing.T) {
	db := testutil.Open(t)
	ctx := context.Background()
	path := buildSyntheticEventsTrace(t, []synthEventSpec{
		{class: 43, spid: 66, hasSPID: true, hasStart: true, start: st(10, 0, 0), durationUs: 60_000_000, text: "parent"},
		{class: 45, spid: 66, hasSPID: true, hasStart: true, start: st(10, 0, 30), durationUs: 15_000_000, text: "child"},
	})

	sessionID, _, err := ParseFileToDB(ctx, path, "no-end-time", db)
	if err != nil {
		t.Fatalf("ParseFileToDB: %v", err)
	}
	rows := assertSessionMatchesFileMode(t, db, sessionID, path)
	if !rows[1].parentID.Valid || rows[1].parentID.Int64 != rows[0].id || rows[1].depth != 1 {
		t.Fatalf("child: parent=%v depth=%d, want parent=%d depth=1",
			rows[1].parentID, rows[1].depth, rows[0].id)
	}
}

// TestParseFileToDB_FlatCompletedOnly_NoFixup — плоское дерево completed-only
// (только корни) не требует финального UPDATE.
func TestParseFileToDB_FlatCompletedOnly_NoFixup(t *testing.T) {
	db := testutil.Open(t)
	ctx := context.Background()
	path := buildSyntheticEventsTrace(t, []synthEventSpec{
		{class: 43, spid: 88, hasSPID: true, hasStart: true, start: st(10, 0, 0), hasEnd: true, end: st(10, 0, 5), text: "ProcA"},
		{class: 43, spid: 88, hasSPID: true, hasStart: true, start: st(10, 0, 0), hasEnd: true, end: st(10, 0, 5), text: "ProcB"},
	})

	prev := applyParentFixupsFn
	calls := 0
	applyParentFixupsFn = func(ctx context.Context, db *store.DB, sessionID, baseID int64, fixups []ParentFixup) (int, error) {
		calls++
		return prev(ctx, db, sessionID, baseID, fixups)
	}
	defer func() { applyParentFixupsFn = prev }()

	sessionID, _, err := ParseFileToDB(ctx, path, "flat-completed-only", db)
	if err != nil {
		t.Fatalf("ParseFileToDB: %v", err)
	}
	assertSessionMatchesFileMode(t, db, sessionID, path)
	if calls != 0 {
		t.Fatalf("fixup вызван %d раз, want 0 (плоское дерево)", calls)
	}
}

// TestParseFileToDB_FixupErrorReturnsErrorWithoutHash — ошибка финального
// UPDATE возвращается как ошибка загрузки, file_hash сессии остаётся NULL
// (сессия не попадает в reuse-кэш).
func TestParseFileToDB_FixupErrorReturnsErrorWithoutHash(t *testing.T) {
	db := testutil.Open(t)
	ctx := context.Background()
	path := buildSyntheticEventsTrace(t, []synthEventSpec{
		{class: 43, spid: 55, hasSPID: true, hasStart: true, start: st(10, 0, 0), hasEnd: true, end: st(10, 0, 5), text: "parent"},
		{class: 45, spid: 55, hasSPID: true, hasStart: true, start: st(10, 0, 1), hasEnd: true, end: st(10, 0, 2), text: "child"},
	})

	prev := applyParentFixupsFn
	applyParentFixupsFn = func(ctx context.Context, db *store.DB, sessionID, baseID int64, fixups []ParentFixup) (int, error) {
		return 0, errors.New("injected fixup failure")
	}
	defer func() { applyParentFixupsFn = prev }()

	sessionID, _, err := ParseFileToDB(ctx, path, "fixup-error", db)
	if err == nil {
		t.Fatal("ParseFileToDB: expected fixup error, got nil")
	}
	var hash sql.NullString
	if err := db.QueryRow(`SELECT file_hash FROM trc_sessions WHERE id = $1`, sessionID).Scan(&hash); err != nil {
		t.Fatalf("query session hash: %v", err)
	}
	if hash.Valid {
		t.Fatalf("file_hash = %q, want NULL при ошибке fixup", hash.String)
	}
}

// TestParseFileToDB_NormalMode_NoFixup — события normal-mode SPID (есть
// Starting) получают parent/depth сразу при COPY, финальный fixup не нужен.
func TestParseFileToDB_NormalMode_NoFixup(t *testing.T) {
	db := testutil.Open(t)
	ctx := context.Background()
	path := buildSyntheticEventsTrace(t, []synthEventSpec{
		{class: 11, spid: 7, hasSPID: true, text: "exec ProcA"},
		{class: 10, spid: 7, hasSPID: true, text: "exec ProcA"},
	})

	prev := applyParentFixupsFn
	calls := 0
	applyParentFixupsFn = func(ctx context.Context, db *store.DB, sessionID, baseID int64, fixups []ParentFixup) (int, error) {
		calls++
		return prev(ctx, db, sessionID, baseID, fixups)
	}
	defer func() { applyParentFixupsFn = prev }()

	sessionID, _, err := ParseFileToDB(ctx, path, "normal-mode", db)
	if err != nil {
		t.Fatalf("ParseFileToDB: %v", err)
	}
	assertSessionMatchesFileMode(t, db, sessionID, path)
	if calls != 0 {
		t.Fatalf("fixup вызван %d раз, want 0 (normal-mode)", calls)
	}
}
