//go:build integration

package trc

import (
	"bufio"
	"bytes"
	"context"
	"database/sql"
	"encoding/binary"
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
// и TextData вида «exec sp_N @p=i». Возвращает путь к файлу и EventsOffset.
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

	path := filepath.Join(t.TempDir(), "synthetic.trc")
	if err := os.WriteFile(path, buf.Bytes(), 0o644); err != nil {
		t.Fatalf("write synthetic trace: %v", err)
	}
	return path, h.EventsOffset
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

// TestParseFileToDB_PipelineEquivalentToSequential — задача 6.2 change
// speedup-session-load: конвейерный ParseFileToDB даёт те же строки, что и
// последовательный путь (алгоритм до конвейера: tracker.Process → копия →
// немедленный insertTRCEvents): число строк, диапазон id, parent_id/depth,
// event_class/text_data, снимки params/columns — по 300 тыс. событий
// (6 батчей).
func TestParseFileToDB_PipelineEquivalentToSequential(t *testing.T) {
	db := testutil.Open(t)
	ctx := context.Background()
	path, eventsOffset := buildSyntheticTrace(t, 300000)

	// Эталон — последовательный путь.
	var refSession int64
	if err := db.QueryRow(`INSERT INTO trc_sessions (file_path, total_events) VALUES ($1, 0) RETURNING id`, path).Scan(&refSession); err != nil {
		t.Fatalf("insert reference session: %v", err)
	}
	refBase, err := getBaseID(ctx, db)
	if err != nil {
		t.Fatalf("getBaseID: %v", err)
	}
	f, err := os.Open(path)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	if _, err := f.Seek(int64(eventsOffset), 0); err != nil {
		t.Fatalf("seek: %v", err)
	}
	tracker := NewIncrementalParentTracker()
	var batch []TRCEvent
	sequential := func(ev *TRCEvent) error {
		tracker.Process(ev)
		batch = append(batch, *ev)
		if len(batch) >= trcBatchSize {
			if err := insertTRCEvents(ctx, db, batch, refSession, refBase); err != nil {
				return err
			}
			batch = nil
		}
		return nil
	}
	if err := parseEventsStreamingCB(bufio.NewReaderSize(f, 1<<20), sequential); err != nil {
		t.Fatalf("sequential parse: %v", err)
	}
	f.Close()
	tracker.Flush()
	if err := insertTRCEvents(ctx, db, batch, refSession, refBase); err != nil {
		t.Fatalf("sequential remainder: %v", err)
	}

	// Конвейерный путь.
	pipeSession, total, err := ParseFileToDB(ctx, path, "synthetic", db)
	if err != nil {
		t.Fatalf("ParseFileToDB: %v", err)
	}
	var pipeBase int64
	if err := db.QueryRow(`SELECT MIN(id) FROM trc_events WHERE session_id = $1`, pipeSession).Scan(&pipeBase); err != nil {
		t.Fatalf("pipe base: %v", err)
	}

	want := loadRows(t, db, refSession)
	got := loadRows(t, db, pipeSession)
	if len(want) != 300000 || len(got) != 300000 {
		t.Fatalf("строк: sequential %d, pipeline %d (want 300000/300000)", len(want), len(got))
	}
	if total != 300000 {
		t.Fatalf("ParseFileToDB total = %d, want 300000", total)
	}
	for i := range want {
		w, g := want[i], got[i]
		if w.id-refBase != g.id-pipeBase || w.id-refBase != int64(i) {
			t.Fatalf("строка %d: id offset sequential=%d pipeline=%d", i, w.id-refBase, g.id-pipeBase)
		}
		if w.eventClass != g.eventClass || w.eventName != g.eventName || w.textData != g.textData || w.spid != g.spid {
			t.Fatalf("строка %d: атрибуты расходятся\n seq %+v\n pipe %+v", i, w, g)
		}
		if w.parentID.Valid != g.parentID.Valid || (w.parentID.Valid && w.parentID.Int64-refBase != g.parentID.Int64-pipeBase) || w.depth != g.depth {
			t.Fatalf("строка %d: parent/depth расходятся: seq parent=%v depth=%d, pipe parent=%v depth=%d",
				i, w.parentID, w.depth, g.parentID, g.depth)
		}
		if w.params != g.params || w.columns != g.columns {
			t.Fatalf("строка %d: снимки params/columns расходятся", i)
		}
	}
	// Эталон содержит и вложенные события (трекер exercised), иначе сравнение
	// parent_id тривиально.
	var nested int
	for _, r := range want {
		if r.depth > 0 {
			nested++
		}
	}
	if nested == 0 {
		t.Fatal("синтетика не дала вложенных событий — сравнение parent_id/depth не проверено")
	}
}
