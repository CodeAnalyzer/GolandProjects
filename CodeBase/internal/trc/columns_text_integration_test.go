//go:build integration

package trc

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/codebase/internal/store/testutil"
)

// TestSaveAndLoadEvents_TypedColumnsAndParamsFromText — задача 3.1 change
// speedup-session-load: колонки params/columns хранятся как TEXT с
// байт-в-байт тем JSON-текстом, который сериализовал Go (без серверной
// нормализации jsonb); LoadEvents восстанавливает типы значений и параметры,
// NUL удаляется из строк.
func TestSaveAndLoadEvents_TypedColumnsAndParamsFromText(t *testing.T) {
	db := testutil.Open(t)
	ctx := context.Background()

	st := SystemTime{Year: 2026, Month: 12, Day: 20, Hour: 15, Minute: 4, Second: 5, Milliseconds: 6}
	events := []TRCEvent{
		{
			EventClass: 10, EventName: "RPC:Completed", Procedure: "sp_test1", EventIndex: 0,
			Columns: map[int]any{1: "exec sp_test1 @p=1", 3: int32(7), 12: int32(5), 13: int64(42), 14: st},
			Params:  []TRCParam{{Name: "p", Value: "1"}},
		},
		{
			EventClass: 10, EventName: "RPC:Completed", Procedure: "sp_test2", EventIndex: 1,
			Columns: map[int]any{1: "exec sp_test2\x00"},
		},
	}
	id, err := SaveSession(ctx, db, &TRCParseResult{Header: &TraceHeader{}, Events: events}, "/t/typed.trc", "typed.trc", 10)
	if err != nil {
		t.Fatalf("SaveSession: %v", err)
	}

	for _, col := range []string{"columns", "params"} {
		var dataType string
		if err := db.QueryRow(`SELECT data_type FROM information_schema.columns WHERE table_schema = current_schema() AND table_name = 'trc_events' AND column_name = $1`, col).Scan(&dataType); err != nil || dataType != "text" {
			t.Fatalf("trc_events.%s: data_type=%q (want text), err=%v", col, dataType, err)
		}
	}

	wantColumns, _ := marshalColumns(events[0].Columns)
	wantParams, _ := json.Marshal(events[0].Params)
	var gotColumns, gotParams string
	if err := db.QueryRow(`SELECT columns, params FROM trc_events WHERE session_id = $1 ORDER BY id LIMIT 1`, id).Scan(&gotColumns, &gotParams); err != nil {
		t.Fatalf("read stored snapshot: %v", err)
	}
	if gotColumns != string(wantColumns) {
		t.Fatalf("columns хранится не байт-в-байт с Go-сериализацией:\n got  %s\n want %s", gotColumns, wantColumns)
	}
	if gotParams != string(wantParams) {
		t.Fatalf("params хранится не байт-в-байт с Go-сериализацией:\n got  %s\n want %s", gotParams, wantParams)
	}

	loaded, err := LoadEvents(ctx, db, id)
	if err != nil {
		t.Fatalf("LoadEvents: %v", err)
	}
	if len(loaded) != 2 {
		t.Fatalf("LoadEvents: %d событий, want 2", len(loaded))
	}
	first := loaded[0]
	if got, ok := first.Columns[1].(string); !ok || got != "exec sp_test1 @p=1" {
		t.Fatalf("columns[1] = %#v, want string", first.Columns[1])
	}
	if got, ok := first.Columns[12].(int32); !ok || got != 5 {
		t.Fatalf("columns[12] = %#v, want int32(5)", first.Columns[12])
	}
	if got, ok := first.Columns[13].(int64); !ok || got != 42 {
		t.Fatalf("columns[13] = %#v, want int64(42)", first.Columns[13])
	}
	if got, ok := first.Columns[14].(SystemTime); !ok || got != st {
		t.Fatalf("columns[14] = %#v, want SystemTime%+v", first.Columns[14], st)
	}
	if len(first.Params) != 1 || first.Params[0].Name != "p" || first.Params[0].Value != "1" {
		t.Fatalf("params = %+v, want [{p 1}]", first.Params)
	}
	if got, ok := loaded[1].Columns[1].(string); !ok || got != "exec sp_test2" {
		t.Fatalf("columns[1] второго события = %#v, want \"exec sp_test2\" (NUL удалён)", loaded[1].Columns[1])
	}
}
