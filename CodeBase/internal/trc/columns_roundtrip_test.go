package trc

import (
	"bytes"
	"encoding/json"
	"testing"
)

// TestMarshalUnmarshalColumns_RoundTripWithNUL — задача 3.1 change
// speedup-session-load: снимок колонок — JSON-текст (TEXT), который Go
// сериализует и читает сам; типы значений восстанавливаются, нулевые байты
// (недопустимые в текстовых значениях PostgreSQL) удаляются из строк.
func TestMarshalUnmarshalColumns_RoundTripWithNUL(t *testing.T) {
	st := SystemTime{Year: 2026, Month: 12, Day: 20, Hour: 15, Minute: 4, Second: 5, Milliseconds: 6}
	in := map[int]any{
		1:  "exec p\x00q",
		3:  int32(7),
		13: int64(9007199254740993),
		14: st,
		18: []byte{0x00, 0x01, 0xff},
	}

	data, err := marshalColumns(in)
	if err != nil {
		t.Fatalf("marshalColumns: %v", err)
	}
	if !json.Valid(data) {
		t.Fatalf("marshalColumns выдал невалидный JSON: %s", data)
	}
	if bytes.ContainsRune(data, 0x00) {
		t.Fatalf("marshalColumns оставил NUL в JSON-тексте: %q", data)
	}

	out, err := unmarshalColumns(data)
	if err != nil {
		t.Fatalf("unmarshalColumns: %v", err)
	}
	if got, ok := out[1].(string); !ok || got != "exec pq" {
		t.Fatalf("column 1 = %#v, want string \"exec pq\" (NUL удалён)", out[1])
	}
	if got, ok := out[3].(int32); !ok || got != 7 {
		t.Fatalf("column 3 = %#v, want int32(7)", out[3])
	}
	if got, ok := out[13].(int64); !ok || got != int64(9007199254740993) {
		t.Fatalf("column 13 = %#v, want int64(9007199254740993)", out[13])
	}
	if got, ok := out[14].(SystemTime); !ok || got != st {
		t.Fatalf("column 14 = %#v, want SystemTime%+v", out[14], st)
	}
	if got, ok := out[18].([]byte); !ok || !bytes.Equal(got, []byte{0x00, 0x01, 0xff}) {
		t.Fatalf("column 18 = %#v, want []byte{0,1,255}", out[18])
	}
}
