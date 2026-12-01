package filelist

import (
	"os"
	"path/filepath"
	"testing"
)

func writeList(t *testing.T, content string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "list.txt")
	if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
		t.Fatalf("write list: %v", err)
	}
	return path
}

// TestReadFileList_Format — BOM, комментарии, пустые строки, парные
// кавычки, CRLF и сохранение порядка первого вхождения.
func TestReadFileList_Format(t *testing.T) {
	path := writeList(t, "\ufeff# comment\r\n\r\n \"a.sql\" \r\n'b.sql'\r\n#ignored\r\nc.sql\r\n")
	got, err := ReadFileList(path)
	if err != nil {
		t.Fatalf("ReadFileList: %v", err)
	}
	want := []string{"a.sql", "b.sql", "c.sql"}
	if len(got) != len(want) {
		t.Fatalf("paths = %#v, want %#v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("paths[%d] = %q, want %q (all: %#v)", i, got[i], want[i], got)
		}
	}
}

// TestReadFileList_DedupCaseAndSeparators — дедуп по lowercase+ToSlash:
// регистр и Windows/Linux-сепараторы не дают двух записей одного файла.
func TestReadFileList_DedupCaseAndSeparators(t *testing.T) {
	path := writeList(t, "Dir/Sub/A.sql\nDIR\\SUB\\a.SQL\ndir/sub/a.sql\nother.sql\n")
	got, err := ReadFileList(path)
	if err != nil {
		t.Fatalf("ReadFileList: %v", err)
	}
	want := []string{"Dir/Sub/A.sql", "other.sql"}
	if len(got) != len(want) {
		t.Fatalf("paths = %#v, want %#v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("paths[%d] = %q, want %q (all: %#v)", i, got[i], want[i], got)
		}
	}
}

// TestReadFileList_Empty — список без записей даёт пустой результат без ошибки.
func TestReadFileList_Empty(t *testing.T) {
	got, err := ReadFileList(writeList(t, "# only comments\n\n   \n"))
	if err != nil {
		t.Fatalf("ReadFileList(empty): %v", err)
	}
	if len(got) != 0 {
		t.Fatalf("paths = %#v, want empty", got)
	}
}

// TestReadFileList_Missing — несуществующий файл списка — ошибка.
func TestReadFileList_Missing(t *testing.T) {
	missing := filepath.Join(t.TempDir(), "missing.txt")
	if _, err := ReadFileList(missing); err == nil {
		t.Fatal("expected error for missing list file")
	}
}

func TestTrimPairedQuotes(t *testing.T) {
	cases := map[string]string{
		`"a.sql"`:   "a.sql",
		`'b.sql'`:   "b.sql",
		`  c.sql  `: "  c.sql  ",
		`"a.sql`:    `"a.sql`,
		`a.sql"`:    `a.sql"`,
		`""`:        "",
	}
	for in, want := range cases {
		if got := trimPairedQuotes(in); got != want {
			t.Fatalf("trimPairedQuotes(%q) = %q, want %q", in, got, want)
		}
	}
}
