package store

import (
	"strings"
	"testing"
	"unicode/utf8"
)

// TestTruncateLSARetrainError — усечение текста ошибки идёт по границе руны:
// даже на кириллице/эмодзи результат — валидный UTF-8 не длиннее 2000 байт
// (иначе PostgreSQL отклонит TEXT и FailLSARetrainJob не завершит задачу).
func TestTruncateLSARetrainError(t *testing.T) {
	if got := truncateLSARetrainError("  short  "); got != "short" {
		t.Fatalf("short = %q, want trimmed", got)
	}
	if got := truncateLSARetrainError(strings.Repeat("a", 2500)); len(got) != 2000 {
		t.Fatalf("ascii len = %d, want 2000", len(got))
	}
	for _, unit := range []string{"abя", "xя", "я", "😀", "абв"} {
		msg := strings.Repeat(unit, 3000/len(unit)+1)
		got := truncateLSARetrainError(msg)
		if len(got) > 2000 {
			t.Fatalf("unit %q: len = %d, want <= 2000", unit, len(got))
		}
		if !utf8.ValidString(got) {
			t.Fatalf("unit %q: truncated text is not valid UTF-8", unit)
		}
		if !strings.HasPrefix(msg, got) {
			t.Fatalf("unit %q: truncated text is not a prefix of input", unit)
		}
	}
}
