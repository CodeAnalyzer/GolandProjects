package sql

import (
	"fmt"
	"strings"
	"testing"
	"time"
)

func TestBlockCommentIndexPositions(t *testing.T) {
	content := strings.Join([]string{
		"select '/* not a comment */' as value",
		"/* block start",
		"from tInside",
		"*/ select * from tReal",
		"/* inline */ from tAfter",
		"/* unclosed from tUnclosed",
	}, "\n")

	idx := newBlockCommentIndex(content)
	lines := strings.Split(content, "\n")
	findPos := func(lineNum int, marker string) int {
		return strings.Index(lines[lineNum-1], marker)
	}

	if idx.contains(1, findPos(1, "not a comment"), len(content)) {
		t.Fatal("block comment inside string literal must not be treated as comment")
	}
	if !idx.contains(2, findPos(2, "block start"), len(content)) {
		t.Fatal("expected position in multiline block comment")
	}
	if !idx.contains(3, findPos(3, "tInside"), len(content)) {
		t.Fatal("expected table name inside multiline block comment")
	}
	if idx.contains(4, findPos(4, "tReal"), len(content)) {
		t.Fatal("position after closing block comment must not be inside comment")
	}
	if idx.contains(5, findPos(5, "tAfter"), len(content)) {
		t.Fatal("position after inline block comment must not be inside comment")
	}
	if !idx.contains(6, findPos(6, "tUnclosed"), len(content)) {
		t.Fatal("expected unclosed block comment to extend to EOF")
	}
}

func buildLargeGuardSQL(linesCount int) string {
	var sb strings.Builder
	sb.Grow(linesCount * 120)
	for i := 0; i < linesCount; i++ {
		fmt.Fprintf(&sb, "select a.ID, a.Name from tTable%05d a join tOther%05d o on o.ID = a.ID where a.Name = 'x' -- from tFake%d\n", i, i, i)
	}
	sb.WriteString("/* tail comment */\nselect b.ID from tFinal b where b.ID = 1\n")
	return sb.String()
}

func TestParseContent_LargeGuardFileLinear(t *testing.T) {
	content := buildLargeGuardSQL(5000)
	start := time.Now()
	result, err := NewParser().ParseContent(content)
	elapsed := time.Since(start)
	if err != nil {
		t.Fatalf("parse failed: %v", err)
	}
	if len(result.Tables) == 0 {
		t.Fatal("expected parsed tables")
	}
	// Регресс-гард B1: прежний O(размер файла × число совпадений) guard
	// делал такой файл на порядки медленнее; после индекса комментариев
	// разбор линеен и укладывается в доли секунды.
	if elapsed > 5*time.Second {
		t.Fatalf("parse of %d KB took %s, expected linear guard (< 5s)", len(content)/1024, elapsed)
	}
}

func BenchmarkParseContent_LargeGuardFile(b *testing.B) {
	content := buildLargeGuardSQL(5000)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := NewParser().ParseContent(content); err != nil {
			b.Fatal(err)
		}
	}
}
