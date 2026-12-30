package indexer

import (
	"strings"
	"testing"
	"unsafe"
)

// Тесты интернинга списков include-кандидатов (change indexer-memory-footprint,
// design D4): директивы с одной тройкой (класс расширения источника, каталог,
// include-путь) делят один слайс; PAS/INC и SQL/H-файлы одного каталога —
// разные списки по правилам своих пайплайнов; уровни и нормализация сохранены.

func candidatesData(ref *PendingIncludeRef) *IncludePathCandidate {
	return unsafe.SliceData(ref.Candidates)
}

func hasCandidate(ref *PendingIncludeRef, path string, level int) bool {
	for _, c := range ref.Candidates {
		if c.Path == path && c.Level == level {
			return true
		}
	}
	return false
}

func TestPendingIncludeRefs_ShareCandidatesListWithinSameDirAndClass(t *testing.T) {
	idx := &Indexer{shared: newIndexerSharedState()}
	const source = `D:\FA\Intf\a.pas`
	for i := 0; i < 100; i++ {
		idx.addPendingIncludeRef(int64(i), source, "X.inc", idx.buildIncludePathCandidates(source, "X.inc"))
	}
	refs := idx.snapshotPendingIncludeRefs()
	if len(refs) != 100 {
		t.Fatalf("refs = %d, want 100", len(refs))
	}
	first := candidatesData(refs[0])
	for i, ref := range refs {
		if candidatesData(ref) != first {
			t.Fatalf("ref %d keeps its own candidates list", i)
		}
		if ref.IncludePath != "X.inc" {
			t.Fatalf("IncludePath bytes changed: %q", ref.IncludePath)
		}
	}
	got := refs[0].Candidates
	// Правило PAS-пайплайна: same-dir (уровень 0) + Intf-семейство предков (≥1),
	// поисковая нормализация (lower, '/').
	if !hasCandidate(refs[0], "d:/fa/intf/x.inc", 0) {
		t.Fatalf("same-dir candidate missing: %+v", got)
	}
	if !hasCandidate(refs[0], "d:/fa/intf/required/x.inc", 1) {
		t.Fatalf("Intf/Required candidate missing: %+v", got)
	}
	if hasCandidate(refs[0], "x.inc", 0) {
		t.Fatalf("bare candidate must not exist for PAS pipeline: %+v", got)
	}
	if len(idx.shared.includeCandidates) != 1 {
		t.Fatalf("interned lists = %d, want 1", len(idx.shared.includeCandidates))
	}
}

func TestPendingIncludeRefs_PasAndSqlSameDirDoNotShareList(t *testing.T) {
	// Порядок регистрации не влияет на то, какой список получает каждая директива.
	for _, order := range []string{"pas-first", "sql-first"} {
		idx := &Indexer{shared: newIndexerSharedState()}
		pas := `D:\FA\Src\a.pas`
		sql := `D:\FA\Src\a.sql`
		register := func(source string) {
			idx.addPendingIncludeRef(int64(len(idx.shared.pendingIncludeRefs)+1), source, "X.inc", idx.buildIncludePathCandidates(source, "X.inc"))
		}
		if order == "pas-first" {
			register(pas)
			register(sql)
		} else {
			register(sql)
			register(pas)
		}
		refs := idx.snapshotPendingIncludeRefs()
		if len(refs) != 2 {
			t.Fatalf("%s: refs = %d, want 2", order, len(refs))
		}
		var pasRef, sqlRef *PendingIncludeRef
		for _, ref := range refs {
			switch {
			case hasCandidate(ref, "d:/fa/intf/required/x.inc", 1):
				pasRef = ref
			case hasCandidate(ref, "x.inc", 0):
				sqlRef = ref
			default:
				t.Fatalf("%s: unexpected candidate list: %+v", order, ref.Candidates)
			}
		}
		if pasRef == nil || sqlRef == nil {
			t.Fatalf("%s: pas/sql lists not identified: %+v / %+v", order, refs[0].Candidates, refs[1].Candidates)
		}
		if candidatesData(pasRef) == candidatesData(sqlRef) {
			t.Fatalf("%s: PAS and SQL directives of one dir share one list", order)
		}
		// Правило SQL/H-пайплайна: bare, same-dir, <parent>/Include/<base>, все уровень 0.
		for _, want := range []string{"x.inc", "d:/fa/src/x.inc", "d:/fa/include/x.inc"} {
			if !hasCandidate(sqlRef, want, 0) {
				t.Fatalf("%s: SQL candidate %q missing: %+v", order, want, sqlRef.Candidates)
			}
		}
		if len(idx.shared.includeCandidates) != 2 {
			t.Fatalf("%s: interned lists = %d, want 2", order, len(idx.shared.includeCandidates))
		}
	}
}

func TestPendingIncludeRefs_DifferentDirsDoNotShareList(t *testing.T) {
	idx := &Indexer{shared: newIndexerSharedState()}
	a := `D:\FA\A\a.pas`
	b := `D:\FA\B\a.pas`
	idx.addPendingIncludeRef(1, a, "X.inc", idx.buildIncludePathCandidates(a, "X.inc"))
	idx.addPendingIncludeRef(2, b, "X.inc", idx.buildIncludePathCandidates(b, "X.inc"))
	refs := idx.snapshotPendingIncludeRefs()
	if candidatesData(refs[0]) == candidatesData(refs[1]) {
		t.Fatal("directives of different dirs must not share a list")
	}
	if !hasCandidate(refs[0], "d:/fa/a/x.inc", 0) || !hasCandidate(refs[1], "d:/fa/b/x.inc", 0) {
		t.Fatalf("same-dir candidates wrong: %+v / %+v", refs[0].Candidates, refs[1].Candidates)
	}
}

func TestPendingIncludeRefs_IncludePathIsInternedCopy(t *testing.T) {
	idx := &Indexer{shared: newIndexerSharedState()}
	// Строка-источник (аналог строки файла) с include-путём внутри.
	source := strings.Repeat("w", 32) + "{$I X.inc}" + strings.Repeat("w", 32)
	raw := source[36 : 36+len("X.inc")]
	idx.addPendingIncludeRef(1, `D:\FA\a.pas`, raw, []IncludePathCandidate{{Path: `D:\FA\X.inc`}})
	idx.addPendingIncludeRef(2, `D:\FA\a.pas`, strings.Clone("X.inc"), []IncludePathCandidate{{Path: `D:\FA\X.inc`}})
	refs := idx.snapshotPendingIncludeRefs()
	srcStart, srcEnd := dataAddr(source), dataAddr(source)+uintptr(len(source))
	if p := dataAddr(refs[0].IncludePath); p >= srcStart && p < srcEnd {
		t.Fatal("IncludePath still points into the source buffer")
	}
	if refs[0].IncludePath != "X.inc" || refs[1].IncludePath != "X.inc" {
		t.Fatalf("IncludePath bytes changed: %q %q", refs[0].IncludePath, refs[1].IncludePath)
	}
	if dataAddr(refs[0].IncludePath) != dataAddr(refs[1].IncludePath) {
		t.Fatal("equal IncludePath bytes must share one interned instance")
	}
}
