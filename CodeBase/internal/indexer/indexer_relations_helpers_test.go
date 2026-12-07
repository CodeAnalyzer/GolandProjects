package indexer

import (
	"path/filepath"
	"reflect"
	"testing"

	"github.com/codebase/internal/model"
)

func TestMapTableRelationType(t *testing.T) {
	tests := []struct {
		context string
		want    string
	}{
		{context: "select", want: "selects_from"},
		{context: " INSERT ", want: "inserts_into"},
		{context: "update", want: "updates"},
		{context: "delete", want: "deletes_from"},
		{context: "merge", want: "references_table"},
		{context: "", want: "references_table"},
	}

	for _, tt := range tests {
		if got := mapTableRelationType(tt.context); got != tt.want {
			t.Fatalf("mapTableRelationType(%q) = %q, want %q", tt.context, got, tt.want)
		}
	}
}

func TestComputeQueryHash(t *testing.T) {
	first := computeQueryHash(" select 1 ")
	second := computeQueryHash("select 1")
	third := computeQueryHash("select 2")

	if first != second {
		t.Fatalf("hash must ignore surrounding spaces: %q != %q", first, second)
	}
	if first == third {
		t.Fatalf("different queries must have different hashes")
	}
	if len(first) != 64 {
		t.Fatalf("sha256 hex length = %d, want 64", len(first))
	}
}

func TestUniqueStrings(t *testing.T) {
	got := uniqueStrings([]string{" TableA ", "tablea", "", "TableB", " tableb "})
	want := []string{" TableA ", "TableB"}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("uniqueStrings = %#v, want %#v", got, want)
	}
}

func TestExtractProcedureCallsFromQuery(t *testing.T) {
	query := `
exec TestProc
execute dbo.OtherProc
EXEC @rc = [schema].[BracketProc]
exec TestProc
`
	got := extractProcedureCallsFromQuery(query)
	want := []string{"BracketProc", "TestProc"}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("procedure calls = %#v, want %#v", got, want)
	}
}

func TestMapQueryFragmentParentRelationType(t *testing.T) {
	if got := mapQueryFragmentParentRelationType("pas_method", &model.QueryFragment{Context: "method"}); got != "builds_query" {
		t.Fatalf("pas method context method = %q, want builds_query", got)
	}
	if got := mapQueryFragmentParentRelationType("pas_method", &model.QueryFragment{Context: "property"}); got != "executes_query" {
		t.Fatalf("pas method context property = %q, want executes_query", got)
	}
	if got := mapQueryFragmentParentRelationType("js_function", nil); got != "executes_query" {
		t.Fatalf("js function = %q, want executes_query", got)
	}
	if got := mapQueryFragmentParentRelationType("unknown", nil); got != "" {
		t.Fatalf("unknown = %q, want empty", got)
	}
}

func TestExtractReportParamRefsAndFindByName(t *testing.T) {
	params := []*model.ReportParam{
		{ParamName: "DateFrom", LineNumber: 1},
		{ParamName: "ClientID", LineNumber: 2},
		{ParamName: "Unused", LineNumber: 3},
		nil,
	}

	refs := extractReportParamRefs("where d >= :datefrom and c = @CLIENTID and again = :DateFrom", params)
	want := []string{"DateFrom", "ClientID"}
	if !reflect.DeepEqual(refs, want) {
		t.Fatalf("refs = %#v, want %#v", refs, want)
	}

	if got := findReportParamByName(params, " clientid "); got == nil || got.ParamName != "ClientID" {
		t.Fatalf("findReportParamByName failed: %+v", got)
	}
	if got := findReportParamByName(params, "missing"); got != nil {
		t.Fatalf("missing param = %+v, want nil", got)
	}
}

func TestCloneInt64Map(t *testing.T) {
	original := map[string]int64{"a": 1, "b": 2, "c": 3}
	cloned := cloneInt64Map(original)

	if !reflect.DeepEqual(cloned, original) {
		t.Fatalf("cloned map differs from original: cloned=%#v original=%#v", cloned, original)
	}
	if &cloned == &original {
		t.Fatalf("cloned map is same reference as original")
	}
	cloned["a"] = 999
	if original["a"] != 1 {
		t.Fatalf("modifying cloned map affected original: original[a]=%d", original["a"])
	}
	if cloned["a"] != 999 {
		t.Fatalf("cloned map modification failed: cloned[a]=%d", cloned["a"])
	}
}

func TestBuildIncludePathCandidates(t *testing.T) {
	idx := &Indexer{}

	// SQL-ветка: прежний набор (bare, same-dir, <parent>/Include), все level 0.
	sqlCandidates := idx.buildIncludePathCandidates("/repo/scripts/Main.sql", "Common.inc")
	if len(sqlCandidates) == 0 {
		t.Fatalf("candidates should not be empty")
	}
	sqlPaths := map[string]int{}
	for _, c := range sqlCandidates {
		sqlPaths[c.Path] = c.Level
	}
	sameDir := filepath.ToSlash(filepath.Join("/repo/scripts", "Common.inc"))
	for _, want := range []string{"Common.inc", sameDir, "/repo/Include/Common.inc"} {
		if _, ok := sqlPaths[want]; !ok {
			t.Fatalf("SQL-ветка: кандидат %q отсутствует в %#v", want, sqlCandidates)
		}
		if sqlPaths[want] != 0 {
			t.Fatalf("SQL-ветка: кандидат %q level = %d, want 0", want, sqlPaths[want])
		}
	}
	if len(sqlCandidates) != 3 {
		t.Fatalf("SQL-ветка: кандидатов = %d, want 3 (без дублей)", len(sqlCandidates))
	}

	// PAS-ветка: same-dir (level 0) + Intf-семейство предков ≤4 уровней.
	pasCandidates := idx.buildIncludePathCandidates("/repo/Client/Accrual/x.pas", "IREM.inc")
	type wantCandidate struct {
		path  string
		level int
	}
	pasPaths := map[string]int{}
	for _, c := range pasCandidates {
		if _, dup := pasPaths[c.Path]; dup {
			t.Fatalf("PAS-ветка: дубликат кандидата %q", c.Path)
		}
		pasPaths[c.Path] = c.Level
	}
	wantPaths := map[string]wantCandidate{
		"/repo/Client/Accrual/IREM.inc": {level: 0},
		// level 1: родитель Accrual → Client
		"/repo/Client/Intf/IREM.inc":          {level: 1},
		"/repo/Client/Intf/Required/IREM.inc": {level: 1},
		"/repo/Client/Intf/Public/IREM.inc":   {level: 1},
		"/repo/Client/Intf/Private/IREM.inc":  {level: 1},
		// level 2: Client → repo
		"/repo/Intf/IREM.inc":          {level: 2},
		"/repo/Intf/Required/IREM.inc": {level: 2},
		// level 3: repo → корень; level 4 дедуплицируется (Dir корня = корень)
		"/Intf/Required/IREM.inc": {level: 3},
	}
	for path, want := range wantPaths {
		level, ok := pasPaths[path]
		if !ok {
			t.Fatalf("PAS-ветка: кандидат %q отсутствует в %#v", path, pasCandidates)
		}
		if level != want.level {
			t.Fatalf("PAS-ветка: кандидат %q level = %d, want %d", path, level, want.level)
		}
	}
	// Bare-кандидата в PAS-ветке нет.
	if _, ok := pasPaths["IREM.inc"]; ok {
		t.Fatalf("PAS-ветка: bare-кандидат IREM.inc не должен генерироваться")
	}
	// 1 same-dir + уровни 1-3 по 4 варианта (уровень 4 дедуплицирован) = 13.
	if len(pasCandidates) != 1+3*4 {
		t.Fatalf("PAS-ветка: кандидатов = %d, want 13", len(pasCandidates))
	}

	// INC-хост — та же ветка, что и PAS.
	incCandidates := idx.buildIncludePathCandidates("/repo/Client/Accrual/host.inc", "IREM.inc")
	if len(incCandidates) != len(pasCandidates) {
		t.Fatalf("INC-хост: кандидатов = %d, want %d (как PAS)", len(incCandidates), len(pasCandidates))
	}

	// Подпуть в include-пути: same-dir-кандидат — <dir-хоста>/<подпуть>.
	subCandidates := idx.buildIncludePathCandidates("/repo/Client/Accrual/x.pas", "Sub/IREM.inc")
	foundSub := false
	for _, c := range subCandidates {
		if c.Path == "/repo/Client/Accrual/Sub/IREM.inc" && c.Level == 0 {
			foundSub = true
		}
		if c.Path == "/repo/Client/Intf/Sub/IREM.inc" {
			t.Fatalf("Intf-кандидат должен использовать basename, без подпути: %q", c.Path)
		}
	}
	if !foundSub {
		t.Fatalf("same-dir кандидат с подпутём не найден в %#v", subCandidates)
	}

	if candidates := idx.buildIncludePathCandidates("/repo/scripts/Main.sql", ""); candidates != nil {
		t.Fatalf("empty include path should return nil, got %#v", candidates)
	}
}

func TestExtractCanonicalDSProductFromPath(t *testing.T) {
	tests := []struct {
		name string
		path string
		want string
	}{
		{name: "regular fa product", path: "fa-cards/Cards/Server/A.sql", want: "fa-cards"},
		{name: "branched fa product", path: "fa-contracts-ext-develop/API_Credit/A.sql", want: "fa-contracts-ext"},
		{name: "branched fa product with many suffixes", path: "fa-contracts-ext-factr-nomcost/API_Credit/A.sql", want: "fa-contracts-ext"},
		{name: "absolute windows path", path: `D:\\GITHUB\\FA\\fa-contracts-ext-develop\\Consumer\\A.sql`, want: "fa-contracts-ext"},
		{name: "no fa segment", path: "Consumer/Server/A.sql", want: ""},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := extractCanonicalDSProductFromPath(tt.path); got != tt.want {
				t.Fatalf("extractCanonicalDSProductFromPath(%q) = %q, want %q", tt.path, got, tt.want)
			}
		})
	}
}

func TestExtractCanonicalDSProductName(t *testing.T) {
	if got := extractCanonicalDSProductName(`D:\\GITHUB\\FA\\fa-contracts-ext-develop\\Consumer\\A.sql`, "Consumer/A.sql"); got != "fa-contracts-ext" {
		t.Fatalf("extractCanonicalDSProductName fallback to absolute path = %q, want fa-contracts-ext", got)
	}

	if got := extractCanonicalDSProductName(`D:\\GITHUB\\FA\\fa-contracts\\Consumer\\A.sql`, "fa-cards/Cards/A.sql"); got != "fa-cards" {
		t.Fatalf("extractCanonicalDSProductName should prefer relPath = %q, want fa-cards", got)
	}
}
