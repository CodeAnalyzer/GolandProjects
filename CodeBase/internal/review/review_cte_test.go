package review

import (
	"context"
	"strings"
	"testing"

	sqlparser "github.com/codebase/internal/parser/sql"
)

func newCTERunner(t *testing.T, content string) (*Runner, *sqlparser.ParseResult, *indexedFile) {
	t.Helper()
	file := newRuleTestFile(t, content)
	r := &Runner{}
	r.exec = newRuleTestExec(file.Path, content)
	parsed, err := sqlparser.NewParser().ParseContent(content)
	if err != nil {
		t.Fatalf("parse content: %v", err)
	}
	return r, parsed, file
}

func TestReviewParseCTEPreamble(t *testing.T) {
	valid := []string{
		"with c as (select 1 from t) select * from c",
		";with [c] ([Col]) as (select 1 from t) select * from c",
		`with "c" ("Col") as (select 1 from t) select * from c`,
		"with recursive c as (select 1 from t) update x set a = 1 from c",
		"with\r\n  c\r\nas\r\n(select 1 from t)\r\nselect * from c",
	}
	for _, text := range valid {
		pre := parseCTEPreamble(text)
		if !pre.HasCTE {
			t.Errorf("expected CTE preamble for %q", text)
		}
		if !isCTEPreambleStart(text) {
			t.Errorf("expected isCTEPreambleStart for %q", text)
		}
	}
	invalid := []string{
		"with (rowlock) select * from t",
		"select * from t with (nolock)",
		"select top 1 * from t with ties",
		"with c as select 1 from t select * from c",
		"with c select * from c",
		"update t set a = 1",
	}
	for _, text := range invalid {
		if parseCTEPreamble(text).HasCTE {
			t.Errorf("unexpected CTE preamble for %q", text)
		}
		if isCTEPreambleStart(text) {
			t.Errorf("unexpected isCTEPreambleStart for %q", text)
		}
	}
	if !isCTEPreambleStart("with c as (\n select 1\n) select * from c") {
		t.Fatal("multiline CTE preamble must start a CTE statement")
	}
}

func TestReviewParseStatementsWithCTE(t *testing.T) {
	upd, ok := parseUpdateSetStatement("with c as (select e.ID from tOther e) update tTarget set a = c.ID from tTarget t join c on c.ID = t.ID")
	if !ok {
		t.Fatal("parseUpdateSetStatement failed for CTE UPDATE")
	}
	if upd.TargetTable != "tTarget" || upd.TargetAlias != "" {
		t.Fatalf("unexpected UPDATE target: %+v", upd)
	}
	if len(upd.Assignments) != 1 {
		t.Fatalf("assignments = %+v", upd.Assignments)
	}

	ins, ok := parseInsertSelectStatement("with c as (select e.ID, e.Name from tOther e) insert into [dbo].[tTarget] ([ID], [Name]) select c.ID, c.Name from c")
	if !ok {
		t.Fatal("parseInsertSelectStatement failed for CTE INSERT...SELECT")
	}
	if ins.TargetTable != "tTarget" || len(ins.TargetColumns) != 2 {
		t.Fatalf("unexpected INSERT parse: %+v", ins)
	}

	sel, ok := parseSelectAssignStatement("with c as (select e.ID from tOther e) select @x = c.ID from c")
	if !ok || len(sel.Assignments) != 1 {
		t.Fatalf("parseSelectAssignStatement failed for CTE SELECT: %+v ok=%v", sel, ok)
	}

	src, ok := parseSelectSourceStatement("with c as (select e.ID from tOther e) select c.ID from c")
	if !ok || len(src.SelectExpressions) != 1 || !strings.Contains(strings.ToLower(src.FromClause), "from c") {
		t.Fatalf("parseSelectSourceStatement failed for CTE SELECT: %+v ok=%v", src, ok)
	}
}

func TestReviewSplitStatementsWithCTE(t *testing.T) {
	text := "select 1\n;with c as (select ID from tBody) select ID from c\nselect 2"
	partial := splitStatementsWithOffsets(text)
	if len(partial) != 3 {
		t.Fatalf("splitStatementsWithOffsets count = %d: %+v", len(partial), partial)
	}
	if !strings.Contains(strings.ToLower(partial[1].stmt), "with c as") {
		t.Fatalf("second statement lost CTE preamble: %q", partial[1].stmt)
	}
	if strings.Count(strings.ToLower(partial[1].stmt), "select id from tbody") != 1 {
		t.Fatalf("CTE body was split as separate statement: %q", partial[1].stmt)
	}

	hintRanges := splitStatementsForHintType(text)
	if len(hintRanges) != 3 {
		t.Fatalf("splitStatementsForHintType count = %d: %+v", len(hintRanges), hintRanges)
	}
	if !strings.Contains(strings.ToLower(hintRanges[1].Text), "with c as") {
		t.Fatalf("hint statement lost CTE preamble: %q", hintRanges[1].Text)
	}

	insRanges := splitStatementsForHintType("with c as (select ID from tBody) insert into tTarget (ID) select ID from c where ID in (select 1) order by ID")
	if len(insRanges) != 1 {
		t.Fatalf("INSERT...SELECT with CTE split into %d: %+v", len(insRanges), insRanges)
	}
	if !strings.HasPrefix(strings.ToLower(strings.TrimSpace(insRanges[0].Text)), "with c") {
		t.Fatalf("INSERT preamble lost: %q", insRanges[0].Text)
	}
}

func TestReviewQuotedAndCTEParsingHelpers(t *testing.T) {
	query := `with c as (select e.ID from tOther e)
select k.ID from [dbo].[tPayInstruct] /* x */ M_NOLOCK_INDEX(XPK) M_NOLOCK k
join [tAlias] [a] on [a].[ID] = k.[ID]
left join tOther o with (nolock) on o.ID = k.ID`
	pre := parseCTEPreamble(query)
	if !pre.HasCTE || !pre.Contains("c") {
		t.Fatal("CTE preamble not detected")
	}
	tables := extractTablesFromFromClause(query)
	names := map[string]string{}
	for _, tbl := range tables {
		names[strings.ToLower(tbl.TableName)] = tbl.Alias
	}
	if _, ok := names["c"]; ok {
		t.Fatalf("CTE name leaked into tables: %+v", tables)
	}
	if _, ok := names["tpayinstruct"]; !ok {
		t.Fatalf("quoted table not extracted: %+v", tables)
	}
	if names["tpayinstruct"] != "k" {
		t.Fatalf("alias for tPayInstruct = %q, want k: %+v", names["tpayinstruct"], tables)
	}
	if _, ok := names["dbo"]; ok {
		t.Fatalf("schema extracted as table: %+v", tables)
	}
	if names["talias"] != "a" {
		t.Fatalf("quoted alias lost: %+v", tables)
	}

	aliasMap := parseAliasMap(extractFromClause(query))
	if strings.ToLower(aliasMap["k"]) != "tpayinstruct" || strings.ToLower(aliasMap["a"]) != "talias" || strings.ToLower(aliasMap["o"]) != "tother" {
		t.Fatalf("quoted alias mapping: %#v", aliasMap)
	}
	cteQuery := "with c as (select e.ID from tOther e) select c.ID from c"
	cteAliasMap := parseAliasMap(extractFromClause(cteQuery))
	cteAliasMap = applyCTEToAliasMap(cteAliasMap, cteQuery)
	if cteAliasMap["c"] != "tOther" {
		t.Fatalf("CTE alias mapping: %#v", cteAliasMap)
	}

	if got := extractTableNameFromStatement(query, "select"); got != "" && strings.EqualFold(got, "c") {
		// main FROM is a JOIN starting with a quoted table; helper may return it; CTE preamble must not be used
		if strings.Contains(strings.ToLower(got), "tother") {
			t.Fatalf("extractTableNameFromStatement took CTE body table: %q", got)
		}
	}

	stmt := `with c as (select ID from tBody)
update [dbo].[tTarget] set [DateTimeCol] = @d, t.[Other] = 1 from [dbo].[tTarget] t`
	if cols := extractSetColumns(stmt); len(cols) != 2 || cols[0] != "datetimecol" || cols[1] != "other" {
		t.Fatalf("extractSetColumns CTE/quoted = %#v", cols)
	}
}

func TestReviewTableExistsAndHintsWithCTE(t *testing.T) {
	content := `with c as (select e.ID from tRealSource e)
select k.ID from c k join [dbo].[tPayInstruct] p on p.ID = k.ID`
	_, parsed, _ := newCTERunner(t, content)
	for _, tbl := range parsed.Tables {
		if strings.EqualFold(tbl.TableName, "c") {
			t.Fatalf("CTE name leaked into parsed.Tables: %+v", parsed.Tables)
		}
	}

	r, parsed, file := newCTERunner(t, content)
	r.tableCreatorCache = map[string]bool{"trealsource": true, "tpayinstruct": true}
	findings, err := r.checkTableExistsInMetadata(context.Background(), parsed, file)
	if err != nil {
		t.Fatal(err)
	}
	for _, f := range findings {
		if strings.EqualFold(f.Object, "c") || strings.EqualFold(f.Object, "dbo") {
			t.Fatalf("unexpected tableExists finding for CTE/schema: %+v", f)
		}
	}

	content2 := `with c as (select e.ID from tRealSource e)
select k.ID from c k join dbo.tForgotHint p on p.ID = k.ID`
	r2, _, file2 := newCTERunner(t, content2)
	findings2, err := r2.checkTableHintExists(context.Background(), file2)
	if err != nil {
		t.Fatal(err)
	}
	foundForgot := false
	for _, f := range findings2 {
		if strings.EqualFold(f.Object, "c") {
			t.Fatalf("CTE name reported as table in tableHintExists: %+v", f)
		}
		if strings.EqualFold(f.Object, "tForgotHint") {
			foundForgot = true
		}
	}
	if !foundForgot {
		t.Fatalf("expected tableHintExists finding for tForgotHint, got %+v", findings2)
	}

	contentQuoted := `with c as (select e.ID from tRealSource e)
select * from c join [dbo].[tPayInstruct] p on p.ID = c.ID`
	r3, parsed3, file3 := newCTERunner(t, contentQuoted)
	r3.tableCreatorCache = map[string]bool{"trealsource": true}
	findings3, err := r3.checkTableExistsInMetadata(context.Background(), parsed3, file3)
	if err != nil {
		t.Fatal(err)
	}
	foundQuoted := false
	for _, f := range findings3 {
		if f.Object == "tPayInstruct" {
			foundQuoted = true
		}
		if strings.EqualFold(f.Object, "dbo") || strings.EqualFold(f.Object, "c") {
			t.Fatalf("unexpected quoted tableExists object: %+v", f)
		}
	}
	if !foundQuoted {
		t.Fatalf("expected tableExists finding for quoted tPayInstruct, got %+v", findings3)
	}
	r4, _, file4 := newCTERunner(t, contentQuoted)
	findings4, err := r4.checkTableHintExists(context.Background(), file4)
	if err != nil {
		t.Fatal(err)
	}
	foundHintQuoted := false
	for _, f := range findings4 {
		if strings.EqualFold(f.Object, "tPayInstruct") {
			foundHintQuoted = true
		}
		if strings.EqualFold(f.Object, "c") {
			t.Fatalf("CTE name reported as table hint issue: %+v", f)
		}
	}
	if !foundHintQuoted {
		t.Fatalf("expected tableHintExists finding for quoted tPayInstruct, got %+v", findings4)
	}
}

func TestReviewTableFullScanAndPostgreRulesWithCTE(t *testing.T) {
	content := `with c as (select e.ID from tSource e)
select k.ID from c k join tOther o on o.ID = k.ID`
	r, _, file := newCTERunner(t, content)
	findings, err := r.checkTableFullScan(context.Background(), file)
	if err != nil {
		t.Fatal(err)
	}
	for _, f := range findings {
		if strings.EqualFold(f.Object, "c") {
			t.Fatalf("tableFullScan reported CTE name: %+v", f)
		}
	}

	// varAssignInUpdate: UPDATE with CTE preamble
	contentUpd := `with c as (select e.ID from tOther e)
update tTarget set @x = c.ID from c`
	rUpd, parsedUpd, fileUpd := newCTERunner(t, contentUpd)
	findingsUpd, err := rUpd.checkVarAssignInUpdate(context.Background(), parsedUpd, fileUpd)
	if err != nil {
		t.Fatal(err)
	}
	if len(findingsUpd) != 1 || findingsUpd[0].Object != "@x" {
		t.Fatalf("varAssignInUpdate CTE findings = %+v", findingsUpd)
	}

	// usageVarInSameSelect: SELECT with CTE preamble
	contentSel := `with c as (select e.ID from tOther e)
select @a = c.ID, @b = @a from c`
	rSel, parsedSel, fileSel := newCTERunner(t, contentSel)
	findingsSel, err := rSel.checkUsageVarInSameSelect(context.Background(), parsedSel, fileSel)
	if err != nil {
		t.Fatal(err)
	}
	if len(findingsSel) != 1 {
		t.Fatalf("usageVarInSameSelect CTE findings = %+v", findingsSel)
	}

	// statementsWithJoinsRequireAliases: CTE names are not tables/columns
	contentJoin := `with c as (select e.ID from tSource e)
select ID from c k join tOther o on o.ID = k.ID`
	rJoin, parsedJoin, fileJoin := newCTERunner(t, contentJoin)
	findingsJoin, err := rJoin.checkStatementsWithJoinsRequireAliases(context.Background(), parsedJoin, fileJoin)
	if err != nil {
		t.Fatal(err)
	}
	for _, f := range findingsJoin {
		if strings.EqualFold(f.Object, "c") {
			t.Fatalf("CTE name treated as unqualified column: %+v", f)
		}
	}
}

func TestReviewInsertHintsAndRowLockRules(t *testing.T) {
	cases := []struct {
		name        string
		content     string
		wantColIns  int
		wantRowLock int
		wantObj     string
	}{
		{
			name:        "hint columns select",
			content:     `insert into tTarget with (rowlock) (ID, Name) select ID, Name from tSource`,
			wantColIns:  0,
			wantRowLock: 0,
		},
		{
			name:        "hint columns values",
			content:     `insert into tTarget with (rowlock) (ID, Name) values (1, 'x')`,
			wantColIns:  0,
			wantRowLock: 0,
		},
		{
			name:        "hint no columns values",
			content:     `insert into tTarget with (rowlock) values (1, 2)`,
			wantColIns:  1,
			wantRowLock: 0,
			wantObj:     "tTarget",
		},
		{
			name:        "plain no columns values",
			content:     `insert into tTarget values (1, 2)`,
			wantColIns:  1,
			wantRowLock: 1,
			wantObj:     "tTarget",
		},
		{
			name:        "quoted target missing rowlock",
			content:     `insert into [dbo].[tTarget] ([ID], [Name]) select 1, 'x'`,
			wantColIns:  0,
			wantRowLock: 1,
			wantObj:     "tTarget",
		},
		{
			name:        "with cte insert columns",
			content:     `with c as (select ID from tSource) insert into tTarget with (tablockx) (ID) select ID from c`,
			wantColIns:  0,
			wantRowLock: 1,
			wantObj:     "tTarget",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			r, _, file := newCTERunner(t, tc.content)
			colFindings, err := r.checkColumnInsert(context.Background(), file)
			if err != nil {
				t.Fatal(err)
			}
			if len(colFindings) != tc.wantColIns {
				t.Fatalf("columnInsert findings = %+v, want %d", colFindings, tc.wantColIns)
			}
			rowFindings, err := r.checkInsertRowLock(context.Background(), file)
			if err != nil {
				t.Fatal(err)
			}
			if len(rowFindings) != tc.wantRowLock {
				t.Fatalf("insertRowLock findings = %+v, want %d", rowFindings, tc.wantRowLock)
			}
			if tc.wantObj != "" && len(rowFindings) > 0 && rowFindings[0].Object != tc.wantObj {
				t.Fatalf("insertRowLock object = %q, want %q", rowFindings[0].Object, tc.wantObj)
			}
		})
	}

	positions := findInsertWithoutColumns(`insert into tA with (tablockx) (A, B) values (1, 2)
insert into tB with (tablockx) values (1, 2)
insert into tC (A, B) values (1, 2)`)
	if len(positions) != 1 {
		t.Fatalf("findInsertWithoutColumns positions = %v, want only tB", positions)
	}
}

func TestReviewModifyOutProcWithCTE(t *testing.T) {
	content := `with c as (select e.ID from tOther e)
update [dbo].[tTarget] set ID = 1 from c

with d as (
  select e.ID from tOther e
) update [dbo].[tTarget2] set ID = 2 from d`
	r, parsed, file := newCTERunner(t, content)
	findings, err := r.checkModifyOutProc(context.Background(), parsed, file)
	if err != nil {
		t.Fatal(err)
	}
	if len(findings) != 2 {
		t.Fatalf("modifyOutProc CTE findings = %+v", findings)
	}
	if findings[0].Object != "tTarget" || findings[1].Object != "tTarget2" {
		t.Fatalf("modifyOutProc objects = %q, %q; want tTarget, tTarget2", findings[0].Object, findings[1].Object)
	}
	if findings[1].Line != 6 {
		t.Fatalf("modifyOutProc multiline CTE line = %d, want 6", findings[1].Line)
	}
}

func TestReviewModifyOutProcUnterminatedCTE(t *testing.T) {
	var sb strings.Builder
	sb.WriteString("with c as (\n")
	for i := 0; i < maxModifyOutProcCTELines; i++ {
		sb.WriteString("  select 1 from tOther\n")
	}
	sb.WriteString("update [dbo].[tTarget] set ID = 1\n")
	content := sb.String()

	r, parsed, file := newCTERunner(t, content)
	findings, err := r.checkModifyOutProc(context.Background(), parsed, file)
	if err != nil {
		t.Fatal(err)
	}
	if len(findings) != 1 || findings[0].Object != "tTarget" {
		t.Fatalf("modifyOutProc findings = %+v, want tTarget after unterminated CTE cap", findings)
	}
}

func TestReviewDatatypeRulesWithCTE(t *testing.T) {
	cases := []struct {
		name     string
		content  string
		colTypes map[string]string
		check    func(*Runner, context.Context, *sqlparser.ParseResult, *indexedFile) ([]Finding, error)
		want     int
	}{
		{
			name:     "datatype select assign from CTE",
			content:  "declare @target int, @src numeric(18,2);\nwith c as (select s.Val from tSrc s)\nselect @target = c.Val from c",
			colTypes: map[string]string{"tsrc|val": "numeric(18,2)"},
			check:    (*Runner).checkDatatypeSelectAssign,
			want:     1,
		},
		{
			name:     "datatype insert select from CTE",
			content:  "with c as (select s.Val from tSrc s)\ninsert into tIns (Col) select c.Val from c",
			colTypes: map[string]string{"tins|col": "int", "tsrc|val": "numeric(18,2)"},
			check:    (*Runner).checkDatatypeInsertSelect,
			want:     1,
		},
		{
			name:     "datatype update set from CTE",
			content:  "with c as (select s.Val from tSrc s)\nupdate tSet set Col = c.Val from tSet x join c on c.ID = x.ID",
			colTypes: map[string]string{"tset|col": "int", "tsrc|val": "numeric(18,2)"},
			check:    (*Runner).checkDatatypeUpdateSet,
			want:     1,
		},
		{
			name:     "float to string convert with CTE",
			content:  "declare @f float;\nwith c as (select s.ID from tSrc s)\nselect convert(varchar(10), @f) from c",
			colTypes: nil,
			check:    (*Runner).checkFloatToStringConvert,
			want:     1,
		},
		{
			name:     "isnull different types with CTE",
			content:  "declare @a int, @b varchar(10);\nwith c as (select s.ID from tSrc s)\nselect isnull(@a, @b) from c",
			colTypes: nil,
			check:    (*Runner).checkIsNullSameTypes,
			want:     1,
		},
		{
			name:     "date into string with CTE",
			content:  "declare @s varchar(20);\nwith c as (select s.ID from tSrc s)\nselect @s = getdate() from c",
			colTypes: nil,
			check:    (*Runner).checkDateIntoString,
			want:     1,
		},
		{
			name:     "empty string date with CTE",
			content:  "declare @d datetime;\nwith c as (select s.ID from tSrc s)\nselect @d = '' from c",
			colTypes: nil,
			check:    (*Runner).checkEmptyStringDate,
			want:     1,
		},
		{
			name:     "diff types comparison with CTE",
			content:  "declare @a int, @b varchar(10);\nwith c as (select s.ID from tSrc s)\nselect * from c where @a = @b",
			colTypes: nil,
			check:    (*Runner).checkDiffTypesComparison,
			want:     1,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			r, parsed, file := newCTERunner(t, tc.content)
			r.colTypeCache = tc.colTypes
			findings, err := tc.check(r, context.Background(), parsed, file)
			if err != nil {
				t.Fatal(err)
			}
			if len(findings) != tc.want {
				t.Fatalf("findings = %+v, want %d", findings, tc.want)
			}
		})
	}
}

func TestReviewOtherPostgreRulesWithCTE(t *testing.T) {
	// selectAfterSetRowcount with CTE SELECT assignment
	content := "set rowcount 10;\nwith c as (select s.ID from tSrc s)\nselect @a = c.ID from c"
	r, parsed, file := newCTERunner(t, content)
	findings, err := r.checkSelectAfterSetRowcount(context.Background(), parsed, file)
	if err != nil {
		t.Fatal(err)
	}
	if len(findings) != 1 {
		t.Fatalf("selectAfterSetRowcount CTE findings = %+v", findings)
	}

	// aliasWhenUsingUnion with CTE
	contentUnion := "with c as (select s.ColA from tSrc s)\nselect ColA from c union all select ColB from tOther order by ColC"
	rU, parsedU, fileU := newCTERunner(t, contentUnion)
	findingsU, err := rU.checkAliasWhenUsingUnion(context.Background(), parsedU, fileU)
	if err != nil {
		t.Fatal(err)
	}
	if len(findingsU) != 1 || findingsU[0].Object != "ColC" {
		t.Fatalf("aliasWhenUsingUnion CTE findings = %+v", findingsU)
	}

	// cursor declaration with CTE preamble
	contentCur := `create proc TestProc
as
  declare cur1 cursor for with c as (select s.ID, s.Name from tSrc s) select c.ID, c.Name from c
  open cur1
  fetch next from cur1 into @id, @name
  close cur1
  deallocate cur1`
	rCur, parsedCur, pathCur, _ := newCursorRuleRunner(t, contentCur)
	findingsCur, err := rCur.checkCursorFetchArguments(context.Background(), parsedCur, &indexedFile{Path: pathCur, DsProductID: 1})
	if err != nil {
		t.Fatal(err)
	}
	if len(findingsCur) != 0 {
		t.Fatalf("cursorFetchArguments CTE findings = %+v", findingsCur)
	}
	findingsOnly, err := rCur.checkUseOnlyDeclaredCursors(context.Background(), parsedCur, &indexedFile{Path: pathCur, DsProductID: 1})
	if err != nil {
		t.Fatal(err)
	}
	if len(findingsOnly) != 0 {
		t.Fatalf("useOnlyDeclaredCursors CTE findings = %+v", findingsOnly)
	}
}

func TestReviewDeployStopperRulesWithCTE(t *testing.T) {
	// ForceOrder2Tbl: CTE main FROM only CTE name => no tables => no finding
	contentFO := `with c as (select a.ID from tA a join tB b on b.ID = a.ID)
select c.ID from c`
	rFO, _, fileFO := newCTERunner(t, contentFO)
	findingsFO, err := rFO.checkForceOrder2Tbl(context.Background(), fileFO)
	if err != nil {
		t.Fatal(err)
	}
	if len(findingsFO) != 0 {
		t.Fatalf("forceOrder2Tbl CTE findings = %+v", findingsFO)
	}

	// PTableSpid: CTE name must not be reported, p-table without SPID must be
	contentPS := `with c as (select a.ID from tSource a)
select c.ID from c join pTarget t on t.ID = c.ID`
	rPS, _, filePS := newCTERunner(t, contentPS)
	findingsPS, err := rPS.checkPTableSpid(context.Background(), filePS)
	if err != nil {
		t.Fatal(err)
	}
	if len(findingsPS) != 1 || findingsPS[0].Object != "ptarget" {
		t.Fatalf("pTableSpid CTE findings = %+v", findingsPS)
	}

	// TableHintIsRight: quoted table with valid hint, CTE name skipped
	contentHR := `with c as (select a.ID from tSource a)
select c.ID from c join [dbo].[tPayInstruct] p M_NOLOCK_INDEX(XPKp) on p.ID = c.ID`
	rHR, _, fileHR := newCTERunner(t, contentHR)
	findingsHR, err := rHR.checkTableHintIsRight(context.Background(), fileHR)
	if err != nil {
		t.Fatal(err)
	}
	for _, f := range findingsHR {
		if strings.EqualFold(f.Object, "c") {
			t.Fatalf("tableHintIsRight reported CTE name: %+v", f)
		}
	}

	// AnsiInJoin: CTE main statement with ANSI JOIN is clean
	contentAJ := `with c as (select a.ID from tSource a)
select c.ID from c join tOther o on o.ID = c.ID`
	rAJ, _, fileAJ := newCTERunner(t, contentAJ)
	findingsAJ, err := rAJ.checkAnsiInJoin(context.Background(), fileAJ)
	if err != nil {
		t.Fatal(err)
	}
	if len(findingsAJ) != 0 {
		t.Fatalf("ansiInJoin CTE findings = %+v", findingsAJ)
	}

	// TooManyJoins: CTE preamble must not be split away from main statement
	joins := ""
	for i := 1; i <= MaxJoinsAllowed+1; i++ {
		joins += " join t" + string(rune('A'+i%26)) + " j" + string(rune('0'+i%10)) + " on j.ID = c.ID"
	}
	contentTJ := "with c as (select a.ID from tSource a)\nselect c.ID from c" + joins
	rTJ, _, fileTJ := newCTERunner(t, contentTJ)
	findingsTJ, err := rTJ.checkTooManyJoins(context.Background(), fileTJ)
	if err != nil {
		t.Fatal(err)
	}
	if len(findingsTJ) != 1 {
		t.Fatalf("tooManyJoins CTE findings = %+v", findingsTJ)
	}
}

func TestReviewForeignRulesWithCTE(t *testing.T) {
	content := `with c as (select a.ID from [dbo].[tForeign] a)
select c.ID from c join [dbo].[pForeign] p on p.ID = c.ID`
	_, parsed, _ := newCTERunner(t, content)
	if len(parsed.Tables) != 2 {
		t.Fatalf("parsed tables = %+v, want only two real tables", parsed.Tables)
	}
	r, parsed, file := newCTERunner(t, content)
	r.tableProductIDCache = map[string]map[int64]struct{}{
		"tforeign": {2: {}},
		"pforeign": {2: {}},
	}
	findings, err := r.checkForeignTables(context.Background(), parsed, file, "t")
	if err != nil {
		t.Fatal(err)
	}
	if len(findings) != 1 || findings[0].Object != "tForeign" {
		t.Fatalf("foreignTablesUsing CTE findings = %+v", findings)
	}
	findingsP, err := r.checkForeignPTables(context.Background(), parsed, file)
	if err != nil {
		t.Fatal(err)
	}
	if len(findingsP) != 1 || findingsP[0].Object != "pForeign" {
		t.Fatalf("foreignPTablesUsing CTE findings = %+v", findingsP)
	}
}

func TestReviewViewUsageAndPgMaskWithCTE(t *testing.T) {
	content := `with c as (select ID from tSource)
select c.ID from c join [dbo].[tView] v on v.ID = c.ID`
	r, parsed, file := newViewUsageTestRunner(t, content, map[string]struct{}{"c": {}, "tview": {}}, map[string]bool{"tsource": true})
	findings, err := r.checkViewUsageInServerCode(context.Background(), parsed, file)
	if err != nil {
		t.Fatal(err)
	}
	if len(findings) != 1 || findings[0].Object != "tView" {
		t.Fatalf("viewUsageInServerCode CTE findings = %+v", findings)
	}

	pg := `do $$
begin
  with c as (select ID from tFake)
  update tTarget set Col = 1 from c;
end
$$;`
	pgFindings := runMaskedPipelineRule(t, pg, true, func(r *Runner) ruleCheckFn {
		return func(ctx context.Context, f *indexedFile) ([]Finding, error) {
			return r.checkTableFullScan(ctx, f)
		}
	})
	if len(pgFindings) != 0 {
		t.Fatalf("CTE in dollar-quoted PG block produced findings: %+v", pgFindings)
	}
}

func TestReviewMultilineCTEHeaderStatementBoundaries(t *testing.T) {
	content := `;with Expected as
(
  select DealID, ResourceID,
         sum(case when TermType in (0, 1) then QtyBS end) as ExpectedRestBS
    from pRpt_RTM_Liability2
   where SPID = @CalcSPID
   group by DealID, ResourceID
),
DiscriminatingCases as
(
  select e.DealID, e.ResourceID, e.ExpectedRestBS
    from Expected e
   where not exists
         (
           select 1
             from pRpt_RTM_Liability2 l
            where l.SPID = @CalcSPID
              and l.DealID = e.DealID
         )
)
select ar.ObjectID, ar.ResourceChildID, ar.RestBS, e.ExpectedRestBS
  into #F121RTMRestBS
  from pRpt_F121_AccRelation ar
  join DiscriminatingCases e
    on e.DealID = ar.ObjectID
 where ar.SPID = @CalcSPID
`
	r, _, file := newCTERunner(t, content)
	hintFindings, err := r.checkTableHintExists(context.Background(), file)
	if err != nil {
		t.Fatal(err)
	}
	sawRealHint := false
	for _, f := range hintFindings {
		if strings.EqualFold(f.Object, "Expected") || strings.EqualFold(f.Object, "DiscriminatingCases") {
			t.Fatalf("tableHintExists reported CTE name: %+v", f)
		}
		if strings.EqualFold(f.Object, "pRpt_F121_AccRelation") || strings.EqualFold(f.Object, "pRpt_RTM_Liability2") {
			sawRealHint = true
		}
	}
	if !sawRealHint {
		t.Fatalf("expected tableHintExists findings for real tables, got %+v", hintFindings)
	}

	fullScanFindings, err := r.checkTableFullScan(context.Background(), file)
	if err != nil {
		t.Fatal(err)
	}
	for _, f := range fullScanFindings {
		if strings.EqualFold(f.Object, "Expected") || strings.EqualFold(f.Object, "DiscriminatingCases") {
			t.Fatalf("tableFullScan reported CTE name: %+v", f)
		}
	}
	if !isCTEPreambleInProgress(";with Expected as ( select 1") {
		t.Fatal("unclosed multiline CTE preamble must be in progress")
	}
}
