package review

import (
	"strings"
	"testing"
)

func TestFindComparisonLineOffset(t *testing.T) {
	queryText := strings.Join([]string{
		"M_DELETE_PTABLE(pCons_CTL_SubcontoID)",
		"insert into pCons_CTL_SubcontoID M_WITH_ROWLOCK",
		"select @@spid,",
		"       dt.LoanID",
		"  from pCons_CTL_Date dt",
		" inner join tConSubcontoDebtKindLink dl",
		"         on dl.DebtKind = dt.ConsDebtSubcontoID",
	}, "\n")

	t.Run("comparison on later line", func(t *testing.T) {
		got := findComparisonLineOffset(queryText, "dl.DebtKind", "dt.ConsDebtSubcontoID")
		if got != 6 {
			t.Fatalf("findComparisonLineOffset = %d, want 6", got)
		}
	})

	t.Run("comparison on first line", func(t *testing.T) {
		got := findComparisonLineOffset(queryText, "insert", "M_WITH_ROWLOCK")
		if got != 1 {
			t.Fatalf("findComparisonLineOffset = %d, want 1", got)
		}
	})

	t.Run("case-insensitive match", func(t *testing.T) {
		got := findComparisonLineOffset(queryText, "DL.DEBTKIND", "DT.CONSDEBTSUBCONTOID")
		if got != 6 {
			t.Fatalf("findComparisonLineOffset = %d, want 6", got)
		}
	})

	t.Run("operands on different lines fallback", func(t *testing.T) {
		got := findComparisonLineOffset(queryText, "dt.LoanID", "pCons_CTL_Date")
		if got != 0 {
			t.Fatalf("findComparisonLineOffset = %d, want 0 (fallback)", got)
		}
	})

	t.Run("empty operand fallback", func(t *testing.T) {
		if got := findComparisonLineOffset(queryText, "", "dt.ConsDebtSubcontoID"); got != 0 {
			t.Fatalf("findComparisonLineOffset = %d, want 0 (fallback)", got)
		}
	})
}

func TestHasStatementEnded_EndInsideUpdateCase_DoesNotEnd(t *testing.T) {
	stmtBuffer := []string{
		"update pConsAccListID",
		"   set Rest = case",
		"                when @AccCount = 1 and @Qty > @QtyPrepayment then Rest - @QtyPrepayment",
		"                when @AccCount = 1 and @Qty <= @QtyPrepayment then 0",
		"                when @AccCount > 1 then 0",
		"                else 0",
		"              end",
	}

	if hasStatementEnded("              end", stmtBuffer) {
		t.Fatalf("hasStatementEnded should not end UPDATE on CASE END")
	}
}

func TestHasStatementEnded_EndInsideSelectCaseOn_DoesNotEnd(t *testing.T) {
	stmtBuffer := []string{
		"select 1",
		"from t",
		"inner join t2 on t.id = t2.id",
		"and case",
		"  when 1=1 then 1",
		"  else 0",
		"end = 1",
	}
	if hasStatementEnded("end = 1", stmtBuffer) {
		t.Fatalf("hasStatementEnded should not end SELECT on CASE END inside ON")
	}
}

func TestHasStatementEnded_StandaloneEndInsideSelectCase_DoesNotEnd(t *testing.T) {
	stmtBuffer := []string{
		"select 1",
		"from t",
		"inner join t2 on t.id = t2.id",
		"and d.Date = case",
		"  when 1=1 then dateadd(dd, -1, t.PlanDate)",
		"  else dateadd(dd, -1, t.OperDate)",
		"end",
		"and d.RestDebt = 0",
	}
	if hasStatementEnded("end", stmtBuffer) {
		t.Fatalf("hasStatementEnded should not end SELECT on standalone CASE END")
	}
}

func TestHasStatementEnded_StandaloneEnd_EndsStatement(t *testing.T) {
	stmtBuffer := []string{"begin", "select 1"}

	if !hasStatementEnded("end", stmtBuffer) {
		t.Fatalf("hasStatementEnded should end statement on standalone END")
	}
}

func TestParseInsertSelectStatement_WithCaseExpression(t *testing.T) {
	query := `insert pCons_AutoFullPrepDate (
		SPID,
		Date
	)
	select @@SPID,
		case when cc.Flag2 > 0 then cc.CreditDateFrom else cr.DateFrom end
	from tContractCredit cc
	join tCtrCtrRelation cr on cr.ContractID = cc.ContractCreditID`

	stmt, ok := parseInsertSelectStatement(query)
	if !ok {
		t.Fatalf("parseInsertSelectStatement should parse INSERT...SELECT")
	}
	if stmt.TargetTable != "pCons_AutoFullPrepDate" {
		t.Fatalf("target table = %q, want pCons_AutoFullPrepDate", stmt.TargetTable)
	}
	if len(stmt.TargetColumns) != 2 {
		t.Fatalf("target columns count = %d, want 2", len(stmt.TargetColumns))
	}
	if len(stmt.SelectExpressions) != 2 {
		t.Fatalf("select expressions count = %d, want 2", len(stmt.SelectExpressions))
	}
}

func TestExtractUpdateTargetTable_WithExtraSpaces(t *testing.T) {
	query := "update   pAPI_Acc_GetListLimit_Out   set Limit = @Rest"
	if got := extractUpdateTargetTable(query); got != "pAPI_Acc_GetListLimit_Out" {
		t.Fatalf("extractUpdateTargetTable() = %q, want %q", got, "pAPI_Acc_GetListLimit_Out")
	}
}

func TestParseTableWithAlias_ExtractsHintAndIndexName(t *testing.T) {
	table := parseTableWithAlias("ptmpobjectaccount oa M_NOLOCK_INDEX(XPKpTmpObjectAccount)")

	if table.TableName != "ptmpobjectaccount" {
		t.Fatalf("table.TableName = %q, want %q", table.TableName, "ptmpobjectaccount")
	}
	if table.Alias != "oa" {
		t.Fatalf("table.Alias = %q, want %q", table.Alias, "oa")
	}
	if !strings.EqualFold(table.Hint, "m_nolock_index") {
		t.Fatalf("table.Hint = %q, want case-insensitive %q", table.Hint, "m_nolock_index")
	}
	if !strings.EqualFold(table.IndexName, "xpkptmpobjectaccount") {
		t.Fatalf("table.IndexName = %q, want case-insensitive %q", table.IndexName, "xpkptmpobjectaccount")
	}
}

func TestReplaceMacros_SimpleMacro(t *testing.T) {
	content := "#define MY_MACRO select 1\nMY_MACRO\nselect 2"
	result := replaceMacros(content)

	if strings.Contains(result.Content, "#define") {
		t.Fatalf("macro declaration should be removed")
	}
	if !strings.Contains(result.Content, "select 1") {
		t.Fatalf("macro body should be expanded")
	}
	if !strings.Contains(result.Content, "select 2") {
		t.Fatalf("regular line should be preserved")
	}
	if len(result.SourceMap) == 0 {
		t.Fatalf("sourceMap should not be empty")
	}
	// Проверяем, что lineNum маппится корректно
	lineNum := mapProcessedLineNumber(result.SourceMap, 1)
	if lineNum != 2 { // строка "MY_MACRO" была на строке 2 в исходнике
		t.Fatalf("mapProcessedLineNumber for expanded macro should map to original call line, got %d, want 2", lineNum)
	}
}

func TestReplaceMacros_ParametricMacro(t *testing.T) {
	content := "#define ADD(a, b) a + b\nselect ADD(1, 2)"
	result := replaceMacros(content)

	if strings.Contains(result.Content, "#define") {
		t.Fatalf("macro declaration should be removed")
	}
	if !strings.Contains(result.Content, "1 + 2") {
		t.Fatalf("parametric macro should be expanded with arguments substituted, got: %s", result.Content)
	}
	if strings.Contains(result.Content, "ADD") {
		t.Fatalf("macro call should be replaced")
	}
}

func TestReplaceMacros_MultilineMacro(t *testing.T) {
	content := `#define MY_MACRO \
  select 1 \
  from t1
MY_MACRO
select 2`
	result := replaceMacros(content)

	if strings.Contains(result.Content, "#define") {
		t.Fatalf("macro declaration should be removed")
	}
	if !strings.Contains(result.Content, "select 1") {
		t.Fatalf("first line of multiline macro body should be expanded")
	}
	if !strings.Contains(result.Content, "from t1") {
		t.Fatalf("last line of multiline macro body should be expanded")
	}
}

func TestReplaceMacros_SourceMapAfterDeclRemoval(t *testing.T) {
	content := "line1\n#define MY_MACRO select 1\nline3\nMY_MACRO\nline5"
	result := replaceMacros(content)

	lines := strings.Split(result.Content, "\n")
	if len(lines) != 4 { // line1, line3, select 1, line5
		t.Fatalf("expected 4 lines after macro removal and expansion, got %d", len(lines))
	}

	// Проверяем маппинг
	if mapProcessedLineNumber(result.SourceMap, 1) != 1 {
		t.Fatalf("line 1 should map to original line 1")
	}
	if mapProcessedLineNumber(result.SourceMap, 2) != 3 {
		t.Fatalf("line 2 should map to original line 3")
	}
	if mapProcessedLineNumber(result.SourceMap, 3) != 4 {
		t.Fatalf("line 3 (expanded macro) should map to original call line 4")
	}
	if mapProcessedLineNumber(result.SourceMap, 4) != 5 {
		t.Fatalf("line 4 should map to original line 5")
	}
}

func TestReplaceMacros_UnusedMacroNotExpanded(t *testing.T) {
	content := "#define UNUSED_MACRO select 1\nselect 2"
	result := replaceMacros(content)

	if strings.Contains(result.Content, "select 1") {
		t.Fatalf("unused macro should not be expanded")
	}
	if !strings.Contains(result.Content, "select 2") {
		t.Fatalf("regular line should be preserved")
	}
}

func TestReplaceMacros_MultilineExpansionSourceMap(t *testing.T) {
	content := `line1
#define MY_MACRO \
  select 1 \
  from t1
line4
MY_MACRO
line6`
	result := replaceMacros(content)

	lines := strings.Split(result.Content, "\n")
	if len(lines) != 5 { // line1, line4, select 1, from t1, line6
		t.Fatalf("expected 5 lines, got %d: %v", len(lines), lines)
	}

	// Original lines: line1(1), #define(2), select 1 \(3), from t1(4), line4(5), MY_MACRO(6), line6(7)
	// After strip+expand: line1(1), line4(5), select 1(6), from t1(6), line6(7)
	if mapProcessedLineNumber(result.SourceMap, 3) != 6 { // MY_MACRO call was on original line 6
		t.Fatalf("first expanded line should map to macro call line")
	}
	if mapProcessedLineNumber(result.SourceMap, 4) != 6 { // continuation maps to same call line
		t.Fatalf("second expanded line should also map to macro call line")
	}
}

func TestMapProcessedLineNumber_OutOfBounds(t *testing.T) {
	sourceMap := []int{1, 2, 3}

	if mapProcessedLineNumber(sourceMap, 0) != 0 {
		t.Fatalf("line 0 should return 0")
	}
	if mapProcessedLineNumber(sourceMap, -1) != 0 {
		t.Fatalf("negative line should return 0")
	}
	if mapProcessedLineNumber(sourceMap, 5) != 5 { // out of bounds fallback
		t.Fatalf("out of bounds should return processed line number")
	}
}

func TestHasConditionEnded_MacrosAndBatchSeparators(t *testing.T) {
	cases := []struct {
		name string
		line string
		want bool
	}{
		{"M_FORCEORDER ends condition", "M_FORCEORDER", true},
		{"M_FORCEORDER_NOSPOOL ends condition", "M_FORCEORDER_NOSPOOL", true},
		{"M_FORCEORDER_WO_LOOPJOIN_NOSPOOL ends condition", "M_FORCEORDER_WO_LOOPJOIN_NOSPOOL", true},
		{"M_KEEPPLAN ends condition", "M_KEEPPLAN", true},
		{"M_ISOLAT ends condition", "M_ISOLAT", true},
		{"go ends condition", "go", true},
		{"GO ends condition", "GO", true},
		{"__END_PROCEDURE__ ends condition", "__END_PROCEDURE__", true},
		{"$_END ends condition", "$_END", true},
		{"select starts new statement", "select 1", true},
		{"update starts new statement", "update t set", true},
		{"insert starts new statement", "insert t", true},
		{"delete starts new statement", "delete t", true},
		{"group by ends condition", "group by col", true},
		{"order by ends condition", "order by col", true},
		{"union alone does not end condition", "union", true},
		{"plain data line does not end", "  and col = col", false},
		{"from clause does not end", "from t", false},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := hasConditionEnded(strings.ToLower(tc.line))
			if got != tc.want {
				t.Fatalf("hasConditionEnded(%q) = %v, want %v", tc.line, got, tc.want)
			}
		})
	}
}

func TestParseExecArguments(t *testing.T) {
	tests := []struct {
		name       string
		line       string
		calleeName string
		want       []execArgument
	}{
		{
			name:       "Чисто позиционные",
			line:       "exec my_proc 123, 'test', @var",
			calleeName: "my_proc",
			want: []execArgument{
				{Raw: "123", IsNamed: false, Value: "123"},
				{Raw: "'test'", IsNamed: false, Value: "'test'"},
				{Raw: "@var", IsNamed: false, Value: "@var", VarName: "@var"},
			},
		},
		{
			name:       "Именованные",
			line:       "exec my_proc @Id = 10, @Name = 'John'",
			calleeName: "my_proc",
			want: []execArgument{
				{Raw: "@Id = 10", IsNamed: true, Name: "id", Value: "10"},
				{Raw: "@Name = 'John'", IsNamed: true, Name: "name", Value: "'John'"},
			},
		},
		{
			name:       "Именованные и позиционные с output флагом",
			line:       "exec my_proc @Id = @my_id output, @Name = 'John', @Ref = @loc_ref out, 123 out",
			calleeName: "my_proc",
			want: []execArgument{
				{Raw: "@Id = @my_id output", IsNamed: true, Name: "id", Value: "@my_id", IsOutput: true, VarName: "@my_id"},
				{Raw: "@Name = 'John'", IsNamed: true, Name: "name", Value: "'John'", IsOutput: false},
				{Raw: "@Ref = @loc_ref out", IsNamed: true, Name: "ref", Value: "@loc_ref", IsOutput: true, VarName: "@loc_ref"},
				{Raw: "123 out", IsNamed: false, Value: "123", IsOutput: true, VarName: ""},
			},
		},
		{
			name:       "С комментариями внутри",
			line:       "exec my_proc @Id = 10 -- ID контракта\n, @Name = 'John' /* имя */",
			calleeName: "my_proc",
			want: []execArgument{
				{Raw: "@Id = 10", IsNamed: true, Name: "id", Value: "10"},
				{Raw: "@Name = 'John'", IsNamed: true, Name: "name", Value: "'John'"},
			},
		},
		{
			name:       "Пустые скобки и вызовы без параметров",
			line:       "exec my_proc",
			calleeName: "my_proc",
			want:       nil,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := parseExecArguments(tt.line, tt.calleeName)
			if len(got) != len(tt.want) {
				t.Fatalf("got %d arguments, want %d: %+v", len(got), len(tt.want), got)
			}
			for i := range got {
				if got[i].IsNamed != tt.want[i].IsNamed ||
					got[i].Name != tt.want[i].Name ||
					got[i].Value != tt.want[i].Value ||
					got[i].IsOutput != tt.want[i].IsOutput ||
					got[i].VarName != tt.want[i].VarName {
					t.Errorf("arg[%d] = %+v, want %+v", i, got[i], tt.want[i])
				}
			}
		})
	}
}

func TestCollectExecCallLines(t *testing.T) {
	lines := []string{
		"  select @RetVal = 0",
		"  exec BankProduct_Delete ",
		"         @BankProductID = @NodeID,",
		"         @BankProductID = @FundID",
		"  return @RetVal",
	}

	got := collectExecCallLines(lines, 2)
	want := "  exec BankProduct_Delete \n         @BankProductID = @NodeID,\n         @BankProductID = @FundID"

	if got != want {
		t.Fatalf("collectExecCallLines got:\n%q\nwant:\n%q", got, want)
	}
}

func TestCollectExecCallLines_NoArgsNextLineProfileMacro(t *testing.T) {
	lines := []string{
		"  exec ConsAccrualDetail_MassInsert",
		"  PROFILE_TIME_EX('exec ConsAccrualDetail_MassInsert')",
		"  select 1",
	}

	got := collectExecCallLines(lines, 1)
	want := "  exec ConsAccrualDetail_MassInsert"

	if got != want {
		t.Fatalf("collectExecCallLines got:\n%q\nwant:\n%q", got, want)
	}
}

func TestCollectExecCallLines_NoArgsNextLineParam(t *testing.T) {
	lines := []string{
		"  exec SomeProc",
		"    @Param1 = 1,",
		"    @Param2 = 2",
		"  select 1",
	}

	got := collectExecCallLines(lines, 1)
	want := "  exec SomeProc\n    @Param1 = 1,\n    @Param2 = 2"

	if got != want {
		t.Fatalf("collectExecCallLines got:\n%q\nwant:\n%q", got, want)
	}
}

func TestMaskSingleQuotedStringContent(t *testing.T) {
	cases := []struct {
		input string
		want  string
	}{
		{"set x = 'a;b'", "set x = '???'"},
		{"set x = 'a''b'", "set x = '?''?'"},
		{"set x = 'a'; select 1", "set x = '?'; select 1"},
		{"set x = 'begin'", "set x = '?????'"},
		{"no quotes here", "no quotes here"},
	}
	for _, tc := range cases {
		got := maskSingleQuotedStringContent(tc.input)
		if got != tc.want {
			t.Fatalf("maskSingleQuotedStringContent(%q) = %q, want %q", tc.input, got, tc.want)
		}
	}
}

func TestReplaceMacros_TokenPasteOperator(t *testing.T) {
	content := "#define M_LOGINTIME loggedindatetime\nselect sp.##M_LOGINTIME from t"
	result := replaceMacros(content)

	if strings.Contains(result.Content, "##M_LOGINTIME") {
		t.Fatalf("##M_LOGINTIME should be expanded, got: %s", result.Content)
	}
	if !strings.Contains(result.Content, "sp.loggedindatetime") {
		t.Fatalf("expected sp.loggedindatetime after token paste expansion, got: %s", result.Content)
	}
	if strings.Contains(result.Content, "##") {
		t.Fatalf("## should be consumed during expansion, got: %s", result.Content)
	}
}

func TestReplaceMacros_ParamTokenPaste(t *testing.T) {
	content := "#define M_INSERT(_VAL_, mx) select @@spid from T ch##mx## where ch##mx##.SPID = @@spid and ch##mx##.ExcludeReason = 0\nM_INSERT('X', 1)"
	result := replaceMacros(content)

	if strings.Contains(result.Content, "##") {
		t.Fatalf("## should be consumed during parameter paste, got: %s", result.Content)
	}
	if !strings.Contains(result.Content, "ch1.SPID = @@spid") {
		t.Fatalf("expected ch1.SPID after parameter paste, got: %s", result.Content)
	}
	if !strings.Contains(result.Content, "ch1.ExcludeReason = 0") {
		t.Fatalf("expected ch1.ExcludeReason after parameter paste, got: %s", result.Content)
	}
}

func TestReplaceIdentifierToken_TokenPasteMatrix(t *testing.T) {
	cases := []struct {
		name        string
		text        string
		token       string
		replacement string
		want        string
	}{
		{"paste both sides", "from T ch##mx## where ch##mx##.SPID = @@spid", "mx", "1", "from T ch1 where ch1.SPID = @@spid"},
		{"paste qualified", "sb##mx##.SPID", "mx", "1", "sb1.SPID"},
		{"plain parameter", "mx + mx", "mx", "1", "1 + 1"},
		{"substring guard", "LinkID", "id", "X", "LinkID"},
		{"one sided paste", "##PREFVAR##ObjectID", "PREFVAR", "m.", "m.ObjectID"},
		{"empty argument", "##PREFVAR##ObjectID", "PREFVAR", "", "ObjectID"},
		{"paste after at sign", "@##OBJECT##SeedID", "OBJECT", "User", "@UserSeedID"},
		{"global temp untouched", "select ID from ##GlobalRest", "mx", "1", "select ID from ##GlobalRest"},
		{"ppvarcnt marker untouched", "@val##PPVARCNT##PPLINE", "mx", "1", "@val##PPVARCNT##PPLINE"},
		{"shared seed untouched", "##_SHARED_SEED_##t##OBJECT##Seed", "mx", "1", "##_SHARED_SEED_##t##OBJECT##Seed"},
		{"file placeholder untouched", "FCD_##CURRENT_MODULEID##_HM_Proc", "mx", "1", "FCD_##CURRENT_MODULEID##_HM_Proc"},
		{"dollar in replacement is literal", "##mx##", "mx", "$1", "$1"},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := replaceIdentifierToken(tc.text, tc.token, tc.replacement)
			if got != tc.want {
				t.Fatalf("replaceIdentifierToken(%q, %q, %q) = %q, want %q", tc.text, tc.token, tc.replacement, got, tc.want)
			}
		})
	}
}

func TestStripImplicitSelectAlias(t *testing.T) {
	cases := []struct {
		name string
		in   string
		want string
	}{
		{"qualified with implicit alias", "u.Brief meUser", "u.Brief"},
		{"qualified table alias", "t.c alias", "t.c"},
		{"function with implicit alias", "isnull(a,0) total", "isnull(a,0)"},
		{"literal with implicit alias", "1 flag", "1"},
		{"case end with implicit alias", "case when a then b else c end x", "case when a then b else c end"},
		{"string literal with implicit alias", "'hello world' alias", "'hello world'"},
		{"top number", "TOP 10 col", "col"},
		{"top expression percent with ties", "TOP (@n) PERCENT WITH TIES col", "col"},
		{"distinct column", "DISTINCT col", "col"},
		{"distinct implicit alias", "DISTINCT tA.a myAlias", "tA.a"},
		{"operator plus is not alias", "a + b", "a + b"},
		{"operator multiply is not alias", "a * b", "a * b"},
		{"single column unchanged", "col", "col"},
		{"literal plus number unchanged", "dt.Confirmed + 1", "dt.Confirmed + 1"},
		{"case end without alias unchanged", "case when a then b else c end", "case when a then b else c end"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := stripImplicitSelectAlias(tc.in)
			if got != tc.want {
				t.Fatalf("stripImplicitSelectAlias(%q) = %q, want %q", tc.in, got, tc.want)
			}
		})
	}
}

func TestHasStatementEnded_SemicolonInsideStringLiteral_DoesNotEnd(t *testing.T) {
	stmtBuffer := []string{
		"update pCNENP_LoanExt_CollateralInfo",
		"   set CollateralName = substring(ci.CollateralName + ';' + isnull(le.Name, ''), 1, 1954)",
	}
	line := "   set CollateralName = substring(ci.CollateralName + ';' + isnull(le.Name, ''), 1, 1954)"
	if hasStatementEnded(strings.ToLower(line), stmtBuffer) {
		t.Fatalf("hasStatementEnded should not end statement on semicolon inside string literal")
	}
}

// --- fix-cyrillic-macro-names: идентификация макросов с Unicode-именами ---

// TestReplaceMacros_CyrillicMacroIdentification: кириллический define
// парсится полным именем с параметрами; вызов раскрывается с подстановкой
// аргумента; якорь раскрытой строки — строка вызова.
func TestReplaceMacros_CyrillicMacroIdentification(t *testing.T) {
	content := "#define _ЦелоеПолож_(_InpValue_)\\\ncase when _InpValue_ > 0 then convert(int,_InpValue_) else null end\n\nselect _ЦелоеПолож_(X) from t\n"
	result := replaceMacros(content)

	if strings.Contains(result.Content, "#define") {
		t.Fatalf("macro declaration should be removed")
	}
	if !strings.Contains(result.Content, "case when X > 0 then convert(int,X) else null end") {
		t.Fatalf("cyrillic macro should be expanded with argument substituted, got: %s", result.Content)
	}
	if strings.Contains(result.Content, "_ЦелоеПолож_") {
		t.Fatalf("cyrillic macro call should be replaced, got: %s", result.Content)
	}

	if len(result.Macros) != 1 {
		t.Fatalf("expected 1 used macro, got %d", len(result.Macros))
	}
	if result.Macros[0].Name != "_ЦелоеПолож_" {
		t.Fatalf("macro name = %q, want %q", result.Macros[0].Name, "_ЦелоеПолож_")
	}
	if len(result.Macros[0].Params) != 1 || result.Macros[0].Params[0] != "_InpValue_" {
		t.Fatalf("macro params = %#v, want [_InpValue_]", result.Macros[0].Params)
	}

	// Якорь исходной строки: вызов был на строке 4, раскрытие — на её месте
	if mapProcessedLineNumber(result.SourceMap, 2) != 4 {
		t.Fatalf("expanded line 2 should map to original call line 4, got %d", mapProcessedLineNumber(result.SourceMap, 2))
	}
}

// TestReplaceMacros_CyrillicAdjacentUnderscore: '_' внутри кириллического
// идентификатора — не самостоятельный вызов макроса.
func TestReplaceMacros_CyrillicAdjacentUnderscore(t *testing.T) {
	content := "#define _Цело_(_InpValue_)\\\nconvert(int,_InpValue_)\nselect Х_Цело_ from t\n"
	result := replaceMacros(content)

	if !strings.Contains(result.Content, "Х_Цело_") {
		t.Fatalf("identifier Х_Цело_ should be preserved, got: %s", result.Content)
	}
	if strings.Contains(result.Content, "convert(int") {
		t.Fatalf("macro must not expand inside a larger cyrillic identifier, got: %s", result.Content)
	}
}

// TestCollectMacroDefinitions_CyrillicNamesNotTruncated: несколько
// кириллических defines не коллапсируют в макрос '_'.
func TestCollectMacroDefinitions_CyrillicNamesNotTruncated(t *testing.T) {
	defs := "#define _ЦелоеПолож_(_InpValue_)\\\ncase when _InpValue_ > 0 then convert(int,_InpValue_) else null end\n" +
		"#define _ДатаДок_(_InpValue_)\\\nconvert(varchar(10), _InpValue_,23)\n" +
		"#define _ПризнакДК_МЛ_(_InpValue_)\\\ncase when _InpValue_ in (1, 2) then convert(varchar(1),_InpValue_) else null end\n"
	macros := collectMacroDefinitions(strings.Split(defs, "\n"))

	if len(macros) != 3 {
		t.Fatalf("expected 3 macros, got %d", len(macros))
	}
	want := []string{"_ЦелоеПолож_", "_ДатаДок_", "_ПризнакДК_МЛ_"}
	for i, name := range want {
		if macros[i].Name != name {
			t.Fatalf("macro %d name = %q, want %q", i, macros[i].Name, name)
		}
		if len(macros[i].Params) != 1 || macros[i].Params[0] != "_InpValue_" {
			t.Fatalf("macro %q params = %#v, want [_InpValue_]", name, macros[i].Params)
		}
		if macros[i].Name == "_" {
			t.Fatalf("truncated macro name '_' must not appear")
		}
	}
}

// TestReplaceMacros_ASCIIMacroAdjacentCyrillic: ASCII-имя макроса,
// примыкающее слева к кириллической букве, — часть большего идентификатора.
func TestReplaceMacros_ASCIIMacroAdjacentCyrillic(t *testing.T) {
	content := "#define M_X(a) a + 1\nselect ЦелоM_X(1) from t\n"
	result := replaceMacros(content)

	if !strings.Contains(result.Content, "ЦелоM_X(1)") {
		t.Fatalf("ASCII macro name adjacent to cyrillic letter is part of a larger identifier, got: %s", result.Content)
	}
	if strings.Contains(result.Content, "1 + 1") {
		t.Fatalf("macro must not expand inside a larger identifier, got: %s", result.Content)
	}
}

// TestReplaceMacros_DuplicateMacroNamesLastWins: одноимённые декларации
// ведут себя как одна (last-wins), дубликаты не меняют результат.
func TestReplaceMacros_DuplicateMacroNamesLastWins(t *testing.T) {
	dup := "#define DUP select 1\n#define DUP select 2\nDUP\nselect 3"
	single := "#define DUP select 2\nDUP\nselect 3"

	dupResult := replaceMacros(dup)
	singleResult := replaceMacros(single)

	if dupResult.Content != singleResult.Content {
		t.Fatalf("duplicate define must behave as last-wins: %q vs %q", dupResult.Content, singleResult.Content)
	}
}

// TestHasStatementEnded_CursorKeywords_EndStatement: курсорные операторы
// open/fetch/close/deallocate и макро-литералы Diasoft рвут оператор —
// иначе оператор перед курсорным блоком поглощает fetch-список
// (FP-семья bch_cls.sql: tableFullScan/forceOrder2Tbl/ansiInJoin).
func TestHasStatementEnded_CursorKeywords_EndStatement(t *testing.T) {
	lines := []string{
		"fetch instr_class into @classifier, @rubrika",
		"open instr_class",
		"close instr_class",
		"deallocate instr_class",
		"__declare_cursor__(instr_class)",
		"__fetch_next__ instr_class into @classifier, @rubrika",
		"__deallocate_cursor__ instr_class",
		"  fetch instr_class into @classtype,",
		"deallocate cursor instr_class",
	}
	stmtBuffer := []string{"select classtype, classifier", "from #classes", "m_isolat"}
	for _, line := range lines {
		if !hasStatementEnded(strings.ToLower(line), stmtBuffer) {
			t.Fatalf("hasStatementEnded should end statement on cursor keyword line %q", line)
		}
	}
}

// TestHasStatementEnded_CursorKeywordCollisions_DoesNotEnd: не-коллизии —
// статус-токены курсорного цикла, функции openrowset/openquery и строковые
// литералы не являются границей оператора.
func TestHasStatementEnded_CursorKeywordCollisions_DoesNotEnd(t *testing.T) {
	stmtBuffer := []string{"select classtype, classifier", "from #classes", "m_isolat"}
	lines := []string{
		"and @@fetch_status = 0",
		"@@fetch_status = 0",
		"__fetch_status__ = 0",
		"and __fetch_status__ = 0",
		"and @fetch = 5",
		"@close = 0,",
		"from openrowset('sqloledb', 'server=.;uid=sa;pwd=pw') t",
		"from openquery(linked_srv, 'select 1') t",
		"from openxml(@idoc, 'root') t",
		"set @s = 'text fetch open close text'",
	}
	for _, line := range lines {
		if hasStatementEnded(strings.ToLower(line), stmtBuffer) {
			t.Fatalf("hasStatementEnded should not end statement on collision line %q", line)
		}
	}

	// while — существующая граница оператора: статус-токен не добавляет разрыва
	// (результат по строке с токеном совпадает с той же строкой без токена).
	withToken := hasStatementEnded(strings.ToLower("while @@fetch_status = 0"), stmtBuffer)
	withoutToken := hasStatementEnded(strings.ToLower("while 1 = 0"), stmtBuffer)
	if withToken != true || withoutToken != true {
		t.Fatalf("while is a pre-existing statement boundary: withToken=%v, withoutToken=%v, want both true", withToken, withoutToken)
	}
}

// TestHasFromClauseEnded_CursorBlock: FROM закрывается на операторах курсорного
// блока и не закрывается на M_ISOLAT/@-переменных; SQL-клаузы закрываются как
// прежде.
func TestHasFromClauseEnded_CursorBlock(t *testing.T) {
	cases := []struct {
		line string
		want bool
	}{
		{"select x from #classes m_isolat", false},
		{"m_isolat", false},
		{"m_forceorder", false},
		{"@close = 0,", false},
		{"and @@fetch_status = 0", false},
		{"__fetch_status__ = 0", false},
		{"open instr_class", true},
		{"fetch instr_class into @classifier, @rubrika", true},
		{"close instr_class", true},
		{"deallocate instr_class", true},
		{"__declare_cursor__(instr_class)", true},
		{"__fetch_next__ instr_class into @classifier", true},
		{"__deallocate_cursor__ instr_class", true},
		{"while @@fetch_status = 0", true},
		{"where x = 1", true},
		{"group by", true},
		{"order by x", true},
		{"having x = 1", true},
		{"union", true},
		{"select x from t;", true},
	}
	for _, tc := range cases {
		if got := hasFromClauseEnded(tc.line); got != tc.want {
			t.Fatalf("hasFromClauseEnded(%q) = %v, want %v", tc.line, got, tc.want)
		}
	}
}
