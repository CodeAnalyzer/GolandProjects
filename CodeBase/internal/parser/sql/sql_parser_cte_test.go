package sql

import (
	"strings"
	"testing"
)

func parseCTETest(t *testing.T, content string) *ParseResult {
	t.Helper()
	parser := NewParser()
	result, err := parser.ParseContent(content)
	if err != nil {
		t.Fatalf("parse failed: %v", err)
	}
	return result
}

func hasColumnOwner(result *ParseResult, tableName, columnName string) bool {
	for _, col := range result.Columns {
		if col != nil && strings.EqualFold(col.TableName, tableName) && strings.EqualFold(col.ColumnName, columnName) {
			return true
		}
	}
	return false
}

func columnNamesForTable(result *ParseResult, tableName string) map[string]bool {
	found := make(map[string]bool)
	for _, col := range result.Columns {
		if col != nil && strings.EqualFold(col.TableName, tableName) {
			found[strings.ToLower(col.ColumnName)] = true
		}
	}
	return found
}

func TestParseContent_CTEPreambleAndScope(t *testing.T) {
	t.Run("single line ;with", func(t *testing.T) {
		res := parseCTETest(t, `;with c as (select ID from tSrc) select ID from c`)
		if hasTable(res, "c") {
			t.Fatalf("CTE name c must not be a table: %+v", res.Tables)
		}
		if !hasTable(res, "tSrc") {
			t.Fatalf("tSrc must be extracted: %+v", res.Tables)
		}
		if ctxs := tableContextsByName(res, "tSrc"); len(ctxs) == 0 || ctxs[0] != "select" {
			t.Fatalf("tSrc context = %v, want select", ctxs)
		}
	})

	t.Run("multiline name AS next line paren", func(t *testing.T) {
		res := parseCTETest(t, "with c as\n(select ID from tSrc)\nselect ID from c")
		if hasTable(res, "c") {
			t.Fatalf("CTE c leaked into tables: %+v", res.Tables)
		}
		if !hasTable(res, "tSrc") {
			t.Fatalf("tSrc missing: %+v", res.Tables)
		}
	})

	t.Run("multiple CTE TC01", func(t *testing.T) {
		res := parseCTETest(t, `;with Expected as
(
  select DealID, ResourceID
    from pRpt_RTM_Liability2
   where SPID = @CalcSPID
),
DiscriminatingCases as
(
  select e.DealID, e.ResourceID
    from Expected e
)
select ar.ObjectID, e.DealID
  into #F121RTMRestBS
  from pRpt_F121_AccRelation ar
  join DiscriminatingCases e
    on e.DealID = ar.ObjectID
`)
		for _, cte := range []string{"Expected", "DiscriminatingCases"} {
			if hasTable(res, cte) {
				t.Fatalf("CTE %s leaked into tables: %+v", cte, res.Tables)
			}
			if len(columnNamesForTable(res, cte)) > 0 {
				t.Fatalf("CTE %s leaked into columns: %+v", cte, res.Columns)
			}
		}
		for _, real := range []string{"pRpt_RTM_Liability2", "pRpt_F121_AccRelation", "#F121RTMRestBS"} {
			if !hasTable(res, real) {
				t.Fatalf("real table %s missing: %+v", real, res.Tables)
			}
		}
	})

	t.Run("CTE column list quoted and unquoted", func(t *testing.T) {
		content := `with x ([InterfaceFieldID], [ObjectID], [PKey]) as (select 49, [PayInstructID], [ResIntID0] from tPayInstruct where [Type] = 2) select [InterfaceFieldID] from x`
		res := parseCTETest(t, content)
		if hasTable(res, "x") {
			t.Fatalf("CTE x leaked: %+v", res.Tables)
		}
		if !hasTable(res, "tPayInstruct") {
			t.Fatalf("tPayInstruct missing: %+v", res.Tables)
		}
		if len(columnNamesForTable(res, "x")) > 0 {
			t.Fatalf("CTE x columns leaked: %+v", res.Columns)
		}
		res2 := parseCTETest(t, `with x (InterfaceFieldID, ObjectID, PKey) as (select ID from tSrc) select InterfaceFieldID from x`)
		if hasTable(res2, "x") || !hasTable(res2, "tSrc") {
			t.Fatalf("unquoted CTE list failed: %+v", res2.Tables)
		}
	})

	t.Run("recursive and quoted CTE name", func(t *testing.T) {
		res := parseCTETest(t, `with "f" as (select ID from tSrc) select ID from "f"
with recursive r (n) as (select 1 union all select n + 1 from r where n < 5) select n from r`)
		for _, cte := range []string{"f", "r"} {
			if hasTable(res, cte) {
				t.Fatalf("CTE %s leaked: %+v", cte, res.Tables)
			}
		}
		if !hasTable(res, "tSrc") {
			t.Fatalf("tSrc missing: %+v", res.Tables)
		}
	})

	t.Run("WITH hint and WITH TIES not CTE", func(t *testing.T) {
		res := parseCTETest(t, "select top 10 percent with ties Col from tA\nselect ID from tB with (nolock)")
		if !hasTable(res, "tA") || !hasTable(res, "tB") {
			t.Fatalf("tA/tB missing: %+v", res.Tables)
		}
		for _, junk := range []string{"ties", "nolock"} {
			if hasTable(res, junk) {
				t.Fatalf("junk table %s: %+v", junk, res.Tables)
			}
		}
	})

	t.Run("alias overlap real then CTE", func(t *testing.T) {
		res := parseCTETest(t, `select e.C1 from tReal e
;with q as (select e.C2 from tOther e) select e.C1 from q e`)
		if !hasColumnOwner(res, "tReal", "C1") {
			t.Fatalf("tReal.C1 missing: %+v", res.Columns)
		}
		if !hasColumnOwner(res, "tOther", "C2") {
			t.Fatalf("tOther.C2 missing: %+v", res.Columns)
		}
		if hasColumnOwner(res, "tOther", "C1") {
			t.Fatalf("C1 leaked to tOther: %+v", res.Columns)
		}
		if len(columnNamesForTable(res, "q")) > 0 {
			t.Fatalf("q columns leaked: %+v", res.Columns)
		}
	})

	t.Run("scope resets on go and line semicolon", func(t *testing.T) {
		res := parseCTETest(t, `with c as (select ID from tSrc) select ID from c
go
select ID from c`)
		if !hasTable(res, "c") {
			t.Fatalf("c after go must be table: %+v", res.Tables)
		}
		if ctxs := tableContextsByName(res, "c"); len(ctxs) == 0 || ctxs[0] != "select" {
			t.Fatalf("c context after go = %v, want select", ctxs)
		}
		res2 := parseCTETest(t, `with c as (select ID from tSrc) select ID from c;
select ID from c`)
		if !hasTable(res2, "c") {
			t.Fatalf("c after line ; must be table: %+v", res2.Tables)
		}
	})

	t.Run("fragment preserves CTE preamble", func(t *testing.T) {
		res := parseCTETest(t, `;with Expected as
(
  select ID from tSrc
)
select ID into #T from Expected
`)
		if len(res.Fragments) == 0 {
			t.Fatal("no fragments")
		}
		frag := res.Fragments[0]
		if !strings.HasPrefix(strings.TrimSpace(strings.ToLower(frag.QueryText)), ";with") {
			t.Fatalf("fragment QueryText does not start with ;with: %q", frag.QueryText)
		}
		if !strings.Contains(strings.ToLower(frag.QueryText), "with") {
			t.Fatalf("fragment QueryText lost preamble: %q", frag.QueryText)
		}
		if frag.LineNumber != 1 {
			t.Fatalf("fragment LineNumber = %d, want 1", frag.LineNumber)
		}
		if frag.LineEnd <= 0 {
			t.Fatalf("fragment LineEnd = %d", frag.LineEnd)
		}
	})
}

func TestParseContent_CTEMainDML(t *testing.T) {
	t.Run("update", func(t *testing.T) {
		res := parseCTETest(t, `with c as (select ID from tSource) update tTarget set Col = 1 from tTarget t join c on c.ID = t.ID`)
		if !hasTable(res, "tSource") || !hasTable(res, "tTarget") {
			t.Fatalf("tables missing: %+v", res.Tables)
		}
		if hasTable(res, "c") {
			t.Fatalf("CTE c leaked: %+v", res.Tables)
		}
		if ctxs := tableContextsByName(res, "tTarget"); len(ctxs) == 0 || !containsString(ctxs, "update") {
			t.Fatalf("tTarget context = %v, want update", ctxs)
		}
		if !hasColumnOwner(res, "tTarget", "Col") {
			t.Fatalf("tTarget.Col missing: %+v", res.Columns)
		}
		if len(columnNamesForTable(res, "c")) > 0 {
			t.Fatalf("CTE c columns leaked: %+v", res.Columns)
		}
	})

	t.Run("delete", func(t *testing.T) {
		res := parseCTETest(t, `with c as (select ID from tSource) delete from tTarget where ID in (select ID from c)`)
		if !hasTable(res, "tTarget") || !hasTable(res, "tSource") {
			t.Fatalf("tables missing: %+v", res.Tables)
		}
		if ctxs := tableContextsByName(res, "tTarget"); len(ctxs) == 0 || !containsString(ctxs, "delete") {
			t.Fatalf("tTarget context = %v, want delete", ctxs)
		}
		if hasTable(res, "c") {
			t.Fatalf("CTE c leaked: %+v", res.Tables)
		}
	})

	t.Run("insert select", func(t *testing.T) {
		res := parseCTETest(t, `with c as (select ID from tSource) insert into #t (ID) select ID from c`)
		if !hasTable(res, "#t") || !hasTable(res, "tSource") {
			t.Fatalf("tables missing: %+v", res.Tables)
		}
		if ctxs := tableContextsByName(res, "#t"); len(ctxs) == 0 || !containsString(ctxs, "insert") {
			t.Fatalf("#t context = %v, want insert", ctxs)
		}
		if !hasColumnOwner(res, "#t", "ID") {
			t.Fatalf("#t.ID missing: %+v", res.Columns)
		}
		if hasTable(res, "c") {
			t.Fatalf("CTE c leaked: %+v", res.Tables)
		}
	})

	t.Run("select into", func(t *testing.T) {
		res := parseCTETest(t, `with c as (select ID from tSource) select ID into #tmp from c`)
		if !hasTable(res, "#tmp") || !hasTable(res, "tSource") {
			t.Fatalf("tables missing: %+v", res.Tables)
		}
		if hasTable(res, "c") {
			t.Fatalf("CTE c leaked: %+v", res.Tables)
		}
	})

	t.Run("CTE in INSERT SELECT real-like with quoted tables", func(t *testing.T) {
		content := `with x ([InterfaceFieldID], [ObjectID], [PKey]) as (
  select 49, [PayInstructID], [ResIntID0]
    from [tPayInstruct]
) insert into #key with (tablockx)
         (InterfaceFieldID, ObjectID, PKey)
  select InterfaceFieldID, ObjectID, PKey
    from x
   where not exists (
          select 1
            from [dbo].[tKey] k M_NOLOCK
           where k.[ObjectID] = x.[ObjectID]
         )`
		res := parseCTETest(t, content)
		for _, want := range []string{"tPayInstruct", "tKey", "#key"} {
			if !hasTable(res, want) {
				t.Fatalf("table %s missing: %+v", want, res.Tables)
			}
		}
		if hasTable(res, "x") || hasTable(res, "dbo") {
			t.Fatalf("junk tables x/dbo: %+v", res.Tables)
		}
		for _, col := range []string{"InterfaceFieldID", "ObjectID", "PKey"} {
			if !hasColumnOwner(res, "#key", col) {
				t.Fatalf("#key.%s missing: %+v", col, res.Columns)
			}
		}
		if hasColumnOwner(res, "#key", "tablockx") {
			t.Fatalf("junk column tablockx: %+v", res.Columns)
		}
		if !hasColumnOwner(res, "tKey", "ObjectID") {
			t.Fatalf("tKey.ObjectID missing: %+v", res.Columns)
		}
	})
}

func TestParseContent_CTEQuotedIdentifiersAndGuards(t *testing.T) {
	t.Run("quoted table and schema", func(t *testing.T) {
		res := parseCTETest(t, `select k.[ObjectID], k.[Name] from [dbo].[tKey] k where k.[ObjectID] = 1`)
		if !hasTable(res, "tKey") {
			t.Fatalf("tKey missing: %+v", res.Tables)
		}
		if hasTable(res, "dbo") {
			t.Fatalf("dbo leaked: %+v", res.Tables)
		}
		if !hasColumnOwner(res, "tKey", "ObjectID") || !hasColumnOwner(res, "tKey", "Name") {
			t.Fatalf("tKey columns missing: %+v", res.Columns)
		}
	})

	t.Run("quoted JOIN INSERT UPDATE DELETE", func(t *testing.T) {
		res := parseCTETest(t, `select 1 from tBase t join [dbo].[tPayInstruct] [pi] on [pi].[ID] = [t].[PayInstructID]`)
		if !hasTable(res, "tPayInstruct") || hasTable(res, "dbo") {
			t.Fatalf("join quoted failed: %+v", res.Tables)
		}
		res2 := parseCTETest(t, `insert into [dbo].[tTarget] ([Col]) values (1)`)
		if !hasTable(res2, "tTarget") || !hasColumnOwner(res2, "tTarget", "Col") || hasTable(res2, "dbo") {
			t.Fatalf("insert quoted failed: tables=%+v cols=%+v", res2.Tables, res2.Columns)
		}
		res3 := parseCTETest(t, `update [dbo].[tTarget] set [Col] = 1, [Other] = 2`)
		if !hasTable(res3, "tTarget") || !hasColumnOwner(res3, "tTarget", "Col") || !hasColumnOwner(res3, "tTarget", "Other") {
			t.Fatalf("update quoted failed: tables=%+v cols=%+v", res3.Tables, res3.Columns)
		}
		res4 := parseCTETest(t, `delete from [dbo].[tTarget] where [ID] = 1`)
		if !hasTable(res4, "tTarget") || hasTable(res4, "dbo") {
			t.Fatalf("delete quoted failed: %+v", res4.Tables)
		}
	})

	t.Run("quoted identifiers in literals and comments ignored", func(t *testing.T) {
		cases := []string{
			"select ID from tReal -- from tFake",
			"select 'from tString' as TextValue from tReal",
			"select ID from tReal /* from tBlock */",
			"select ID from tReal -- from [tFake]",
			"select 'from [tString]' as TextValue from [tReal]",
			"exec('select * from tDynamic')\nselect ID from tReal",
			"-- from [tFake]\nselect 'from [tString]' as TextValue from [tReal]",
		}
		for _, content := range cases {
			res := parseCTETest(t, content)
			if !hasTable(res, "tReal") {
				t.Fatalf("tReal missing for %q: %+v", content, res.Tables)
			}
			for _, junk := range []string{"tFake", "tString", "tBlock", "tDynamic"} {
				if hasTable(res, junk) {
					t.Fatalf("junk %s for %q: %+v", junk, content, res.Tables)
				}
			}
		}
	})

	t.Run("quoted keyword identifiers", func(t *testing.T) {
		res := parseCTETest(t, `select [Order].[ID] from [Order] join [Select] on [Select].[ID] = [Order].[ID]`)
		if !hasTable(res, "Order") || !hasTable(res, "Select") {
			t.Fatalf("quoted keyword tables missing: %+v", res.Tables)
		}
	})

	t.Run("temp bracket dot escaped and pg quotes", func(t *testing.T) {
		res := parseCTETest(t, "select ID from [#T]\nselect ID from [Order.Details]\nselect ID from [t]]X]\nselect ID from \"tPg\" where \"tPg\".\"ID\" = 1")
		if !hasTable(res, "#T") {
			t.Fatalf("#T missing: %+v", res.Tables)
		}
		for _, tbl := range res.Tables {
			if tbl.TableName == "#T" && !tbl.IsTemporary {
				t.Fatalf("#T must be temporary: %+v", tbl)
			}
		}
		if !hasTable(res, "Order.Details") || !hasTable(res, "t]X") || !hasTable(res, "tPg") {
			t.Fatalf("quoted forms missing: %+v", res.Tables)
		}
		if hasColumnOwner(res, "Order", "Details") {
			t.Fatalf("bracket dot leaked as column pair: %+v", res.Columns)
		}
	})

	t.Run("quoted system schema excluded", func(t *testing.T) {
		res := parseCTETest(t, `select object_id from [sys].[objects]
select table_name from [information_schema].[tables]`)
		if len(res.Tables) != 0 {
			t.Fatalf("system tables extracted: %+v", res.Tables)
		}
		for _, col := range res.Columns {
			if strings.EqualFold(col.TableName, "sys") || strings.EqualFold(col.TableName, "information_schema") {
				t.Fatalf("system column owner leaked: %+v", col)
			}
		}
	})

	t.Run("DDL and select into quoted normalization", func(t *testing.T) {
		res := parseCTETest(t, `create table [dbo].[tX] ([Col] int, [Val] numeric(10, 2))
select [Col] into [tSrcOut] from [dbo].[tSrc]
create index [IX_tX] on [dbo].[tX] ([Col])`)
		if !hasTable(res, "tX") || !hasTable(res, "tSrcOut") || !hasTable(res, "tSrc") {
			t.Fatalf("DDL/select into tables missing: %+v", res.Tables)
		}
		defs := map[string]bool{}
		for _, d := range res.ColumnDefinitions {
			if strings.EqualFold(d.TableName, "tX") {
				defs[strings.ToLower(d.ColumnName)] = true
			}
			if strings.EqualFold(d.TableName, "tSrcOut") && strings.EqualFold(d.ColumnName, "Col") && d.DefinitionKind == "select_into" {
				defs["select_into_col"] = true
			}
		}
		if !defs["col"] || !defs["val"] || !defs["select_into_col"] {
			t.Fatalf("column definitions missing: %+v", res.ColumnDefinitions)
		}
		if len(res.IndexDefinitions) == 0 || !strings.EqualFold(res.IndexDefinitions[0].TableName, "tX") {
			t.Fatalf("index definition failed: %+v", res.IndexDefinitions)
		}
	})
}

func TestParseContent_InsertColumnsWithHints(t *testing.T) {
	t.Run("hint values no columns", func(t *testing.T) {
		res := parseCTETest(t, `insert into tTable with (rowlock) values (1, 2)`)
		if !hasTable(res, "tTable") {
			t.Fatalf("tTable missing: %+v", res.Tables)
		}
		if cols := columnNamesForTable(res, "tTable"); len(cols) != 0 {
			t.Fatalf("tTable must have no columns: %+v", res.Columns)
		}
	})

	t.Run("hint columns values", func(t *testing.T) {
		res := parseCTETest(t, `insert into tTable with (rowlock) (ColA, ColB) values (1, 2)`)
		cols := columnNamesForTable(res, "tTable")
		if !cols["cola"] || !cols["colb"] || len(cols) != 2 {
			t.Fatalf("tTable columns = %v, want ColA/ColB: %+v", cols, res.Columns)
		}
	})

	t.Run("no hint columns values", func(t *testing.T) {
		res := parseCTETest(t, `insert into tTable (ColA, ColB) values (1, 2)`)
		cols := columnNamesForTable(res, "tTable")
		if !cols["cola"] || !cols["colb"] || len(cols) != 2 {
			t.Fatalf("tTable columns = %v, want ColA/ColB: %+v", cols, res.Columns)
		}
	})

	t.Run("hint next line columns", func(t *testing.T) {
		res := parseCTETest(t, "insert into #key with (tablockx)\n       (InterfaceFieldID, ObjectID, PKey)\nselect 1, 2, 3")
		cols := columnNamesForTable(res, "#key")
		for _, want := range []string{"interfacefieldid", "objectid", "pkey"} {
			if !cols[want] {
				t.Fatalf("#key column %s missing: %+v", want, res.Columns)
			}
		}
		if cols["tablockx"] {
			t.Fatalf("tablockx leaked: %+v", res.Columns)
		}
	})

	t.Run("macro hint multiline and no hint multiline", func(t *testing.T) {
		res := parseCTETest(t, "insert into tKey M_WITH_ROWLOCK\n       (Col1, Col2)\nselect 1, 2")
		cols := columnNamesForTable(res, "tKey")
		if !cols["col1"] || !cols["col2"] {
			t.Fatalf("tKey macro-hint columns missing: %+v", res.Columns)
		}
		res2 := parseCTETest(t, "insert into tTarget\n       (Col1, Col2)\nselect 1, 2")
		if !hasColumnOwner(res2, "tTarget", "Col1") || !hasColumnOwner(res2, "tTarget", "Col2") {
			t.Fatalf("multiline insert columns missing: %+v", res2.Columns)
		}
	})
}

func TestParseContent_MultilineParamMacroDefine(t *testing.T) {
	content := `#define M_CHECK_NEXTID_FROM_TSOURCE(mTable, mIndex, mKey)\
  select @ID = @MaxID + 1             \
  select @MaxID = null                \
  set rowcount M_TABLE_BATCH_COUNT    \
  select @MaxID = mKey                \
   from mTable M_NOLOCK_INDEX(mIndex) \
  where mKey >= @ID                   \
  order by mKey                       \
  M_ISOLAT                            \
  M_KEEPPLAN                          \
  set rowcount 0                      \
  if @MaxID is null break
#define M_Y(a) \
  select a
select ID from tAfter
`
	res := parseCTETest(t, content)
	found := false
	for _, d := range res.Defines {
		if d.DefineName == "M_CHECK_NEXTID_FROM_TSOURCE" {
			found = true
			if d.DefineValue != "" {
				t.Fatalf("define value = %q, want empty", d.DefineValue)
			}
		}
		if d.DefineName == "M_Y" && d.DefineValue != "" {
			t.Fatalf("M_Y value = %q, want empty", d.DefineValue)
		}
	}
	if !found {
		t.Fatalf("M_CHECK_NEXTID_FROM_TSOURCE not found: %+v", res.Defines)
	}
	if hasTable(res, "mTable") {
		t.Fatalf("mTable from macro body leaked: %+v", res.Tables)
	}
	if !hasTable(res, "tAfter") {
		t.Fatalf("tAfter missing: %+v", res.Tables)
	}
	for _, frag := range res.Fragments {
		if strings.Contains(strings.ToLower(frag.QueryText), "set rowcount") {
			t.Fatalf("macro body fragment leaked: %+v", frag)
		}
	}
}

// Вложенный CTE в подзапросе и внутристрочный `;` — известные ограничения
// (Non-Goal change add-sql-cte-support): отдельный вложенный scope не ведётся,
// а граница оператора привязана к строке/go/; на глубине 0. Тест фиксирует,
// что базовые таблицы при этом не теряются.
func TestParseContent_CTELimitationsDocumented(t *testing.T) {
	res := parseCTETest(t, `select * from tOuter o where exists (with c as (select ID from tInner) select ID from c)`)
	if !hasTable(res, "tOuter") || !hasTable(res, "tInner") {
		t.Fatalf("nested CTE base tables missing: %+v", res.Tables)
	}
	res2 := parseCTETest(t, `with c as (select ID from tSrc) select ID from c; select ID from tAfter`)
	if !hasTable(res2, "tSrc") || !hasTable(res2, "tAfter") {
		t.Fatalf("inline semicolon statements missing: %+v", res2.Tables)
	}
}

func containsString(list []string, target string) bool {
	for _, s := range list {
		if s == target {
			return true
		}
	}
	return false
}
