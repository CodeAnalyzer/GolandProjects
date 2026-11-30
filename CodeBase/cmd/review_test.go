package cmd

import (
	"testing"

	"github.com/codebase/internal/review"
)

// Тестируется реальная CLI-композиция: splitReviewRulesArg (разбор флага
// --rules) + reviewsvc.BuildOptions (валидация правил и нормализация
// min_severity). Приёмка конкретных rule id остаётся покрытием реестра.
func TestBuildReviewOptions_RulesAccepted(t *testing.T) {
	ruleNames := []string{
		"execNotExistsProc", "datatype", "procDuplicate", "procParamDefValue",
		"procElseCase", "useSelectAll", "truncTbl", "ansiInJoin", "insertRowLock",
		"useEqColumn", "tableFullScan", "tableHintExists", "tableHintIsRight",
		"indexExistsInDB", "indexWrong", "updateOnlyVar", "pTableSpid",
		"forceOrder2Tbl", "saveTran", "useDrop", "mathOperations",
		"existsWithAndInIf", "emptyReturn", "rawTransactionControl",
		"deferredUpdate", "inSubQuery", "varcharSize", "columnInsert",
		"postgreLabelGotoLevel", "dateIntoString", "emptyStringDate",
	}
	for _, name := range ruleNames {
		opts, raw, err := buildReviewOptions(name, 0, 0)
		if err != nil {
			t.Fatalf("buildReviewOptions(%q): %v", name, err)
		}
		if len(opts.Rules) != 1 || string(opts.Rules[0]) != name {
			t.Fatalf("buildReviewOptions(%q) rules = %#v", name, opts.Rules)
		}
		if len(raw) != 1 || raw[0] != name {
			t.Fatalf("buildReviewOptions(%q) raw = %#v", name, raw)
		}
	}
}

func TestBuildReviewOptions_RulesCommaSeparated(t *testing.T) {
	opts, raw, err := buildReviewOptions("execNotExistsProc,datatype", 0, 0)
	if err != nil {
		t.Fatalf("buildReviewOptions: %v", err)
	}
	if len(opts.Rules) != 2 || opts.Rules[0] != review.RuleExecNotExistsProc || opts.Rules[1] != review.RuleDatatype {
		t.Fatalf("unexpected rules: %#v", opts.Rules)
	}
	if len(raw) != 2 || raw[0] != "execNotExistsProc" || raw[1] != "datatype" {
		t.Fatalf("unexpected raw rules: %#v", raw)
	}
}

func TestBuildReviewOptions_UnknownRule(t *testing.T) {
	if _, _, err := buildReviewOptions("unknownRule", 0, 0); err == nil {
		t.Fatal("expected error for unknown rule")
	}
}

func TestBuildReviewOptions_SplitEdgeCases(t *testing.T) {
	if got := splitReviewRulesArg(""); got != nil {
		t.Fatalf("splitReviewRulesArg(\"\") = %#v, want nil", got)
	}
	if got := splitReviewRulesArg("   "); got != nil {
		t.Fatalf("splitReviewRulesArg(spaces) = %#v, want nil", got)
	}
	if got := splitReviewRulesArg(" , , "); got != nil {
		t.Fatalf("splitReviewRulesArg(commas) = %#v, want nil", got)
	}
	got := splitReviewRulesArg(" useSelectAll , truncTbl ")
	if len(got) != 2 || got[0] != "useSelectAll" || got[1] != "truncTbl" {
		t.Fatalf("splitReviewRulesArg = %#v", got)
	}
}

// TestBuildReviewOptions_DsinfoID — флаг --dsinfo прокидывается в Options
// и дальше в reviewsvc/review (разрешение веток чужих продуктов).
func TestBuildReviewOptions_DsinfoID(t *testing.T) {
	opts, _, err := buildReviewOptions("", 0, 777)
	if err != nil {
		t.Fatalf("buildReviewOptions: %v", err)
	}
	if opts.DsinfoID != 777 {
		t.Fatalf("opts.DsinfoID = %d, want 777", opts.DsinfoID)
	}

	opts, _, err = buildReviewOptions("", review.SeverityFineCode, 0)
	if err != nil {
		t.Fatalf("buildReviewOptions (default): %v", err)
	}
	if opts.DsinfoID != 0 {
		t.Fatalf("default opts.DsinfoID = %d, want 0", opts.DsinfoID)
	}
}

func TestSplitReviewRulesArg_QuotedIsNotSpecial(t *testing.T) {
	// Кавычки в --rules не снимаются: это не файл-список.
	got := splitReviewRulesArg(`"a.sql",b`)
	if len(got) != 2 || got[0] != `"a.sql"` {
		t.Fatalf("splitReviewRulesArg = %#v", got)
	}
}

func TestBuildReviewOptions_EmptyRulesMeansAll(t *testing.T) {
	opts, raw, err := buildReviewOptions("", 0, 0)
	if err != nil {
		t.Fatalf("buildReviewOptions: %v", err)
	}
	if opts.Rules != nil {
		t.Fatalf("opts.Rules = %#v, want nil (все правила)", opts.Rules)
	}
	if raw != nil {
		t.Fatalf("raw = %#v, want nil", raw)
	}
}
