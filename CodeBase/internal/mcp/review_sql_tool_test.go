package mcp

import (
	"strings"
	"testing"

	"github.com/codebase/internal/review"
)

// TestReviewTools_MinSeveritySchemaDescription — описание min_severity в схемах
// обоих review-инструментов явно фиксирует семантику верхнего порога severity,
// а не вводящее в заблуждение «Minimum severity».
func TestReviewTools_MinSeveritySchemaDescription(t *testing.T) {
	for _, name := range []string{"codebase_review_sql", "codebase_review_sql_batch"} {
		rt, ok := toolRegistry[name]
		if !ok {
			t.Fatalf("инструмент %q не зарегистрирован", name)
		}
		props, _ := rt.Definition.InputSchema["properties"].(map[string]interface{})
		prop, _ := props["min_severity"].(map[string]interface{})
		desc, _ := prop["description"].(string)
		for _, keyword := range []string{"Top severity threshold", "severity <=", "<=0 or omitted = 3", "deploy stoppers"} {
			if !strings.Contains(desc, keyword) {
				t.Errorf("%s: описание min_severity не содержит %q: %s", name, keyword, desc)
			}
		}
		if strings.Contains(desc, "Minimum severity") {
			t.Errorf("%s: описание min_severity содержит вводящее в заблуждение %q: %s", name, "Minimum severity", desc)
		}
	}
}

// TestBuildReviewSQLOptions_Normalization — нормализация опций одиночного
// codebase_review_sql через общий reviewsvc.BuildOptions: omitted/0/-1 → 3,
// положительные значения сохраняются, неизвестное правило — ошибка.
func TestBuildReviewSQLOptions_Normalization(t *testing.T) {
	cases := []struct {
		name       string
		args       map[string]interface{}
		wantMin    int
		wantRules  []review.RuleID
		wantDsinfo int64
		wantErr    bool
	}{
		{name: "omitted", args: map[string]interface{}{}, wantMin: 3},
		{name: "zero", args: map[string]interface{}{"min_severity": float64(0)}, wantMin: 3},
		{name: "negative", args: map[string]interface{}{"min_severity": float64(-1)}, wantMin: 3},
		{name: "one", args: map[string]interface{}{"min_severity": float64(1)}, wantMin: 1},
		{name: "two", args: map[string]interface{}{"min_severity": float64(2)}, wantMin: 2},
		{
			name:       "rules and dsinfo",
			args:       map[string]interface{}{"rules": []interface{}{"useSelectAll"}, "min_severity": float64(1), "dsinfo_id": float64(7)},
			wantMin:    1,
			wantRules:  []review.RuleID{review.RuleUseSelectAll},
			wantDsinfo: 7,
		},
		{name: "unknown rule", args: map[string]interface{}{"rules": []interface{}{"unknownRule"}}, wantErr: true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			opts, err := buildReviewSQLOptions(tc.args)
			if tc.wantErr {
				if err == nil {
					t.Fatal("ожидалась ошибка")
				}
				return
			}
			if err != nil {
				t.Fatalf("buildReviewSQLOptions: %v", err)
			}
			if opts.MinSeverity != tc.wantMin {
				t.Errorf("MinSeverity = %d, want %d", opts.MinSeverity, tc.wantMin)
			}
			if opts.DsinfoID != tc.wantDsinfo {
				t.Errorf("DsinfoID = %d, want %d", opts.DsinfoID, tc.wantDsinfo)
			}
			if len(opts.Rules) != len(tc.wantRules) {
				t.Fatalf("Rules = %#v, want %#v", opts.Rules, tc.wantRules)
			}
			for i := range tc.wantRules {
				if opts.Rules[i] != tc.wantRules[i] {
					t.Errorf("Rules[%d] = %q, want %q", i, opts.Rules[i], tc.wantRules[i])
				}
			}
		})
	}
}
