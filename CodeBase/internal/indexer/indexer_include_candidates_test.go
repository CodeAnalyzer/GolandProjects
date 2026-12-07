package indexer

import (
	"testing"

	"github.com/codebase/internal/model"
	pasparser "github.com/codebase/internal/parser/pas"
)

// TestLatestIncludeTargetID: минимальный уровень кандидата побеждает,
// при равенстве уровня — максимальный id; SQL-кандидаты (все level 0)
// вырождаются в прежнее правило максимального id.
func TestLatestIncludeTargetID(t *testing.T) {
	refs := []*PendingIncludeRef{
		{
			DirectiveID: 1,
			IncludePath: "a.inc",
			// SQL-ветка: все level 0 — max id среди совпадений.
			Candidates: []IncludePathCandidate{
				{Path: "x.h", Level: 0},
				{Path: "Include/x.h", Level: 0},
			},
		},
		{
			DirectiveID: 2,
			IncludePath: "a.inc",
			// PAS-ветка: same-dir (level 0) против Intf (levels 1-2).
			Candidates: []IncludePathCandidate{
				{Path: "dir/Intf/Required/a.inc", Level: 1},
				{Path: "dir/a.inc", Level: 0},
				{Path: "Intf/a.inc", Level: 2},
			},
		},
		{
			DirectiveID: 3,
			IncludePath: "a.inc",
			// Внутриуровневый конфликт одного предка (Intf-корень против
			// Intf/Required) — max id при равном уровне.
			Candidates: []IncludePathCandidate{
				{Path: "dir/Intf/a.inc", Level: 1},
				{Path: "dir/Intf/Required/a.inc", Level: 1},
			},
		},
		{
			DirectiveID: 4,
			IncludePath: "a.inc",
			// Максимум id не переопределяет выбор при разных уровнях:
			// Intf-цель уровня 1 имеет больший id, чем same-dir уровня 0.
			Candidates: []IncludePathCandidate{
				{Path: "dir/a.inc", Level: 0},
				{Path: "dir/Intf/Required/a.inc", Level: 1},
			},
		},
		{
			DirectiveID: 5,
			IncludePath: "a.inc",
			// Ни один кандидат не нашёл совпадения.
			Candidates: []IncludePathCandidate{
				{Path: "other/a.inc", Level: 0},
				{Path: "other/Intf/Required/a.inc", Level: 1},
			},
		},
	}

	pathIDs := map[string]int64{
		"x.h":                     10,
		"Include/x.h":             25,
		"dir/Intf/Required/a.inc": 100,
		"dir/a.inc":               50,
		"Intf/a.inc":              200,
		"dir/Intf/a.inc":          60,
	}

	tests := []struct {
		directiveID int64
		want        int64
	}{
		{directiveID: 1, want: 25},  // SQL: max id из 10, 25
		{directiveID: 2, want: 50},  // PAS: same-dir level 0 (id 50)
		{directiveID: 3, want: 100}, // уровень 1 равный: max id из 60, 100
		{directiveID: 4, want: 50},  // меньший уровень побеждает больший id
		{directiveID: 5, want: 0},   // нет совпадений
	}
	for _, tt := range tests {
		if got := latestIncludeTargetID(refs[tt.directiveID-1], pathIDs); got != tt.want {
			t.Errorf("директива %d: target = %d, want %d", tt.directiveID, got, tt.want)
		}
	}
}

// TestHFallbackEligible: fallback применяется к целям .h и без расширения,
// отсекается для прочих расширений (например .inc).
func TestHFallbackEligible(t *testing.T) {
	tests := []struct {
		includePath string
		want        bool
	}{
		{includePath: "util.h", want: true},
		{includePath: "DIR/COMMON.H", want: true},
		{includePath: `D:\x\util.h`, want: true},
		{includePath: "util", want: true},
		{includePath: "dir/util", want: true},
		{includePath: "util.inc", want: false},
		{includePath: "Required/UTIL.INC", want: false},
		{includePath: "util.cpp", want: false},
		{includePath: "", want: true},
	}
	for _, tt := range tests {
		if got := hFallbackEligible(tt.includePath); got != tt.want {
			t.Errorf("hFallbackEligible(%q) = %v, want %v", tt.includePath, got, tt.want)
		}
	}
}

// TestHasPASEntities: предикат псевдо-юнита учитывает все сущности, которые
// вставляются после создания юнита, включая SQL-таблицы без фрагментов.
func TestHasPASEntities(t *testing.T) {
	tests := []struct {
		name   string
		result *pasparser.ParseResult
		want   bool
	}{
		{name: "пусто", result: &pasparser.ParseResult{}, want: false},
		{name: "только таблицы", result: &pasparser.ParseResult{
			Tables: []*model.SQLTable{{TableName: "tAccount"}},
		}, want: true},
		{name: "классы", result: &pasparser.ParseResult{
			Classes: []*model.PASClass{{ClassName: "TDemo"}},
		}, want: true},
		{name: "методы", result: &pasparser.ParseResult{
			Methods: []*model.PASMethod{{MethodName: "Run"}},
		}, want: true},
		{name: "поля", result: &pasparser.ParseResult{
			Fields: []*model.PASField{{FieldName: "FValue"}},
		}, want: true},
		{name: "фрагменты", result: &pasparser.ParseResult{
			SQLFragments: []*model.SQLFragment{{QueryText: "select 1"}},
		}, want: true},
	}
	for _, tt := range tests {
		if got := hasPASEntities(tt.result); got != tt.want {
			t.Errorf("%s: hasPASEntities = %v, want %v", tt.name, got, tt.want)
		}
	}
}
