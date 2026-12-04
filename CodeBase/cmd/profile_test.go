package cmd

import (
	"strings"
	"testing"

	"github.com/codebase/internal/config"
	"github.com/codebase/internal/indexer"
)

func TestFormatProfileSummary_ContainsAggregatesAndTop(t *testing.T) {
	s := &indexer.ProfileSummary{
		Count:  42,
		Failed: 2,
		ByLang: map[string]int{"SQL": 30, "PAS": 12},
		Metrics: [6]indexer.MetricAgg{
			{Min: 1, Median: 2.5, Max: 9, Total: 100},
			{Min: 0, Median: 1, Max: 5, Total: 50},
			{Min: 0, Median: 0.5, Max: 3, Total: 20},
			{Min: 0, Median: 0.2, Max: 1, Total: 8},
			{Min: 0, Median: 0.1, Max: 0.9, Total: 4},
			{Min: 0, Median: 1.2, Max: 4, Total: 18},
		},
		Top: []indexer.ProfileRecord{{
			Path:     `C:\repo\heavy.sql`,
			Language: "SQL",
			ParseMs:  9,
			CopyMs:   5,
			QueryMs:  3,
			ExecMs:   1,
			CommitMs: 0.9,
			CPUMs:    4,
		}},
	}

	out := formatProfileSummary(s)
	for _, want := range []string{
		"Per-file profile (42 files, 2 failed)",
		"parse",
		"copy",
		"query",
		"exec",
		"commit",
		"cpu",
		"files by language: PAS=12, SQL=30",
		"top 1 by parse_ms",
		`C:\repo\heavy.sql`,
		"legend: cpu = parse",
	} {
		if !strings.Contains(out, want) {
			t.Errorf("summary missing %q:\n%s", want, out)
		}
	}
}

func TestFormatProfileSummary_NoTopNoLang(t *testing.T) {
	s := &indexer.ProfileSummary{Count: 1}
	out := formatProfileSummary(s)
	if !strings.Contains(out, "Per-file profile (1 files, 0 failed)") {
		t.Errorf("unexpected summary:\n%s", out)
	}
	if strings.Contains(out, "top") {
		t.Errorf("top section must be absent for empty top:\n%s", out)
	}
}

func TestOverrideProfileOut(t *testing.T) {
	enabled := func() *config.Config {
		return &config.Config{Logging: config.LoggingConfig{PerFileProfileEnabled: true, PerFileProfileOut: "from-config.ndjson"}}
	}
	disabled := func() *config.Config {
		return &config.Config{Logging: config.LoggingConfig{PerFileProfileEnabled: false, PerFileProfileOut: "from-config.ndjson"}}
	}

	t.Run("flag overrides config when enabled", func(t *testing.T) {
		cfg := enabled()
		if !overrideProfileOut(cfg, "flag.ndjson") {
			t.Fatal("overrideProfileOut = false, want true")
		}
		if cfg.Logging.PerFileProfileOut != "flag.ndjson" {
			t.Fatalf("PerFileProfileOut = %q, want flag path", cfg.Logging.PerFileProfileOut)
		}
	})

	t.Run("flag ignored when disabled", func(t *testing.T) {
		cfg := disabled()
		if overrideProfileOut(cfg, "flag.ndjson") {
			t.Fatal("overrideProfileOut = true, want false")
		}
		if cfg.Logging.PerFileProfileOut != "from-config.ndjson" {
			t.Fatalf("PerFileProfileOut = %q, want unchanged", cfg.Logging.PerFileProfileOut)
		}
	})

	t.Run("no flag keeps config", func(t *testing.T) {
		cfg := enabled()
		if !overrideProfileOut(cfg, "") {
			t.Fatal("overrideProfileOut = false, want true")
		}
		if cfg.Logging.PerFileProfileOut != "from-config.ndjson" {
			t.Fatalf("PerFileProfileOut = %q, want config path", cfg.Logging.PerFileProfileOut)
		}
	})

	t.Run("disabled default", func(t *testing.T) {
		cfg := &config.Config{}
		if overrideProfileOut(cfg, "") {
			t.Fatal("default PerFileProfileEnabled must be false")
		}
	})
}

func TestProfileOutFlagsRegistered(t *testing.T) {
	for _, flag := range []string{"profile-out"} {
		if initCmd.Flags().Lookup(flag) == nil {
			t.Errorf("init: flag --%s not registered", flag)
		}
		if updateCmd.Flags().Lookup(flag) == nil {
			t.Errorf("update: flag --%s not registered", flag)
		}
	}
}
