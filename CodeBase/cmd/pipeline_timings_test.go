package cmd

import (
	"strings"
	"testing"

	"github.com/codebase/internal/model"
)

// TestFormatPipelineTimingsUpdate — отчёт update: точный текст на
// фиксированном снимке; под-стадии в каноническом порядке с заметкой
// (skipped — у невыполнявшейся), строка Cleanup отсутствует
// (change progress-phase-sectioning).
func TestFormatPipelineTimingsUpdate(t *testing.T) {
	stats := &model.ScanStats{
		PrepMiscMs:    4699,
		DiscoveryMs:   1573,
		PrepPathsMs:   12,
		SafetyNetMs:   90,
		StateLoadMs:   12000,
		WalkSaveMs:    123456,
		SaveMs:        600000,
		ParseMs:       1200000,
		ProcessMs:     200,
		PostProcessMs: 10000,
		FinalizingMs:  38000,
		TotalMs:       190071,
		UnaccountedMs: 41,
		PostSubstageMs: []model.SubstageTiming{
			{ID: "reconcile", Ms: 0, Note: "skipped: not run"},
			{ID: "stale-files", Ms: 5},
			{ID: "fts-backfill", Ms: 100},
			{ID: "include-directives", Ms: 7},
			{ID: "spec-lsa", Ms: 0, Note: "skipped: corpus unchanged"},
			{ID: "desc-lsa", Ms: 120000},
			{ID: "cleanup-branches", Ms: 3},
		},
	}
	want := "\nStage timings:\n" +
		"  Prep misc:        4699 ms (db connect, schema check/migrations, scan run)\n" +
		"  Prep discovery:   1573 ms (git detection + registry + backfill)\n" +
		"  Prep rel-path:    12 ms (rel_path backfill; --files: list canonicalize)\n" +
		"  Prep safety-net:  90 ms\n" +
		"  Prep load state:  12000 ms\n" +
		"  Walk+save files: 123456 ms (wall-clock, только фаза walk)\n" +
		"  Save (Σ workers):  600000 ms\n" +
		"  Parse (Σ workers): 1200000 ms\n" +
		"  Parallel efficiency: 14.6x (Σ / wall-clock)\n" +
		"  Parse+insert:    200 ms (wall-clock, post-walk)\n" +
		"  Post-processing: 10000 ms\n" +
		"    reconcile:                  0 ms (skipped: not run)\n" +
		"    stale-files:                5 ms\n" +
		"    fts-backfill:             100 ms\n" +
		"    include-directives:         7 ms\n" +
		"    spec-lsa:                   0 ms (skipped: corpus unchanged)\n" +
		"    desc-lsa:              120000 ms\n" +
		"    cleanup-branches:           3 ms\n" +
		"  Finalizing:       38000 ms (scan run, ANALYZE, VACUUM 0 ms)\n" +
		"  Total:            190071 ms\n" +
		"  Unaccounted:      41 ms\n" +
		"  Memory (indexing): n/a\n" +
		"  Memory (peak):     n/a\n"

	got := formatPipelineTimings(stats)
	if got != want {
		t.Errorf("formatPipelineTimings(update) =\n%s\nwant:\n%s", got, want)
	}
	if strings.Contains(got, "Cleanup") || strings.Contains(got, "FTS backfill") {
		t.Errorf("report contains removed Cleanup line or outdated Prep misc label:\n%s", got)
	}

	// Колонка значений одна на все строки под-стадий: самое длинное имя
	// набора (include-directives:) не сдвигает её.
	const substageValueCol = len("    ") + 20 + 9
	rows := 0
	for _, line := range strings.Split(got, "\n") {
		if !strings.HasPrefix(line, "    ") {
			continue
		}
		rows++
		if col := strings.Index(line, " ms"); col != substageValueCol {
			t.Errorf("substage value column = %d, want %d: %q", col, substageValueCol, line)
		}
	}
	if rows != len(stats.PostSubstageMs) {
		t.Errorf("substage rows = %d, want %d", rows, len(stats.PostSubstageMs))
	}

	// Баланс: сумма таймингов верхнего уровня + Unaccounted = Total.
	top := stats.PrepMiscMs + stats.DiscoveryMs + stats.PrepPathsMs + stats.SafetyNetMs + stats.StateLoadMs +
		stats.WalkSaveMs + stats.ProcessMs + stats.PostProcessMs + stats.FinalizingMs
	if top+stats.UnaccountedMs != stats.TotalMs {
		t.Errorf("top-level timings %d + unaccounted %d != total %d", top, stats.UnaccountedMs, stats.TotalMs)
	}
}

// TestFormatPipelineTimingsInit — отчёт init: нет нормализации путей и
// загрузки состояния, Parse+insert отсутствует. Строка Stats update «Hash
// unchanged» печатается в RunE и проверяется по логу реального прогона.
func TestFormatPipelineTimingsInit(t *testing.T) {
	stats := &model.ScanStats{
		PrepMiscMs:    100,
		DiscoveryMs:   50,
		WalkSaveMs:    5000,
		SaveMs:        3000,
		ParseMs:       9000,
		PostProcessMs: 400,
		FinalizingMs:  20,
		TotalMs:       5571,
		UnaccountedMs: 1,
	}
	got := formatPipelineTimings(stats)
	for _, absent := range []string{"Prep rel-path", "Prep safety-net", "Prep load state", "Parse+insert", "Cleanup"} {
		if strings.Contains(got, absent) {
			t.Errorf("init report contains %q:\n%s", absent, got)
		}
	}
	for _, want := range []string{
		"  Prep misc:        100 ms (db connect, schema check/migrations, scan run)\n",
		"  Walk+save files: 5000 ms (wall-clock, только фаза walk)\n",
		"  Save (Σ workers):  3000 ms\n",
		"  Parse (Σ workers): 9000 ms\n",
		"  Parallel efficiency: 2.4x (Σ / wall-clock)\n",
		"  Post-processing: 400 ms\n",
		"  Finalizing:       20 ms (scan run, ANALYZE, VACUUM 0 ms)\n",
		"  Total:            5571 ms\n",
		"  Unaccounted:      1 ms\n",
		"  Memory (indexing): n/a\n",
		"  Memory (peak):     n/a\n",
	} {
		if !strings.Contains(got, want) {
			t.Errorf("init report missing %q:\n%s", want, got)
		}
	}
}

// TestFormatPipelineTimingsMemory — строки памяти (change
// indexer-memory-footprint): значения с меткой момента пика
// (фаза/активные под-стадии), метка фазы при пике до пост-обработки, n/a при
// незапущенной пробе; строки — последние в блоке, остальной отчёт не меняется.
func TestFormatPipelineTimingsMemory(t *testing.T) {
	stats := &model.ScanStats{
		WalkSaveMs:        5000,
		PostProcessMs:     400,
		FinalizingMs:      20,
		TotalMs:           5420,
		UnaccountedMs:     0,
		MemIndexingHeapMB: 1102,
		MemIndexingSysMB:  1900,
		MemPeakHeapMB:     1310,
		MemPeakSysMB:      2140,
		MemPeakAt:         "post-processing/fts-backfill, sql-fragments",
	}
	got := formatPipelineTimings(stats)
	want := "  Unaccounted:      0 ms\n" +
		"  Memory (indexing): heap 1102 MB, sys 1900 MB\n" +
		"  Memory (peak):     heap 1310 MB, sys 2140 MB (post-processing/fts-backfill, sql-fragments)\n"
	if !strings.HasSuffix(got, want) {
		t.Errorf("memory lines missing or not at the end of the block:\n%s\nwant suffix:\n%s", got, want)
	}
	if !strings.Contains(got, "  Post-processing: 400 ms\n  Finalizing:") {
		t.Errorf("timing lines changed around memory block:\n%s", got)
	}

	// Пик до пост-обработки — метка стадии прогона.
	stats.MemPeakAt = "indexing"
	got = formatPipelineTimings(stats)
	if wantLine := "  Memory (peak):     heap 1310 MB, sys 2140 MB (indexing)\n"; !strings.Contains(got, wantLine) {
		t.Errorf("peak line with phase label missing:\n%s", got)
	}

	// Проба не запускалась — нули → n/a в обеих строках.
	stats.MemIndexingHeapMB, stats.MemIndexingSysMB = 0, 0
	stats.MemPeakHeapMB, stats.MemPeakSysMB, stats.MemPeakAt = 0, 0, ""
	got = formatPipelineTimings(stats)
	if wantNA := "  Memory (indexing): n/a\n  Memory (peak):     n/a\n"; !strings.HasSuffix(got, wantNA) {
		t.Errorf("n/a memory lines missing:\n%s", got)
	}
	if strings.Contains(got, "(n/a)") {
		t.Errorf("empty label must not be printed in parentheses:\n%s", got)
	}
}
