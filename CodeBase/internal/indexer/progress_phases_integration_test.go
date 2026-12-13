//go:build integration

package indexer

import (
	"context"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/codebase/internal/config"
	"github.com/codebase/internal/model"
)

// postStageIDs — ожидаемый канонический набор под-стадий по режиму прогона
// (независим от реализации: список сверен со спекой «Агрегатор под-стадий
// пост-обработки», change progress-phase-sectioning).
func postStageIDs(isUpdate bool) []string {
	common := []string{
		"fts-backfill", "include-directives", "pas-references", "sql-calls",
		"callback-events", "retcodes", "sql-fragments", "spec-mentions",
		"spec-deps", "spec-profiles", "spec-lsa", "desc-lsa", "cleanup-branches",
	}
	if !isUpdate {
		return common
	}
	return append([]string{"reconcile", "stale-files"}, common...)
}

// substageTimingOf возвращает тайминг под-стадии из отчётного списка.
func substageTimingOf(t *testing.T, timings []model.SubstageTiming, id string) model.SubstageTiming {
	t.Helper()
	for _, timing := range timings {
		if string(timing.ID) == id {
			return timing
		}
	}
	t.Fatalf("substage %q missing in report: %+v", id, timings)
	return model.SubstageTiming{}
}

// expectPostSubstages — фаза пост-обработки штатно завершена: k=N, набор
// завершённых под-стадий равен каноническому, ни одна не помечена skipped.
func expectPostSubstages(t *testing.T, stats *model.ScanStats, isUpdate bool) {
	t.Helper()
	want := postStageIDs(isUpdate)
	if stats.PostTotal != len(want) {
		t.Fatalf("PostTotal = %d, want %d", stats.PostTotal, len(want))
	}
	if stats.PostDone != stats.PostTotal {
		t.Fatalf("PostDone = %d, want %d", stats.PostDone, stats.PostTotal)
	}
	if len(stats.PostSubstageMs) != len(want) {
		t.Fatalf("report lists %d substages, want %d: %+v", len(stats.PostSubstageMs), len(want), stats.PostSubstageMs)
	}
	for i, timing := range stats.PostSubstageMs {
		if string(timing.ID) != want[i] {
			t.Fatalf("substage #%d = %q, want %q (canonical order)", i, timing.ID, want[i])
		}
		if timing.Ms < 0 {
			t.Fatalf("substage %q timing negative: %d", timing.ID, timing.Ms)
		}
		if timing.Note == skippedNote {
			t.Fatalf("substage %q not run in completed phase", timing.ID)
		}
	}
}

// expectTimingsBalance — сумма таймингов верхнего уровня + Unaccounted =
// Total (дизайн D6), Unaccounted неотрицателен, Total не меньше
// Post-processing; завершённый прогон возвращается с фазой finalizing.
func expectTimingsBalance(t *testing.T, stats *model.ScanStats) {
	t.Helper()
	if stats.Phase != model.RunPhaseFinalizing {
		t.Fatalf("Phase = %q, want %q (run is finalized)", stats.Phase, model.RunPhaseFinalizing)
	}
	if stats.UnaccountedMs < 0 {
		t.Fatalf("Unaccounted = %d, want >= 0", stats.UnaccountedMs)
	}
	if stats.TotalMs < stats.PostProcessMs {
		t.Fatalf("Total = %d < Post-processing = %d", stats.TotalMs, stats.PostProcessMs)
	}
	top := stats.PrepMiscMs + stats.DiscoveryMs + stats.PrepPathsMs + stats.SafetyNetMs + stats.StateLoadMs +
		stats.WalkSaveMs + stats.ProcessMs + stats.PostProcessMs + stats.FinalizingMs
	if top+stats.UnaccountedMs != stats.TotalMs {
		t.Fatalf("top-level %d + unaccounted %d != total %d", top, stats.UnaccountedMs, stats.TotalMs)
	}
	if stats.FinalizingMs <= 0 {
		t.Fatalf("Finalizing = %d, want > 0 (scan run + ANALYZE)", stats.FinalizingMs)
	}
}

// preserveSpecLSASidecars — полная пересборка удаляет spec-LSA sidecar'ы
// (removeLSASidecars): сохраняем и возвращаем файлы, отслеживаемые в git.
func preserveSpecLSASidecars(t *testing.T) {
	t.Helper()
	for _, path := range []string{config.SpecLSAModelPath(), config.SpecLSAStatePath(), config.SpecLSAEmbeddingsPath()} {
		data, err := os.ReadFile(path)
		if err != nil {
			if !os.IsNotExist(err) {
				t.Fatalf("read sidecar %s: %v", path, err)
			}
			t.Cleanup(func() { _ = os.Remove(path) })
			continue
		}
		t.Cleanup(func() {
			if err := os.WriteFile(path, data, 0o644); err != nil {
				t.Errorf("restore sidecar %s: %v", path, err)
			}
		})
	}
}

// TestInitPipelinePostSubstages — init на тестовом корпусе: N=13, k=13,
// набор завершённых под-стадий совпадает с каноническим, тайминги
// под-стадий и финализации неотрицательны, баланс Total/Unaccounted.
func TestInitPipelinePostSubstages(t *testing.T) {
	idx, root := newTestIndexer(t)
	stats, err := idx.InitCtx(context.Background(), root, 1)
	if err != nil {
		t.Fatalf("InitCtx: %v", err)
	}
	if stats.Errors != 0 {
		t.Fatalf("Init errors = %d", stats.Errors)
	}
	expectPostSubstages(t, stats, false)
	expectTimingsBalance(t, stats)
	if stats.PrepPathsMs != 0 || stats.ProcessMs != 0 {
		t.Fatalf("init PrepPaths/Process = %d/%d, want 0/0", stats.PrepPathsMs, stats.ProcessMs)
	}
}

// TestRebuildPipelinePostSubstages — полная пересборка (update
// --modified=false) идёт тем же init-пайплайном: N=13, k=13, баланс
// таймингов.
func TestRebuildPipelinePostSubstages(t *testing.T) {
	preserveSpecLSASidecars(t)
	idx, root := newTestIndexer(t)
	ctx := context.Background()
	if _, err := idx.InitCtx(ctx, root, 1); err != nil {
		t.Fatalf("InitCtx: %v", err)
	}
	stats, err := idx.UpdateScopedStartedAt(ctx, root, FullWalkScope(), false, 1, time.Now())
	if err != nil {
		t.Fatalf("full rebuild: %v", err)
	}
	if stats.Errors != 0 {
		t.Fatalf("rebuild errors = %d", stats.Errors)
	}
	if stats.FilesScanned == 0 || stats.HashUnchangedFiles != 0 {
		t.Fatalf("rebuild scanned/hash-unchanged = %d/%d, want >0/0", stats.FilesScanned, stats.HashUnchangedFiles)
	}
	expectPostSubstages(t, stats, false)
	expectTimingsBalance(t, stats)
}

// TestUpdateNoopPostSubstages — no-op update: N=15 (reconcile и stale-files
// входят в набор), k=15, тайминги reconcile/stale-files неотрицательны,
// баланс Total/Unaccounted, нормализация путей измерена отдельным таймингом.
func TestUpdateNoopPostSubstages(t *testing.T) {
	idx, root := newTestIndexer(t)
	ctx := context.Background()
	initStats, err := idx.InitCtx(ctx, root, 1)
	if err != nil {
		t.Fatalf("InitCtx: %v", err)
	}
	stats, err := idx.UpdateCtx(ctx, root, true, 1)
	if err != nil {
		t.Fatalf("UpdateCtx: %v", err)
	}
	if stats.Errors != 0 {
		t.Fatalf("update errors = %d", stats.Errors)
	}
	expectPostSubstages(t, stats, true)
	expectTimingsBalance(t, stats)
	for _, id := range []string{"reconcile", "stale-files"} {
		if got := substageTimingOf(t, stats.PostSubstageMs, id).Ms; got < 0 {
			t.Fatalf("%s timing = %d, want >= 0", id, got)
		}
	}
	if stats.FilesScanned != initStats.FilesScanned || stats.FilesIndexed != 0 {
		t.Fatalf("no-op update scanned/indexed = %d/%d, want %d/0", stats.FilesScanned, stats.FilesIndexed, initStats.FilesScanned)
	}
	if stats.PreFilteredFiles != initStats.FilesScanned || stats.HashUnchangedFiles != 0 {
		t.Fatalf("no-op pre-filtered/hash-unchanged = %d/%d, want %d/0", stats.PreFilteredFiles, stats.HashUnchangedFiles, initStats.FilesScanned)
	}
	if unchanged := stats.PreFilteredFiles + stats.HashUnchangedFiles; unchanged != stats.FilesScanned {
		t.Fatalf("unchanged = %d, want %d", unchanged, stats.FilesScanned)
	}
	// Полный скоуп: нормализация rel_path по корню входит в PrepPathsMs
	// (на тестовой БД может округлиться до 0 мс).
	if stats.PrepPathsMs < 0 {
		t.Fatalf("PrepPathsMs = %d, want >= 0", stats.PrepPathsMs)
	}
}

// TestUpdateHashUnchangedFiles — у файла изменено только время модификации:
// pre-filter пропускает файл, хеш содержимого совпадает с индексом — файл
// читан, учтён в HashUnchangedFiles и не индексирован (дизайн D5).
func TestUpdateHashUnchangedFiles(t *testing.T) {
	idx, root := newTestIndexer(t)
	ctx := context.Background()
	initStats, err := idx.InitCtx(ctx, root, 1)
	if err != nil {
		t.Fatalf("InitCtx: %v", err)
	}

	var target string
	err = filepath.WalkDir(root, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if target == "" && !d.IsDir() && strings.HasSuffix(path, ".sql") {
			target = path
		}
		return nil
	})
	if err != nil || target == "" {
		t.Fatalf("sql file not found in test corpus: %v", err)
	}
	future := time.Now().Add(2 * time.Hour)
	if err := os.Chtimes(target, future, future); err != nil {
		t.Fatalf("chtimes: %v", err)
	}

	stats, err := idx.UpdateCtx(ctx, root, true, 1)
	if err != nil {
		t.Fatalf("UpdateCtx: %v", err)
	}
	if stats.Errors != 0 {
		t.Fatalf("update errors = %d", stats.Errors)
	}
	if stats.FilesScanned != initStats.FilesScanned {
		t.Fatalf("scanned = %d, want %d", stats.FilesScanned, initStats.FilesScanned)
	}
	if stats.FilesIndexed != 0 || stats.FilesUpdated != 0 {
		t.Fatalf("indexed/updated = %d/%d, want 0/0 for hash-equal content", stats.FilesIndexed, stats.FilesUpdated)
	}
	if stats.HashUnchangedFiles != 1 {
		t.Fatalf("HashUnchangedFiles = %d, want 1", stats.HashUnchangedFiles)
	}
	if stats.PreFilteredFiles != initStats.FilesScanned-1 {
		t.Fatalf("PreFilteredFiles = %d, want %d", stats.PreFilteredFiles, initStats.FilesScanned-1)
	}
	if unchanged := stats.PreFilteredFiles + stats.HashUnchangedFiles; unchanged != stats.FilesScanned {
		t.Fatalf("unchanged = %d, want %d", unchanged, stats.FilesScanned)
	}
	// Нормализация rel_path полного скоупа измерена между discovery и safety-net.
	if stats.PrepPathsMs < 0 {
		t.Fatalf("PrepPathsMs = %d, want >= 0", stats.PrepPathsMs)
	}
}
