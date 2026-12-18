//go:build integration

package indexer

import (
	"context"
	"errors"
	"io"
	"log"
	"testing"
	"time"

	"github.com/codebase/internal/config"
	"github.com/codebase/internal/model"
	"github.com/codebase/internal/store"
	"github.com/codebase/internal/store/testutil"
)

// TestFinalizeRun_CanceledBeforeChangeClearsPending (D8): отмена прогона до
// изменения БД снимает признак текущего прогона (статус canceled);
// «застрявший» предыдущий прогон остаётся помеченным.
func TestFinalizeRun_CanceledBeforeChangeClearsPending(t *testing.T) {
	db := testutil.Open(t)
	ctx := context.Background()
	idx := newRunnerTestIndexer(t, db)
	stuck, err := db.CreateScanRun(ctx, "/repo")
	if err != nil {
		t.Fatalf("CreateScanRun (stuck): %v", err)
	}
	current, err := db.CreateScanRun(ctx, "/repo")
	if err != nil {
		t.Fatalf("CreateScanRun (current): %v", err)
	}
	idx.beginSpecMentionsRun(current)

	canceled, cancel := context.WithCancel(ctx)
	cancel()
	start := time.Now()
	// Отменённый прогон: finalizeRun возвращает ctx.Err() по контракту
	// (cmd печатает «Updating canceled by user» и частичные stats).
	if _, err := idx.finalizeRun(canceled, "/repo", newStatsCollector(false), current, &model.ScanStats{}, start, start); !errors.Is(err, context.Canceled) {
		t.Fatalf("finalizeRun: err = %v, want context.Canceled", err)
	}
	assertRunPending(t, db, current, false, "canceled")
	assertRunPending(t, db, stuck, true, "completed")
	var status string
	if err := db.QueryRow(`SELECT status FROM scan_runs WHERE id = $1`, current).Scan(&status); err != nil || status != "canceled" {
		t.Fatalf("status = %q, %v; want canceled", status, err)
	}
}

// TestFinalizeRun_CanceledAfterChangeKeepsPending (D8): отмена после
// индексирования файла (или с побочным эффектом reconcile) оставляет признак —
// следующий прогон выполнит полный резолв.
func TestFinalizeRun_CanceledAfterChangeKeepsPending(t *testing.T) {
	db := testutil.Open(t)
	ctx := context.Background()
	idx := newRunnerTestIndexer(t, db)
	current, err := db.CreateScanRun(ctx, "/repo")
	if err != nil {
		t.Fatalf("CreateScanRun: %v", err)
	}
	idx.beginSpecMentionsRun(current)

	canceled, cancel := context.WithCancel(ctx)
	cancel()
	start := time.Now()
	if _, err := idx.finalizeRun(canceled, "/repo", newStatsCollector(false), current, &model.ScanStats{FilesIndexed: 1, FilesUpdated: 1}, start, start); !errors.Is(err, context.Canceled) {
		t.Fatalf("finalizeRun: err = %v, want context.Canceled", err)
	}
	assertRunPending(t, db, current, true, "canceled after indexing")

	// Побочный эффект safety-net без проиндексированных файлов — тоже держит.
	second, err := db.CreateScanRun(ctx, "/repo")
	if err != nil {
		t.Fatalf("CreateScanRun (second): %v", err)
	}
	idx.beginSpecMentionsRun(second)
	idx.specMentions.OldGenerationIDs = []int64{42}
	if _, err := idx.finalizeRun(canceled, "/repo", newStatsCollector(false), second, &model.ScanStats{}, start, start); !errors.Is(err, context.Canceled) {
		t.Fatalf("finalizeRun (second): err = %v, want context.Canceled", err)
	}
	assertRunPending(t, db, second, true, "canceled after safety-net")
}

// TestFinalizeRun_CompletedClearsAllPending: штатный путь — признак
// снимается стадией; финализация не трогает признаки (проверка, что D8 не
// мешает обычному потоку).
func TestFinalizeRun_CompletedKeepsMarkerUntilStage(t *testing.T) {
	db := testutil.Open(t)
	ctx := context.Background()
	idx := newRunnerTestIndexer(t, db)
	run, err := db.CreateScanRun(ctx, "/repo")
	if err != nil {
		t.Fatalf("CreateScanRun: %v", err)
	}
	idx.beginSpecMentionsRun(run)
	start := time.Now()
	if _, err := idx.finalizeRun(ctx, "/repo", newStatsCollector(false), run, &model.ScanStats{FilesIndexed: 1}, start, start); err != nil {
		t.Fatalf("finalizeRun: %v", err)
	}
	// Финализация не отменённого прогона признак не снимает — это делает
	// стадия spec-mentions (в пайплайне она уже отработала).
	assertRunPending(t, db, run, true, "completed")
}

func newRunnerTestIndexer(t *testing.T, db *store.DB) *Indexer {
	t.Helper()
	return &Indexer{
		db:          db,
		config:      &config.Config{Indexer: config.IndexerConfig{BatchSize: 100}},
		errorLogger: log.New(io.Discard, "", 0),
		shared:      newIndexerSharedState(),
	}
}

// TestClearSpecMentionsPendingOnCanceledExit (D8, полевая проверка на Work —
// run 202: Ctrl+C в prep-окне, ранний возврат до finalizeRun): отменённый
// выход из пайплайна до финализации снимает признак unchanged-прогона;
// проиндексировавший файл прогон и побочные эффекты признак держат; живой
// контекст — noop.
func TestClearSpecMentionsPendingOnCanceledExit(t *testing.T) {
	db := testutil.Open(t)
	ctx := context.Background()
	idx := newRunnerTestIndexer(t, db)
	run, err := db.CreateScanRun(ctx, "/repo")
	if err != nil {
		t.Fatalf("CreateScanRun: %v", err)
	}
	idx.beginSpecMentionsRun(run)
	canceled, cancel := context.WithCancel(ctx)
	cancel()

	// Живой контекст — признак не трогается.
	idx.clearSpecMentionsPendingOnCanceledExit(ctx, run, newStatsCollector(false))
	assertRunPending(t, db, run, true, "live ctx")

	// Отмена в prep-окне: ни одного файла — признак снят.
	idx.clearSpecMentionsPendingOnCanceledExit(canceled, run, newStatsCollector(false))
	assertRunPending(t, db, run, false, "canceled before work")

	// Отмена после индексирования файла — признак держится.
	second, err := db.CreateScanRun(ctx, "/repo")
	if err != nil {
		t.Fatalf("CreateScanRun (second): %v", err)
	}
	idx.beginSpecMentionsRun(second)
	collector := newStatsCollector(false)
	collector.Add(func(s *model.ScanStats) { s.FilesIndexed++ })
	idx.clearSpecMentionsPendingOnCanceledExit(canceled, second, collector)
	assertRunPending(t, db, second, true, "canceled after indexing")

	// Побочный эффект safety-net без файлов — признак держится.
	third, err := db.CreateScanRun(ctx, "/repo")
	if err != nil {
		t.Fatalf("CreateScanRun (third): %v", err)
	}
	idx.beginSpecMentionsRun(third)
	idx.specMentions.OldGenerationIDs = []int64{5}
	idx.clearSpecMentionsPendingOnCanceledExit(canceled, third, newStatsCollector(false))
	assertRunPending(t, db, third, true, "canceled after safety-net")
}

func assertRunPending(t *testing.T, db *store.DB, runID int64, want bool, label string) {
	t.Helper()
	var got bool
	if err := db.QueryRow(`SELECT spec_mentions_pending FROM scan_runs WHERE id = $1`, runID).Scan(&got); err != nil {
		t.Fatalf("%s: read pending: %v", label, err)
	}
	if got != want {
		t.Fatalf("%s: spec_mentions_pending = %v, want %v", label, got, want)
	}
}
