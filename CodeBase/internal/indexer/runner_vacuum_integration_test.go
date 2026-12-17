//go:build integration

package indexer

import (
	"bytes"
	"context"
	"log"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/codebase/internal/config"
	"github.com/codebase/internal/model"
	"github.com/codebase/internal/store/testutil"
)

// TestVacuumAfterRun_SkipOnCancelAndWarningOnError — сценарий «Ошибка VACUUM
// не проваливает прогон» (change reduce-incremental-update-dead-tuples):
// отменённый контекст пропускает шаг без обращения к БД; ошибка VACUUM —
// предупреждение в лог индексатора, счётчики прогона не меняются.
func TestVacuumAfterRun_SkipOnCancelAndWarningOnError(t *testing.T) {
	var buf bytes.Buffer
	idx := &Indexer{errorLogger: log.New(&buf, "", 0)}
	stats := &model.ScanStats{Errors: 3}

	canceled, cancel := context.WithCancel(context.Background())
	cancel()
	// db намеренно nil: шаг обязан вернуться до обращения к хранилищу.
	idx.vacuumAfterRun(canceled, "root", stats)
	if stats.VacuumMs != 0 || stats.Errors != 3 || buf.Len() != 0 {
		t.Fatalf("canceled context must skip vacuum: VacuumMs=%d Errors=%d log=%q", stats.VacuumMs, stats.Errors, buf.String())
	}

	db := testutil.Open(t)
	idx.db = db
	db.Close() // закрытое соединение: VACUUM завершается ошибкой
	idx.vacuumAfterRun(context.Background(), "root", stats)
	if !strings.Contains(buf.String(), "VACUUM warning") {
		t.Fatalf("expected VACUUM warning in indexer log, got %q", buf.String())
	}
	if stats.Errors != 3 {
		t.Fatalf("VACUUM error must not change run counters: Errors=%d", stats.Errors)
	}
}

// TestFinalize_VacuumAndAnalyzeRelations — сценарий «Update обновляет
// статистику планировщика» и «VACUUM очищает churn-таблицу после прогона»:
// после прогона у relations свежие last_vacuum и last_analyze, n_dead_tup в
// допуске.
func TestFinalize_VacuumAndAnalyzeRelations(t *testing.T) {
	db := testutil.Open(t)
	root := t.TempDir()
	idx := &Indexer{
		db: db,
		config: &config.Config{Indexer: config.IndexerConfig{
			Parallel:        1,
			BatchSize:       100,
			IncludePatterns: []string{"*.sql"},
		}},
		errorLogger: log.New(os.Stderr, "", 0),
		shared:      newIndexerSharedState(),
	}
	if err := os.WriteFile(filepath.Join(root, "a.sql"), []byte("CREATE TABLE ta (a INT)\nCREATE PROCEDURE p1 AS BEGIN SELECT 1 END\n"), 0o644); err != nil {
		t.Fatalf("write fixture: %v", err)
	}
	startedAt := time.Now().Add(-time.Second)
	stats, err := idx.InitCtx(context.Background(), root, 1)
	if err != nil {
		t.Fatalf("InitCtx: %v", err)
	}
	if stats.VacuumMs < 0 || stats.FinalizingMs < stats.VacuumMs {
		t.Fatalf("timings: FinalizingMs=%d must cover VacuumMs=%d", stats.FinalizingMs, stats.VacuumMs)
	}

	deadline := time.Now().Add(2 * time.Second)
	for {
		var nLive, nDead int64
		var lastVacuum, lastAnalyze *time.Time
		if err := db.QueryRow(`
			SELECT n_live_tup, n_dead_tup, last_vacuum, last_analyze
			FROM pg_stat_user_tables WHERE relname = 'relations'`).
			Scan(&nLive, &nDead, &lastVacuum, &lastAnalyze); err != nil {
			t.Fatalf("read pg_stat_user_tables: %v", err)
		}
		if lastVacuum != nil && lastAnalyze != nil {
			if lastVacuum.Before(startedAt) || lastAnalyze.Before(startedAt) {
				t.Fatalf("timestamps not fresh: vacuum=%v analyze=%v", lastVacuum, lastAnalyze)
			}
			// Допуск по спеке: recently-dead версии, удерживаемые открытой
			// транзакцией, VACUUM не удаляет (на Work — 28 тыс., 0.12 %).
			if float64(nDead) > 0.005*float64(nLive+nDead) {
				t.Fatalf("n_dead_tup = %d of %d after run, want ≤ 0.5%%", nDead, nLive+nDead)
			}
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("last_vacuum/last_analyze not set for relations (vacuum=%v analyze=%v)", lastVacuum, lastAnalyze)
		}
		time.Sleep(100 * time.Millisecond)
	}
}
