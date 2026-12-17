//go:build integration

package store_test

import (
	"context"
	"testing"
	"time"

	"github.com/codebase/internal/store"
	"github.com/codebase/internal/store/testutil"
)

// waitForStats ждёт появления значения в pg_stat_user_tables (счётчики
// INSERT/DELETE флашатся асинхронно, ≤2 c).
func waitForStats(t *testing.T, db *store.DB, query string, want int64) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for {
		var got int64
		if err := db.QueryRow(query).Scan(&got); err != nil {
			t.Fatalf("read pg_stat: %v", err)
		}
		if got == want {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("pg_stat did not reach %d within 2s (got %d): %s", want, got, query)
		}
		time.Sleep(100 * time.Millisecond)
	}
}

// TestGetChurnTableStorageStats — секция storage health (change
// reduce-incremental-update-dead-tuples): после VACUUM (ANALYZE) порог
// определён по умолчанию (threshold + scale × reltuples), заполнение = dead /
// порог, last_vacuum/last_analyze заполнены, dead_pct = dead / (live + dead);
// при autovacuum_enabled = false поля порога опускаются (сценарий «Порог не
// определён»). Корпус без dead-кортежей: у свежей БД reltuples = -1 и порог
// autovacuum ≈ 50 dead, воркер конкурировал бы с тестом за статистику.
func TestGetChurnTableStorageStats(t *testing.T) {
	db := testutil.Open(t)
	ctx := context.Background()

	const live = 200
	if _, err := db.Exec(`
		INSERT INTO relations (source_type, source_id, target_type, target_id, relation_type, line_number)
		SELECT 'sql_procedure', g, 'sql_table', g + 1000, 'references_table', g FROM generate_series(1, $1) g`, live); err != nil {
		t.Fatalf("seed: %v", err)
	}
	if err := db.VacuumChurnTables(ctx); err != nil {
		t.Fatalf("VacuumChurnTables: %v", err)
	}

	stats, err := db.GetChurnTableStorageStats(ctx, store.HealthChurnTables())
	if err != nil {
		t.Fatalf("GetChurnTableStorageStats: %v", err)
	}
	if len(stats) != 1 || stats[0].Table != "relations" {
		t.Fatalf("stats = %+v", stats)
	}
	s := stats[0]
	if s.NLiveTup != live || s.NDeadTup != 0 || s.DeadPct != 0 {
		t.Fatalf("live/dead/pct = %d/%d/%v, want %d/0/0", s.NLiveTup, s.NDeadTup, s.DeadPct, live)
	}
	if s.AutovacuumThreshold == nil || s.ThresholdFillPct == nil {
		t.Fatalf("threshold fields must be defined after VACUUM (ANALYZE): %+v", s)
	}
	// Дефолт: 50 + 0.2 × 200 = 90; заполнение 0.
	if want := 50 + 0.2*float64(live); *s.AutovacuumThreshold != want {
		t.Fatalf("threshold = %v, want %v (default settings)", *s.AutovacuumThreshold, want)
	}
	if *s.ThresholdFillPct != 0 {
		t.Fatalf("threshold_fill_pct = %v, want 0", *s.ThresholdFillPct)
	}
	if s.LastVacuum == nil || s.LastAnalyze == nil {
		t.Fatalf("last_vacuum/last_analyze must be set after VACUUM (ANALYZE): %+v", s)
	}
	if time.Since(*s.LastVacuum) > time.Minute {
		t.Fatalf("last_vacuum is stale: %v", *s.LastVacuum)
	}

	// Autovacuum отключён reloption-ом — порог не определён, поля опущены,
	// остальные поля на месте.
	if _, err := db.Exec(`ALTER TABLE relations SET (autovacuum_enabled = false)`); err != nil {
		t.Fatalf("disable autovacuum: %v", err)
	}
	stats, err = db.GetChurnTableStorageStats(ctx, store.HealthChurnTables())
	if err != nil {
		t.Fatalf("GetChurnTableStorageStats (autovacuum off): %v", err)
	}
	s = stats[0]
	if s.AutovacuumThreshold != nil || s.ThresholdFillPct != nil {
		t.Fatalf("threshold must be undefined when autovacuum disabled: %+v", s)
	}
	if s.Table != "relations" || s.NLiveTup != live || s.LastVacuum == nil {
		t.Fatalf("other fields must persist: %+v", s)
	}
}

// TestGetStatsEpoch — поля эпохи статистики заполнены; при наличии штампа
// сброса признак нечистого рестарта согласован с окном (без реального crash).
func TestGetStatsEpoch(t *testing.T) {
	db := testutil.Open(t)
	epoch, err := db.GetStatsEpoch(context.Background())
	if err != nil {
		t.Fatalf("GetStatsEpoch: %v", err)
	}
	if epoch.ServerStartedAt.IsZero() {
		t.Fatalf("server_started_at is zero: %+v", epoch)
	}
	if epoch.StatsReset != nil {
		d := epoch.ServerStartedAt.Sub(*epoch.StatsReset)
		if d < 0 {
			d = -d
		}
		if want := d < 5*time.Second; epoch.UncleanRestart != want {
			t.Fatalf("unclean_restart = %v, want %v (start=%v reset=%v)", epoch.UncleanRestart, want, epoch.ServerStartedAt, *epoch.StatsReset)
		}
	} else if epoch.UncleanRestart {
		t.Fatalf("unclean_restart without stats_reset: %+v", epoch)
	}
}
