package store

import (
	"testing"
	"time"
)

// TestEffectiveVacuumThreshold — порог autovacuum с учётом reloptions и
// глобальных значений; три случая неопределённого порога (сценарий «Порог не
// определён», change reduce-incremental-update-dead-tuples).
func TestEffectiveVacuumThreshold(t *testing.T) {
	defaults := vacuumDefaults{Threshold: 50, ScaleFactor: 0.2}

	// Дефолт: 50 + 0.2 × 20 213 641 (relations на Work).
	got, ok := effectiveVacuumThreshold(nil, 20213641, defaults)
	if !ok || got != 50+0.2*20213641 {
		t.Fatalf("default threshold = %v, %v", got, ok)
	}
	// Per-table reloptions переопределяют глобальные значения.
	got, ok = effectiveVacuumThreshold(map[string]string{"autovacuum_vacuum_threshold": "1000", "autovacuum_vacuum_scale_factor": "0.02"}, 1000000, defaults)
	if !ok || got != 1000+0.02*1000000 {
		t.Fatalf("reloption threshold = %v, %v", got, ok)
	}
	// Не анализировалась (reltuples < 0) — порог не определён.
	if _, ok := effectiveVacuumThreshold(nil, -1, defaults); ok {
		t.Fatal("reltuples < 0 must yield undefined threshold")
	}
	// Эффективный порог ≤ 0.
	if _, ok := effectiveVacuumThreshold(map[string]string{"autovacuum_vacuum_threshold": "0", "autovacuum_vacuum_scale_factor": "0"}, 500, vacuumDefaults{}); ok {
		t.Fatal("threshold 0 + scale 0 must yield undefined threshold")
	}
	// Autovacuum отключён reloption-ом.
	for _, v := range []string{"false", "off", "0"} {
		if _, ok := effectiveVacuumThreshold(map[string]string{"autovacuum_enabled": v}, 500, defaults); ok {
			t.Fatalf("autovacuum_enabled=%s must yield undefined threshold", v)
		}
	}
	// Нечисловой reloption игнорируется — берётся глобальное значение.
	if got, ok = effectiveVacuumThreshold(map[string]string{"autovacuum_vacuum_scale_factor": "abc"}, 100, defaults); !ok || got != 70 {
		t.Fatalf("malformed reloption: got %v, %v; want 70", got, ok)
	}
}

func TestParseRelOptionsAndPercents(t *testing.T) {
	opts := parseRelOptions([]string{"autovacuum_enabled=false", "autovacuum_vacuum_scale_factor=0.05", "garbage", "=x"})
	if opts["autovacuum_enabled"] != "false" || opts["autovacuum_vacuum_scale_factor"] != "0.05" {
		t.Fatalf("parseRelOptions = %v", opts)
	}
	if _, ok := opts["garbage"]; ok {
		t.Fatalf("entry without '=' must be skipped: %v", opts)
	}
	if got := deadPct(100, 0); got != 0 {
		t.Fatalf("deadPct(100,0) = %v", got)
	}
	if got := deadPct(0, 0); got != 0 {
		t.Fatalf("deadPct(0,0) = %v", got)
	}
	if got := deadPct(7, 3); got < 29.99 || got > 30.01 {
		t.Fatalf("deadPct(7,3) = %v, want 30", got)
	}
	if got := thresholdFillPct(50, 200); got != 25 {
		t.Fatalf("thresholdFillPct(50,200) = %v, want 25", got)
	}
	if got := thresholdFillPct(10, 0); got != 0 {
		t.Fatalf("thresholdFillPct(10,0) = %v", got)
	}
}

// TestStatsResetQueryAndUncleanRestart — выбор источника stats_reset по
// наличию pg_stat_checkpointer и окно нечистого рестарта.
func TestStatsResetQueryAndUncleanRestart(t *testing.T) {
	if got := statsResetQuery(true); got != "SELECT stats_reset FROM pg_stat_checkpointer" {
		t.Fatalf("checkpointer branch = %q", got)
	}
	if got := statsResetQuery(false); got != "SELECT stats_reset FROM pg_stat_bgwriter" {
		t.Fatalf("bgwriter branch = %q", got)
	}
	start := time.Date(2026, 12, 15, 10, 49, 46, 105000000, time.UTC)
	reset := start.Add(147 * time.Millisecond) // Work, 15.12.2026
	if !isUncleanRestart(start, &reset) {
		t.Fatal("stats reset 147 ms after start must be unclean restart")
	}
	old := start.Add(-48 * time.Hour) // чистый рестарт: штамп прошлой эпохи
	if isUncleanRestart(start, &old) {
		t.Fatal("stats reset two days before start must not be unclean restart")
	}
	if isUncleanRestart(start, nil) {
		t.Fatal("nil reset must not be unclean restart")
	}
	edge := start.Add(-(uncleanRestartWindow - time.Millisecond))
	if !isUncleanRestart(start, &edge) {
		t.Fatal("reset inside window (before start) must be unclean restart")
	}
	outside := start.Add(uncleanRestartWindow)
	if isUncleanRestart(start, &outside) {
		t.Fatal("reset exactly at window boundary must not be unclean restart")
	}
}

func TestHealthChurnTablesCopy(t *testing.T) {
	list := HealthChurnTables()
	if len(list) != 1 || list[0] != "relations" {
		t.Fatalf("HealthChurnTables = %v", list)
	}
	list[0] = "mutated"
	if healthChurnTables[0] != "relations" {
		t.Fatal("HealthChurnTables must return a copy")
	}
}
