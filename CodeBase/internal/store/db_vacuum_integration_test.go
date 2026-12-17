//go:build integration

package store_test

import (
	"context"
	"testing"
	"time"

	"github.com/codebase/internal/store/testutil"
)

// TestVacuumChurnTables — сценарий «VACUUM очищает churn-таблицу после
// прогона» (change reduce-incremental-update-dead-tuples): после insert+delete
// в relations вызов даёт свежий last_vacuum, n_dead_tup в допуске (ANALYZE в
// составе VACUUM даёт выборочную оценку), n_live_tup равен числу живых строк,
// reltuples — с точностью real; отменённый контекст возвращает ошибку.
//
// Autovacuum на таблице отключается: у свежей БД reltuples = -1, порог
// autovacuum при этом ≈ 50 dead, и воркер конкурирует с VACUUM теста за
// блокировку и статистику — под нагрузкой полного прогона это давало флак.
func TestVacuumChurnTables(t *testing.T) {
	db := testutil.Open(t)
	ctx := context.Background()
	if _, err := db.Exec(`ALTER TABLE relations SET (autovacuum_enabled = false)`); err != nil {
		t.Fatalf("disable autovacuum on test table: %v", err)
	}

	const live, dead = 300, 150
	if _, err := db.Exec(`
		INSERT INTO relations (source_type, source_id, target_type, target_id, relation_type, line_number)
		SELECT 'sql_procedure', g, 'sql_table', g + 1000, 'references_table', g FROM generate_series(1, $1) g`,
		live+dead); err != nil {
		t.Fatalf("seed relations: %v", err)
	}
	if _, err := db.Exec(`DELETE FROM relations WHERE source_id > $1`, live); err != nil {
		t.Fatalf("delete half: %v", err)
	}
	// Счётчики DELETE (дельты) видны до VACUUM: dead-кортежи действительно есть.
	waitForStats(t, db, `SELECT n_dead_tup FROM pg_stat_user_tables WHERE relname = 'relations'`, dead)

	if err := db.VacuumChurnTables(ctx); err != nil {
		t.Fatalf("VacuumChurnTables: %v", err)
	}

	// pg_stat после VACUUM/ANALYZE обновляется напрямую, но под нагрузкой
	// снимок представлений может отставать — ждём свежий last_vacuum (≤5 c).
	deadline := time.Now().Add(5 * time.Second)
	var nLive, nDead int64
	var lastVacuum, lastAnalyze *time.Time
	for {
		if err := db.QueryRowContext(ctx, `
			SELECT n_live_tup, n_dead_tup, last_vacuum, last_analyze
			FROM pg_stat_user_tables WHERE relname = 'relations'`).
			Scan(&nLive, &nDead, &lastVacuum, &lastAnalyze); err != nil {
			t.Fatalf("read pg_stat_user_tables: %v", err)
		}
		if lastVacuum != nil || time.Now().After(deadline) {
			break
		}
		time.Sleep(100 * time.Millisecond)
	}
	if lastVacuum == nil {
		t.Fatal("last_vacuum not set for relations after VACUUM (within 5s)")
	}
	if lastAnalyze == nil {
		t.Fatal("last_analyze not set for relations after VACUUM (ANALYZE)")
	}
	if nLive != live {
		t.Fatalf("n_live_tup = %d, want %d", nLive, live)
	}
	// Допуск: ANALYZE в составе VACUUM даёт выборочную оценку остатка.
	if float64(nDead) > 0.005*float64(live) {
		t.Fatalf("n_dead_tup = %d exceeds 0.5%% of %d live rows", nDead, live)
	}
	var reltuples float64
	if err := db.QueryRowContext(ctx, `SELECT reltuples FROM pg_class WHERE relname = 'relations'`).Scan(&reltuples); err != nil {
		t.Fatalf("read reltuples: %v", err)
	}
	if d := reltuples - float64(live); d > 2 || d < -2 {
		t.Fatalf("reltuples = %v, want %d ±2 (real)", reltuples, live)
	}

	// Отменённый контекст: VACUUM не игнорирует отмену — метод возвращает
	// ошибку; в runner она превращается в предупреждение (vacuumAfterRun).
	canceled, cancel := context.WithCancel(context.Background())
	cancel()
	if err := db.VacuumChurnTables(canceled); err == nil {
		t.Fatal("canceled context must produce error (treated as warning by caller)")
	}
}
