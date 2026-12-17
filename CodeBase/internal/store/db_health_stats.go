package store

import (
	"context"
	"strconv"
	"strings"
	"time"

	"github.com/lib/pq"
)

// healthChurnTables — churn-таблицы, по которым health показывает мёртвые
// кортежи и заполнение порога autovacuum (change
// reduce-incremental-update-dead-tuples). Изначально relations — таблица, в
// которой глобальные перевставки спек-рёбер оставляли ~миллион dead за прогон
// при пороге autovacuum 50 + 0.2 × reltuples (3–4 прогона накопления).
var healthChurnTables = []string{"relations"}

// HealthChurnTables возвращает список churn-таблиц для информационной секции
// health (расширение списка не меняет контракт секции).
func HealthChurnTables() []string {
	return append([]string(nil), healthChurnTables...)
}

// ChurnTableStorageStats — мёртвые кортежи и заполнение порога autovacuum
// churn-таблицы. dead_pct — доля от общего числа кортежей: dead / (live + dead).
// Поля порога опускаются (omitempty), когда порог не определён: таблица ни
// разу не анализировалась (reltuples < 0), эффективный порог ≤ 0 либо
// autovacuum отключён reloption-ом (autovacuum_enabled = false).
type ChurnTableStorageStats struct {
	Table               string     `json:"table"`
	NLiveTup            int64      `json:"n_live_tup"`
	NDeadTup            int64      `json:"n_dead_tup"`
	DeadPct             float64    `json:"dead_pct"`
	AutovacuumThreshold *float64   `json:"autovacuum_threshold,omitempty"`
	ThresholdFillPct    *float64   `json:"threshold_fill_pct,omitempty"`
	LastVacuum          *time.Time `json:"last_vacuum,omitempty"`
	LastAutovacuum      *time.Time `json:"last_autovacuum,omitempty"`
	LastAnalyze         *time.Time `json:"last_analyze,omitempty"`
}

// vacuumDefaults — глобальные значения autovacuum по умолчанию (current_setting).
type vacuumDefaults struct {
	Threshold   float64
	ScaleFactor float64
}

// GetChurnTableStorageStats возвращает статистику мёртвых кортежей по таблицам
// одним запросом pg_stat_user_tables ⋈ pg_class; эффективный порог autovacuum
// учитывает per-table reloptions и глобальные значения. Таблицы без
// статистики (ещё не анализировались) всё равно возвращаются — с нулями и без
// полей порога.
func (db *DB) GetChurnTableStorageStats(ctx context.Context, tables []string) ([]ChurnTableStorageStats, error) {
	defaults, err := db.autovacuumDefaults(ctx)
	if err != nil {
		return nil, err
	}
	rows, err := db.QueryContext(ctx, `
		SELECT s.relname, s.n_live_tup, s.n_dead_tup, c.reltuples, c.reloptions,
		       s.last_vacuum, s.last_autovacuum, s.last_analyze
		FROM pg_stat_user_tables s
		JOIN pg_class c ON c.oid = s.relid
		WHERE s.relname = ANY($1) AND s.schemaname = current_schema()
		ORDER BY s.relname`, pq.Array(tables))
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var result []ChurnTableStorageStats
	for rows.Next() {
		var (
			st        ChurnTableStorageStats
			reltuples float64
			relopts   pq.StringArray
		)
		if err := rows.Scan(&st.Table, &st.NLiveTup, &st.NDeadTup, &reltuples, &relopts,
			&st.LastVacuum, &st.LastAutovacuum, &st.LastAnalyze); err != nil {
			return nil, err
		}
		st.DeadPct = deadPct(st.NLiveTup, st.NDeadTup)
		if threshold, ok := effectiveVacuumThreshold(parseRelOptions(relopts), reltuples, defaults); ok {
			fill := thresholdFillPct(st.NDeadTup, threshold)
			st.AutovacuumThreshold = &threshold
			st.ThresholdFillPct = &fill
		}
		result = append(result, st)
	}
	return result, rows.Err()
}

func (db *DB) autovacuumDefaults(ctx context.Context) (vacuumDefaults, error) {
	var d vacuumDefaults
	err := db.QueryRowContext(ctx, `
		SELECT current_setting('autovacuum_vacuum_threshold')::float8,
		       current_setting('autovacuum_vacuum_scale_factor')::float8`).Scan(&d.Threshold, &d.ScaleFactor)
	return d, err
}

// parseRelOptions разбирает pg_class.reloptions (text[] вида "key=value").
func parseRelOptions(opts []string) map[string]string {
	m := make(map[string]string, len(opts))
	for _, opt := range opts {
		if k, v, ok := strings.Cut(opt, "="); ok {
			m[k] = v
		}
	}
	return m
}

// effectiveVacuumThreshold — порог autovacuum с учётом per-table reloptions и
// глобальных значений по умолчанию. ok = false, когда порог не определён:
// таблица не анализировалась (reltuples < 0), autovacuum_enabled = false
// либо эффективный порог ≤ 0 (threshold = 0 и scale_factor = 0, reltuples = 0).
func effectiveVacuumThreshold(relopts map[string]string, reltuples float64, d vacuumDefaults) (float64, bool) {
	if reltuples < 0 {
		return 0, false
	}
	if v, ok := relopts["autovacuum_enabled"]; ok && (strings.EqualFold(v, "false") || v == "0" || strings.EqualFold(v, "off")) {
		return 0, false
	}
	threshold, scale := d.Threshold, d.ScaleFactor
	if v, ok := relopts["autovacuum_vacuum_threshold"]; ok {
		if f, err := strconv.ParseFloat(v, 64); err == nil {
			threshold = f
		}
	}
	if v, ok := relopts["autovacuum_vacuum_scale_factor"]; ok {
		if f, err := strconv.ParseFloat(v, 64); err == nil {
			scale = f
		}
	}
	effective := threshold + scale*reltuples
	if effective <= 0 {
		return 0, false
	}
	return effective, true
}

// deadPct — доля мёртвых кортежей от общего числа: dead / (live + dead) × 100.
func deadPct(live, dead int64) float64 {
	total := live + dead
	if total <= 0 {
		return 0
	}
	return float64(dead) / float64(total) * 100
}

// thresholdFillPct — заполнение порога autovacuum: dead / порог × 100.
func thresholdFillPct(dead int64, threshold float64) float64 {
	if threshold <= 0 {
		return 0
	}
	return float64(dead) / threshold * 100
}

// StatsEpoch — эпоха кумулятивной статистики сервера: с какого момента
// считаются счётчики pg_stat_* и был ли рестарт нечистым. После нечистого
// останова PG 15+ отбрасывает записи таблиц (pgstat_reset_after_failure):
// dead-счётчики таблиц вне ANALYZE-списка слепы для autovacuum до их
// autoanalyze, а замеры pg_stat_* несравнимы между эпохами.
type StatsEpoch struct {
	ServerStartedAt time.Time  `json:"server_started_at"`
	StatsReset      *time.Time `json:"stats_reset,omitempty"`
	UncleanRestart  bool       `json:"unclean_restart"`
}

// uncleanRestartWindow — окно совпадения старта сервера и сброса статистики,
// при котором рестарт считается нечистым: pgstat_reset_after_failure ставит
// штамп fixed-numbered статистики в момент recovery (на Work — старт + 147 мс);
// чистый рестарт сохраняет старый штамп или NULL.
const uncleanRestartWindow = 5 * time.Second

// statsResetQuery выбирает источник stats_reset: pg_stat_checkpointer (PG 17+)
// при наличии представления, иначе pg_stat_bgwriter. Чистая функция — ветка
// покрыта unit-тестом без БД.
func statsResetQuery(hasCheckpointer bool) string {
	if hasCheckpointer {
		return "SELECT stats_reset FROM pg_stat_checkpointer"
	}
	return "SELECT stats_reset FROM pg_stat_bgwriter"
}

// isUncleanRestart — |start − stats_reset| < окна; NULL reset → false.
func isUncleanRestart(start time.Time, reset *time.Time) bool {
	if reset == nil {
		return false
	}
	d := start.Sub(*reset)
	if d < 0 {
		d = -d
	}
	return d < uncleanRestartWindow
}

// GetStatsEpoch возвращает эпоху статистики: время старта сервера, время
// последнего сброса статистики (pg_stat_checkpointer при наличии, иначе
// pg_stat_bgwriter) и признак нечистого рестарта.
func (db *DB) GetStatsEpoch(ctx context.Context) (StatsEpoch, error) {
	var epoch StatsEpoch
	if err := db.QueryRowContext(ctx, `SELECT pg_postmaster_start_time()`).Scan(&epoch.ServerStartedAt); err != nil {
		return StatsEpoch{}, err
	}
	var hasCheckpointer bool
	if err := db.QueryRowContext(ctx, `SELECT to_regclass('pg_stat_checkpointer') IS NOT NULL`).Scan(&hasCheckpointer); err != nil {
		return StatsEpoch{}, err
	}
	if err := db.QueryRowContext(ctx, statsResetQuery(hasCheckpointer)).Scan(&epoch.StatsReset); err != nil {
		return StatsEpoch{}, err
	}
	epoch.UncleanRestart = isUncleanRestart(epoch.ServerStartedAt, epoch.StatsReset)
	return epoch, nil
}
