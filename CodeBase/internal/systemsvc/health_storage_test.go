package systemsvc

import (
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/codebase/internal/store"
)

// TestStorageSectionStatus — предупреждение только при заполнении порога
// ≥ 80 %; неопределённый порог предупреждения не даёт.
func TestStorageSectionStatus(t *testing.T) {
	pct := func(v float64) *float64 { return &v }
	tests := []struct {
		name   string
		tables []store.ChurnTableStorageStats
		want   string
	}{
		{"empty", nil, "ok"},
		{"below", []store.ChurnTableStorageStats{{Table: "relations", ThresholdFillPct: pct(79.9)}}, "ok"},
		{"at threshold", []store.ChurnTableStorageStats{{Table: "relations", ThresholdFillPct: pct(80)}}, "warning"},
		{"above", []store.ChurnTableStorageStats{{Table: "relations", ThresholdFillPct: pct(118.5)}}, "warning"},
		{"undefined threshold", []store.ChurnTableStorageStats{{Table: "relations", NDeadTup: 1000}}, "ok"},
		{"second table warns", []store.ChurnTableStorageStats{{Table: "a"}, {Table: "b", ThresholdFillPct: pct(95)}}, "warning"},
	}
	for _, tc := range tests {
		if got := storageSectionStatus(tc.tables); got != tc.want {
			t.Errorf("%s: storageSectionStatus = %q, want %q", tc.name, got, tc.want)
		}
	}
}

// TestHealthSectionsJSON — machine-readable контракт секций (MCP отдаёт
// HealthResult как есть): обычная форма с полями таблиц и продвинутыми полями
// StatsEpoch, неопределённый порог опускает поля, а при ошибке запроса секция
// сериализуется единственным полем error.
func TestHealthSectionsJSON(t *testing.T) {
	fill := 72.0
	started := time.Date(2026, 12, 15, 10, 49, 46, 0, time.UTC)
	data, err := json.Marshal(&HealthResult{
		Status: "ok",
		Storage: &StorageSection{Status: "warning", Tables: []store.ChurnTableStorageStats{{
			Table: "relations", NLiveTup: 100, NDeadTup: 50, DeadPct: 33.3,
			AutovacuumThreshold: &fill, ThresholdFillPct: &fill,
		}}},
		StatsEpoch: &StatsEpochSection{StatsEpoch: store.StatsEpoch{ServerStartedAt: started, UncleanRestart: true}},
	})
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	s := string(data)
	for _, want := range []string{
		`"storage":{"status":"warning","tables":[{"table":"relations","n_live_tup":100,"n_dead_tup":50,"dead_pct":33.3,"autovacuum_threshold":72,"threshold_fill_pct":72}]}`,
		`"stats_epoch":{"server_started_at":"2026-12-15T10:49:46Z","unclean_restart":true}`,
	} {
		if !strings.Contains(s, want) {
			t.Errorf("JSON missing %s:\n%s", want, s)
		}
	}
	// Неопределённый порог — поля порога опущены, остальные на месте.
	data, _ = json.Marshal(&StorageSection{Status: "ok", Tables: []store.ChurnTableStorageStats{{Table: "relations", NLiveTup: 5}}})
	if strings.Contains(string(data), "autovacuum_threshold") || strings.Contains(string(data), "threshold_fill_pct") ||
		!strings.Contains(string(data), `"n_live_tup":5`) {
		t.Errorf("undefined threshold must omit only threshold fields: %s", data)
	}
	// Ошибка запроса — единственное поле error, без фиктивных значений.
	data, _ = json.Marshal(&StorageSection{Status: "error", Error: "boom"})
	if string(data) != `{"error":"boom"}` {
		t.Errorf("storage error contract = %s", data)
	}
	data, _ = json.Marshal(&StatsEpochSection{Error: "boom"})
	if string(data) != `{"error":"boom"}` {
		t.Errorf("stats_epoch error contract = %s, want {\"error\":\"boom\"} (no zero time, no unclean_restart)", data)
	}
}
