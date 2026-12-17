package cmd

import (
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/codebase/internal/store"
	"github.com/codebase/internal/systemsvc"
)

func healthFixture(fill float64, status string) systemsvc.HealthResult {
	vacuumed := time.Date(2026, 12, 16, 17, 37, 51, 0, time.UTC)
	return systemsvc.HealthResult{
		Status: "ok",
		Checks: []systemsvc.HealthCheck{
			{Name: "config", Status: "ok"},
			{Name: "index", Status: "ok"},
		},
		Storage: &systemsvc.StorageSection{Status: status, Tables: []store.ChurnTableStorageStats{{
			Table:               "relations",
			NLiveTup:            20213641,
			NDeadTup:            3277977,
			DeadPct:            13.9,
			AutovacuumThreshold: ptr64(4042728),
			ThresholdFillPct:    &fill,
			LastVacuum:          &vacuumed,
			LastAnalyze:         &vacuumed,
		}}},
		StatsEpoch: &systemsvc.StatsEpochSection{StatsEpoch: store.StatsEpoch{
			ServerStartedAt: time.Date(2026, 12, 15, 10, 49, 46, 105000000, time.UTC),
			StatsReset:      ptrTime(time.Date(2026, 12, 15, 10, 49, 46, 252000000, time.UTC)),
			UncleanRestart:  true,
		}},
	}
}

func ptr64(v float64) *float64       { return &v }
func ptrTime(v time.Time) *time.Time { return &v }

// TestBuildHealthResponse_StorageAndEpoch — DTO CLI зеркалит секции
// HealthResult поимённо; warning секции не меняет общий статус readiness
// (сценарии «Предупреждение при заполнении порога», «Все проверки пройдены»).
func TestBuildHealthResponse_StorageAndEpoch(t *testing.T) {
	response := buildHealthResponse(healthFixture(95, "warning"))
	if !response.Success || response.Command != "health" || response.Status != "ok" {
		t.Fatalf("envelope header: %+v", response)
	}
	if len(response.Checks) != 2 {
		t.Fatalf("checks = %+v", response.Checks)
	}
	if response.Storage == nil || response.Storage.Status != "warning" || len(response.Storage.Tables) != 1 {
		t.Fatalf("storage section not mapped: %+v", response.Storage)
	}
	row := response.Storage.Tables[0]
	if row.Table != "relations" || row.NDeadTup != 3277977 || row.DeadPct != 13.9 ||
		row.AutovacuumThreshold == nil || *row.AutovacuumThreshold != 4042728 ||
		row.ThresholdFillPct == nil || *row.ThresholdFillPct != 95 || row.LastVacuum == nil {
		t.Fatalf("storage row not mapped: %+v", row)
	}
	if response.StatsEpoch == nil || !response.StatsEpoch.UncleanRestart || response.StatsEpoch.StatsReset == nil ||
		response.StatsEpoch.ServerStartedAt.IsZero() {
		t.Fatalf("stats_epoch not mapped: %+v", response.StatsEpoch)
	}
	// Секций нет (например, старый результат) — поля отсутствуют, статус цел.
	bare := buildHealthResponse(systemsvc.HealthResult{Status: "degraded"})
	if bare.Storage != nil || bare.StatsEpoch != nil || bare.Status != "degraded" {
		t.Fatalf("bare response must not invent sections: %+v", bare)
	}
}

// TestHealthResponseJSONContract — JSON envelope содержит секции с полями
// machine-readable контракта (те же имена, что у MCP через HealthResult).
func TestHealthResponseJSONContract(t *testing.T) {
	data, err := json.Marshal(buildHealthResponse(healthFixture(72, "ok")))
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	s := string(data)
	for _, want := range []string{
		`"storage":{"status":"ok"`,
		`"table":"relations"`,
		`"n_live_tup":20213641`,
		`"n_dead_tup":3277977`,
		`"dead_pct":13.9`,
		`"autovacuum_threshold":4042728`,
		`"threshold_fill_pct":72`,
		`"last_vacuum":"2026-12-16T17:37:51Z"`,
		`"stats_epoch":{"server_started_at":"2026-12-15T10:49:46.105Z"`,
		`"unclean_restart":true`,
	} {
		if !strings.Contains(s, want) {
			t.Errorf("JSON missing %s:\n%s", want, s)
		}
	}
	// last_autovacuum NULL — поле опущено (omitempty).
	if strings.Contains(s, `"last_autovacuum":`) {
		t.Errorf("nil last_autovacuum must be omitted:\n%s", s)
	}
	// Неопределённый порог — поля порога опущены.
	data, _ = json.Marshal(healthStorageTable{Table: "relations"})
	if strings.Contains(string(data), "autovacuum_threshold") || strings.Contains(string(data), "threshold_fill_pct") {
		t.Errorf("undefined threshold fields must be omitted: %s", data)
	}
	// Ошибка секции — единственное поле error: без статуса, без фиктивной эпохи.
	data, _ = json.Marshal(healthStorage{Status: "error", Error: "boom"})
	if string(data) != `{"error":"boom"}` {
		t.Errorf("storage error contract = %s, want {\"error\":\"boom\"}", data)
	}
	data, _ = json.Marshal(healthStatsEpoch{Error: "boom"})
	if string(data) != `{"error":"boom"}` {
		t.Errorf("stats_epoch error contract = %s, want {\"error\":\"boom\"} (no zero time, no unclean_restart)", data)
	}
	// Секция целиком внутри envelope при ошибке — тоже только error.
	data, _ = json.Marshal(healthResponse{Storage: &healthStorage{Status: "error", Error: "x"},
		StatsEpoch: &healthStatsEpoch{Error: "y"}})
	if !strings.Contains(string(data), `"storage":{"error":"x"}`) || !strings.Contains(string(data), `"stats_epoch":{"error":"y"}`) {
		t.Errorf("error sections inside envelope must carry only error: %s", data)
	}
}

// TestFormatHealthSections — текстовый вывод содержит обе секции; warning и
// ошибка запроса отображаются; без секций — пусто.
func TestFormatHealthSections(t *testing.T) {
	text := formatHealthSections(buildHealthResponse(healthFixture(85, "warning")))
	for _, want := range []string{
		"\nStorage: warning\n",
		"  relations: dead=3277977 of 23491618 (13.9%), autovacuum threshold 4042728, fill 85.0%, last vacuum 2026-12-16 17:37:51, last autovacuum -, last analyze 2026-12-16 17:37:51\n",
		"Stats epoch: server started 2026-12-15 10:49:46, stats reset 2026-12-15 10:49:46, unclean restart: yes\n",
	} {
		if !strings.Contains(text, want) {
			t.Errorf("text missing %q:\n%s", want, text)
		}
	}
	// Ошибки запросов — секция с error, команда не падает.
	errored := formatHealthSections(healthResponse{
		Storage:    &healthStorage{Status: "ok", Error: "permission denied"},
		StatsEpoch: &healthStatsEpoch{Error: "relation does not exist"},
	})
	if !strings.Contains(errored, "Storage: error (permission denied)") || !strings.Contains(errored, "Stats epoch: error (relation does not exist)") {
		t.Errorf("error sections not rendered:\n%s", errored)
	}
	if got := formatHealthSections(healthResponse{}); got != "" {
		t.Errorf("no sections must render empty, got %q", got)
	}
}
