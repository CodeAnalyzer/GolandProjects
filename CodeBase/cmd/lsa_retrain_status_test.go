package cmd

import (
	"encoding/json"
	"io"
	"os"
	"strings"
	"testing"

	"github.com/codebase/internal/store"
)

// TestLSARetrainStatusLine — текстовая строка статуса фоновой задачи LSA
// содержит состояние, длительность, PID, поколение и ошибку.
func TestLSARetrainStatusLine(t *testing.T) {
	running := lsaRetrainStatusLine(store.LSARetrainStatusInfo{
		State:     store.LSARetrainStatusRunning,
		StartedAt: "2026-12-15T10:00:00+03:00",
		ElapsedMs: 1500,
		PID:       42,
	})
	for _, want := range []string{"running", "started 2026-12-15T10:00:00+03:00", "elapsed 1500 ms", "pid 42"} {
		if !strings.Contains(running, want) {
			t.Fatalf("running status line %q missing %q", running, want)
		}
	}
	failed := lsaRetrainStatusLine(store.LSARetrainStatusInfo{
		State: store.LSARetrainStatusFailed,
		Error: "stale heartbeat",
	})
	if !strings.Contains(failed, "failed") || !strings.Contains(failed, "error: stale heartbeat") {
		t.Fatalf("failed status line = %q", failed)
	}
	if got := lsaRetrainStatusLine(store.LSARetrainStatusInfo{State: "none"}); got != "none" {
		t.Fatalf("none status line = %q, want none", got)
	}
	if got := lsaRetrainStatusLine(store.LSARetrainStatusInfo{}); got != "none" {
		t.Fatalf("empty status line = %q, want none", got)
	}
}

// TestLSARetrainStatusInJSONResponses — JSON-ответы stats (CLI/MCP-shape) и
// health содержат секцию lsa_retrain с состоянием фоновой задачи.
func TestLSARetrainStatusInJSONResponses(t *testing.T) {
	statuses := map[string]store.LSARetrainStatusInfo{
		store.LSARetrainModelSpec: {State: store.LSARetrainStatusRunning, ElapsedMs: 1234, PID: 7},
		store.LSARetrainModelDesc: {State: "none"},
	}

	statsJSON, err := json.Marshal(buildStatsResponse(&store.Stats{LSARetrain: statuses}))
	if err != nil {
		t.Fatalf("marshal stats response: %v", err)
	}
	for _, want := range []string{`"lsa_retrain"`, `"state":"running"`, `"elapsed_ms":1234`, `"pid":7`} {
		if !strings.Contains(string(statsJSON), want) {
			t.Fatalf("stats JSON missing %s: %s", want, statsJSON)
		}
	}

	healthJSON, err := json.Marshal(healthResponse{Status: "ok", LSARetrain: statuses})
	if err != nil {
		t.Fatalf("marshal health response: %v", err)
	}
	for _, want := range []string{`"lsa_retrain"`, `"state":"running"`} {
		if !strings.Contains(string(healthJSON), want) {
			t.Fatalf("health JSON missing %s: %s", want, healthJSON)
		}
	}

	// MCP возвращает DTO systemsvc напрямую: store.Stats/HealthResult уже
	// несут json-тег lsa_retrain.
	storeJSON, err := json.Marshal(store.Stats{LSARetrain: statuses})
	if err != nil {
		t.Fatalf("marshal store.Stats: %v", err)
	}
	if !strings.Contains(string(storeJSON), `"lsa_retrain"`) {
		t.Fatalf("store.Stats JSON missing lsa_retrain: %s", storeJSON)
	}
}

// TestPrintLSARetrainStatuses — текстовый вывод содержит статусы обеих моделей.
func TestPrintLSARetrainStatuses(t *testing.T) {
	oldStdout := os.Stdout
	r, w, err := os.Pipe()
	if err != nil {
		t.Fatalf("pipe: %v", err)
	}
	os.Stdout = w
	outCh := make(chan string, 1)
	go func() {
		data, _ := io.ReadAll(r)
		outCh <- string(data)
	}()
	printLSARetrainStatuses(map[string]store.LSARetrainStatusInfo{
		store.LSARetrainModelSpec: {State: store.LSARetrainStatusRunning, ElapsedMs: 99, PID: 5},
		store.LSARetrainModelDesc: {State: store.LSARetrainStatusCompleted, Generation: "gen-1"},
	})
	_ = w.Close()
	os.Stdout = oldStdout
	out := <-outCh
	for _, want := range []string{"Background LSA retrain:", "Spec: running", "elapsed 99 ms", "Desc: completed", "generation gen-1"} {
		if !strings.Contains(out, want) {
			t.Fatalf("text output missing %q:\n%s", want, out)
		}
	}
}
