//go:build integration

package systemsvc_test

import (
	"context"
	"path/filepath"
	"testing"

	"github.com/codebase/internal/config"
	"github.com/codebase/internal/store"
	"github.com/codebase/internal/store/testutil"
	"github.com/codebase/internal/systemsvc"
)

// withTestConfig устанавливает временную глобальную конфигурацию для
// ExecuteStats/ExecuteHealth и восстанавливает прежнюю по завершении.
func withTestConfig(t *testing.T) {
	t.Helper()
	oldConfigFile := config.GetConfigFile()
	oldCfg := config.Get()
	var oldCopy config.Config
	if oldCfg != nil {
		oldCopy = *oldCfg
	}
	dir := t.TempDir()
	config.CreateDefault(dir)
	config.SetConfigFile(filepath.Join(dir, "codebase.toml"))
	t.Cleanup(func() {
		config.SetConfigFile(oldConfigFile)
		if current := config.Get(); current != nil && oldCfg != nil {
			*current = oldCopy
		}
	})
}

// TestExecuteStatsAndHealth_LSARetrainStatus — секция статуса фонового
// переобучения LSA в stats/health (design D7): читается напрямую из
// lsa_retrain_jobs (read-only, не из снапшота), активная задача показывает
// длительность, протухший heartbeat отображается как failed без записи в БД,
// readiness health не зависит от секции.
func TestExecuteStatsAndHealth_LSARetrainStatus(t *testing.T) {
	ctx := context.Background()
	db := testutil.Open(t)
	withTestConfig(t)

	// Завершённый scan run: health readiness = ok.
	if _, err := db.Exec(`INSERT INTO scan_runs (root_path, status) VALUES ('repo', 'completed')`); err != nil {
		t.Fatalf("insert scan run: %v", err)
	}

	// Задач нет — секция присутствует, состояние none для обеих моделей.
	stats, err := systemsvc.ExecuteStats(db)
	if err != nil {
		t.Fatalf("ExecuteStats (no jobs): %v", err)
	}
	for _, model := range []string{store.LSARetrainModelSpec, store.LSARetrainModelDesc} {
		info, ok := stats.LSARetrain[model]
		if !ok || info.State != "none" {
			t.Fatalf("stats lsa_retrain[%s] = %+v (present=%v), want state=none", model, info, ok)
		}
	}
	health, err := systemsvc.ExecuteHealth(db)
	if err != nil {
		t.Fatalf("ExecuteHealth (no jobs): %v", err)
	}
	if health.Status != "ok" || len(health.Checks) != 4 {
		t.Fatalf("health = %+v, want ok with 4 checks", health)
	}

	// Активная задача spec: running, старт, длительность, PID.
	jobID, err := db.EnqueueLSARetrainJob(ctx, store.LSARetrainModelSpec, "fp-running")
	if err != nil {
		t.Fatalf("enqueue spec job: %v", err)
	}
	if err := db.MarkLSARetrainJobStarted(ctx, jobID, 4242); err != nil {
		t.Fatalf("mark started: %v", err)
	}
	if _, err := db.Exec(`UPDATE lsa_retrain_jobs SET started_at = NOW() - INTERVAL '3 seconds' WHERE id = $1`, jobID); err != nil {
		t.Fatalf("age started_at: %v", err)
	}
	stats, err = systemsvc.ExecuteStats(db)
	if err != nil {
		t.Fatalf("ExecuteStats (running): %v", err)
	}
	specInfo := stats.LSARetrain[store.LSARetrainModelSpec]
	if specInfo.State != store.LSARetrainStatusRunning || specInfo.StartedAt == "" ||
		specInfo.ElapsedMs < 3000 || specInfo.PID != 4242 {
		t.Fatalf("stats spec retrain = %+v, want running with started/elapsed>=3000/pid=4242", specInfo)
	}
	if descInfo := stats.LSARetrain[store.LSARetrainModelDesc]; descInfo.State != "none" {
		t.Fatalf("stats desc retrain = %+v, want none", descInfo)
	}
	health, err = systemsvc.ExecuteHealth(db)
	if err != nil {
		t.Fatalf("ExecuteHealth (running): %v", err)
	}
	if health.Status != "ok" || health.LSARetrain[store.LSARetrainModelSpec].State != store.LSARetrainStatusRunning {
		t.Fatalf("health with running retrain = %+v, want ok + running info", health)
	}

	// stats с уже записанным снапшотом показывает актуальный статус задачи.
	if ok, err := db.CompleteLSARetrainJob(ctx, jobID, "gen-done"); err != nil || !ok {
		t.Fatalf("complete job: ok=%v err=%v", ok, err)
	}
	stats, err = systemsvc.ExecuteStats(db)
	if err != nil {
		t.Fatalf("ExecuteStats (completed): %v", err)
	}
	specInfo = stats.LSARetrain[store.LSARetrainModelSpec]
	if specInfo.State != store.LSARetrainStatusCompleted || specInfo.Generation != "gen-done" {
		t.Fatalf("stats spec retrain after completion = %+v, want completed/gen-done", specInfo)
	}

	// Протухший heartbeat: отображается как failed на лету, запись не меняется.
	staleID, err := db.EnqueueLSARetrainJob(ctx, store.LSARetrainModelDesc, "fp-stale")
	if err != nil {
		t.Fatalf("enqueue desc job: %v", err)
	}
	if _, err := db.Exec(`
		UPDATE lsa_retrain_jobs
		SET started_at = NOW() - INTERVAL '3 minutes', heartbeat_at = NOW() - INTERVAL '2 minutes'
		WHERE id = $1`, staleID); err != nil {
		t.Fatalf("age stale job: %v", err)
	}
	stats, err = systemsvc.ExecuteStats(db)
	if err != nil {
		t.Fatalf("ExecuteStats (stale): %v", err)
	}
	descInfo := stats.LSARetrain[store.LSARetrainModelDesc]
	if descInfo.State != store.LSARetrainStatusFailed || descInfo.Error != "stale heartbeat" {
		t.Fatalf("stats desc retrain stale = %+v, want failed/stale heartbeat", descInfo)
	}
	raw, err := db.GetLSARetrainJob(ctx, staleID)
	if err != nil || raw == nil {
		t.Fatalf("get stale job: raw=%v err=%v", raw, err)
	}
	if raw.Status != store.LSARetrainStatusRunning {
		t.Fatalf("read-only status query mutated record: status=%q, want running", raw.Status)
	}
	health, err = systemsvc.ExecuteHealth(db)
	if err != nil {
		t.Fatalf("ExecuteHealth (stale): %v", err)
	}
	if health.Status != "ok" || health.LSARetrain[store.LSARetrainModelDesc].State != store.LSARetrainStatusFailed {
		t.Fatalf("health with stale retrain = %+v, want ok + failed info", health)
	}
	raw, _ = db.GetLSARetrainJob(ctx, staleID)
	if raw.Status != store.LSARetrainStatusRunning {
		t.Fatalf("health status query mutated record: status=%q, want running", raw.Status)
	}
}
