//go:build integration

package indexer

import (
	"context"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/codebase/internal/config"
	"github.com/codebase/internal/model"
	"github.com/codebase/internal/store"
)

// enableSpecLSATestConfig включает spec-LSA на маленьком корпусе; sidecar-файлы
// создаются в каталоге теста, по завершении глобальная конфигурация
// возвращается к прежней.
func enableSpecLSATestConfig(t *testing.T, root string, minCorpus, threshold int) {
	t.Helper()
	oldConfigFile := config.GetConfigFile()
	oldCfg := config.Get()
	var oldCfgCopy config.Config
	if oldCfg != nil {
		oldCfgCopy = *oldCfg
	}
	config.CreateDefault(root)
	cfg := config.Get()
	cfg.Spec.LSAEnabled = true
	cfg.Spec.LSAMinCorpus = minCorpus
	cfg.Spec.LSAMinDF = 1
	cfg.Spec.LSAMaxDF = 1
	cfg.Spec.LSAK = 1
	cfg.Spec.LSARetrainThreshold = &threshold
	config.SetConfigFile(filepath.Join(root, "codebase.toml"))
	t.Cleanup(func() {
		config.SetConfigFile(oldConfigFile)
		if current := config.Get(); current != nil {
			if oldCfg != nil {
				*current = oldCfgCopy
			} else {
				current.Spec.LSAEnabled = false
			}
		}
	})
}

// writeMiniSpecs создаёт в корне openspec-конфигурацию и две спеки.
func writeMiniSpecs(t *testing.T, root string) {
	t.Helper()
	specDir := filepath.Join(root, "openspec", "specs")
	for _, name := range []string{"first", "second"} {
		if err := os.MkdirAll(filepath.Join(specDir, name), 0o755); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.WriteFile(filepath.Join(root, "openspec", "config.yaml"), []byte("schema: spec-driven\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"first", "second"} {
		content := "# " + name + "\n\n## Purpose\n\nPurpose " + name + ".\n\n## Requirements\n\n### Requirement: " + name +
			"\nSystem SHALL support " + name + ".\n\n#### Scenario: Main\n- **WHEN** action\n- **THEN** result\n"
		if err := os.WriteFile(filepath.Join(specDir, name, "spec.md"), []byte(content), 0o644); err != nil {
			t.Fatal(err)
		}
	}
}

// specLSANoteByPipeline — заметка под-стадии spec-lsa в отчёте прогона.
func specLSANoteByPipeline(t *testing.T, stats *model.ScanStats) string {
	t.Helper()
	if stats == nil {
		t.Fatal("pipeline returned nil stats")
	}
	return substageTimingOf(t, stats.PostSubstageMs, "spec-lsa").Note
}

// TestSpecLSAOutcomesThroughPipeline — исходы решения spec-LSA видны в
// заметке отчёта (дизайн D6): первый прогон — enqueued (фоновая задача без
// синхронного обучения), после фоновой публикации повторный прогон без
// изменений — skipped: corpus unchanged, изменение ниже порога — deferred.
func TestSpecLSAOutcomesThroughPipeline(t *testing.T) {
	idx, root := newTestIndexer(t)
	idx.config.Indexer.IncludePatterns = []string{"*.sql", "*.js", "*.xml", "*.h", "*.smf", "*.md", "*.yaml"}
	writeMiniSpecs(t, root)
	enableSpecLSATestConfig(t, root, 1, 10)
	ctx := context.Background()

	spawned := 0
	idx.spawnLSARetrain = func(model string, jobID int64) error {
		spawned++
		return nil
	}

	initStats, err := idx.InitCtx(ctx, root, 1)
	if err != nil {
		t.Fatalf("InitCtx: %v", err)
	}
	if got := specLSANoteByPipeline(t, initStats); got != "enqueued" {
		t.Fatalf("spec-lsa note after first run = %q, want enqueued", got)
	}
	if spawned != 1 {
		t.Fatalf("spawned = %d, want 1", spawned)
	}
	// Синхронного обучения нет: модель появляется только после фоновой задачи.
	if _, err := os.Stat(config.SpecLSAModelPath()); err == nil {
		t.Fatal("spec LSA model не должен создаваться в пост-обработке (обучение фоновое)")
	}
	job, err := idx.db.ActiveLSARetrainJob(ctx, store.LSARetrainModelSpec)
	if err != nil || job == nil {
		t.Fatalf("active spec job: job=%v err=%v", job, err)
	}
	if job.Status != store.LSARetrainStatusRunning {
		t.Fatalf("job status = %q, want running", job.Status)
	}

	// Обработчик фоновой задачи (как в процессе lsa-retrain) публикует поколение.
	if err := RunLSARetrainJob(ctx, idx.db, config.Get(), job.ID, io.Discard); err != nil {
		t.Fatalf("RunLSARetrainJob: %v", err)
	}
	jobDone, _ := idx.db.GetLSARetrainJob(ctx, job.ID)
	if jobDone.Status != store.LSARetrainStatusCompleted || jobDone.Generation == "" {
		t.Fatalf("job after run = %+v, want completed with generation", jobDone)
	}

	noopStats, err := idx.UpdateCtx(ctx, root, true, 1)
	if err != nil {
		t.Fatalf("no-op UpdateCtx: %v", err)
	}
	if got := specLSANoteByPipeline(t, noopStats); got != "skipped: corpus unchanged" {
		t.Fatalf("spec-lsa note after no-op update = %q, want skipped: corpus unchanged", got)
	}

	// Дополнительное требование меняет корпус (fingerprint), но накопленный
	// ниже порога: требование + сценарий = 2 изменения против порога 10.
	secondPath := filepath.Join(root, "openspec", "specs", "second", "spec.md")
	extra := "\n### Requirement: extra\nSystem SHALL support extra notes.\n\n#### Scenario: Extra\n- **WHEN** action\n- **THEN** result\n"
	if err := os.WriteFile(secondPath, []byte("# second\n\n## Purpose\n\nPurpose second.\n\n## Requirements\n\n### Requirement: second\nSystem SHALL support second.\n\n#### Scenario: Main\n- **WHEN** action\n- **THEN** result\n"+extra), 0o644); err != nil {
		t.Fatal(err)
	}
	deferredStats, err := idx.UpdateCtx(ctx, root, true, 1)
	if err != nil {
		t.Fatalf("UpdateCtx with change: %v", err)
	}
	if got := specLSANoteByPipeline(t, deferredStats); !strings.HasPrefix(got, "deferred: pending ") || !strings.HasSuffix(got, "/10)") {
		t.Fatalf("spec-lsa note below threshold = %q, want deferred: pending N%% (M/10)", got)
	}
	// Счётчики прогона — все сущности переиндексированного файла (2+2);
	// порог 10 не достигнут.
	if deferredStats.SpecRequirements != 2 || deferredStats.SpecScenarios != 2 {
		t.Fatalf("changed run requirements/scenarios = %d/%d, want 2/2", deferredStats.SpecRequirements, deferredStats.SpecScenarios)
	}
	if spawned != 1 {
		t.Fatalf("spawned after skip/defer = %d, want 1 (новая задача не ставится)", spawned)
	}
}

// TestSpecLSAOutcomesCorpusBranches — исходы веток корпуса без переобучения:
// пустой корпус и корпус меньше минимума закрывают под-стадию заметкой
// skipped, деталь живой строки совпадает с заметкой отчёта.
func TestSpecLSAOutcomesCorpusBranches(t *testing.T) {
	ctx := context.Background()

	emptyIdx, emptyRoot := newTestIndexer(t)
	enableSpecLSATestConfig(t, emptyRoot, 1, 10)
	emptyCollector := newStatsCollector(false)
	emptyIdx.postProcessSpecLSA(ctx, emptyCollector)
	emptyTiming := substageTimingOf(t, emptyCollector.SubstageTimings(), "spec-lsa")
	if emptyTiming.Note != "skipped: empty corpus" {
		t.Fatalf("empty corpus note = %q, want skipped: empty corpus", emptyTiming.Note)
	}
	if got := emptyCollector.Snapshot().PostDone; got != 1 {
		t.Fatalf("PostDone after early exit = %d, want 1", got)
	}

	smallIdx, smallRoot := newTestIndexer(t)
	smallIdx.config.Indexer.IncludePatterns = []string{"*.sql", "*.js", "*.xml", "*.h", "*.smf", "*.md", "*.yaml"}
	writeMiniSpecs(t, smallRoot)
	enableSpecLSATestConfig(t, smallRoot, 10, 10)
	if _, err := smallIdx.InitCtx(ctx, smallRoot, 1); err != nil {
		t.Fatalf("InitCtx: %v", err)
	}
	smallCollector := newStatsCollector(false)
	smallIdx.postProcessSpecLSA(ctx, smallCollector)
	smallTiming := substageTimingOf(t, smallCollector.SubstageTimings(), "spec-lsa")
	if smallTiming.Note != "skipped: small corpus" {
		t.Fatalf("small corpus note = %q, want skipped: small corpus", smallTiming.Note)
	}
}

// TestSpecLSADisabledNote — выключенное в конфигурации обучение закрывает
// под-стадию в ранней ветке с исходом skipped: disabled.
func TestSpecLSADisabledNote(t *testing.T) {
	idx, root := newTestIndexer(t)
	enableSpecLSATestConfig(t, root, 1, 10)
	config.Get().Spec.LSAEnabled = false
	collector := newStatsCollector(false)
	idx.postProcessSpecLSA(context.Background(), collector)
	if got := substageTimingOf(t, collector.SubstageTimings(), "spec-lsa").Note; got != "skipped: disabled" {
		t.Fatalf("disabled note = %q, want skipped: disabled", got)
	}
}
