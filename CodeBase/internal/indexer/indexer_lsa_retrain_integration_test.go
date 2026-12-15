//go:build integration

package indexer

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/codebase/internal/config"
	"github.com/codebase/internal/specfts"
	"github.com/codebase/internal/store"
)

type spawnedRetrain struct {
	model string
	jobID int64
}

// newMiniSpecLSAIndexer — индексатор с двумя мини-спеками и включённой
// spec-LSA; spawn фонового процесса подменён записью в spawns.
func newMiniSpecLSAIndexer(t *testing.T, threshold int, spawns *[]spawnedRetrain) (*Indexer, string) {
	t.Helper()
	idx, root := newTestIndexer(t)
	idx.config.Indexer.IncludePatterns = []string{"*.sql", "*.js", "*.xml", "*.h", "*.smf", "*.md", "*.yaml"}
	writeMiniSpecs(t, root)
	enableSpecLSATestConfig(t, root, 1, threshold)
	idx.spawnLSARetrain = func(model string, jobID int64) error {
		*spawns = append(*spawns, spawnedRetrain{model: model, jobID: jobID})
		return nil
	}
	return idx, root
}

// TestPostProcessSpecLSA_AlreadyRunningAndCancelRebuild — координация с
// активной задачей (design D3/D4): неизменный корпус не перезапускает
// активную задачу (already-running, state и долг не меняются); изменившийся
// корпус отменяет активную задачу и ставит новую.
func TestPostProcessSpecLSA_AlreadyRunningAndCancelRebuild(t *testing.T) {
	var spawns []spawnedRetrain
	idx, root := newMiniSpecLSAIndexer(t, 10, &spawns)
	ctx := context.Background()

	if _, err := idx.InitCtx(ctx, root, 1); err != nil {
		t.Fatalf("InitCtx: %v", err)
	}
	if len(spawns) != 1 || spawns[0].model != store.LSARetrainModelSpec {
		t.Fatalf("spawns after init = %+v, want 1 spec spawn", spawns)
	}
	firstJobID := spawns[0].jobID
	statePath := config.SpecLSAStatePath()
	st1, err := specfts.LoadLSAState(statePath)
	if err != nil || st1 == nil || st1.RetryFingerprint == "" {
		t.Fatalf("state after init = %+v, err=%v", st1, err)
	}

	// Неизменный корпус: та же задача продолжает выполняться.
	noopStats, err := idx.UpdateCtx(ctx, root, true, 1)
	if err != nil {
		t.Fatalf("no-op UpdateCtx: %v", err)
	}
	if got := specLSANoteByPipeline(t, noopStats); got != "already-running" {
		t.Fatalf("spec-lsa note on unchanged corpus with active job = %q, want already-running", got)
	}
	if len(spawns) != 1 {
		t.Fatalf("spawns after already-running = %d, want 1", len(spawns))
	}
	st2, _ := specfts.LoadLSAState(statePath)
	if st2 == nil || st2.RetryFingerprint != st1.RetryFingerprint || st2.Pending != st1.Pending || st2.Generation != st1.Generation {
		t.Fatalf("state after already-running = %+v, want unchanged %+v", st2, st1)
	}
	active, err := idx.db.ActiveLSARetrainJob(ctx, store.LSARetrainModelSpec)
	if err != nil || active == nil || active.ID != firstJobID {
		t.Fatalf("active job = %+v err=%v, want id=%d", active, err, firstJobID)
	}
	var total int
	if err := idx.db.QueryRow(`SELECT count(*) FROM lsa_retrain_jobs WHERE model = $1`, store.LSARetrainModelSpec).Scan(&total); err != nil {
		t.Fatalf("count jobs: %v", err)
	}
	if total != 1 {
		t.Fatalf("jobs total = %d, want 1 (вторая активная задача не создаётся)", total)
	}

	// Изменившийся корпус отменяет активную задачу и ставит новую.
	firstPath := filepath.Join(root, "openspec", "specs", "first", "spec.md")
	extra := "\n### Requirement: extra\nSystem SHALL support extra notes.\n\n#### Scenario: Extra\n- **WHEN** action\n- **THEN** result\n"
	content := "# first\n\n## Purpose\n\nPurpose first.\n\n## Requirements\n\n### Requirement: first\nSystem SHALL support first.\n\n#### Scenario: Main\n- **WHEN** action\n- **THEN** result\n" + extra
	if err := os.WriteFile(firstPath, []byte(content), 0o644); err != nil {
		t.Fatal(err)
	}
	changedStats, err := idx.UpdateCtx(ctx, root, true, 1)
	if err != nil {
		t.Fatalf("changed UpdateCtx: %v", err)
	}
	if got := specLSANoteByPipeline(t, changedStats); got != "enqueued" {
		t.Fatalf("spec-lsa note with changed corpus = %q, want enqueued", got)
	}
	if len(spawns) != 2 {
		t.Fatalf("spawns after changed corpus = %d, want 2", len(spawns))
	}
	oldJob, err := idx.db.GetLSARetrainJob(ctx, firstJobID)
	if err != nil || oldJob == nil || oldJob.Status != store.LSARetrainStatusCancelled {
		t.Fatalf("old job = %+v err=%v, want cancelled", oldJob, err)
	}
	newJob, err := idx.db.ActiveLSARetrainJob(ctx, store.LSARetrainModelSpec)
	if err != nil || newJob == nil || newJob.ID == firstJobID || newJob.Status != store.LSARetrainStatusRunning {
		t.Fatalf("new active job = %+v err=%v", newJob, err)
	}
	if newJob.Fingerprint == st1.RetryFingerprint {
		t.Fatal("new job fingerprint must differ from cancelled job fingerprint")
	}
	st3, _ := specfts.LoadLSAState(statePath)
	if st3 == nil || st3.RetryFingerprint != newJob.Fingerprint {
		t.Fatalf("state after rebuild = %+v, want retry fingerprint=%s", st3, newJob.Fingerprint)
	}
}

// TestPostProcessSpecLSA_SpawnFailureRetry — ошибка запуска фонового процесса:
// исход failed: spawn, задача failed, маркер попытки сохранён; следующий
// прогон повторяет постановку.
func TestPostProcessSpecLSA_SpawnFailureRetry(t *testing.T) {
	idx, root := newTestIndexer(t)
	idx.config.Indexer.IncludePatterns = []string{"*.sql", "*.js", "*.xml", "*.h", "*.smf", "*.md", "*.yaml"}
	writeMiniSpecs(t, root)
	enableSpecLSATestConfig(t, root, 1, 0)
	ctx := context.Background()

	calls := 0
	idx.spawnLSARetrain = func(model string, jobID int64) error {
		calls++
		if calls == 1 {
			return errors.New("boom")
		}
		return nil
	}

	initStats, err := idx.InitCtx(ctx, root, 1)
	if err != nil {
		t.Fatalf("InitCtx: %v", err)
	}
	if got := specLSANoteByPipeline(t, initStats); got != "failed: spawn" {
		t.Fatalf("spec-lsa note after spawn failure = %q, want failed: spawn", got)
	}
	latest, err := idx.db.LatestLSARetrainJobs(ctx)
	if err != nil {
		t.Fatalf("LatestLSARetrainJobs: %v", err)
	}
	job := latest[store.LSARetrainModelSpec]
	if job == nil || job.Status != store.LSARetrainStatusFailed || !strings.Contains(job.Error, "spawn: boom") {
		t.Fatalf("job after spawn failure = %+v, want failed with spawn error", job)
	}
	st, _ := specfts.LoadLSAState(config.SpecLSAStatePath())
	if st == nil || st.RetryFingerprint == "" {
		t.Fatalf("state after spawn failure = %+v, want RetryFingerprint marker", st)
	}

	// Следующий прогон повторяет попытку — новая задача создаётся.
	retryStats, err := idx.UpdateCtx(ctx, root, true, 1)
	if err != nil {
		t.Fatalf("UpdateCtx after spawn failure: %v", err)
	}
	if got := specLSANoteByPipeline(t, retryStats); got != "enqueued" {
		t.Fatalf("spec-lsa note on retry = %q, want enqueued", got)
	}
	if calls != 2 {
		t.Fatalf("spawn calls = %d, want 2", calls)
	}
	active, _ := idx.db.ActiveLSARetrainJob(ctx, store.LSARetrainModelSpec)
	if active == nil || active.Status != store.LSARetrainStatusRunning {
		t.Fatalf("active job after retry = %+v, want running", active)
	}
}

// TestEnqueueLSARetrain_ConcurrentEnqueue — конкурентная постановка одной
// модели: ровно одна задача создаётся, остальные получают already-running
// (в т.ч. через конфликт частичного уникального индекса); прогон не падает.
func TestEnqueueLSARetrain_ConcurrentEnqueue(t *testing.T) {
	idx, _ := newTestIndexer(t)
	ctx := context.Background()

	var spawnCount atomic.Int32
	idx.spawnLSARetrain = func(model string, jobID int64) error {
		spawnCount.Add(1)
		return nil
	}

	const workers = 6
	outcomes := make(chan string, workers)
	start := make(chan struct{})
	var wg sync.WaitGroup
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			outcomes <- idx.enqueueLSARetrain(ctx, store.LSARetrainModelSpec, "fp-concurrent", nil)
		}()
	}
	close(start)
	wg.Wait()
	close(outcomes)

	enqueued, alreadyRunning := 0, 0
	for o := range outcomes {
		switch o {
		case lsaOutcomeEnqueued:
			enqueued++
		case lsaOutcomeAlreadyRunning:
			alreadyRunning++
		default:
			t.Errorf("unexpected enqueue outcome %q", o)
		}
	}
	if enqueued != 1 || alreadyRunning != workers-1 {
		t.Fatalf("outcomes enqueued=%d already-running=%d, want 1/%d", enqueued, alreadyRunning, workers-1)
	}
	if got := spawnCount.Load(); got != 1 {
		t.Fatalf("spawn count = %d, want 1", got)
	}
	var activeCount int
	if err := idx.db.QueryRow(`SELECT count(*) FROM lsa_retrain_jobs WHERE model = $1 AND status = $2`,
		store.LSARetrainModelSpec, store.LSARetrainStatusRunning).Scan(&activeCount); err != nil {
		t.Fatalf("count active: %v", err)
	}
	if activeCount != 1 {
		t.Fatalf("active jobs = %d, want 1", activeCount)
	}
}

// TestRunLSARetrainJob_SpecPublishesGeneration — обработчик фоновой задачи
// (без detached-запуска) доводит spec-задачу до completed: публикует новое
// поколение, пишет sidecar-модель и state, сбрасывает долг; лог содержит
// размеры корпуса, матрицы, пик памяти и тайминги шагов (design D8).
func TestRunLSARetrainJob_SpecPublishesGeneration(t *testing.T) {
	var spawns []spawnedRetrain
	idx, root := newMiniSpecLSAIndexer(t, 0, &spawns)
	ctx := context.Background()

	if _, err := idx.InitCtx(ctx, root, 1); err != nil {
		t.Fatalf("InitCtx: %v", err)
	}
	if len(spawns) != 1 {
		t.Fatalf("spawns after init = %d, want 1", len(spawns))
	}
	jobID := spawns[0].jobID

	// Долг до публикации сохраняется при постановке (Pending не сбрасывается).
	statePath := config.SpecLSAStatePath()
	st, err := specfts.LoadLSAState(statePath)
	if err != nil || st == nil || st.RetryFingerprint == "" {
		t.Fatalf("state after enqueue = %+v err=%v", st, err)
	}
	st.Pending = 7
	if err := specfts.SaveLSAState(statePath, st); err != nil {
		t.Fatalf("save state with pending: %v", err)
	}

	var logBuf strings.Builder
	if err := RunLSARetrainJob(ctx, idx.db, config.Get(), jobID, &logBuf); err != nil {
		t.Fatalf("RunLSARetrainJob: %v", err)
	}
	job, err := idx.db.GetLSARetrainJob(ctx, jobID)
	if err != nil || job == nil {
		t.Fatalf("get job: job=%v err=%v", job, err)
	}
	if job.Status != store.LSARetrainStatusCompleted || job.Generation == "" || job.PID != os.Getpid() || job.FinishedAt.IsZero() {
		t.Fatalf("job after run = %+v, want completed with generation and pid", job)
	}
	stAfter, err := specfts.LoadLSAState(statePath)
	if err != nil || stAfter == nil {
		t.Fatalf("load state after run: state=%v err=%v", stAfter, err)
	}
	if stAfter.Generation != job.Generation || stAfter.Fingerprint != job.Generation ||
		stAfter.RetryFingerprint != "" || stAfter.Pending != 0 || stAfter.TrainedAt.IsZero() {
		t.Fatalf("state after publish = %+v, want generation=%s and reset debt", stAfter, job.Generation)
	}
	if _, err := os.Stat(config.SpecLSAModelPath()); err != nil {
		t.Fatalf("spec LSA model missing after publish: %v", err)
	}
	has, err := idx.db.HasSpecLSAGeneration(ctx, job.Generation)
	if err != nil || !has {
		t.Fatalf("HasSpecLSAGeneration(%s) = %v err=%v, want true", job.Generation, has, err)
	}
	var embeddings int
	if err := idx.db.QueryRow(`SELECT count(*) FROM spec_embeddings WHERE generation = $1`, job.Generation).Scan(&embeddings); err != nil {
		t.Fatalf("count spec embeddings: %v", err)
	}
	if embeddings != 2 {
		t.Fatalf("spec embeddings = %d, want 2 (две мини-спеки)", embeddings)
	}

	logText := logBuf.String()
	for _, want := range []string{
		"step corpus:", "step vocab:", "step tfidf:", "dense=", "step svd:",
		"step embeddings:", "step publish:", "summary:", "peak heap=", "result=completed",
	} {
		if !strings.Contains(logText, want) {
			t.Fatalf("lsa-retrain log missing %q:\n%s", want, logText)
		}
	}

	// После публикации оценка видит актуальное поколение и идемпотентно проходит.
	collector := newStatsCollector(false)
	idx.postProcessSpecLSA(ctx, collector)
	if got := substageTimingOf(t, collector.SubstageTimings(), "spec-lsa").Note; got != "skipped: corpus unchanged" {
		t.Fatalf("spec-lsa note after publish = %q, want skipped: corpus unchanged", got)
	}
	if len(spawns) != 1 {
		t.Fatalf("spawns after publish = %d, want 1", len(spawns))
	}
}

// TestRunLSARetrainJob_CancelBeforePublish — отмена до критической секции
// публикации (design D5): воркер не публикует поколение, долг сохраняется;
// кооперативная отмена между шагами обучения прекращает обучение.
func TestRunLSARetrainJob_CancelBeforePublish(t *testing.T) {
	var spawns []spawnedRetrain
	idx, root := newMiniSpecLSAIndexer(t, 0, &spawns)
	ctx := context.Background()

	if _, err := idx.InitCtx(ctx, root, 1); err != nil {
		t.Fatalf("InitCtx: %v", err)
	}
	if len(spawns) != 1 {
		t.Fatalf("spawns after init = %d, want 1", len(spawns))
	}
	jobID := spawns[0].jobID
	statePath := config.SpecLSAStatePath()
	st, err := specfts.LoadLSAState(statePath)
	if err != nil || st == nil {
		t.Fatalf("load state: %+v err=%v", st, err)
	}
	st.Pending = 5
	if err := specfts.SaveLSAState(statePath, st); err != nil {
		t.Fatalf("save state: %v", err)
	}

	// 1) Задача отменена до запуска воркера: воркер ничего не публикует.
	cancelled, err := idx.db.CancelLSARetrainJob(ctx, jobID)
	if err != nil || !cancelled {
		t.Fatalf("CancelLSARetrainJob: ok=%v err=%v", cancelled, err)
	}
	var logBuf strings.Builder
	if err := RunLSARetrainJob(ctx, idx.db, config.Get(), jobID, &logBuf); err != nil {
		t.Fatalf("RunLSARetrainJob on cancelled job: %v", err)
	}
	if !strings.Contains(logBuf.String(), "not running") {
		t.Fatalf("log on cancelled job does not mention not running:\n%s", logBuf.String())
	}
	if _, err := os.Stat(config.SpecLSAModelPath()); err == nil {
		t.Fatal("cancelled job must not create model file")
	}
	var embeddings int
	if err := idx.db.QueryRow(`SELECT count(*) FROM spec_embeddings`).Scan(&embeddings); err != nil {
		t.Fatalf("count spec embeddings: %v", err)
	}
	if embeddings != 0 {
		t.Fatalf("spec embeddings after cancelled job = %d, want 0", embeddings)
	}
	stAfter, _ := specfts.LoadLSAState(statePath)
	if stAfter == nil || stAfter.Pending != 5 || stAfter.RetryFingerprint == "" {
		t.Fatalf("state after cancelled job = %+v, want debt preserved (pending=5, retry marker)", stAfter)
	}
	job, _ := idx.db.GetLSARetrainJob(ctx, jobID)
	if job.Status != store.LSARetrainStatusCancelled {
		t.Fatalf("job status after cancelled run = %q, want cancelled", job.Status)
	}

	// 2) Следующий прогон снова ставит задачу; кооперативная отмена между
	//    шагами обучения прекращает обучение без публикации.
	collector := newStatsCollector(false)
	idx.postProcessSpecLSA(ctx, collector)
	if got := substageTimingOf(t, collector.SubstageTimings(), "spec-lsa").Note; got != "enqueued" {
		t.Fatalf("spec-lsa note on retry after cancel = %q, want enqueued", got)
	}
	active, err := idx.db.ActiveLSARetrainJob(ctx, store.LSARetrainModelSpec)
	if err != nil || active == nil {
		t.Fatalf("active job after retry: job=%v err=%v", active, err)
	}
	var trainLog strings.Builder
	logger := newLSARetrainLogger(&trainLog)
	calls := 0
	err = trainSpecLSAJob(ctx, idx.db, config.Get(), active, logger, func() bool {
		calls++
		return calls >= 3
	})
	if !errors.Is(err, errLSARetrainCancelled) {
		t.Fatalf("trainSpecLSAJob err = %v, want errLSARetrainCancelled", err)
	}
	if calls != 3 {
		t.Fatalf("checkCancelled calls = %d, want 3", calls)
	}
	if !strings.Contains(trainLog.String(), "step vocab:") {
		t.Fatalf("train log missing vocab step:\n%s", trainLog.String())
	}
	if _, err := os.Stat(config.SpecLSAModelPath()); err == nil {
		t.Fatal("cooperatively cancelled training must not create model file")
	}
	if err := idx.db.QueryRow(`SELECT count(*) FROM spec_embeddings`).Scan(&embeddings); err != nil {
		t.Fatalf("count spec embeddings after cooperative cancel: %v", err)
	}
	if embeddings != 0 {
		t.Fatalf("spec embeddings after cooperative cancel = %d, want 0", embeddings)
	}
}

// TestPostProcessSpecLSA_StaleReapAndRetry — протухший heartbeat: следующий
// прогон физически переводит старую задачу в failed (stale heartbeat), ставит
// новую задачу; накопленный долг сохраняется и попытка повторяется.
func TestPostProcessSpecLSA_StaleReapAndRetry(t *testing.T) {
	var spawns []spawnedRetrain
	idx, root := newMiniSpecLSAIndexer(t, 10, &spawns)
	ctx := context.Background()

	if _, err := idx.InitCtx(ctx, root, 1); err != nil {
		t.Fatalf("InitCtx: %v", err)
	}
	if len(spawns) != 1 {
		t.Fatalf("spawns after init = %d, want 1", len(spawns))
	}
	oldJobID := spawns[0].jobID
	statePath := config.SpecLSAStatePath()
	st, err := specfts.LoadLSAState(statePath)
	if err != nil || st == nil {
		t.Fatalf("load state: %+v err=%v", st, err)
	}
	st.Pending = 4
	if err := specfts.SaveLSAState(statePath, st); err != nil {
		t.Fatalf("save state: %v", err)
	}
	// Искусственно устаревший heartbeat (процесс погиб).
	if _, err := idx.db.Exec(`UPDATE lsa_retrain_jobs SET heartbeat_at = NOW() - INTERVAL '2 minutes' WHERE id = $1`, oldJobID); err != nil {
		t.Fatalf("age heartbeat: %v", err)
	}

	stats, err := idx.UpdateCtx(ctx, root, true, 1)
	if err != nil {
		t.Fatalf("UpdateCtx after stale job: %v", err)
	}
	if got := specLSANoteByPipeline(t, stats); got != "enqueued" {
		t.Fatalf("spec-lsa note after stale job = %q, want enqueued", got)
	}
	if len(spawns) != 2 {
		t.Fatalf("spawns after stale reap = %d, want 2", len(spawns))
	}
	oldJob, err := idx.db.GetLSARetrainJob(ctx, oldJobID)
	if err != nil || oldJob == nil || oldJob.Status != store.LSARetrainStatusFailed || oldJob.Error != "stale heartbeat" {
		t.Fatalf("old job after reap = %+v err=%v, want failed/stale heartbeat", oldJob, err)
	}
	newJob, err := idx.db.ActiveLSARetrainJob(ctx, store.LSARetrainModelSpec)
	if err != nil || newJob == nil || newJob.ID == oldJobID || newJob.Status != store.LSARetrainStatusRunning {
		t.Fatalf("new active job = %+v err=%v", newJob, err)
	}
	stAfter, _ := specfts.LoadLSAState(statePath)
	if stAfter == nil || stAfter.Pending != 4 || stAfter.RetryFingerprint != newJob.Fingerprint {
		t.Fatalf("state after stale retry = %+v, want pending=4 and retry=%s", stAfter, newJob.Fingerprint)
	}
}
