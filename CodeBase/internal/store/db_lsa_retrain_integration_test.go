//go:build integration

package store_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/codebase/internal/store"
	"github.com/codebase/internal/store/testutil"
)

// TestLsaRetrainSchema — InitSchemaCtx создаёт таблицу lsa_retrain_jobs с
// частичным уникальным индексом; повторный вызов идёт по fast-path.
func TestLsaRetrainSchema(t *testing.T) {
	ctx := context.Background()
	db := testutil.OpenEmpty(t)

	if err := db.InitSchemaCtx(ctx); err != nil {
		t.Fatalf("InitSchemaCtx: %v", err)
	}
	var table *string
	if err := db.QueryRowContext(ctx, `SELECT to_regclass('lsa_retrain_jobs')::text`).Scan(&table); err != nil {
		t.Fatalf("to_regclass: %v", err)
	}
	if table == nil || *table == "" {
		t.Fatal("table lsa_retrain_jobs not created")
	}
	var hasIndex bool
	if err := db.QueryRowContext(ctx, `
		SELECT EXISTS(SELECT 1 FROM pg_indexes WHERE indexname = 'idx_lsa_retrain_jobs_active_model')`).Scan(&hasIndex); err != nil {
		t.Fatalf("pg_indexes: %v", err)
	}
	if !hasIndex {
		t.Fatal("partial unique index idx_lsa_retrain_jobs_active_model not created")
	}
	// Повторный InitSchemaCtx — fast-path по маркеру версии.
	if err := db.InitSchemaCtx(ctx); err != nil {
		t.Fatalf("second InitSchemaCtx: %v", err)
	}
}

// TestLsaRetrainJobLifecycle — переходы статусов задачи: running → completed,
// running → failed, running → cancelled; после завершения можно ставить новую.
func TestLsaRetrainJobLifecycle(t *testing.T) {
	ctx := context.Background()
	db := testutil.Open(t)

	jobID, err := db.EnqueueLSARetrainJob(ctx, store.LSARetrainModelSpec, "fp-1")
	if err != nil {
		t.Fatalf("EnqueueLSARetrainJob: %v", err)
	}
	job, err := db.GetLSARetrainJob(ctx, jobID)
	if err != nil || job == nil {
		t.Fatalf("GetLSARetrainJob: %v (job=%v)", err, job)
	}
	if job.Status != store.LSARetrainStatusRunning || job.Fingerprint != "fp-1" {
		t.Fatalf("job = %+v, want running/fp-1", job)
	}

	if err := db.MarkLSARetrainJobStarted(ctx, jobID, 4242); err != nil {
		t.Fatalf("MarkLSARetrainJobStarted: %v", err)
	}
	if err := db.HeartbeatLSARetrainJob(ctx, jobID); err != nil {
		t.Fatalf("HeartbeatLSARetrainJob: %v", err)
	}
	job, _ = db.GetLSARetrainJob(ctx, jobID)
	if job.PID != 4242 {
		t.Fatalf("PID = %d, want 4242", job.PID)
	}

	ok, err := db.CompleteLSARetrainJob(ctx, jobID, "gen-1")
	if err != nil || !ok {
		t.Fatalf("CompleteLSARetrainJob: ok=%v err=%v", ok, err)
	}
	job, _ = db.GetLSARetrainJob(ctx, jobID)
	if job.Status != store.LSARetrainStatusCompleted || job.Generation != "gen-1" || job.FinishedAt.IsZero() {
		t.Fatalf("job after complete = %+v", job)
	}

	// После завершения можно ставить новую задачу.
	job2, err := db.EnqueueLSARetrainJob(ctx, store.LSARetrainModelSpec, "fp-2")
	if err != nil {
		t.Fatalf("Enqueue second job: %v", err)
	}
	if err := db.FailLSARetrainJob(ctx, job2, "svd failed"); err != nil {
		t.Fatalf("FailLSARetrainJob: %v", err)
	}
	job, _ = db.GetLSARetrainJob(ctx, job2)
	if job.Status != store.LSARetrainStatusFailed || job.Error != "svd failed" {
		t.Fatalf("job after fail = %+v", job)
	}

	job3, err := db.EnqueueLSARetrainJob(ctx, store.LSARetrainModelSpec, "fp-3")
	if err != nil {
		t.Fatalf("Enqueue third job: %v", err)
	}
	cancelled, err := db.CancelLSARetrainJob(ctx, job3)
	if err != nil || !cancelled {
		t.Fatalf("CancelLSARetrainJob: ok=%v err=%v", cancelled, err)
	}
	job, _ = db.GetLSARetrainJob(ctx, job3)
	if job.Status != store.LSARetrainStatusCancelled {
		t.Fatalf("job after cancel = %+v", job)
	}
}

// TestLsaRetrainPartialUniqueIndex — вторая активная задача на ту же модель
// отклоняется; для другой модели проходит; после завершения снова доступна.
func TestLsaRetrainPartialUniqueIndex(t *testing.T) {
	ctx := context.Background()
	db := testutil.Open(t)

	descJobID, err := db.EnqueueLSARetrainJob(ctx, store.LSARetrainModelDesc, "fp-desc")
	if err != nil {
		t.Fatalf("enqueue desc: %v", err)
	}
	if _, err := db.EnqueueLSARetrainJob(ctx, store.LSARetrainModelDesc, "fp-desc-2"); !errors.Is(err, store.ErrLSARetrainJobActive) {
		t.Fatalf("second active desc job err = %v, want ErrLSARetrainJobActive", err)
	}
	if _, err := db.EnqueueLSARetrainJob(ctx, store.LSARetrainModelSpec, "fp-spec"); err != nil {
		t.Fatalf("enqueue spec while desc active: %v", err)
	}
	if ok, err := db.CancelLSARetrainJob(ctx, descJobID); err != nil || !ok {
		t.Fatalf("CancelLSARetrainJob: ok=%v err=%v", ok, err)
	}
	if _, err := db.EnqueueLSARetrainJob(ctx, store.LSARetrainModelDesc, "fp-desc-3"); err != nil {
		t.Fatalf("enqueue desc after cancel: %v", err)
	}
}

// TestLsaRetrainReapStale — протухшая задача отображается как ошибка
// виртуально (без записи в БД) и физически переводится в failed только reap'ом.
func TestLsaRetrainReapStale(t *testing.T) {
	ctx := context.Background()
	db := testutil.Open(t)

	jobID, err := db.EnqueueLSARetrainJob(ctx, store.LSARetrainModelSpec, "fp-stale")
	if err != nil {
		t.Fatalf("enqueue: %v", err)
	}
	if _, err := db.Exec(`UPDATE lsa_retrain_jobs SET heartbeat_at = NOW() - INTERVAL '2 minutes' WHERE id = $1`, jobID); err != nil {
		t.Fatalf("age job: %v", err)
	}

	// Чтение статуса read-only: запись остаётся running, отображение — failed.
	latest, err := db.LatestLSARetrainJobs(ctx)
	if err != nil {
		t.Fatalf("LatestLSARetrainJobs: %v", err)
	}
	job := latest[store.LSARetrainModelSpec]
	if job == nil {
		t.Fatal("latest job missing")
	}
	now := time.Now()
	if job.EffectiveStatus(now) != store.LSARetrainStatusFailed {
		t.Fatalf("EffectiveStatus = %q, want failed", job.EffectiveStatus(now))
	}
	if job.EffectiveError(now) != "stale heartbeat" {
		t.Fatalf("EffectiveError = %q, want stale heartbeat", job.EffectiveError(now))
	}
	raw, err := db.GetLSARetrainJob(ctx, jobID)
	if err != nil {
		t.Fatalf("GetLSARetrainJob: %v", err)
	}
	if raw.Status != store.LSARetrainStatusRunning {
		t.Fatalf("read mutated record status = %q, want running", raw.Status)
	}

	// Reap при постановке переводит запись в failed и освобождает модель.
	reaped, err := db.ReapStaleLSARetrainJobs(ctx, store.LSARetrainModelSpec, store.LSARetrainStaleThreshold)
	if err != nil || reaped != 1 {
		t.Fatalf("ReapStaleLSARetrainJobs: reaped=%d err=%v, want 1", reaped, err)
	}
	raw, _ = db.GetLSARetrainJob(ctx, jobID)
	if raw.Status != store.LSARetrainStatusFailed || raw.Error != "stale heartbeat" {
		t.Fatalf("job after reap = %+v", raw)
	}
	if _, err := db.EnqueueLSARetrainJob(ctx, store.LSARetrainModelSpec, "fp-new"); err != nil {
		t.Fatalf("enqueue after reap: %v", err)
	}
}

// TestLsaRetrainCancelLosesToPublish — отмена, поступившая после захвата
// строки задачи транзакцией публикации (SELECT ... FOR UPDATE), проигрывает
// публикации: отмена ждёт освобождения строки и после completed не находит
// активную задачу (ok=false), задача остаётся completed с поколением.
func TestLsaRetrainCancelLosesToPublish(t *testing.T) {
	ctx := context.Background()
	db := testutil.Open(t)

	jobID, err := db.EnqueueLSARetrainJob(ctx, store.LSARetrainModelSpec, "fp-race")
	if err != nil {
		t.Fatalf("enqueue: %v", err)
	}

	// Транзакция публикации удерживает строку задачи (SELECT ... FOR UPDATE).
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatalf("begin tx: %v", err)
	}
	defer func() { _ = tx.Rollback() }()
	var status string
	if err := tx.QueryRowContext(ctx, `SELECT status FROM lsa_retrain_jobs WHERE id = $1 FOR UPDATE`, jobID).Scan(&status); err != nil {
		t.Fatalf("lock job row: %v", err)
	}

	// Отмена блокируется на строке, удерживаемой публикацией.
	type cancelRes struct {
		ok  bool
		err error
	}
	cancelResult := make(chan cancelRes, 1)
	go func() {
		ok, err := db.CancelLSARetrainJob(ctx, jobID)
		cancelResult <- cancelRes{ok: ok, err: err}
	}()
	select {
	case res := <-cancelResult:
		t.Fatalf("cancel finished while publish tx held the job row: ok=%v err=%v", res.ok, res.err)
	case <-time.After(150 * time.Millisecond):
	}

	// Публикация завершается: поколение + completed.
	if _, err := tx.ExecContext(ctx, `
		UPDATE lsa_retrain_jobs SET status = $2, generation = 'gen-win', finished_at = NOW()
		WHERE id = $1`, jobID, store.LSARetrainStatusCompleted); err != nil {
		t.Fatalf("complete in tx: %v", err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatalf("commit publish tx: %v", err)
	}

	res := <-cancelResult
	if res.err != nil {
		t.Fatalf("cancel err: %v", res.err)
	}
	if res.ok {
		t.Fatal("cancel must lose after publish completed (ok=true)")
	}
	job, err := db.GetLSARetrainJob(ctx, jobID)
	if err != nil || job == nil {
		t.Fatalf("get job: job=%v err=%v", job, err)
	}
	if job.Status != store.LSARetrainStatusCompleted || job.Generation != "gen-win" {
		t.Fatalf("job after race = %+v, want completed/gen-win", job)
	}
}

// TestLsaRetrainPublishForJob — публикация с удержанием строки задачи:
// активная задача становится completed с поколением; отменённая — не
// публикуется (claimed=false).
func TestLsaRetrainPublishForJob(t *testing.T) {
	ctx := context.Background()
	db := testutil.Open(t)

	jobID, err := db.EnqueueLSARetrainJob(ctx, store.LSARetrainModelSpec, "fp-pub")
	if err != nil {
		t.Fatalf("enqueue: %v", err)
	}
	claimed, err := db.PublishSpecLSAGenerationForJob(ctx, jobID, "gen-pub", nil, nil)
	if err != nil || !claimed {
		t.Fatalf("PublishSpecLSAGenerationForJob: claimed=%v err=%v", claimed, err)
	}
	job, _ := db.GetLSARetrainJob(ctx, jobID)
	if job.Status != store.LSARetrainStatusCompleted || job.Generation != "gen-pub" {
		t.Fatalf("job after publish = %+v", job)
	}

	// Отменённая задача публиковать не может.
	jobID2, err := db.EnqueueLSARetrainJob(ctx, store.LSARetrainModelDesc, "fp-cancel")
	if err != nil {
		t.Fatalf("enqueue desc: %v", err)
	}
	if _, err := db.CancelLSARetrainJob(ctx, jobID2); err != nil {
		t.Fatalf("cancel: %v", err)
	}
	claimed, err = db.PublishDescLSAGenerationForJob(ctx, jobID2, "gen-cancel", nil, nil)
	if err != nil {
		t.Fatalf("PublishDescLSAGenerationForJob on cancelled: %v", err)
	}
	if claimed {
		t.Fatal("cancelled job published generation")
	}
	job, _ = db.GetLSARetrainJob(ctx, jobID2)
	if job.Status != store.LSARetrainStatusCancelled {
		t.Fatalf("cancelled job status = %q", job.Status)
	}
}
