package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/lib/pq"
)

// Фоновые задачи переобучения LSA (change lsa-retrain-off-critical-path).
const (
	LSARetrainModelSpec = "spec"
	LSARetrainModelDesc = "desc"

	LSARetrainStatusRunning   = "running"
	LSARetrainStatusCompleted = "completed"
	LSARetrainStatusFailed    = "failed"
	LSARetrainStatusCancelled = "cancelled"

	// LSARetrainHeartbeatInterval — интервал обновления heartbeat фоновым процессом.
	LSARetrainHeartbeatInterval = 10 * time.Second
	// LSARetrainStaleThreshold — порог устаревания heartbeat: задача в статусе
	// running с heartbeat старше порога считается мёртвой.
	LSARetrainStaleThreshold = 60 * time.Second
)

// LSARetrainStatusInfo — статус фонового переобучения LSA-модели для показа
// в stats/health (design D7 change lsa-retrain-off-critical-path).
// Протухший heartbeat отображается как failed на лету, без записи в БД.
type LSARetrainStatusInfo struct {
	State      string `json:"state"`                // running | completed | failed | cancelled | none
	StartedAt  string `json:"started_at,omitempty"` // RFC3339 время старта
	ElapsedMs  int64  `json:"elapsed_ms,omitempty"` // длительность: для running — от старта до now
	Generation string `json:"generation,omitempty"` // опубликованное поколение
	Error      string `json:"error,omitempty"`      // текст ошибки (в т.ч. stale heartbeat)
	PID        int    `json:"pid,omitempty"`        // PID фонового процесса
}

// ErrLSARetrainJobActive возвращается при попытке поставить вторую активную
// задачу на модель (конфликт частичного уникального индекса).
var ErrLSARetrainJobActive = errors.New("lsa retrain job already active for model")

// LSARetrainJob — запись фоновой задачи переобучения LSA-модели.
type LSARetrainJob struct {
	ID          int64
	Model       string
	Status      string
	PID         int
	StartedAt   time.Time
	HeartbeatAt time.Time
	Fingerprint string
	Generation  string
	Error       string
	FinishedAt  time.Time
}

// Stale сообщает, что задача в статусе running имеет устаревший heartbeat.
// Виртуальная проверка: запись не изменяется (read-only).
func (j *LSARetrainJob) Stale(now time.Time) bool {
	if j == nil || j.Status != LSARetrainStatusRunning {
		return false
	}
	return now.Sub(j.HeartbeatAt) > LSARetrainStaleThreshold
}

// EffectiveStatus — статус для отображения: протухшая running-задача
// показывается как failed (без записи в БД).
func (j *LSARetrainJob) EffectiveStatus(now time.Time) string {
	if j == nil {
		return ""
	}
	if j.Stale(now) {
		return LSARetrainStatusFailed
	}
	return j.Status
}

// EffectiveError — текст ошибки для отображения; для протухшей задачи — stale heartbeat.
func (j *LSARetrainJob) EffectiveError(now time.Time) string {
	if j == nil {
		return ""
	}
	if j.Stale(now) {
		return "stale heartbeat"
	}
	return j.Error
}

const lsaRetrainJobColumns = `id, model, status, pid, started_at, heartbeat_at, fingerprint, generation, error, finished_at`

func scanLSARetrainJob(scan func(dest ...any) error) (*LSARetrainJob, error) {
	var j LSARetrainJob
	var finished sql.NullTime
	if err := scan(&j.ID, &j.Model, &j.Status, &j.PID, &j.StartedAt, &j.HeartbeatAt,
		&j.Fingerprint, &j.Generation, &j.Error, &finished); err != nil {
		return nil, err
	}
	if finished.Valid {
		j.FinishedAt = finished.Time
	}
	return &j, nil
}

// truncateLSARetrainError усекает текст ошибки до 2000 байт по границе руны
// UTF-8: разрез посреди руны дал бы недопустимый UTF-8, который PostgreSQL
// отклоняет в TEXT, и FailLSARetrainJob не смог бы завершить задачу.
func truncateLSARetrainError(msg string) string {
	const maxBytes = 2000
	msg = strings.TrimSpace(msg)
	if len(msg) <= maxBytes {
		return msg
	}
	cut := maxBytes
	for cut > 0 && !utf8.RuneStart(msg[cut]) {
		cut--
	}
	return msg[:cut]
}

// GetLSARetrainJob читает задачу по id. nil, nil — если записи нет.
func (db *DB) GetLSARetrainJob(ctx context.Context, id int64) (*LSARetrainJob, error) {
	row := db.QueryRowContext(ctx, `SELECT `+lsaRetrainJobColumns+` FROM lsa_retrain_jobs WHERE id = $1`, id)
	job, err := scanLSARetrainJob(row.Scan)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, nil
		}
		return nil, fmt.Errorf("GetLSARetrainJob: %w", err)
	}
	return job, nil
}

// GetLSARetrainJobStatus читает только статус задачи. "" — записи нет.
func (db *DB) GetLSARetrainJobStatus(ctx context.Context, id int64) (string, error) {
	var status string
	err := db.QueryRowContext(ctx, `SELECT status FROM lsa_retrain_jobs WHERE id = $1`, id).Scan(&status)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return "", nil
		}
		return "", fmt.Errorf("GetLSARetrainJobStatus: %w", err)
	}
	return status, nil
}

// EnqueueLSARetrainJob создаёт новую активную задачу (status=running) и
// возвращает её id. Конфликт частичного уникального индекса (вторая активная
// задача на модель) возвращается как ErrLSARetrainJobActive.
func (db *DB) EnqueueLSARetrainJob(ctx context.Context, model, fingerprint string) (int64, error) {
	var id int64
	err := db.QueryRowContext(ctx, `
		INSERT INTO lsa_retrain_jobs (model, status, fingerprint, started_at, heartbeat_at)
		VALUES ($1, $2, $3, NOW(), NOW())
		RETURNING id`, model, LSARetrainStatusRunning, fingerprint).Scan(&id)
	if err != nil {
		var pqErr *pq.Error
		if errors.As(err, &pqErr) && pqErr.Code == "23505" {
			return 0, ErrLSARetrainJobActive
		}
		return 0, fmt.Errorf("EnqueueLSARetrainJob: %w", err)
	}
	return id, nil
}

// MarkLSARetrainJobStarted фиксирует PID фонового процесса и обновляет heartbeat.
func (db *DB) MarkLSARetrainJobStarted(ctx context.Context, id int64, pid int) error {
	if _, err := db.ExecContext(ctx, `
		UPDATE lsa_retrain_jobs SET pid = $2, heartbeat_at = NOW()
		WHERE id = $1 AND status = $3`, id, pid, LSARetrainStatusRunning); err != nil {
		return fmt.Errorf("MarkLSARetrainJobStarted: %w", err)
	}
	return nil
}

// HeartbeatLSARetrainJob обновляет heartbeat активной задачи.
func (db *DB) HeartbeatLSARetrainJob(ctx context.Context, id int64) error {
	if _, err := db.ExecContext(ctx, `
		UPDATE lsa_retrain_jobs SET heartbeat_at = NOW()
		WHERE id = $1 AND status = $2`, id, LSARetrainStatusRunning); err != nil {
		return fmt.Errorf("HeartbeatLSARetrainJob: %w", err)
	}
	return nil
}

// CompleteLSARetrainJob переводит активную задачу в completed с поколением.
func (db *DB) CompleteLSARetrainJob(ctx context.Context, id int64, generation string) (bool, error) {
	res, err := db.ExecContext(ctx, `
		UPDATE lsa_retrain_jobs
		SET status = $2, generation = $3, error = '', finished_at = NOW(), heartbeat_at = NOW()
		WHERE id = $1 AND status = $4`,
		id, LSARetrainStatusCompleted, generation, LSARetrainStatusRunning)
	if err != nil {
		return false, fmt.Errorf("CompleteLSARetrainJob: %w", err)
	}
	n, err := res.RowsAffected()
	if err != nil {
		return false, fmt.Errorf("CompleteLSARetrainJob rows: %w", err)
	}
	return n > 0, nil
}

// FailLSARetrainJob переводит активную задачу в failed с текстом ошибки.
func (db *DB) FailLSARetrainJob(ctx context.Context, id int64, errMsg string) error {
	if _, err := db.ExecContext(ctx, `
		UPDATE lsa_retrain_jobs
		SET status = $2, error = $3, finished_at = NOW(), heartbeat_at = NOW()
		WHERE id = $1 AND status = $4`,
		id, LSARetrainStatusFailed, truncateLSARetrainError(errMsg), LSARetrainStatusRunning); err != nil {
		return fmt.Errorf("FailLSARetrainJob: %w", err)
	}
	return nil
}

// CancelLSARetrainJob переводит активную задачу в cancelled.
// ok=false — задача не была активной (уже завершена/отменена).
func (db *DB) CancelLSARetrainJob(ctx context.Context, id int64) (bool, error) {
	res, err := db.ExecContext(ctx, `
		UPDATE lsa_retrain_jobs
		SET status = $2, error = 'cancelled', finished_at = NOW(), heartbeat_at = NOW()
		WHERE id = $1 AND status = $3`, id, LSARetrainStatusCancelled, LSARetrainStatusRunning)
	if err != nil {
		return false, fmt.Errorf("CancelLSARetrainJob: %w", err)
	}
	n, err := res.RowsAffected()
	if err != nil {
		return false, fmt.Errorf("CancelLSARetrainJob rows: %w", err)
	}
	return n > 0, nil
}

// ReapStaleLSARetrainJobs физически переводит протухшие активные задачи
// модели в failed (вызывается только при постановке следующей задачи).
func (db *DB) ReapStaleLSARetrainJobs(ctx context.Context, model string, olderThan time.Duration) (int64, error) {
	cutoff := time.Now().Add(-olderThan)
	res, err := db.ExecContext(ctx, `
		UPDATE lsa_retrain_jobs
		SET status = $2, error = 'stale heartbeat', finished_at = NOW()
		WHERE model = $1 AND status = $3 AND heartbeat_at < $4`,
		model, LSARetrainStatusFailed, LSARetrainStatusRunning, cutoff)
	if err != nil {
		return 0, fmt.Errorf("ReapStaleLSARetrainJobs: %w", err)
	}
	n, err := res.RowsAffected()
	if err != nil {
		return 0, fmt.Errorf("ReapStaleLSARetrainJobs rows: %w", err)
	}
	return n, nil
}

// ActiveLSARetrainJob возвращает активную задачу модели (read-only, без reap).
// nil, nil — активной задачи нет.
func (db *DB) ActiveLSARetrainJob(ctx context.Context, model string) (*LSARetrainJob, error) {
	row := db.QueryRowContext(ctx, `
		SELECT `+lsaRetrainJobColumns+`
		FROM lsa_retrain_jobs
		WHERE model = $1 AND status = $2
		ORDER BY id DESC
		LIMIT 1`, model, LSARetrainStatusRunning)
	job, err := scanLSARetrainJob(row.Scan)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, nil
		}
		return nil, fmt.Errorf("ActiveLSARetrainJob: %w", err)
	}
	return job, nil
}

// LatestLSARetrainJobs возвращает последнюю задачу по каждой модели
// (read-only, без изменения записей).
func (db *DB) LatestLSARetrainJobs(ctx context.Context) (map[string]*LSARetrainJob, error) {
	rows, err := db.QueryContext(ctx, `
		SELECT DISTINCT ON (model) `+lsaRetrainJobColumns+`
		FROM lsa_retrain_jobs
		ORDER BY model, id DESC`)
	if err != nil {
		return nil, fmt.Errorf("LatestLSARetrainJobs: %w", err)
	}
	defer rows.Close()

	out := make(map[string]*LSARetrainJob)
	for rows.Next() {
		job, scanErr := scanLSARetrainJob(rows.Scan)
		if scanErr != nil {
			return nil, fmt.Errorf("LatestLSARetrainJobs scan: %w", scanErr)
		}
		out[job.Model] = job
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("LatestLSARetrainJobs rows: %w", err)
	}
	return out, nil
}

// publishLSAGenerationForJob публикует поколение и переводит задачу в
// completed в одной транзакции с удержанием строки задачи (SELECT ... FOR UPDATE):
// отмена до взятия блокировки запрещает публикацию (claimed=false);
// отмена после взятия блокировки проигрывает публикации (claimed=true).
func (db *DB) publishLSAGenerationForJob(ctx context.Context, jobID int64, generation string,
	publish func(tx *sql.Tx) error) (bool, error) {
	generation = strings.TrimSpace(generation)
	if generation == "" {
		return false, fmt.Errorf("publishLSAGenerationForJob: generation must not be empty")
	}

	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return false, fmt.Errorf("publishLSAGenerationForJob begin: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	var status string
	if err := tx.QueryRowContext(ctx, `
		SELECT status FROM lsa_retrain_jobs WHERE id = $1 FOR UPDATE`, jobID).Scan(&status); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return false, fmt.Errorf("publishLSAGenerationForJob: job %d not found", jobID)
		}
		return false, fmt.Errorf("publishLSAGenerationForJob lock job %d: %w", jobID, err)
	}
	if status != LSARetrainStatusRunning {
		return false, nil
	}

	if err := publish(tx); err != nil {
		return false, err
	}
	if _, err := tx.ExecContext(ctx, `
		UPDATE lsa_retrain_jobs
		SET status = $2, generation = $3, error = '', finished_at = NOW(), heartbeat_at = NOW()
		WHERE id = $1`, jobID, LSARetrainStatusCompleted, generation); err != nil {
		return false, fmt.Errorf("publishLSAGenerationForJob complete job: %w", err)
	}
	if err := tx.Commit(); err != nil {
		return false, fmt.Errorf("publishLSAGenerationForJob commit: %w", err)
	}
	return true, nil
}
