package indexer

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"runtime"
	"sync"
	"sync/atomic"
	"time"

	"github.com/codebase/internal/config"
	"github.com/codebase/internal/model"
	"github.com/codebase/internal/specfts"
	"github.com/codebase/internal/store"
)

// errLSARetrainCancelled — обучение прекращено кооперативной отменой
// (статус задачи changed до входа в критическую секцию публикации).
var errLSARetrainCancelled = errors.New("lsa retrain cancelled")

// lsaRetrainLogger — построчный лог фонового переобучения с таймкодами
// (design D8 change lsa-retrain-off-critical-path).
type lsaRetrainLogger struct {
	mu sync.Mutex
	w  io.Writer
}

func newLSARetrainLogger(w io.Writer) *lsaRetrainLogger {
	if w == nil {
		w = io.Discard
	}
	return &lsaRetrainLogger{w: w}
}

func (l *lsaRetrainLogger) printf(format string, args ...any) {
	l.mu.Lock()
	defer l.mu.Unlock()
	_, _ = fmt.Fprintf(l.w, "%s %s\n", time.Now().Format("2006-01-02 15:04:05.000"), fmt.Sprintf(format, args...))
}

// lsaMemTracker отслеживает пик памяти процесса по шагам обучения.
type lsaMemTracker struct {
	peakHeap uint64
	peakSys  uint64
}

func bytesToMB(b uint64) float64 {
	return float64(b) / (1 << 20)
}

func (m *lsaMemTracker) sample() (heapMB, sysMB float64) {
	var ms runtime.MemStats
	runtime.ReadMemStats(&ms)
	if ms.HeapAlloc > m.peakHeap {
		m.peakHeap = ms.HeapAlloc
	}
	if ms.Sys > m.peakSys {
		m.peakSys = ms.Sys
	}
	return bytesToMB(ms.HeapAlloc), bytesToMB(ms.Sys)
}

func (m *lsaMemTracker) peak() (heapMB, sysMB float64) {
	return bytesToMB(m.peakHeap), bytesToMB(m.peakSys)
}

// lsaTrainResult — результат чистой обучающей части (словарь + SVD).
type lsaTrainResult struct {
	Vocab *specfts.Vocab
	U     *specfts.DenseMatrix
	S     []float64
	VT    *specfts.DenseMatrix
	K     int
}

// trainLSAModel выполняет обучающую часть без привязки к корпусу и модели:
// словарь, TF-IDF матрица, SVD. Алгоритм не изменён относительно прежнего
// синхронного обучения. checkCancelled вызывается между шагами.
func trainLSAModel(docs []specfts.Document, params specfts.LSAParams, logger *lsaRetrainLogger, mem *lsaMemTracker, checkCancelled func() bool) (*lsaTrainResult, error) {
	if checkCancelled() {
		return nil, errLSARetrainCancelled
	}
	t0 := time.Now()
	vocab := specfts.BuildVocab(docs, params.MinDF, params.MaxDF)
	if len(vocab.Terms) == 0 {
		return nil, fmt.Errorf("empty vocab")
	}
	heapMB, sysMB := mem.sample()
	logger.printf("step vocab: nDocs=%d nTerms=%d in %s (heap=%.1f MB sys=%.1f MB)",
		len(docs), len(vocab.Terms), time.Since(t0).Round(time.Millisecond), heapMB, sysMB)

	if checkCancelled() {
		return nil, errLSARetrainCancelled
	}
	t0 = time.Now()
	tfidf := vocab.TFIDFMatrix(docs)
	denseMB := float64(tfidf.Rows()) * float64(tfidf.Cols()) * 8 / (1 << 20)
	heapMB, sysMB = mem.sample()
	logger.printf("step tfidf: matrix=%dx%d dense=%.1f MB in %s (heap=%.1f MB sys=%.1f MB)",
		tfidf.Rows(), tfidf.Cols(), denseMB, time.Since(t0).Round(time.Millisecond), heapMB, sysMB)

	if checkCancelled() {
		return nil, errLSARetrainCancelled
	}
	t0 = time.Now()
	logger.printf("step svd: start nDocs=%d nTerms=%d k=%d", tfidf.Rows(), tfidf.Cols(), params.K)
	u, s, vt, err := specfts.SVD(tfidf, params.K)
	if err != nil {
		return nil, fmt.Errorf("svd: %w", err)
	}
	if u == nil || s == nil || vt == nil {
		return nil, fmt.Errorf("svd returned nil")
	}
	heapMB, sysMB = mem.sample()
	logger.printf("step svd: done k=%d in %s (heap=%.1f MB sys=%.1f MB)",
		len(s), time.Since(t0).Round(time.Millisecond), heapMB, sysMB)
	return &lsaTrainResult{Vocab: vocab, U: u, S: s, VT: vt, K: len(s)}, nil
}

// RunLSARetrainJob выполняет фоновую задачу переобучения LSA-модели:
// фиксирует PID и heartbeat, обучает модель, публикует поколение и
// завершает задачу (completed/failed/cancelled). out — лог фона.
func RunLSARetrainJob(ctx context.Context, db *store.DB, cfg *config.Config, jobID int64, out io.Writer) error {
	return runLSARetrainJob(ctx, db, cfg, jobID, out, store.LSARetrainHeartbeatInterval)
}

func runLSARetrainJob(ctx context.Context, db *store.DB, cfg *config.Config, jobID int64, out io.Writer, heartbeatInterval time.Duration) error {
	logger := newLSARetrainLogger(out)
	job, err := db.GetLSARetrainJob(ctx, jobID)
	if err != nil {
		return err
	}
	if job == nil {
		return fmt.Errorf("lsa retrain job %d: not found", jobID)
	}
	if job.Model != store.LSARetrainModelSpec && job.Model != store.LSARetrainModelDesc {
		return fmt.Errorf("lsa retrain job %d: unknown model %q", jobID, job.Model)
	}
	logger.printf("job=%d model=%s status=%s pid=%d fingerprint=%s", job.ID, job.Model, job.Status, os.Getpid(), job.Fingerprint)
	if job.Status != store.LSARetrainStatusRunning {
		logger.printf("job=%d: not running, nothing to do", jobID)
		return nil
	}
	if err := db.MarkLSARetrainJobStarted(ctx, jobID, os.Getpid()); err != nil {
		return err
	}

	// БД-операции обучения не прерываются отменой контекста команды:
	// кооперативная отмена идёт через статус задачи в БД.
	bgCtx := context.WithoutCancel(ctx)

	// Heartbeat-горутина: обновляет heartbeat и проверяет статус задачи
	// (отмена → прекращение обучения без публикации, design D5).
	var cancelled atomic.Bool
	stopHeartbeat := make(chan struct{})
	var hbWG sync.WaitGroup
	hbWG.Add(1)
	go func() {
		defer hbWG.Done()
		ticker := time.NewTicker(heartbeatInterval)
		defer ticker.Stop()
		for {
			select {
			case <-stopHeartbeat:
				return
			case <-ticker.C:
				st, err := db.GetLSARetrainJobStatus(bgCtx, jobID)
				if err != nil {
					logger.printf("job=%d: heartbeat status check error: %v", jobID, err)
					continue
				}
				switch st {
				case store.LSARetrainStatusRunning:
					if err := db.HeartbeatLSARetrainJob(bgCtx, jobID); err != nil {
						logger.printf("job=%d: heartbeat update error: %v", jobID, err)
					}
				case store.LSARetrainStatusCancelled:
					logger.printf("job=%d: cancellation detected on heartbeat", jobID)
					cancelled.Store(true)
					return
				default:
					logger.printf("job=%d: task status=%q, stopping", jobID, st)
					cancelled.Store(true)
					return
				}
			}
		}
	}()
	defer func() {
		close(stopHeartbeat)
		hbWG.Wait()
	}()

	checkCancelled := func() bool {
		if cancelled.Load() {
			return true
		}
		st, err := db.GetLSARetrainJobStatus(bgCtx, jobID)
		if err != nil {
			return false
		}
		if st == store.LSARetrainStatusRunning {
			return false
		}
		logger.printf("job=%d: task status=%q, stopping", jobID, st)
		cancelled.Store(true)
		return true
	}

	var runErr error
	switch job.Model {
	case store.LSARetrainModelSpec:
		runErr = trainSpecLSAJob(bgCtx, db, cfg, job, logger, checkCancelled)
	case store.LSARetrainModelDesc:
		runErr = trainDescLSAJob(bgCtx, db, cfg, job, logger, checkCancelled)
	}

	switch {
	case errors.Is(runErr, errLSARetrainCancelled):
		logger.printf("job=%d: result=cancelled (not published)", jobID)
		return nil
	case runErr != nil:
		logger.printf("job=%d: result=failed error=%v", jobID, runErr)
		_ = db.FailLSARetrainJob(bgCtx, jobID, runErr.Error())
		return runErr
	default:
		logger.printf("job=%d: result=completed", jobID)
		return nil
	}
}

// trainSpecLSAJob — фоновое обучение и публикация spec-LSA-модели.
func trainSpecLSAJob(ctx context.Context, db *store.DB, cfg *config.Config, job *store.LSARetrainJob, logger *lsaRetrainLogger, checkCancelled func() bool) error {
	params := specLSAParams(cfg)
	modelPath := config.SpecLSAModelPath()
	statePath := config.SpecLSAStatePath()
	previousGeneration := loadLSAPreviousGeneration(statePath)
	mem := &lsaMemTracker{}

	if checkCancelled() {
		return errLSARetrainCancelled
	}
	t0 := time.Now()
	caps, err := db.LoadAllSpecCapabilitiesWithReqsForLSA(ctx)
	if err != nil {
		return fmt.Errorf("load corpus: %w", err)
	}
	docs := specLSADocs(caps)
	heapMB, sysMB := mem.sample()
	logger.printf("step corpus: nDocs=%d in %s (heap=%.1f MB sys=%.1f MB)",
		len(docs), time.Since(t0).Round(time.Millisecond), heapMB, sysMB)
	if len(docs) == 0 {
		return fmt.Errorf("empty corpus")
	}
	fingerprint := specfts.CorpusFingerprint(docs, params)
	if fingerprint != job.Fingerprint {
		logger.printf("corpus fingerprint differs from job: trained=%s job=%s", fingerprint, job.Fingerprint)
	}

	res, err := trainLSAModel(docs, params, logger, mem, checkCancelled)
	if err != nil {
		return err
	}

	if checkCancelled() {
		return errLSARetrainCancelled
	}
	t0 = time.Now()
	generation := fingerprint
	lsaModel := &specfts.LSAModel{
		Generation: generation,
		Vocab:      res.Vocab,
		VT:         res.VT,
		Singulars:  res.S,
		K:          res.K,
		NumDocs:    len(docs),
		NumTerms:   len(res.Vocab.Terms),
	}
	vocabTerms := make([]model.SpecVocabTerm, len(res.Vocab.Terms))
	for i, term := range res.Vocab.Terms {
		vocabTerms[i] = model.SpecVocabTerm{
			Generation: generation,
			Term:       term,
			DocFreq:    res.Vocab.DocFreq[i],
			IDF:        res.Vocab.IDF[i],
		}
	}
	embeddings := make([]model.SpecEmbedding, len(caps))
	for i, c := range caps {
		embeddings[i] = model.SpecEmbedding{
			Generation:  generation,
			SpecID:      c.ID,
			EmbedLevel:  "spec",
			EmbedText:   specfts.LSADocText(c.Title, c.Purpose, c.Notes, c.LSAText),
			Embedding:   specfts.DocEmbedding(res.U, res.S, i),
			EmbedMethod: "tfidf-lsa",
			EmbedDim:    res.K,
		}
	}
	heapMB, sysMB = mem.sample()
	logger.printf("step embeddings: nRows=%d in %s (heap=%.1f MB sys=%.1f MB)",
		len(embeddings), time.Since(t0).Round(time.Millisecond), heapMB, sysMB)

	if checkCancelled() {
		return errLSARetrainCancelled
	}
	t0 = time.Now()
	tempPath, err := specfts.WriteLSAModelTemp(lsaModel, modelPath)
	if err != nil {
		return fmt.Errorf("save model temp: %w", err)
	}
	claimed, err := db.PublishSpecLSAGenerationForJob(ctx, job.ID, generation, vocabTerms, embeddings)
	if err != nil {
		_ = os.Remove(tempPath)
		return fmt.Errorf("publish generation: %w", err)
	}
	if !claimed {
		_ = os.Remove(tempPath)
		return errLSARetrainCancelled
	}
	if err := specfts.ActivateLSAModel(tempPath, modelPath); err != nil {
		return fmt.Errorf("activate model: %w", err)
	}
	// State пишется последним и сбрасывает долг (Pending=0, RetryFingerprint="")
	// только после успешной публикации нового поколения (design D3).
	if err := specfts.SaveLSAState(statePath, &specfts.LSAState{
		Fingerprint:      fingerprint,
		Generation:       generation,
		RetryFingerprint: "",
		Pending:          0,
		Params:           params,
		Algorithm:        specfts.AlgorithmVersion,
		NumDocs:          len(docs),
		TrainedAt:        time.Now(), // локальное время оператора
	}); err != nil {
		return fmt.Errorf("save state: %w", err)
	}
	if err := db.DeleteSpecLSAGenerationsExcept(ctx, generation, previousGeneration); err != nil {
		logger.printf("stale generation cleanup error: %v", err)
	}
	heapMB, sysMB = mem.sample()
	peakHeap, peakSys := mem.peak()
	logger.printf("step publish: generation=%s in %s (heap=%.1f MB sys=%.1f MB)",
		generation, time.Since(t0).Round(time.Millisecond), heapMB, sysMB)
	logger.printf("summary: nDocs=%d nTerms=%d k=%d peak heap=%.1f MB peak sys=%.1f MB",
		len(docs), len(res.Vocab.Terms), res.K, peakHeap, peakSys)
	return nil
}

// trainDescLSAJob — фоновое обучение и публикация desc-LSA-модели
// (корпус описаний процедур и API-контрактов).
func trainDescLSAJob(ctx context.Context, db *store.DB, cfg *config.Config, job *store.LSARetrainJob, logger *lsaRetrainLogger, checkCancelled func() bool) error {
	params := descLSAParams(cfg)
	modelPath := config.DescLSAModelPath()
	statePath := config.DescLSAStatePath()
	previousGeneration := loadLSAPreviousGeneration(statePath)
	mem := &lsaMemTracker{}

	if checkCancelled() {
		return errLSARetrainCancelled
	}
	t0 := time.Now()
	rows, err := db.LoadDescriptionsForLSA(ctx)
	if err != nil {
		return fmt.Errorf("load corpus: %w", err)
	}
	docs := descLSADocs(rows)
	heapMB, sysMB := mem.sample()
	logger.printf("step corpus: nDocs=%d in %s (heap=%.1f MB sys=%.1f MB)",
		len(docs), time.Since(t0).Round(time.Millisecond), heapMB, sysMB)
	if len(docs) == 0 {
		return fmt.Errorf("empty corpus")
	}
	fingerprint := specfts.CorpusFingerprint(docs, params)
	if fingerprint != job.Fingerprint {
		logger.printf("corpus fingerprint differs from job: trained=%s job=%s", fingerprint, job.Fingerprint)
	}

	res, err := trainLSAModel(docs, params, logger, mem, checkCancelled)
	if err != nil {
		return err
	}

	if checkCancelled() {
		return errLSARetrainCancelled
	}
	t0 = time.Now()
	generation := fingerprint
	lsaModel := &specfts.LSAModel{
		Generation: generation,
		Vocab:      res.Vocab,
		VT:         res.VT,
		Singulars:  res.S,
		K:          res.K,
		NumDocs:    len(docs),
		NumTerms:   len(res.Vocab.Terms),
	}
	vocabTerms := make([]model.SpecVocabTerm, len(res.Vocab.Terms))
	for i, term := range res.Vocab.Terms {
		vocabTerms[i] = model.SpecVocabTerm{
			Generation: generation,
			Term:       term,
			DocFreq:    res.Vocab.DocFreq[i],
			IDF:        res.Vocab.IDF[i],
		}
	}
	embeddings := make([]model.DescEmbedding, len(rows))
	for i, row := range rows {
		embeddings[i] = model.DescEmbedding{
			Generation:  generation,
			EntityType:  row.EntityType,
			EntityID:    row.ID,
			EmbedText:   specfts.LSADocText(row.Name, "", "", row.Description),
			Embedding:   specfts.DocEmbedding(res.U, res.S, i),
			EmbedMethod: "tfidf-lsa",
			EmbedDim:    res.K,
		}
	}
	heapMB, sysMB = mem.sample()
	logger.printf("step embeddings: nRows=%d in %s (heap=%.1f MB sys=%.1f MB)",
		len(embeddings), time.Since(t0).Round(time.Millisecond), heapMB, sysMB)

	if checkCancelled() {
		return errLSARetrainCancelled
	}
	t0 = time.Now()
	tempPath, err := specfts.WriteLSAModelTemp(lsaModel, modelPath)
	if err != nil {
		return fmt.Errorf("save model temp: %w", err)
	}
	claimed, err := db.PublishDescLSAGenerationForJob(ctx, job.ID, generation, vocabTerms, embeddings)
	if err != nil {
		_ = os.Remove(tempPath)
		return fmt.Errorf("publish generation: %w", err)
	}
	if !claimed {
		_ = os.Remove(tempPath)
		return errLSARetrainCancelled
	}
	if err := specfts.ActivateLSAModel(tempPath, modelPath); err != nil {
		return fmt.Errorf("activate model: %w", err)
	}
	if err := specfts.SaveLSAState(statePath, &specfts.LSAState{
		Fingerprint:      fingerprint,
		Generation:       generation,
		RetryFingerprint: "",
		Pending:          0,
		Params:           params,
		Algorithm:        specfts.AlgorithmVersion,
		NumDocs:          len(docs),
		TrainedAt:        time.Now(), // локальное время оператора
	}); err != nil {
		return fmt.Errorf("save state: %w", err)
	}
	if err := db.DeleteDescLSAGenerationsExcept(ctx, generation, previousGeneration); err != nil {
		logger.printf("stale generation cleanup error: %v", err)
	}
	heapMB, sysMB = mem.sample()
	peakHeap, peakSys := mem.peak()
	logger.printf("step publish: generation=%s in %s (heap=%.1f MB sys=%.1f MB)",
		generation, time.Since(t0).Round(time.Millisecond), heapMB, sysMB)
	logger.printf("summary: nDocs=%d nTerms=%d k=%d peak heap=%.1f MB peak sys=%.1f MB",
		len(docs), len(res.Vocab.Terms), res.K, peakHeap, peakSys)
	return nil
}
