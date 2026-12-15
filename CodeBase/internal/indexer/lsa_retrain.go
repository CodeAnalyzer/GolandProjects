package indexer

import (
	"context"
	"errors"

	"github.com/codebase/internal/config"
	"github.com/codebase/internal/model"
	"github.com/codebase/internal/specfts"
	"github.com/codebase/internal/store"
)

// Исходы постановки фоновой задачи переобучения LSA (change
// lsa-retrain-off-critical-path, design D3/D6). Используются в заметке
// отчёта и в детали строки прогресса прогона.
const (
	lsaOutcomeEnqueued       = "enqueued"
	lsaOutcomeAlreadyRunning = "already-running"
	lsaOutcomeFailedEnqueue  = "failed: enqueue"
	lsaOutcomeFailedState    = "failed: save state"
	lsaOutcomeFailedSpawn    = "failed: spawn"
)

// specLSAParams — параметры spec-LSA-модели из активной конфигурации.
func specLSAParams(cfg *config.Config) specfts.LSAParams {
	return specfts.LSAParams{
		MinDF: cfg.Spec.LSAMinDF,
		MaxDF: cfg.Spec.LSAMaxDF,
		K:     cfg.Spec.LSAK,
	}
}

// descLSAParams — параметры desc-LSA-модели из активной конфигурации.
func descLSAParams(cfg *config.Config) specfts.LSAParams {
	return specfts.LSAParams{
		MinDF: cfg.DescLSA.LSAMinDF,
		MaxDF: cfg.DescLSA.LSAMaxDF,
		K:     cfg.DescLSA.LSAK,
	}
}

// specLSADocs собирает LSA-документы корпуса спек: title×2 + purpose +
// notes + тексты требований и сценариев.
func specLSADocs(caps []model.SpecCapability) []specfts.Document {
	docs := make([]specfts.Document, len(caps))
	for i, c := range caps {
		docs[i] = specfts.Document{
			ID:   c.ID,
			Text: specfts.LSADocText(c.Title, c.Purpose, c.Notes, c.LSAText),
		}
	}
	return docs
}

// descLSADocs собирает LSA-документы корпуса описаний: имя×2 + описание.
func descLSADocs(rows []store.DescLSADocRow) []specfts.Document {
	docs := make([]specfts.Document, len(rows))
	for i, row := range rows {
		docs[i] = specfts.Document{
			ID:   row.ID,
			Text: specfts.LSADocText(row.Name, "", "", row.Description),
		}
	}
	return docs
}

// loadLSAPreviousGeneration читает поколение, активное до текущей публикации,
// из sidecar-state (для ротации «текущее + предыдущее»). Пустая строка —
// предыдущего поколения нет.
func loadLSAPreviousGeneration(statePath string) string {
	st, err := specfts.LoadLSAState(statePath)
	if err != nil || st == nil {
		return ""
	}
	if st.Generation == specfts.LegacyGeneration {
		return ""
	}
	return st.Generation
}

// enqueueLSARetrain ставит фоновую задачу переобучения LSA-модели:
// reap stale → проверка активной задачи (тот же fingerprint → already-running;
// другой → cancelled) → вставка новой задачи (unique violation конкурентной
// постановки трактуется как already-running) → beforeSpawn (запись
// retry-маркера в state) → detached-запуск процесса lsa-retrain.
// Возвращает исход для заметки/детали под-стадии.
func (idx *Indexer) enqueueLSARetrain(ctx context.Context, model, fingerprint string, beforeSpawn func() error) string {
	logf := func(format string, args ...any) {
		idx.logError("<post-processing>", "%s-lsa: "+format, append([]any{model}, args...)...)
	}
	finalizeCtx := context.WithoutCancel(ctx)

	if _, err := idx.db.ReapStaleLSARetrainJobs(ctx, model, store.LSARetrainStaleThreshold); err != nil {
		logf("reap stale jobs error: %v", err)
	}
	active, err := idx.db.ActiveLSARetrainJob(ctx, model)
	if err != nil {
		logf("active job lookup error: %v", err)
		return lsaOutcomeFailedEnqueue
	}
	if active != nil {
		if active.Fingerprint == fingerprint {
			// Живая задача уже обучается на актуальном корпусе: state и долг
			// не перезаписываются до публикации.
			return lsaOutcomeAlreadyRunning
		}
		if _, err := idx.db.CancelLSARetrainJob(ctx, active.ID); err != nil {
			logf("cancel active job error: %v", err)
			return lsaOutcomeFailedEnqueue
		}
	}
	jobID, err := idx.db.EnqueueLSARetrainJob(ctx, model, fingerprint)
	if err != nil {
		if errors.Is(err, store.ErrLSARetrainJobActive) {
			// Конкурентная постановка другого прогона успела раньше —
			// прогон не завершается ошибкой.
			return lsaOutcomeAlreadyRunning
		}
		logf("enqueue job error: %v", err)
		return lsaOutcomeFailedEnqueue
	}
	if beforeSpawn != nil {
		if err := beforeSpawn(); err != nil {
			logf("retry marker save error: %v", err)
			_ = idx.db.FailLSARetrainJob(finalizeCtx, jobID, "save state: "+err.Error())
			return lsaOutcomeFailedState
		}
	}
	spawn := idx.spawnLSARetrain
	if spawn == nil {
		spawn = spawnLSARetrainProcess
	}
	if err := spawn(model, jobID); err != nil {
		logf("spawn retrain process error: %v", err)
		_ = idx.db.FailLSARetrainJob(finalizeCtx, jobID, "spawn: "+err.Error())
		return lsaOutcomeFailedSpawn
	}
	return lsaOutcomeEnqueued
}
