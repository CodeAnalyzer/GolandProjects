package indexer

import (
	"context"

	"github.com/codebase/internal/config"
	"github.com/codebase/internal/specfts"
	"github.com/codebase/internal/store"
)

// postProcessDescLSA выполняет оценку необходимости переобучения LSA-модели
// корпуса описаний (процедуры + API-контракты) и постановку фоновой задачи
// (change lsa-retrain-off-critical-path): оценка (загрузка корпуса и
// fingerprint) остаётся на критическом пути, обучение и публикация идут в
// отсоединённом процессе `lsa-retrain`. Корпус независим от спекового
// (D8 change add-description-search): собственные sidecar-файлы
// desc_lsa_model.bin / desc_lsa_state.json, собственная машина переобучения;
// spec-модель не затрагивается.
//
// Под-стадия desc-lsa открывается до всех ранних выходов: шаг оценки
// пишется деталью строки прогресса, исход — помощником finish в живую
// деталь и в заметку отчёта Stage timings (дизайн D7 change
// progress-phase-sectioning, D6 lsa-retrain-off-critical-path).
func (idx *Indexer) postProcessDescLSA(ctx context.Context, collector *statsCollector) {
	defer collector.Substage(substageDescLSA)()
	step := func(detail string) {
		collector.SubstageDetail(substageDescLSA, detail)
	}
	finish := func(outcome string) {
		collector.SubstageDetail(substageDescLSA, outcome)
		collector.SubstageNote(substageDescLSA, outcome)
	}

	cfg := config.Get()
	if cfg == nil || !cfg.DescLSA.Enabled() {
		finish("skipped: disabled")
		return
	}

	params := descLSAParams(cfg)

	modelPath := config.DescLSAModelPath()
	statePath := config.DescLSAStatePath()

	// Деталь выставляется до загрузки state/модели: загрузка большой модели
	// может занять больше тика репортера, и имя под-стадии должно быть видно
	// в агрегаторе с первого кадра.
	step("load corpus")

	// Изменённые за прогон сущности корпуса описаний: процедуры + контракты.
	stats := collector.Snapshot()
	corpusDelta := stats.Procedures + stats.APIContracts

	loadedState, err := specfts.LoadLSAState(statePath)
	if err != nil {
		idx.logError("<post-processing>", "desc-lsa: state load error (treating as missing): %v", err)
		loadedState = nil
	}
	var loadedModel *specfts.LSAModel
	hasGeneration := false
	if loadedState != nil {
		var modelErr error
		loadedModel, modelErr = specfts.LoadLSAModel(modelPath)
		if modelErr != nil {
			idx.logError("<post-processing>", "desc-lsa: model load error (treating publication as missing): %v", modelErr)
			loadedModel = nil
		} else {
			var generationErr error
			hasGeneration, generationErr = idx.db.HasDescLSAGeneration(ctx, loadedModel.Generation)
			if generationErr != nil {
				idx.logError("<post-processing>", "desc-lsa: generation check error (treating publication as missing): %v", generationErr)
				hasGeneration = false
			}
		}
	}
	state, _ := selectLSADecisionState(loadedState, loadedModel, hasGeneration)

	rows, err := idx.db.LoadDescriptionsForLSA(ctx)
	if err != nil {
		idx.logError("<post-processing>", "desc-lsa: error loading corpus: %v", err)
		finish("failed: load corpus")
		return
	}

	nDocs := len(rows)
	if nDocs == 0 {
		finish("skipped: empty corpus")
		return
	}
	if nDocs < cfg.DescLSA.LSAMinCorpus {
		finish("skipped: small corpus")
		return
	}

	step("fingerprint")
	docs := descLSADocs(rows)
	fingerprint := specfts.CorpusFingerprint(docs, params)

	deletedDocs := 0
	if state != nil && state.NumDocs > nDocs {
		deletedDocs = state.NumDocs - nDocs
	}

	decision, newPending := decideLSARetrain(lsaDecisionInput{
		State:       state,
		Fingerprint: fingerprint,
		Params:      params,
		CorpusDelta: corpusDelta,
		DeletedCaps: deletedDocs,
		Threshold:   cfg.DescLSA.RetrainThreshold(),
	})

	switch decision {
	case lsaDecisionSkipIdempotent:
		finish("skipped: corpus unchanged")
		return
	case lsaDecisionDefer:
		finish(lsaDeferredNote(newPending, cfg.DescLSA.RetrainThreshold()))
		state.Pending = newPending
		state.RetryFingerprint = ""
		if err := specfts.SaveLSAState(statePath, state); err != nil {
			idx.logError("<post-processing>", "desc-lsa: state save error: %v", err)
		}
		return
	}

	// Маркер незавершённой попытки пишется только при постановке новой
	// фоновой задачи — перед spawn; при already-running state не меняется.
	retryState := &specfts.LSAState{
		Fingerprint:      "",
		Generation:       "",
		RetryFingerprint: fingerprint,
		Pending:          0,
		Params:           params,
		Algorithm:        specfts.AlgorithmVersion,
		NumDocs:          nDocs,
	}
	if state != nil {
		copyState := *state
		retryState = &copyState
		retryState.RetryFingerprint = fingerprint
	}
	outcome := idx.enqueueLSARetrain(ctx, store.LSARetrainModelDesc, fingerprint, func() error {
		return specfts.SaveLSAState(statePath, retryState)
	})
	finish(outcome)
}
