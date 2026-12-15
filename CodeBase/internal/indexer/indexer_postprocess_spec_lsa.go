package indexer

import (
	"context"
	"fmt"

	"github.com/codebase/internal/config"
	"github.com/codebase/internal/specfts"
	"github.com/codebase/internal/store"
)

// lsaRetrainDecision — решение машины состояний переобучения LSA.
type lsaRetrainDecision int

const (
	lsaDecisionRetrain        lsaRetrainDecision = iota // переобучить на текущем корпусе
	lsaDecisionSkipIdempotent                           // fingerprint совпал — модель актуальна
	lsaDecisionDefer                                    // корпус изменился, порог не достигнут — отложить
)

// lsaDecisionInput — входные данные решения о переобучении.
type lsaDecisionInput struct {
	State       *specfts.LSAState // nil — state отсутствует (первый запуск или миграция)
	Fingerprint string            // fingerprint текущего корпуса
	Params      specfts.LSAParams // текущие параметры модели из конфига
	CorpusDelta int               // изменённые сущности спек за прогон (cap + req + scn)
	DeletedCaps int               // оценка удалённых capability: state.NumDocs - nDocs (>= 0)
	Threshold   int               // порог накопленных изменений; 0 = переобучать при любом изменении
}

func lsaPublicationReady(state *specfts.LSAState, model *specfts.LSAModel, hasGeneration bool) bool {
	return state != nil && model != nil && state.Generation != "" &&
		model.Generation != "" && state.Generation == model.Generation && hasGeneration
}

func selectLSADecisionState(loadedState *specfts.LSAState, model *specfts.LSAModel, hasGeneration bool) (*specfts.LSAState, string) {
	if loadedState == nil {
		return nil, ""
	}
	if lsaPublicationReady(loadedState, model, hasGeneration) {
		return loadedState, loadedState.Generation
	}
	if loadedState.RetryFingerprint != "" {
		return loadedState, ""
	}
	return nil, ""
}

// decideLSARetrain — чистая функция принятия решения о переобучении (тестируется без БД).
//
// Особенность конвейера: удаление устаревших файлов применяется ДО пост-обработки,
// поэтому в прогоне удаления корпус в БД уже отражает актуальное состояние,
// а отличие fingerprint приводит к переобучению в том же прогоне.
func decideLSARetrain(in lsaDecisionInput) (lsaRetrainDecision, int) {
	if in.State == nil {
		// Нет state: модель не обучена либо миграция со старой версии — обучаем.
		return lsaDecisionRetrain, 0
	}
	if in.State.RetryFingerprint != "" {
		return lsaDecisionRetrain, 0
	}
	if in.State.Algorithm != specfts.AlgorithmVersion {
		// Смена алгоритма обучения (код) — переобучаем безусловно,
		// амортизация порогом на это не распространяется.
		return lsaDecisionRetrain, 0
	}
	if in.State.Params != in.Params {
		// Смена параметров модели (min_df/max_df/k) — действие оператора:
		// применяем немедленно, амортизация предназначена только для дрейфа корпуса.
		return lsaDecisionRetrain, 0
	}
	if in.State.Fingerprint == in.Fingerprint {
		// Корпус и параметры идентичны обученным — идемпотентный пропуск.
		return lsaDecisionSkipIdempotent, in.State.Pending
	}
	delta := in.CorpusDelta + in.DeletedCaps
	if delta < 1 {
		// Fingerprint отличается — минимум одно изменение есть (например,
		// удаление capability, не зафиксированное в статистике прогона).
		delta = 1
	}
	if in.State.Pending+delta >= in.Threshold {
		return lsaDecisionRetrain, 0
	}
	return lsaDecisionDefer, in.State.Pending + delta
}

// lsaDeferredNote — заметка исхода отложенного переобучения: накопленные
// изменения в процентах порога и абсолютные числа.
func lsaDeferredNote(pending, threshold int) string {
	if threshold <= 0 {
		return fmt.Sprintf("deferred: pending %d", pending)
	}
	return fmt.Sprintf("deferred: pending %d%% (%d/%d)", 100*pending/threshold, pending, threshold)
}

// postProcessSpecLSA выполняет оценку необходимости переобучения spec-LSA-модели
// и постановку фоновой задачи (change lsa-retrain-off-critical-path):
// загрузка корпуса, сборка документов и fingerprint остаются на критическом
// пути прогона, а обучение и публикация выполняются отсоединённым процессом
// `lsa-retrain`. Политика переобучения — decideLSARetrain и openspec change
// lsa-quality-improvement (design D2).
//
// Под-стадия spec-lsa открывается до всех ранних выходов: шаг оценки
// пишется деталью строки прогресса, исход — помощником finish в живую
// деталь и в заметку отчёта Stage timings (дизайн D7 change
// progress-phase-sectioning, D6 lsa-retrain-off-critical-path).
func (idx *Indexer) postProcessSpecLSA(ctx context.Context, collector *statsCollector) {
	defer collector.Substage(substageSpecLSA)()
	step := func(detail string) {
		collector.SubstageDetail(substageSpecLSA, detail)
	}
	finish := func(outcome string) {
		collector.SubstageDetail(substageSpecLSA, outcome)
		collector.SubstageNote(substageSpecLSA, outcome)
	}

	cfg := config.Get()
	if cfg == nil || !cfg.Spec.LSAEnabled {
		finish("skipped: disabled")
		return
	}

	stats := collector.Snapshot()
	params := specLSAParams(cfg)

	modelPath := config.SpecLSAModelPath()
	statePath := config.SpecLSAStatePath()

	// Изменённые за прогон сущности спек: capability + requirements + scenarios.
	corpusDelta := stats.SpecCapabilities + stats.SpecRequirements + stats.SpecScenarios

	loadedState, err := specfts.LoadLSAState(statePath)
	if err != nil {
		idx.logError("<post-processing>", "spec-lsa: state load error (treating as missing): %v", err)
		loadedState = nil
	}
	var loadedModel *specfts.LSAModel
	hasGeneration := false
	if loadedState != nil {
		var modelErr error
		loadedModel, modelErr = specfts.LoadLSAModel(modelPath)
		if modelErr != nil {
			idx.logError("<post-processing>", "spec-lsa: model load error (treating publication as missing): %v", modelErr)
			loadedModel = nil
		} else {
			var generationErr error
			hasGeneration, generationErr = idx.db.HasSpecLSAGeneration(ctx, loadedModel.Generation)
			if generationErr != nil {
				idx.logError("<post-processing>", "spec-lsa: generation check error (treating publication as missing): %v", generationErr)
				hasGeneration = false
			}
		}
	}
	state, _ := selectLSADecisionState(loadedState, loadedModel, hasGeneration)

	step("load corpus")
	caps, err := idx.db.LoadAllSpecCapabilitiesWithReqsForLSA(ctx)
	if err != nil {
		idx.logError("<post-processing>", "spec-lsa: error loading capabilities: %v", err)
		finish("failed: load corpus")
		return
	}

	nDocs := len(caps)
	if nDocs == 0 {
		finish("skipped: empty corpus")
		return
	}
	if nDocs < cfg.Spec.LSAMinCorpus {
		finish("skipped: small corpus")
		return
	}

	step("fingerprint")
	docs := specLSADocs(caps)
	fingerprint := specfts.CorpusFingerprint(docs, params)

	deletedCaps := 0
	if state != nil && state.NumDocs > nDocs {
		deletedCaps = state.NumDocs - nDocs
	}

	decision, newPending := decideLSARetrain(lsaDecisionInput{
		State:       state,
		Fingerprint: fingerprint,
		Params:      params,
		CorpusDelta: corpusDelta,
		DeletedCaps: deletedCaps,
		Threshold:   cfg.Spec.RetrainThreshold(),
	})

	switch decision {
	case lsaDecisionSkipIdempotent:
		finish("skipped: corpus unchanged")
		return
	case lsaDecisionDefer:
		finish(lsaDeferredNote(newPending, cfg.Spec.RetrainThreshold()))
		state.Pending = newPending
		state.RetryFingerprint = ""
		if err := specfts.SaveLSAState(statePath, state); err != nil {
			idx.logError("<post-processing>", "spec-lsa: state save error: %v", err)
		}
		return
	}

	// Маркер незавершённой попытки (RetryFingerprint) пишется только при
	// постановке новой фоновой задачи — перед spawn. При already-running state
	// не меняется, поэтому долг сохраняется до публикации (design D3).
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
	outcome := idx.enqueueLSARetrain(ctx, store.LSARetrainModelSpec, fingerprint, func() error {
		return specfts.SaveLSAState(statePath, retryState)
	})
	finish(outcome)
}
