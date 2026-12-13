package indexer

import (
	"context"
	"fmt"
	"os"
	"time"

	"github.com/codebase/internal/config"
	"github.com/codebase/internal/model"
	"github.com/codebase/internal/specfts"
)

// postProcessDescLSA обучает LSA-модель корпуса описаний (процедуры +
// API-контракты) и публикует поколение в desc_vocab/desc_embeddings.
// Корпус независим от спекового (D8 change add-description-search):
// собственные sidecar-файлы desc_lsa_model.bin / desc_lsa_state.json и
// собственная машина переобучения; spec-модель не затрагивается.
//
// Под-стадия desc-lsa открывается до всех ранних выходов: шаг обучения
// пишется деталью строки прогресса, исход решения — помощником finish в живую
// деталь и в заметку отчёта Stage timings (дизайн D7 change
// progress-phase-sectioning).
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

	params := specfts.LSAParams{
		MinDF: cfg.DescLSA.LSAMinDF,
		MaxDF: cfg.DescLSA.LSAMaxDF,
		K:     cfg.DescLSA.LSAK,
	}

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
	state, previousGeneration := selectLSADecisionState(loadedState, loadedModel, hasGeneration)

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

	// Сборка документов: имя×2 + описание (по образцу spec-варианта LSADocText).
	docs := make([]specfts.Document, nDocs)
	for i, row := range rows {
		docs[i] = specfts.Document{
			ID:   row.ID,
			Text: specfts.LSADocText(row.Name, "", "", row.Description),
		}
	}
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

	// Маркер повторной попытки: при ошибке обучения ниже следующий прогон повторит.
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
	if err := specfts.SaveLSAState(statePath, retryState); err != nil {
		idx.logError("<post-processing>", "desc-lsa: retry marker save error: %v", err)
		finish("failed: save state")
		return
	}

	// Построение словаря
	step("build vocab")
	vocab := specfts.BuildVocab(docs, cfg.DescLSA.LSAMinDF, cfg.DescLSA.LSAMaxDF)
	if len(vocab.Terms) == 0 {
		finish("skipped: empty vocab")
		return
	}

	// TF-IDF матрица
	step(fmt.Sprintf("tf-idf matrix (%d docs x %d terms)", nDocs, len(vocab.Terms)))
	tfidf := vocab.TFIDFMatrix(docs)

	// SVD
	k := cfg.DescLSA.LSAK
	step(fmt.Sprintf("svd (%d docs x %d terms, k=%d; first run may take a long time)", nDocs, len(vocab.Terms), k))
	u, s, vt, err := specfts.SVD(tfidf, k)
	if err != nil {
		idx.logError("<post-processing>", "desc-lsa: SVD error: %v", err)
		finish("failed: svd")
		return
	}
	if u == nil || s == nil || vt == nil {
		idx.logError("<post-processing>", "desc-lsa: SVD returned nil")
		finish("failed: svd")
		return
	}
	actualK := len(s)

	// Финализация в отвязанном контексте: SVD — часы вычислений, публикация —
	// секунды. Ctrl+C, попавший в финализацию, не должен обнулять результат
	// обучения (инцидент 2026-10-05: "publish generation error: context canceled"
	// после многочасового SVD).
	finalizeCtx := context.WithoutCancel(ctx)

	// Сохранение модели
	step("save model + vocab + embeddings")
	generation := fingerprint
	lsaModel := &specfts.LSAModel{
		Generation: generation,
		Vocab:      vocab,
		VT:         vt,
		Singulars:  s,
		K:          actualK,
		NumDocs:    nDocs,
		NumTerms:   len(vocab.Terms),
	}

	vocabTerms := make([]model.SpecVocabTerm, len(vocab.Terms))
	for i, term := range vocab.Terms {
		vocabTerms[i] = model.SpecVocabTerm{
			Generation: generation,
			Term:       term,
			DocFreq:    vocab.DocFreq[i],
			IDF:        vocab.IDF[i],
		}
	}

	embeddings := make([]model.DescEmbedding, nDocs)
	for i, row := range rows {
		emb := specfts.DocEmbedding(u, s, i)
		embeddings[i] = model.DescEmbedding{
			Generation:  generation,
			EntityType:  row.EntityType,
			EntityID:    row.ID,
			EmbedText:   specfts.LSADocText(row.Name, "", "", row.Description),
			Embedding:   emb,
			EmbedMethod: "tfidf-lsa",
			EmbedDim:    actualK,
		}
	}

	tempPath, err := specfts.WriteLSAModelTemp(lsaModel, modelPath)
	if err != nil {
		idx.logError("<post-processing>", "desc-lsa: save model temp error: %v", err)
		finish("failed: save model")
		return
	}
	if err := idx.db.PublishDescLSAGeneration(finalizeCtx, generation, vocabTerms, embeddings); err != nil {
		_ = os.Remove(tempPath)
		idx.logError("<post-processing>", "desc-lsa: publish generation error: %v", err)
		finish("failed: publish")
		return
	}
	if err := specfts.ActivateLSAModel(tempPath, modelPath); err != nil {
		idx.logError("<post-processing>", "desc-lsa: activate model error: %v", err)
		finish("failed: activate model")
		return
	}
	// State пишется последним: при ошибке выше state остаётся прежним.
	if err := specfts.SaveLSAState(statePath, &specfts.LSAState{
		Fingerprint:      fingerprint,
		Generation:       generation,
		RetryFingerprint: "",
		Pending:          0,
		Params:           params,
		Algorithm:        specfts.AlgorithmVersion,
		NumDocs:          nDocs,
		TrainedAt:        time.Now(), // локальное время оператора
	}); err != nil {
		idx.logError("<post-processing>", "desc-lsa: state save error: %v", err)
		finish("failed: save state")
		return
	}
	finish("retrained")
	if err := idx.db.DeleteDescLSAGenerationsExcept(finalizeCtx, generation, previousGeneration); err != nil {
		idx.logError("<post-processing>", "desc-lsa: stale generation cleanup error: %v", err)
	}
}
