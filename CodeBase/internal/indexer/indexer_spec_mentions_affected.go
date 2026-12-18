package indexer

import (
	"fmt"

	"github.com/codebase/internal/store"
)

// specMentionAffectedInput — входы чистой сборки пересчитываемого множества
// (change spec-mentions-incremental-resolve, design D1): результаты
// store-запросов стадии, без обращений к БД.
type specMentionAffectedInput struct {
	// HasRunState — состояние прогона создано пайплайном; вне пайплайна
	// (тесты стадии) выполняется полный резолв.
	HasRunState bool
	// ForceFull — прогон обязан идти полным путём (init/полная пересборка,
	// неполное состояние), ForceFullReason — причина.
	ForceFull       bool
	ForceFullReason string
	// DefaultBranchChanged — discovery обнаружил смену is_default линии.
	DefaultBranchChanged bool
	// StuckPendingRunID — id предыдущего прогона с неснятым признаком
	// spec_mentions_pending (> 0 → полный резолв).
	StuckPendingRunID int64
	// S1Sources — источники spec-файлов прогона и реатрибутированных
	// spec-файлов.
	S1Sources []store.SpecSourceRef
	// SimpleSources — S₃ по simple-правилу (fallback-kind'ы: api_table,
	// method-фолбэк, unknown second-chance).
	SimpleSources []store.SpecSourceRef
	// PreciseSources — S₃ по precise-правилам 1–3 (single-winner kind'ы).
	PreciseSources []store.SpecSourceRef
	// DeletedEdgeSources — правило 4: источники рёбер, удалённых reconcile
	// как unresolved.
	DeletedEdgeSources []store.SpecSourceRef
	// S1Files, TouchedNames — счётчики для лога.
	S1Files      int
	TouchedNames int
}

// specMentionAffectedCounters — счётчики множества для indexer_errors_*.log.
type specMentionAffectedCounters struct {
	S1Files        int
	S1Sources      int
	TouchedNames   int
	S3Simple       int
	S3Precise      int
	S3DeletedEdges int
	NewInS1        int
	NewInSimple    int
	NewInPrecise   int
	NewInDeleted   int
	Sources        int
}

// specMentionAffectedPlan — результат сборки: полный резолв с причиной либо
// множество источников S = S₁ ∪ S₃.
type specMentionAffectedPlan struct {
	Full       bool
	FullReason string
	Sources    *store.SpecSourceSet
	Counters   specMentionAffectedCounters
}

// assembleSpecMentionAffected — чистая функция: ALL при отсутствии
// состояния прогона, смене default-ветки или «застрявшем» предыдущем
// прогоне (независимо от состава его файлов — design D2/B1); иначе
// объединение источников по триггерам с дедупликацией. New* — сколько
// источников каждый триггер добавил к множеству (для лога).
func assembleSpecMentionAffected(in specMentionAffectedInput) specMentionAffectedPlan {
	plan := specMentionAffectedPlan{Sources: store.NewSpecSourceSet()}
	switch {
	case !in.HasRunState:
		plan.Full, plan.FullReason = true, "no run state"
		return plan
	case in.ForceFull:
		plan.Full, plan.FullReason = true, in.ForceFullReason
		return plan
	case in.DefaultBranchChanged:
		plan.Full, plan.FullReason = true, "default branch changed"
		return plan
	case in.StuckPendingRunID > 0:
		plan.Full, plan.FullReason = true, fmt.Sprintf("pending run #%d", in.StuckPendingRunID)
		return plan
	}
	c := &plan.Counters
	c.S1Files = in.S1Files
	c.TouchedNames = in.TouchedNames
	c.S1Sources = len(in.S1Sources)
	// Единая граница семейства с полным путём (specReferenceRelationsPredicate):
	// источники вне четырёх spec-типов в S не входят.
	c.NewInSimple = plan.Sources.AddAll(filterSpecMentionSources(in.SimpleSources))
	c.S3Simple = len(in.SimpleSources)
	c.NewInPrecise = plan.Sources.AddAll(filterSpecMentionSources(in.PreciseSources))
	c.S3Precise = len(in.PreciseSources)
	c.NewInDeleted = plan.Sources.AddAll(filterSpecMentionSources(in.DeletedEdgeSources))
	c.S3DeletedEdges = len(in.DeletedEdgeSources)
	// S₁ добавляется последним: пересчёт источников файлов прогона
	// обязателен, даже если S₃ их уже выбрал.
	c.NewInS1 = plan.Sources.AddAll(in.S1Sources)
	c.Sources = plan.Sources.Len()
	return plan
}

// filterSpecMentionSources оставляет источники семейства references_code
// (четыре spec-типа, id ≠ 0).
func filterSpecMentionSources(refs []store.SpecSourceRef) []store.SpecSourceRef {
	out := refs[:0:0]
	for _, ref := range refs {
		if isSpecMentionSource(ref.Type, ref.ID) {
			out = append(out, ref)
		}
	}
	return out
}

// String — «s1_files=… s1_sources=… …» для лога.
func (c specMentionAffectedCounters) String() string {
	return fmt.Sprintf("s1_files=%d s1_sources=%d(+%d) touched_names=%d s3_simple=%d(+%d) s3_precise=%d(+%d) s3_deleted_edges=%d(+%d) sources=%d",
		c.S1Files, c.S1Sources, c.NewInS1, c.TouchedNames, c.S3Simple, c.NewInSimple, c.S3Precise, c.NewInPrecise, c.S3DeletedEdges, c.NewInDeleted, c.Sources)
}
