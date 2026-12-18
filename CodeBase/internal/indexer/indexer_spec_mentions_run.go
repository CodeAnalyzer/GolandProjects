package indexer

import (
	"github.com/codebase/internal/store"
)

// specMentionsRunState — данные прогона для инкрементальной пост-обработки
// spec_code_mentions (change spec-mentions-incremental-resolve, design D1/D2).
// Заполняется подготовительными фазами и reconcile корневого Indexer'а
// (discovery → safety-net → walk → reconcile), читается стадией spec-mentions.
// nil у Indexer'ов, созданных вне пайплайна (тесты стадии): пост-обработка
// выполняет полный резолв.
type specMentionsRunState struct {
	// RunID — scan_run прогона: файлы прогона (files.scan_run_id) дают S₁.
	RunID int64
	// ForceFull — прогон обязан идти полным путём независимо от файлов:
	// init/полная пересборка (все файлы корпуса — «затронутые», инкремент
	// стоил бы как полный, design D1/D2) или неполнота собранного состояния
	// (ошибка сбора имён старых поколений — fallback-kind'ы S₃ были бы
	// неполными, all-or-nothing). ForceFullReason — причина для заметки/лога.
	ForceFull       bool
	ForceFullReason string
	// DefaultBranchChanged — discovery обнаружил смену is_default линии:
	// приоритет кандидатов изменился для всех имён → S = ALL.
	DefaultBranchChanged bool
	// ReattributedSpecFiles — spec-файлы, сменившие product/branch-привязку
	// (backfill discovery): их источники входят в S₁ целиком (смена scope
	// всех упоминаний файла).
	ReattributedSpecFiles []int64
	// ReattributedCodeFiles — кода-файлы, сменившие привязку: их сущности —
	// кандидаты precise-слоя (ранг мог измениться).
	ReattributedCodeFiles []int64
	// OldGenerationIDs — старые поколения файлов основного и safety-net
	// reconcile (строки ещё живы в момент сбора имён).
	OldGenerationIDs []int64
	// OldGenerationNames — имена сущностей старых поколений по видам
	// (исчезнувшие кандидаты): затронутые имена N для fallback-kind'ов.
	OldGenerationNames *store.EntityNames
	// DeletedEdgeSources — источники рёбер references_code, удалённых
	// reconcile как unresolved (цель исчезла): правило 4, без precise-фильтра.
	DeletedEdgeSources []store.SpecSourceRef
}

// beginSpecMentionsRun создаёт состояние прогона сразу после CreateScanRun —
// до discovery, safety-net и walk, которые его заполняют.
func (idx *Indexer) beginSpecMentionsRun(runID int64) {
	idx.specMentions = &specMentionsRunState{RunID: runID}
}

// markSpecMentionsFull обязывает прогон выполнить полный резолв с причиной
// reason (init/полная пересборка; неполное состояние). Повторный вызов
// причину не перезаписывает.
func (idx *Indexer) markSpecMentionsFull(reason string) {
	if idx.specMentions == nil {
		idx.specMentions = &specMentionsRunState{}
	}
	if !idx.specMentions.ForceFull {
		idx.specMentions.ForceFull = true
		idx.specMentions.ForceFullReason = reason
	}
}

// recordReconcileForSpecMentions переносит результаты этапа согласования
// (oldIDs, имена старых поколений, источники удалённых references_code-рёбер)
// в состояние прогона. Вызывается и из основного reconcile, и из safety-net.
func (idx *Indexer) recordReconcileForSpecMentions(oldIDs []int64, names *store.EntityNames, deletedSources []store.SpecSourceRef) {
	st := idx.specMentions
	if st == nil {
		return
	}
	st.OldGenerationIDs = append(st.OldGenerationIDs, oldIDs...)
	if st.OldGenerationNames == nil {
		st.OldGenerationNames = names
	} else {
		st.OldGenerationNames.Merge(names)
	}
	st.DeletedEdgeSources = append(st.DeletedEdgeSources, deletedSources...)
}
