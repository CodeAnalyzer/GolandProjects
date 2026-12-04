package indexer

import (
	"context"

	"github.com/codebase/internal/model"
	"github.com/codebase/internal/store"
)

// postProcessIncludeDirectives выполняет глобальный пакетный резолв
// include-директив, записанных прогоном с NULL-резолвом: точное сопоставление
// кандидатов путей (store.FindLatestFileIDsByLowerPaths) → H-fallback по
// basename для неразрешённых (store.FindLatestHFileIDsByLowerBaseNames) →
// пакетный UPDATE resolved_file_id. Правило выбора при нескольких
// совпадениях — максимальный id: по всем кандидатам директивы и по обеим
// веткам path/rel_path (последнее поколение при дублях). Ошибка этапа не
// прерывает прогон: фиксируется в ошибках, затронутые директивы остаются с
// NULL (паритет со старым точечным резолвом). No-op при пустом pending.
func (idx *Indexer) postProcessIncludeDirectives(ctx context.Context, collector *statsCollector) {
	refs := idx.snapshotPendingIncludeRefs()
	if len(refs) == 0 {
		return
	}

	candidateSet := make(map[string]struct{})
	for _, ref := range refs {
		if ref == nil {
			continue
		}
		for _, candidate := range ref.Candidates {
			if candidate != "" {
				candidateSet[candidate] = struct{}{}
			}
		}
	}
	candidates := make([]string, 0, len(candidateSet))
	for candidate := range candidateSet {
		candidates = append(candidates, candidate)
	}

	resolutions := make([]store.IncludeDirectiveResolution, 0, len(refs))
	unresolved := make([]*PendingIncludeRef, 0, len(refs))

	if len(candidates) > 0 {
		pathIDs, err := idx.db.FindLatestFileIDsByLowerPaths(ctx, candidates)
		if err != nil {
			// Ошибка точного этапа: директивы остаются NULL, прогон продолжается.
			idx.logError("<post-processing>", "Error resolving include path candidates: %v", err)
			collector.Add(func(stats *model.ScanStats) { stats.Errors++ })
			return
		}
		for _, ref := range refs {
			if ref == nil {
				continue
			}
			if id := latestIncludeTargetID(ref, pathIDs); id != 0 {
				resolutions = append(resolutions, store.IncludeDirectiveResolution{ID: ref.DirectiveID, ResolvedFileID: id})
			} else {
				unresolved = append(unresolved, ref)
			}
		}
	} else {
		unresolved = append(unresolved, refs...)
	}

	if len(unresolved) > 0 {
		idx.resolveIncludeFallbacks(ctx, unresolved, &resolutions, collector)
	}

	if err := idx.db.UpdateIncludeDirectiveResolutions(ctx, resolutions); err != nil {
		idx.logError("<post-processing>", "Error updating include directive resolutions: %v", err)
		collector.Add(func(stats *model.ScanStats) { stats.Errors++ })
	}
}

// resolveIncludeFallbacks резолвит неразрешённые точно директивы по basename
// среди H-файлов; ошибка fallback-этапа не отменяет уже найденные точные
// резолвы (обновляются только успешно вычисленные пары).
func (idx *Indexer) resolveIncludeFallbacks(ctx context.Context, refs []*PendingIncludeRef, resolutions *[]store.IncludeDirectiveResolution, collector *statsCollector) {
	nameSet := make(map[string]struct{})
	for _, ref := range refs {
		if name := store.NormalizeLookupBaseName(ref.IncludePath); name != "" {
			nameSet[name] = struct{}{}
		}
	}
	names := make([]string, 0, len(nameSet))
	for name := range nameSet {
		names = append(names, name)
	}
	if len(names) == 0 {
		return
	}

	baseIDs, err := idx.db.FindLatestHFileIDsByLowerBaseNames(ctx, names)
	if err != nil {
		idx.logError("<post-processing>", "Error resolving include H fallback names: %v", err)
		collector.Add(func(stats *model.ScanStats) { stats.Errors++ })
		return
	}
	for _, ref := range refs {
		if id := baseIDs[store.NormalizeLookupBaseName(ref.IncludePath)]; id != 0 {
			*resolutions = append(*resolutions, store.IncludeDirectiveResolution{ID: ref.DirectiveID, ResolvedFileID: id})
		}
	}
}

// latestIncludeTargetID выбирает максимальный id среди всех кандидатов
// директивы, нашедших совпадение (кандидаты не образуют приоритета).
func latestIncludeTargetID(ref *PendingIncludeRef, pathIDs map[string]int64) int64 {
	var id int64
	for _, candidate := range ref.Candidates {
		if resolved := pathIDs[candidate]; resolved > id {
			id = resolved
		}
	}
	return id
}
