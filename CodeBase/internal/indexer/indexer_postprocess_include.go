package indexer

import (
	"context"
	"strings"

	"github.com/codebase/internal/model"
	"github.com/codebase/internal/store"
)

// postProcessIncludeDirectives выполняет глобальный пакетный резолв
// include-директив, записанных прогоном с NULL-резолвом: точное сопоставление
// кандидатов путей (store.FindLatestFileIDsByLowerPaths) → H-fallback по
// basename для неразрешённых (store.FindLatestHFileIDsByLowerBaseNames) →
// пакетный UPDATE resolved_file_id. Правило выбора при нескольких
// совпадениях: минимальный уровень кандидата (близость к каталогу
// источника; SQL-кандидаты все level 0), при равенстве уровня —
// максимальный id по кандидату и по обеим веткам path/rel_path (последнее
// поколение при дублях). Ошибка этапа не прерывает прогон: фиксируется в
// ошибках, затронутые директивы остаются с NULL (паритет со старым точечным
// резолвом). No-op при пустом pending.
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
			if candidate.Path != "" {
				candidateSet[candidate.Path] = struct{}{}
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
// резолвы (обновляются только успешно вычисленные пары). Fallback применяется
// только к директивам, чей include-путь оканчивается на .h или не имеет
// расширения (hFallbackEligible).
func (idx *Indexer) resolveIncludeFallbacks(ctx context.Context, refs []*PendingIncludeRef, resolutions *[]store.IncludeDirectiveResolution, collector *statsCollector) {
	nameSet := make(map[string]struct{})
	for _, ref := range refs {
		if ref == nil || !hFallbackEligible(ref.IncludePath) {
			continue
		}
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
		if ref == nil || !hFallbackEligible(ref.IncludePath) {
			continue
		}
		if id := baseIDs[store.NormalizeLookupBaseName(ref.IncludePath)]; id != 0 {
			*resolutions = append(*resolutions, store.IncludeDirectiveResolution{ID: ref.DirectiveID, ResolvedFileID: id})
		}
	}
}

// hFallbackEligible — отсечка H-fallback по расширению цели (design D5):
// fallback применяется к директивам, чей include-путь оканчивается на .h
// или не имеет расширения. По построению no-op (basename с расширением
// физически не совпадает с H-целью), страховка от будущих изменений
// H-лукапа и расширений-пограничников.
func hFallbackEligible(includePath string) bool {
	base := store.NormalizeLookupBaseName(includePath)
	dot := strings.LastIndex(base, ".")
	if dot < 0 {
		return true
	}
	return base[dot:] == ".h"
}

// latestIncludeTargetID выбирает совпадение с минимальным уровнем кандидата
// (близость к каталогу источника), при равенстве уровня — максимальный id
// (последнее поколение при дублях; SQL-кандидаты все level 0 — прежнее
// правило максимального id без изменений).
func latestIncludeTargetID(ref *PendingIncludeRef, pathIDs map[string]int64) int64 {
	var id int64
	bestLevel := -1
	for _, candidate := range ref.Candidates {
		resolved := pathIDs[candidate.Path]
		if resolved == 0 {
			continue
		}
		if bestLevel == -1 || candidate.Level < bestLevel {
			id, bestLevel = resolved, candidate.Level
			continue
		}
		if candidate.Level == bestLevel && resolved > id {
			id = resolved
		}
	}
	return id
}
