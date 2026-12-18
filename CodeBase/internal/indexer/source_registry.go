package indexer

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"time"

	"github.com/codebase/internal/fswalk"
	"github.com/codebase/internal/model"
	"github.com/codebase/internal/store"
)

// sourceEntry — каталог-источник: привязка (префикс → продукт/линия) плюс
// имя продукта для мест, где нужно строковое имя (spec-парсинг).
type sourceEntry struct {
	store.FileSourceBinding
	ProductName string
}

// sourceRegistry — префиксная карта git-источников, разделяемая воркерами
// индексации: файл берёт продукт/линию источника с самым длинным подходящим
// префиксом пути.
type sourceRegistry struct {
	mu       sync.RWMutex
	bindings []sourceEntry
}

func newSourceRegistry() *sourceRegistry {
	return &sourceRegistry{}
}

func (r *sourceRegistry) set(bindings []sourceEntry) {
	r.mu.Lock()
	r.bindings = bindings
	r.mu.Unlock()
}

// match возвращает привязку источника с самым длинним префиксом path
// (граница префикса — разделитель пути, '/' и '\'), либо nil — файл вне
// git-источников, продукт определяется прежней эвристикой.
func (r *sourceRegistry) match(path string) *sourceEntry {
	r.mu.RLock()
	defer r.mu.RUnlock()

	var best *sourceEntry
	bestLen := -1
	for i := range r.bindings {
		prefix := r.bindings[i].Path
		if path == prefix {
			// Точное совпадение на практике не встречается (индексируются
			// файлы), но семантика «источник покрывает свой каталог» корректна.
			if len(prefix) > bestLen {
				best = &r.bindings[i]
				bestLen = len(prefix)
			}
			continue
		}
		if len(path) <= len(prefix) {
			continue
		}
		if !hasPathPrefix(path, prefix) {
			continue
		}
		if c := path[len(prefix)]; c != '/' && c != '\\' {
			continue
		}
		if len(prefix) > bestLen {
			best = &r.bindings[i]
			bestLen = len(prefix)
		}
	}
	return best
}

// hasPathPrefix — bytes.HasPrefix без import strings в горячем пути.
func hasPathPrefix(path, prefix string) bool {
	return len(path) >= len(prefix) && path[:len(prefix)] == prefix
}

// resolveFileProduct определяет продукт файла: git-источник (discovery)
// имеет приоритет над эвристикой по имени каталога — имена вроде
// fa-contracts-11017 больше не порождают псевдопродуктов.
func (idx *Indexer) resolveFileProduct(ctx context.Context, file fswalk.FileInfo) (productName string, dsProductID int64, err error) {
	if src := idx.shared.sourceRegistry.match(file.Path); src != nil {
		return src.ProductName, src.ProductID, nil
	}
	if p := extractCanonicalDSProductName(file.Path, file.RelPath); p != "" {
		pid, resolveErr := idx.resolveDSProductID(ctx, p)
		if resolveErr != nil {
			return "", 0, resolveErr
		}
		return p, pid, nil
	}
	return "", 0, nil
}

// gitSourceDetector — минимальный интерфейс детектора git-источника:
// *gitDetector — боевая реализация (git CLI + кэш на время скана),
// подставные детекторы — в тестах пула детекции (change
// update-startup-visibility).
type gitSourceDetector interface {
	Detect(ctx context.Context, dir string) (*GitSource, error)
}

// discoverGitSources — discovery git-источников среди непосредственных
// детей root_path перед обходом файлов: параллельная (пул parallel воркеров,
// нормализуется normalizeParallel) git-детекция каждого каталога с .git,
// затем последовательные upsert продуктов/линий, пометка default-ветки,
// публикация префиксной карты в реестр и backfill существующих строк files.
// Прогресс детекции и пост-детекционной работы отображается стадиями
// репортера (collector): «git detection: N/M» (счётчик — только детекция) и
// «source registry: upsert». Возвращает cutoff (до upsert) для последующей
// очистки устаревших линий. Не-git каталоги и каталоги без remote остаются
// на прежней эвристике продукта по пути; недоступный git CLI — warning и
// пропуск каталога.
func (idx *Indexer) discoverGitSources(ctx context.Context, rootPath string, detector gitSourceDetector, parallel int, collector *statsCollector) time.Time {
	cutoff := time.Now()

	entries, err := os.ReadDir(rootPath)
	if err != nil {
		idx.logError(rootPath, "Source discovery: %v", err)
		return cutoff
	}

	// Кандидаты: непосредственные дети root_path с .git — дёшево (по одному
	// stat'у на каталог), порядок ReadDir детерминирован.
	candidates := make([]string, 0, len(entries))
	for _, entry := range entries {
		if !entry.IsDir() {
			continue
		}
		dir := filepath.Join(rootPath, entry.Name())
		if _, err := os.Stat(filepath.Join(dir, ".git")); err != nil {
			continue
		}
		candidates = append(candidates, dir)
	}

	// Детекция пулом воркеров: вместо 3*N последовательных спавнов git.exe —
	// до parallel одновременных. Результаты собираются по индексу кандидата
	// (не по каналу) — порядок сохраняется, последующие upsert'ы
	// последовательны и детерминированы. Все подготовительные стадии имеют
	// общий префикс «preparing» — репортер держит их на ОДНОЙ строке
	// прогресса, деталь сменяется перезаписью (без перевода строки между
	// фазами подготовки).
	pool := normalizeParallel(parallel)
	results := make([]*GitSource, len(candidates))
	detected := 0
	var stageMu sync.Mutex
	setStage := func(stage string) {
		if collector != nil {
			collector.Add(func(stats *model.ScanStats) { stats.Stage = stage })
		}
	}
	if len(candidates) > 0 {
		setStage(fmt.Sprintf("preparing: git detection 0/%d", len(candidates)))
	}
	var wg sync.WaitGroup
	for worker := 0; worker < pool; worker++ {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()
			for i := worker; i < len(candidates); i += pool {
				select {
				case <-ctx.Done():
					return
				default:
				}
				dir := candidates[i]
				src, err := detector.Detect(ctx, dir)
				if err != nil {
					idx.logError(dir, "Source discovery skipped (git unavailable): %v", err)
				} else if src != nil {
					results[i] = src
				}
				// Счётчик стадии — под мьютексом вместе с записью Stage, чтобы
				// кадры репортера были монотонны (N не «прыгал» назад из-за
				// чередования горутин между чтением счётчика и setStage).
				stageMu.Lock()
				detected++
				setStage(fmt.Sprintf("preparing: git detection %d/%d", detected, len(candidates)))
				stageMu.Unlock()
			}
		}(worker)
	}
	wg.Wait()

	// Пост-детекционная работа — деталь той же prep-строки без счётчика
	// детекции: upsert'ы + маркировка default + backfill не «висят» на N/M.
	setStage("preparing: source registry upsert")

	defaultBranch := "develop"
	if idx.config != nil && idx.config.Indexer.DefaultBranch != "" {
		defaultBranch = idx.config.Indexer.DefaultBranch
	}

	bindings := make([]sourceEntry, 0, len(candidates))
	discoveredProducts := make(map[int64]struct{})

	// Продукты резолвятся до upsert'ов линий: снимок default-линий для
	// обнаружения смены default-ветки (задача 2.6 change
	// spec-mentions-incremental-resolve) берётся до любого upsert'a —
	// UpsertDSProductBranch на path-конфликте сбрасывает is_default, и снимок
	// после upsert'ов, но до SetDefaultBranch, отличал бы сброс от смены
	// неверно. resolveDSProductID кэшируется — повторный резолв в цикле
	// upsert'ов не ходит в БД.
	type resolvedSource struct {
		dir       string
		src       *GitSource
		productID int64
	}
	resolved := make([]resolvedSource, 0, len(candidates))
	for i, dir := range candidates {
		src := results[i]
		if src == nil {
			// нет remote / unborn HEAD / ошибка детекции — прежняя
			// эвристика по пути
			continue
		}
		productID, err := idx.resolveDSProductID(ctx, src.Product)
		if err != nil {
			idx.logError(dir, "Source discovery product upsert: %v", err)
			continue
		}
		resolved = append(resolved, resolvedSource{dir: dir, src: src, productID: productID})
		discoveredProducts[productID] = struct{}{}
	}
	snapshotProducts := int64SetKeys(discoveredProducts)
	defaultsBefore, err := idx.db.DSProductBranchDefaults(ctx, snapshotProducts)
	if err != nil {
		idx.logError(rootPath, "Source discovery default snapshot: %v", err)
		// Консервативно: без снимка смена default не обнаружить — прогон
		// идёт полным резолвом (ревью M3), а не пропускает проверку.
		idx.onDefaultSnapshotUnavailable(ctx, rootPath)
		defaultsBefore = nil
	}

	upsertedProducts := make(map[int64]struct{}, len(resolved))
	for _, rs := range resolved {
		branchID, err := idx.db.UpsertDSProductBranch(ctx, rs.productID, rs.src.BranchName, rs.src.BranchKey, rs.dir, rs.src.CommitSHA, cutoff)
		if err != nil {
			idx.logError(rs.dir, "Source discovery branch upsert: %v", err)
			continue
		}
		upsertedProducts[rs.productID] = struct{}{}
		bindings = append(bindings, sourceEntry{
			// Нормализация как в walker (filepath.ToSlash): пути файлов и
			// префиксы источников в одной нотации.
			FileSourceBinding: store.FileSourceBinding{
				Path:      filepath.ToSlash(rs.dir),
				ProductID: rs.productID,
				BranchID:  branchID,
			},
			ProductName: rs.src.Product,
		})
	}

	// Маркировка default-ветки — после upsertов всех линий продуктов:
	// UpsertDSProductBranch на path-конфликте сбрасывает is_default, поэтому
	// метка, поставленная до upsertа строки default-ветки, была бы затёрта
	// (develop-чекаут не обязан сортироваться первым среди каталогов
	// продукта, побайтовый порядок: ...-ZAPK < ...-check-save-pti < ...-develop).
	// Только продукты с успешной строкой линии (как до change): маркировка
	// продукта, все upsert'ы которого упали, могла бы дать ложную «смену
	// default» и лишний полный резолв (ревью M3).
	for productID := range upsertedProducts {
		if err := idx.db.SetDefaultBranch(ctx, productID, defaultBranch); err != nil {
			idx.logError(rootPath, "Source discovery default mark: %v", err)
		}
	}
	// Смена default-ветки продукта меняет приоритет кандидатов для всех имён:
	// помечаем все прогоны незавершёнными — текущий прогон выполнит полный
	// резолв references_code (design D2). Сравнение — по продуктам снимка;
	// продукты с упавшими upsert'ами не менялись и сменой не считаются.
	if defaultsBefore != nil {
		defaultsAfter, err := idx.db.DSProductBranchDefaults(ctx, snapshotProducts)
		if err != nil {
			idx.logError(rootPath, "Source discovery default snapshot (after): %v", err)
			idx.onDefaultSnapshotUnavailable(ctx, rootPath)
		} else if defaultBranchesChanged(defaultsBefore, defaultsAfter) {
			idx.onDefaultBranchesChanged(ctx, rootPath, defaultsBefore, defaultsAfter)
		}
	}

	idx.shared.sourceRegistry.set(bindings)

	if len(bindings) > 0 {
		backfill := make([]store.FileSourceBinding, len(bindings))
		for i := range bindings {
			backfill[i] = bindings[i].FileSourceBinding
		}
		changed, err := idx.db.BackfillFilesFromSources(ctx, backfill)
		if err != nil {
			idx.logError(rootPath, "Source discovery backfill: %v", err)
		} else if len(changed) > 0 {
			idx.recordReattributedFiles(ctx, changed)
			// В лог, а не в консоль: вывод поверх кадров прогресс-репортера
			// (\r-спиннер) разрывает строку прогресса.
			idx.errorLogger.Printf("Source discovery: %d git sources, backfilled %d existing file rows", len(bindings), len(changed))
		}
	}
	// Stage здесь НЕ сбрасываем: в update после discovery идут ещё prep-фазы
	// (safety-net, load state), и окно с пустым Stage между ними рисовало
	// ложный кадр счётчиков «update | scanned=0». Переход к строке счётчиков
	// walk делает вызывающий код (init — runner.go до обхода, update — после
	// загрузки состояния), который всегда выставляет Stage = "".
	return cutoff
}

// recordReattributedFiles делит реатрибутированные backfill'ом файлы на
// spec-файлы (их источники входят в S₁ — scope упоминаний изменился) и
// кода-файлы (их сущности — кандидаты precise-слоя) и передаёт в состояние
// прогона (задача 2.5). Ошибка классификации — предупреждение: реатрибуция
// без классификации означает лишь менее точное множество пересчёта.
func (idx *Indexer) recordReattributedFiles(ctx context.Context, changed []int64) {
	if idx.specMentions == nil {
		return
	}
	specIDs, err := idx.db.SpecFileIDsAmong(ctx, changed)
	if err != nil {
		idx.logError("<source-discovery>", "Spec file classification of backfilled rows: %v", err)
		return
	}
	specSet := make(map[int64]struct{}, len(specIDs))
	for _, id := range specIDs {
		specSet[id] = struct{}{}
	}
	for _, id := range changed {
		if _, ok := specSet[id]; ok {
			idx.specMentions.ReattributedSpecFiles = append(idx.specMentions.ReattributedSpecFiles, id)
		} else {
			idx.specMentions.ReattributedCodeFiles = append(idx.specMentions.ReattributedCodeFiles, id)
		}
	}
}

// onDefaultSnapshotUnavailable — консервативный исход при ошибке снимка
// default-линий (ревью M3): смену default не обнаружить, поэтому прогон
// идёт полным резолвом — как при подтверждённой смене, с пометкой всех
// записей scan_runs.
func (idx *Indexer) onDefaultSnapshotUnavailable(ctx context.Context, rootPath string) {
	idx.errorLogger.Printf("Source discovery: default branch snapshot unavailable, forcing full references_code resolve")
	idx.onDefaultBranchesChanged(ctx, rootPath, nil, nil)
}

// onDefaultBranchesChanged — реакция на смену default-ветки продукта:
// все записи scan_runs помечаются незавершёнными (текущий прогон выполнит
// полный резолв references_code), лог — в indexer_errors_*.log.
func (idx *Indexer) onDefaultBranchesChanged(ctx context.Context, rootPath string, before, after map[int64]map[int64]bool) {
	if idx.specMentions != nil {
		idx.specMentions.DefaultBranchChanged = true
	}
	n, err := idx.db.MarkAllSpecMentionsPending(ctx)
	if err != nil {
		idx.logError(rootPath, "Source discovery: mark scan runs pending after default branch change: %v", err)
		return
	}
	idx.errorLogger.Printf("Source discovery: default branch changed (before %v, after %v), marked %d scan runs pending full references_code resolve", before, after, n)
}

func int64SetKeys(set map[int64]struct{}) []int64 {
	keys := make([]int64, 0, len(set))
	for k := range set {
		keys = append(keys, k)
	}
	return keys
}

// defaultBranchesChanged — сравнение снимков линий по множеству default-
// линий каждого продукта, у которого до upsert'ов уже были строки; новый
// продукт (строк раньше не было) сменой не считается.
func defaultBranchesChanged(before, after map[int64]map[int64]bool) bool {
	for productID, beforeBranches := range before {
		if len(beforeBranches) == 0 {
			continue
		}
		if !sameDefaultIDs(beforeBranches, after[productID]) {
			return true
		}
	}
	return false
}

func sameDefaultIDs(a, b map[int64]bool) bool {
	defaults := func(m map[int64]bool) []int64 {
		var out []int64
		for id, isDefault := range m {
			if isDefault {
				out = append(out, id)
			}
		}
		sort.Slice(out, func(i, j int) bool { return out[i] < out[j] })
		return out
	}
	aIDs, bIDs := defaults(a), defaults(b)
	if len(aIDs) != len(bIDs) {
		return false
	}
	for i := range aIDs {
		if aIDs[i] != bIDs[i] {
			return false
		}
	}
	return true
}

// cleanupStaleBranches удаляет строки линий без файлов, существовавшие до
// discovery (каталог источника исчез или переключен): вызывается в конце
// скана, когда удаление исчезнувших файлов уже выполнено.
func (idx *Indexer) cleanupStaleBranches(ctx context.Context, cutoff time.Time) {
	if ctx.Err() != nil {
		return
	}
	n, err := idx.db.DeleteStaleDSProductBranches(ctx, cutoff)
	if err != nil {
		idx.logError("<source-discovery>", "stale branch cleanup: %v", err)
		return
	}
	if n > 0 {
		idx.errorLogger.Printf("Source discovery: removed %d stale branch rows without files", n)
	}
}
