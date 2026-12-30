package indexer

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/codebase/internal/config"
	"github.com/codebase/internal/fswalk"
	"github.com/codebase/internal/model"
	"github.com/codebase/internal/store"
)

func (idx *Indexer) walkerPatterns() ([]string, []string) {
	supported := fswalk.GetSupportedExtensions()
	supportedSet := make(map[string]struct{}, len(supported))
	for _, ext := range supported {
		supportedSet[strings.ToLower(strings.TrimSpace(ext))] = struct{}{}
	}

	includePatterns := supported
	excludePatterns := []string(nil)
	if idx.config != nil {
		excludePatterns = idx.config.Indexer.ExcludePatterns
		if len(idx.config.Indexer.IncludePatterns) > 0 {
			filtered := make([]string, 0, len(idx.config.Indexer.IncludePatterns))
			seen := make(map[string]struct{}, len(idx.config.Indexer.IncludePatterns))
			for _, pattern := range idx.config.Indexer.IncludePatterns {
				normalized := strings.ToLower(strings.TrimSpace(pattern))
				if normalized == "" {
					continue
				}
				ext := normalized

				ext = strings.TrimPrefix(ext, "*")

				if !strings.HasPrefix(ext, ".") {
					continue
				}
				if _, ok := supportedSet[ext]; !ok {
					continue
				}
				if _, ok := seen[normalized]; ok {
					continue
				}
				seen[normalized] = struct{}{}
				filtered = append(filtered, normalized)
			}
			if len(filtered) > 0 {
				sort.Strings(filtered)
				includePatterns = filtered
			}
		}
	}

	return includePatterns, excludePatterns
}

func (idx *Indexer) InitCtx(ctx context.Context, rootPath string, parallel int) (*model.ScanStats, error) {
	return idx.runInitPipeline(ctx, rootPath, parallel, time.Now())
}

// InitCtxStartedAt — вариант InitCtx с внешней точкой отсчёта
// подготовительного окна (до InitSchema/NewDB в cmd): работа схемы БД
// атрибутируется в PrepMiscMs (change update-startup-visibility).
func (idx *Indexer) InitCtxStartedAt(ctx context.Context, rootPath string, parallel int, prepStartedAt time.Time) (*model.ScanStats, error) {
	return idx.runInitPipeline(ctx, rootPath, parallel, prepStartedAt)
}

// runInitPipeline — штатный init-пайплайн: walk без pre-filter → парсинг →
// batch insert → пост-обработка → LSA. Используется при первичной индексации
// и при полной пересборке из update --modified=false; строка обхода в обоих
// режимах — «indexing», режим виден в баннере (change
// progress-phase-sectioning). prepStartedAt — точка отсчёта
// подготовительного окна (InitSchema в cmd для InitCtxStartedAt).
func (idx *Indexer) runInitPipeline(ctx context.Context, rootPath string, parallel int, prepStartedAt time.Time) (*model.ScanStats, error) {
	// Репортер стартует до всех подготовительных фаз (change
	// update-startup-visibility): discovery виден стадией до walk. Стадия
	// «preparing: starting» выставляется до старта репортера, чтобы медленный
	// CreateScanRun не рисовал ложный кадр «indexing … scanned=0».
	collector := newStatsCollector(false)
	collector.Add(func(stats *model.ScanStats) { stats.Stage = "preparing: starting" })
	stopProgress := startProgressReporter(collector.Snapshot)
	defer stopProgress()
	// Сэмплер памяти прогона (change indexer-memory-footprint, design D1):
	// явный старт рядом с репортером и остановка через defer — ранние
	// возвраты и отмена не оставляют горутину.
	collector.StartMemoryProbe()
	defer collector.StopMemoryProbe()
	// Дамп профилировщика финализируется на любом выходе пайплайна
	// (в т.ч. при отмене — записанное остаётся в файле).
	defer idx.closeProfile()

	scanRunID, err := idx.db.CreateScanRun(ctx, rootPath)
	if err != nil {
		return nil, fmt.Errorf("failed to create scan run: %w", err)
	}
	// Состояние прогона для инкрементальной пост-обработки упоминаний —
	// до discovery/safety-net/walk, которые его заполняют. Init (и полная
	// пересборка через runInitPipeline) идёт полным путём: все файлы корпуса
	// — «затронутые», инкремент стоил бы как полный (design D1/D2, ревью S1).
	idx.beginSpecMentionsRun(scanRunID)
	idx.markSpecMentionsFull("init")
	// Отменённый выход из пайплайна до финализации (ранний возврат с
	// ошибкой) снимает признак прогона, не изменившего БД (D8); после
	// finalizeRun — идемпотентный noop.
	defer idx.clearSpecMentionsPendingOnCanceledExit(ctx, scanRunID, collector)
	prepMiscDone := time.Now()

	// Discovery git-источников до обхода файлов: префиксная карта нужна
	// saveFileCtx (продукт/линия), backfill чинит существующие строки.
	// Детали «git detection N/M» / «source registry upsert» prep-строки
	// выставляет discoverGitSources через collector.
	discoveryStart := time.Now()
	discoveryCutoff := idx.discoverGitSources(ctx, rootPath, newGitDetector(), parallel, collector)
	discoveryDone := time.Now()
	// Подготовительные фазы закончились: строка счётчиков walk.
	collector.Add(func(stats *model.ScanStats) { stats.Stage = "" })

	includePatterns, excludePatterns := idx.walkerPatterns()
	walker := fswalk.NewWalker(rootPath, rootPath, includePatterns, excludePatterns)
	walkStart := time.Now()
	filesCh, errsCh := walker.WalkParallelCtx(ctx, parallel)

	// Воркеры читают файлы напрямую из filesCh и делают saveFile + processFile
	// параллельно. Это устраняет bottleneck последовательных INSERT-ов в один поток.
	var workersWG sync.WaitGroup
	workersWG.Add(1)
	go func() {
		defer workersWG.Done()
		idx.processFilesWorkerPoolInit(ctx, parallel, filesCh, scanRunID, collector)
	}()

	// Чтение ошибок walker'а с поддержкой отмены: при ctx.Done() выходим
	// из цикла и ждём завершения workers (они тоже получат ctx.Done()).
errorLoopInit:
	for {
		select {
		case err, ok := <-errsCh:
			if !ok {
				break errorLoopInit
			}
			idx.logError(rootPath, "Walker error: %v", err)
			collector.Add(func(stats *model.ScanStats) { stats.Errors++ })
		case <-ctx.Done():
			break errorLoopInit
		}
	}

	workersWG.Wait()
	walkSaveDone := time.Now()
	// Граница «конец индексации» для строки памяти отчёта (change
	// indexer-memory-footprint): сэмпл до начала пост-обработки, вне Lock
	// коллектора.
	collector.MarkIndexingEnd()
	if ctx.Err() == nil {
		// Единый идемпотентный бэкфилл FTS-векторов после фазы обхода
		// (walk-phase-roundtrip-cleanup): вставки файлов не заполняют
		// search_vector, строки с NULL получают вектор одним проходом
		// по каждой таблице до старта пост-обработки.
		collector.SetPhase(model.RunPhasePostProcessing)
		endBackfill := collector.Substage("fts-backfill")
		backfillErr := idx.db.BackfillSearchVectors(ctx)
		endBackfill()
		if backfillErr != nil {
			return nil, fmt.Errorf("failed to backfill search vectors: %w", backfillErr)
		}
		idx.runPostProcessingParallel(ctx, collector, parallel)
	}
	// Очистка устаревших линий (без файлов, до discovery) — после пост-
	// обработки, когда индексация файлов завершена.
	endCleanup := collector.Substage("cleanup-branches")
	idx.cleanupStaleBranches(ctx, discoveryCutoff)
	endCleanup()
	postProcessDone := time.Now()
	stats := collector.Snapshot()
	// Исход прогона по файлам для scan_runs (change
	// reduce-incremental-update-dead-tuples): в init (и полной пересборке,
	// делегирующей сюда) каждый файл новый, переиндексаций и удалений нет.
	// finalizeRun не получает режим прогона, а по счётчикам «init» и «update
	// без добавленных файлов» неотличимы — поэтому заполняется здесь, до
	// финализации. Вывод init эти поля не печатает.
	stats.FilesAdded = stats.FilesIndexed
	// Подготовительное окно init: схема (через prepStartedAt из cmd) +
	// scan run + discovery; safety-net/load state в init нет.
	stats.PrepMiscMs = prepMiscDone.Sub(prepStartedAt).Milliseconds()
	stats.DiscoveryMs = discoveryDone.Sub(discoveryStart).Milliseconds()
	stats.WalkSaveMs = walkSaveDone.Sub(walkStart).Milliseconds()
	stats.ProcessMs = 0 // Init: saveFile+processFile в одном цикле, per-phase через SaveMs/ParseMs
	stats.PostProcessMs = postProcessDone.Sub(walkSaveDone).Milliseconds()
	return idx.finalizeRun(ctx, rootPath, collector, scanRunID, &stats, prepStartedAt, postProcessDone)
}

// clearSpecMentionsPendingOnCanceledExit — отложенная защита признака
// прогона при отменённом выходе из пайплайна (change
// spec-mentions-incremental-resolve, D8): если пайплайн вернулся с
// отменённым контекстом, не дойдя до финализации (ранний возврат с ошибкой
// из prep-окна — discovery/load state), запись остаётся «running» с
// pending = TRUE и заставила бы следующий прогон выполнить полный резолв.
// Для прогона, не изменившего БД (specMentionsRunChangedNothing по счётчикам
// collector'а и состоянию прогона), признак снимается свежим контекстом.
// После finalizeRun, уже снявшего признак, — идемпотентный noop. Признаки
// прочих прогонов не трогаются; ошибка — предупреждение (консервативный исход).
func (idx *Indexer) clearSpecMentionsPendingOnCanceledExit(ctx context.Context, runID int64, collector *statsCollector) {
	if ctx.Err() == nil {
		return
	}
	var stats model.ScanStats
	if collector != nil {
		stats = collector.Snapshot()
	}
	if !idx.specMentionsRunChangedNothing(&stats) {
		return
	}
	fresh, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	cleared, err := idx.db.ClearSpecMentionsPendingForRun(fresh, runID)
	if err != nil {
		idx.logError("<spec-mentions>", "clear pending on canceled exit: %v", err)
		return
	}
	if cleared {
		idx.errorLogger.Printf("Spec mentions: run %d canceled before any change, pending marker cleared", runID)
	}
}

// specMentionsRunChangedNothing — истинно, когда отменённый прогон не мог
// изменить БД в частях, влияющих на references_code: ни один файл не
// сохранён/переиндексирован/удалён (FilesAdded/Updated/Indexed/Deleted = 0),
// discovery не менял default-ветку и привязки файлов, reconcile и safety-net
// ничего не удаляли и не переносили (состояние прогона без побочных эффектов).
// Тогда признак текущего прогона снимается при отмене (design D8); любое
// сомнение (например, файл сохранён, но воркер не завершился — FilesUpdated
// уже больше нуля) оставляет признак.
func (idx *Indexer) specMentionsRunChangedNothing(stats *model.ScanStats) bool {
	if stats.FilesIndexed != 0 || stats.FilesAdded != 0 || stats.FilesUpdated != 0 || stats.FilesDeleted != 0 {
		return false
	}
	st := idx.specMentions
	if st == nil {
		return true
	}
	return !st.DefaultBranchChanged &&
		len(st.ReattributedSpecFiles) == 0 &&
		len(st.ReattributedCodeFiles) == 0 &&
		len(st.OldGenerationIDs) == 0 &&
		len(st.DeletedEdgeSources) == 0
}

// finalizeRun — фаза финализации прогона (change progress-phase-sectioning):
// фиксация scan run и ANALYZE под строкой «finalizing», затем итоговые
// тайминги (дизайн D6): FinalizingMs — интервал фазы, TotalMs — от старта
// прогона до завершения финализации, UnaccountedMs — часть Total, не
// покрытая таймингами верхнего уровня, PostSubstageMs — тайминги под-стадий.
func (idx *Indexer) finalizeRun(ctx context.Context, rootPath string, collector *statsCollector, scanRunID int64, stats *model.ScanStats, prepStartedAt, postProcessDone time.Time) (*model.ScanStats, error) {
	status := "completed"
	if stats.Errors > 0 {
		status = "completed_with_errors"
	}
	// При отмене контекста используем свежий контекст для финализации scan_run,
	// чтобы записать статус даже после Ctrl+C.
	finalizeCtx := ctx
	canceled := ctx.Err() != nil
	if canceled {
		var cancel context.CancelFunc
		finalizeCtx, cancel = context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		status = "canceled"
	}

	collector.SetPhase(model.RunPhaseFinalizing)
	collector.Add(func(s *model.ScanStats) { s.Stage = "scan run" })
	if err := idx.db.UpdateScanRun(finalizeCtx, scanRunID, store.ScanRunTotals{
		FilesScanned:    stats.FilesScanned,
		FilesIndexed:    stats.FilesIndexed,
		ErrorsCount:     stats.Errors,
		EncodingRefined: stats.EncodingRefined,
		XMLSkipped:      stats.XMLSkipped,
		FilesAdded:      stats.FilesAdded,
		FilesUpdated:    stats.FilesUpdated,
		FilesDeleted:    stats.FilesDeleted,
		Status:          status,
	}); err != nil {
		return nil, fmt.Errorf("failed to finalize scan run: %w", err)
	}
	// Отмена прогона, не изменившего БД (design D2/D8 change
	// spec-mentions-incremental-resolve): признак текущего прогона снимается —
	// полному резолву следующего прогона нет причины. Признаки прочих
	// прогонов не трогаются. Ошибка — предупреждение: консервативный исход
	// (признак остался) лишь дороже на один полный резолв.
	if canceled && idx.specMentionsRunChangedNothing(stats) {
		if cleared, err := idx.db.ClearSpecMentionsPendingForRun(finalizeCtx, scanRunID); err != nil {
			idx.logError(rootPath, "spec-mentions: clear pending on canceled run: %v", err)
		} else if cleared {
			idx.errorLogger.Printf("Spec mentions: run %d canceled before any change, pending marker cleared", scanRunID)
		}
	}
	// ANALYZE после успешного прогона (change optimize-query-search-
	// bottlenecks): свежая статистика планировщика после массовых
	// вставок/удалений. Ошибка — предупреждение в лог индексатора, статус
	// прогона уже зафиксирован и не меняется.
	collector.Add(func(s *model.ScanStats) { s.Stage = "analyze" })
	idx.analyzeAfterRun(ctx, rootPath)
	// VACUUM churn-таблиц после ANALYZE (change reduce-incremental-update-
	// dead-tuples): глобальные перевставки спек-рёбер оставляют мёртвые
	// кортежи на каждом прогоне, а порог autovacuum превышается лишь через
	// 3–4 прогона. Статус прогона уже зафиксирован — ошибка только
	// предупреждение.
	collector.Add(func(s *model.ScanStats) { s.Stage = "vacuum" })
	idx.vacuumAfterRun(ctx, rootPath, stats)
	finalizeDone := time.Now()

	stats.FinalizingMs = finalizeDone.Sub(postProcessDone).Milliseconds()
	stats.TotalMs = finalizeDone.Sub(prepStartedAt).Milliseconds()
	// Интервалы не перекрываются и округляются вниз до мс, поэтому
	// Unaccounted неотрицателен по построению; тайминги параллельных
	// под-стадий в баланс не входят — учтён wall-clock PostProcessMs.
	stats.UnaccountedMs = stats.TotalMs - (stats.PrepMiscMs + stats.DiscoveryMs + stats.PrepPathsMs +
		stats.SafetyNetMs + stats.StateLoadMs + stats.WalkSaveMs + stats.ProcessMs +
		stats.PostProcessMs + stats.FinalizingMs)
	stats.PostSubstageMs = collector.SubstageTimings()
	// Строка памяти отчёта (change indexer-memory-footprint): проба
	// останавливается здесь явно — до чтения пиков, — чтобы сэмпл между чтением
	// и defer StopMemoryProbe не терялся, а отчёт описывал весь прогон до этого
	// момента; отложенный Stop пайплайна остаётся идемпотентным no-op.
	// Незапущенная проба — нули → n/a в отчёте.
	collector.StopMemoryProbe()
	if peaks := collector.MemoryPeaks(); peaks.hasPeak {
		stats.MemIndexingHeapMB = peaks.indexingEnd.heapMB
		stats.MemIndexingSysMB = peaks.indexingEnd.sysMB
		stats.MemPeakHeapMB = peaks.peak.heapMB
		stats.MemPeakSysMB = peaks.peak.sysMB
		stats.MemPeakAt = peaks.peak.at
	}
	// Снимок взят до финализации; возвращаемая структура описывает
	// завершённый прогон и заканчивается фазой finalizing.
	stats.Phase = model.RunPhaseFinalizing
	if ctx.Err() != nil {
		return stats, ctx.Err()
	}
	return stats, nil
}

func (idx *Indexer) Init(rootPath string, parallel int) (*model.ScanStats, error) {
	return idx.InitCtx(context.Background(), rootPath, parallel)
}

// analyzeAfterRun выполняет ANALYZE таблиц кодовой базы после успешного
// завершения прогона; отменённый контекст пропускает этап (autovacuum
// догонит статистику), ошибка ANALYZE — только предупреждение.
func (idx *Indexer) analyzeAfterRun(ctx context.Context, rootPath string) {
	if ctx.Err() != nil {
		return
	}
	if err := idx.db.AnalyzeCodebaseTables(ctx); err != nil {
		idx.logError(rootPath, "ANALYZE warning: %v", err)
	}
}

// vacuumAfterRun выполняет VACUUM (ANALYZE) churn-таблиц после ANALYZE (change
// reduce-incremental-update-dead-tuples): relations чистится явно, так как
// порог autovacuum (0.2 × reltuples) на FA-масштабе — это 3–4 прогона
// накопления по миллиону мёртвых кортежей. Отменённый контекст пропускает
// этап (autovacuum догонит), ошибка — только предупреждение: статус прогона
// зафиксирован до шага. Длительность входит в FinalizingMs и отдельно
// фиксируется в VacuumMs (печатается в Stage timings); в лог ошибок при
// успехе ничего не пишется — indexer_errors_*.log содержит только ошибки
// (контракт TestRegTableIndexing: безошибочный init оставляет лог пустым).
func (idx *Indexer) vacuumAfterRun(ctx context.Context, rootPath string, stats *model.ScanStats) {
	if ctx.Err() != nil {
		return
	}
	start := time.Now()
	err := idx.db.VacuumChurnTables(ctx)
	stats.VacuumMs = time.Since(start).Milliseconds()
	if err != nil {
		idx.logError(rootPath, "VACUUM warning: %v", err)
	}
}

func (idx *Indexer) UpdateCtx(ctx context.Context, rootPath string, onlyModified bool, parallel int) (*model.ScanStats, error) {
	return idx.UpdateCtxStartedAt(ctx, rootPath, onlyModified, parallel, time.Now())
}

// UpdateCtxStartedAt — вариант UpdateCtx с внешней точкой отсчёта
// подготовительного окна: cmd передаёт время ДО InitSchema/NewDB, чтобы
// разовое применение миграций схемы атрибутировалось в PrepMiscMs
// (change update-startup-visibility). Полный скоуп (весь rootPath).
func (idx *Indexer) UpdateCtxStartedAt(ctx context.Context, rootPath string, onlyModified bool, parallel int, prepStartedAt time.Time) (*model.ScanStats, error) {
	return idx.UpdateScopedStartedAt(ctx, rootPath, FullWalkScope(), onlyModified, parallel, prepStartedAt)
}

// UpdateScopedStartedAt — скоупированный update (change update-files-batch).
// identityRoot — корень конфигурации (cfg.RootPath): от него считаются
// rel_path, discovery git-источников, backfill привязок и scan_runs.root_path
// — независимо от скоупа. scope — walk-скоуп перечисления (full / dir / files).
//
// --modified=false = полная пересборка индекса кодовой базы: сброс таблиц
// (RTI/TRC-сессии, история scan_runs и schema_migrations сохраняются),
// удаление LSA-sidecar и делегация в init-пайплайн. Скоупированные прогоны
// несовместимы с полной пересборкой (валидация в cmd до сброса таблиц).
func (idx *Indexer) UpdateScopedStartedAt(ctx context.Context, identityRoot string, scope WalkScope, onlyModified bool, parallel int, prepStartedAt time.Time) (*model.ScanStats, error) {
	// --modified=false = полная пересборка индекса кодовой базы.
	if !onlyModified {
		return idx.fullRebuildCtx(ctx, identityRoot, parallel, prepStartedAt)
	}

	// Репортер стартует до всех подготовительных фаз (change
	// update-startup-visibility): prep-фазы идут одной строкой «preparing»
	// (деталь сменяется перезаписью), окно между баннером и первым кадром
	// счётчиков закрыто.
	collector := newStatsCollector(true)
	collector.Add(func(s *model.ScanStats) { s.Stage = "preparing: starting" })
	stopProgress := startProgressReporter(collector.Snapshot)
	defer stopProgress()
	// Сэмплер памяти прогона (change indexer-memory-footprint, design D1):
	// явный старт рядом с репортером и остановка через defer — ранние
	// возвраты и отмена не оставляют горутину.
	collector.StartMemoryProbe()
	defer collector.StopMemoryProbe()
	// Дамп профилировщика финализируется на любом выходе пайплайна
	// (в т.ч. при отмене — записанное остаётся в файле).
	defer idx.closeProfile()

	// scan_runs.root_path — корень конфигурации во всех режимах (D7):
	// история прогонов сопоставима между полными и скоупированными прогонами.
	scanRunID, err := idx.db.CreateScanRun(ctx, identityRoot)
	if err != nil {
		return nil, fmt.Errorf("failed to create scan run: %w", err)
	}
	idx.beginSpecMentionsRun(scanRunID)
	// Ранний возврат с ошибкой до финализации (например, «failed to load
	// previous file state: context canceled» в окне prep) — признак
	// unchanged-прогона снимается здесь; после finalizeRun — noop (D8).
	defer idx.clearSpecMentionsPendingOnCanceledExit(ctx, scanRunID, collector)
	prepMiscDone := time.Now()

	// Discovery git-источников до обхода файлов — всегда по identity-корню
	// (D6): карта источников и backfill привязок не сужаются walk-скоупом,
	// иначе затронутые файлы получали бы продукт по эвристике пути
	// (псевдопродукт) и ds_product_branch_id = NULL.
	// Детали «git detection N/M» / «source registry upsert» prep-строки
	// выставляет discoverGitSources через collector.
	discoveryStart := time.Now()
	discoveryCutoff := idx.discoverGitSources(ctx, identityRoot, newGitDetector(), parallel, collector)
	discoveryDone := time.Now()

	// Канонизация списка --files: pre-step ДО lookup — rel_path, привязки и
	// pre-filter оперируют каноническими путями (D3). Per-file ошибка —
	// только путь вне корня (регистронезависимо), не блокирует остальные.
	canonicalPaths := scope.RawPaths
	if scope.Kind == WalkScopeFiles {
		var canonicalErrs []error
		canonicalPaths, canonicalErrs = fswalk.CanonicalizeList(scope.RawPaths, identityRoot)
		for _, cerr := range canonicalErrs {
			idx.logError(identityRoot, "File list error: %v", cerr)
			collector.Add(func(stats *model.ScanStats) { stats.Errors++ })
		}
	}

	// Нормализация исторического rel_path (D5a) — отдельная фаза, не
	// привязанная к safety-net: full — LIKE-префикс корня, dir — префикс
	// каталога, list — = ANY канонизированных путей. Идемпотентна, лечит и
	// pre-filter'нутые строки без переиндексации содержимого.
	if scope.Kind == WalkScopeFiles {
		if _, err := idx.db.BackfillRelPathsByPaths(ctx, identityRoot, canonicalPaths); err != nil {
			idx.logError(identityRoot, "Error backfilling rel_path by paths: %v", err)
			collector.Add(func(stats *model.ScanStats) { stats.Errors++ })
		}
	} else {
		// Скоуп строк — как walk-скоуп, но канонический rel_path всегда
		// от identity-корня: substr от identityRoot, LIKE — корень или каталог.
		scopeRoot := identityRoot
		if scope.Kind == WalkScopeDir {
			scopeRoot = scope.Dir
		}
		if _, err := idx.db.BackfillRelPathsByRoot(ctx, identityRoot, scopeRoot); err != nil {
			idx.logError(identityRoot, "Error backfilling rel_path by root: %v", err)
			collector.Add(func(stats *model.ScanStats) { stats.Errors++ })
		}
	}

	// Safety-net аварийного окна «reconcile → удаление старых поколений»:
	// чистит дубли поколений, оставшиеся после падения предыдущего прогона,
	// до walk (изменённые пути текущего прогона сюда не попадают — их
	// поколения создаются позже). В list-режиме пропускается: предыдущее
	// состояние загружается точечно и дубли вне списка не видны (остаток
	// риска — design Risks).
	safetyNetStart := time.Now()
	if scope.Kind != WalkScopeFiles {
		collector.Add(func(stats *model.ScanStats) { stats.Stage = "preparing: safety-net duplicates" })
		// Скоуп safety-net повторяет скоуп загрузки состояния: dir — только
		// подкаталог, как в исходном -p-коде; дубли вне скоупа не трогаются.
		safetyRoot := identityRoot
		if scope.Kind == WalkScopeDir {
			safetyRoot = scope.Dir
		}
		idx.reconcileStaleFileGenerations(ctx, safetyRoot)
	}
	safetyNetDone := time.Now()

	// Загрузка предыдущего состояния по скоупу: full — весь корень, dir —
	// LIKE-префикс каталога, files — точечно по канонизированным путям.
	stateLoadStart := time.Now()
	collector.Add(func(stats *model.ScanStats) { stats.Stage = "preparing: load state files" })
	var existing map[string]*model.File
	switch scope.Kind {
	case WalkScopeFiles:
		existing, err = idx.db.GetLatestFilesByPaths(ctx, canonicalPaths)
	default:
		stateRoot := identityRoot
		if scope.Kind == WalkScopeDir {
			stateRoot = scope.Dir
		}
		existing, err = idx.db.GetLatestFilesByRootPath(ctx, stateRoot)
	}
	if err != nil {
		return nil, fmt.Errorf("failed to load previous file state: %w", err)
	}

	// Источник перечисления (D2): Walker (full: единый корень; dir: walkRoot
	// каталог, relRoot identity) либо ListSource (--files, канонизированные
	// пути, фильтрация identity-relative).
	includePatterns, excludePatterns := idx.walkerPatterns()
	var source fswalk.FileSource
	switch scope.Kind {
	case WalkScopeDir:
		source = fswalk.NewWalker(scope.Dir, identityRoot, includePatterns, excludePatterns)
	case WalkScopeFiles:
		source = fswalk.NewListSource(identityRoot, canonicalPaths, includePatterns, excludePatterns)
	default:
		source = fswalk.NewWalker(identityRoot, identityRoot, includePatterns, excludePatterns)
	}

	// Pre-filter: пропускаем чтение файлов, у которых mtime+size не изменились.
	// Применяется только при инкрементальном режиме (--modified=true, дефолт);
	// при --modified=false pre-filter не устанавливается — источник читает и
	// хеширует все файлы, обеспечивая полный перепрох (design D6 change
	// fix-sql-tables-update-pollution)
	if onlyModified {
		fingerprints := make(map[string]fswalk.FileFingerprint, len(existing))
		for path, f := range existing {
			fingerprints[path] = fswalk.FileFingerprint{Size: f.SizeBytes, ModTime: f.ModifiedAt}
		}
		source.SetPreFilter(fingerprints)
	}

	// Фаза load state закрывается здесь, а не сразу после SELECT: построение
	// fingerprint-карты по всем строкам предыдущего состояния (~624k файлов на
	// рабочем корне) — заметная работа и входит в StateLoadMs, чтобы тайминги
	// суммарно покрывали всё подготовительное окно (code review п.3).
	collector.Add(func(stats *model.ScanStats) { stats.Stage = "" })
	stateLoadDone := time.Now()

	walkStart := time.Now()
	filesCh, errsCh := source.WalkParallelCtx(ctx, parallel)
	jobs := make(chan indexedFileJob, 128)
	seen := make(map[string]struct{})
	var workersWG sync.WaitGroup
	workersWG.Add(1)
	go func() {
		defer workersWG.Done()
		idx.processFilesWorkerPool(ctx, parallel, jobs, collector)
	}()

	// Collect paths and new file IDs for modified files.
	modifiedPaths := make([]string, 0, 128)
	newFileIDs := make(map[string]int64, 128)

	var feederWG sync.WaitGroup
	feederWG.Add(1)
	go func() {
		defer feederWG.Done()
		defer close(jobs)
		for {
			select {
			case <-ctx.Done():
				return
			case file, ok := <-filesCh:
				if !ok {
					return
				}
				normalizedPath := filepath.ToSlash(strings.TrimSpace(file.Path))
				seen[normalizedPath] = struct{}{}
				collector.Add(func(stats *model.ScanStats) {
					stats.FilesScanned++
				})
				if file.EncodingRefined {
					collector.Add(func(stats *model.ScanStats) { stats.EncodingRefined++ })
				}
				prev := existing[normalizedPath]
				// Pre-filtered файл (Hash пустой — не читался, mtime+size совпадают)
				if file.Hash == "" && prev != nil {
					collector.Add(func(stats *model.ScanStats) { stats.PreFilteredFiles++ })
					continue
				}
				if onlyModified && prev != nil && prev.HashSHA256 == file.Hash {
					collector.Add(func(stats *model.ScanStats) { stats.HashUnchangedFiles++ })
					continue
				}
				saveStart := time.Now()
				fileID, err := idx.saveFileCtx(ctx, file, scanRunID)
				saveElapsed := time.Since(saveStart).Milliseconds()
				collector.Add(func(stats *model.ScanStats) { stats.SaveMs += saveElapsed })
				if err != nil {
					idx.logError(file.Path, "Error saving file row: %v", err)
					collector.Add(func(stats *model.ScanStats) { stats.Errors++ })
					continue
				}
				if prev != nil {
					modifiedPaths = append(modifiedPaths, normalizedPath)
					newFileIDs[normalizedPath] = fileID
					collector.Add(func(stats *model.ScanStats) { stats.FilesUpdated++ })
				} else {
					collector.Add(func(stats *model.ScanStats) { stats.FilesAdded++ })
				}
				select {
				case jobs <- indexedFileJob{file: file, fileID: fileID}:
				case <-ctx.Done():
					return
				}
			}
		}
	}()

	// Чтение ошибок источника с поддержкой отмены.
errorLoopUpdate:
	for {
		select {
		case err, ok := <-errsCh:
			if !ok {
				break errorLoopUpdate
			}
			idx.logError(identityRoot, "Walker error: %v", err)
			collector.Add(func(stats *model.ScanStats) { stats.Errors++ })
		case <-ctx.Done():
			break errorLoopUpdate
		}
	}

	feederWG.Wait()
	walkSaveDone := time.Now()

	workersWG.Wait()
	processDone := time.Now()
	// Пул разбора завершён: дальше весь прогон идёт под строкой агрегатора
	// пост-обработки, возврата к строке «indexing» нет.
	collector.SetPhase(model.RunPhasePostProcessing)
	// Граница «конец индексации» для строки памяти отчёта (change
	// indexer-memory-footprint): сэмпл вне Lock коллектора.
	collector.MarkIndexingEnd()

	// Удалённые файлы = пути из предыдущего индекса, не увиденные источником
	// (seen заполнен feeder'ом, канал закрыт — набор полный). В list-режиме
	// ветка удаления не выполняется вовсе (D4): previous state загружен
	// точечно по списку, «путь в списке + строка в индексе + файла нет»
	// оставляет строку живой — удаление absent-путей скоупа уничтожало бы
	// корпус. Смена поколений изменённых файлов (modifiedPaths) — штатно.
	var removedPaths []string
	if scope.Kind != WalkScopeFiles {
		removedPaths = make([]string, 0, 128)
		for path := range existing {
			if _, ok := seen[path]; ok {
				continue
			}
			removedPaths = append(removedPaths, path)
		}
	}

	// Согласование графа связей (change relations-incremental-consistency):
	// purge рёбер старых источников + remap межфайловых целей ДО каскадного
	// удаления старых поколений files (старые и новые сущности ещё
	// сосуществуют, поэтому перенос целей возможен). При ошибке этапа старые
	// поколения НЕ удаляются (обе версии живы, резолверы берут max id,
	// мёртвых рёбер нет) — safety-net следующего прогона доведёт до конца.
	reconcileOK := true
	if ctx.Err() == nil {
		// Этап виден в агрегаторе под-стадией reconcile; счётчики этапа
		// пишутся в indexer_errors_*.log.
		endReconcile := collector.Substage("reconcile")
		_, err := idx.reconcileRelations(ctx, modifiedPaths, newFileIDs, removedPaths)
		endReconcile()
		if err != nil {
			idx.logError("<reconcile>", "Error reconciling relations: %v", err)
			collector.Add(func(stats *model.ScanStats) { stats.Errors++ })
			reconcileOK = false
		}
	}

	// Batch delete old rows for modified files, keeping the new file IDs.
	// Должно выполняться ПОСЛЕ workersWG.Wait(), иначе cascade-удаление старых
	// file rows удаляет spec_configs, на которые ссылаются создаваемые changes.
	// Обе операции удаления — одна под-стадия stale-files.
	if ctx.Err() == nil && reconcileOK {
		endStale := collector.Substage("stale-files")
		if len(modifiedPaths) > 0 {
			if err := idx.db.DeleteFilesByPathsExcept(ctx, modifiedPaths, newFileIDs); err != nil {
				idx.logError("<cleanup>", "Error batch deleting outdated file rows: %v", err)
				collector.Add(func(stats *model.ScanStats) { stats.Errors++ })
			}
		}

		// Batch delete removed files (not seen in walker).
		if err := idx.db.DeleteFilesByPaths(ctx, removedPaths); err != nil {
			idx.logError("<cleanup>", "Error batch deleting removed files: %v", err)
			collector.Add(func(stats *model.ScanStats) { stats.Errors++ })
		}
		collector.Add(func(stats *model.ScanStats) { stats.FilesDeleted += len(removedPaths) })
		endStale()
	}

	if ctx.Err() == nil {
		// Единый идемпотентный бэкфилл FTS-векторов после фазы обхода
		// (см. runInitPipeline) — после каскадного удаления старых
		// поколений файлов, чтобы удалённые строки не попадали в проход.
		endBackfill := collector.Substage("fts-backfill")
		backfillErr := idx.db.BackfillSearchVectors(ctx)
		endBackfill()
		if backfillErr != nil {
			return nil, fmt.Errorf("failed to backfill search vectors: %w", backfillErr)
		}
		idx.runPostProcessingParallel(ctx, collector, parallel)
	}
	// Очистка устаревших линий — после удаления исчезнувших файлов.
	endCleanup := collector.Substage("cleanup-branches")
	idx.cleanupStaleBranches(ctx, discoveryCutoff)
	endCleanup()
	postProcessDone := time.Now()

	stats := collector.Snapshot()
	// Тайминги подготовительного окна: пять значений суммарно покрывают
	// всё от старта прогона до первого кадра счётчиков (PrepMiscMs — от
	// внешней точки отсчёта cmd, включая работу схемы БД).
	stats.PrepMiscMs = prepMiscDone.Sub(prepStartedAt).Milliseconds()
	stats.DiscoveryMs = discoveryDone.Sub(discoveryStart).Milliseconds()
	// Окно канонизации --files и backfill rel_path — между discovery и safety-net.
	stats.PrepPathsMs = safetyNetStart.Sub(discoveryDone).Milliseconds()
	stats.SafetyNetMs = safetyNetDone.Sub(safetyNetStart).Milliseconds()
	stats.StateLoadMs = stateLoadDone.Sub(stateLoadStart).Milliseconds()
	// WalkSaveMs — только фаза walk+save, без подготовительных фаз
	// (сравнение с историей прогонов требует пере-замера).
	stats.WalkSaveMs = walkSaveDone.Sub(walkStart).Milliseconds()
	stats.ProcessMs = processDone.Sub(walkSaveDone).Milliseconds()
	stats.PostProcessMs = postProcessDone.Sub(processDone).Milliseconds()
	return idx.finalizeRun(ctx, identityRoot, collector, scanRunID, &stats, prepStartedAt, postProcessDone)
}

func (idx *Indexer) Update(rootPath string, onlyModified bool, parallel int) (*model.ScanStats, error) {
	return idx.UpdateCtx(context.Background(), rootPath, onlyModified, parallel)
}

// fullRebuildCtx — полная пересборка индекса кодовой базы (update --modified=false):
// усечение таблиц кодовой базы одним TRUNCATE ... CASCADE, удаление LSA-sidecar
// (модель переобучится с нуля по опустевшему словарю) и делегация в init-пайплайн
// (строка обхода — «indexing», режим виден в баннере «Full rebuild: …»).
// Таблицы анализаторов (rti_*/trc_*), история
// scan_runs и schema_migrations не затрагиваются. Прерванная пересборка
// возобновляется повторным запуском --modified=false (полный рестарт):
// инкрементальный run восстанавливает сущности файлов, но не relations-граф
// (pending-ссылки постпроцессоров живут в памяти и не переживают перезапуск).
// prepStartedAt — внешняя точка отсчёта подготовительного окна (до InitSchema
// в cmd): ResetCodebaseTables + removeLSASidecars + работа схемы атрибутируются
// в PrepMiscMs (code review п.2), тайминги покрывают всё окно до walk.
func (idx *Indexer) fullRebuildCtx(ctx context.Context, rootPath string, parallel int, prepStartedAt time.Time) (*model.ScanStats, error) {
	reset, err := idx.db.ResetCodebaseTables(ctx)
	if err != nil {
		return nil, fmt.Errorf("failed to reset codebase tables: %w", err)
	}
	fmt.Printf("Full rebuild: reset %d codebase tables (RTI/TRC sessions and scan history kept)\n", reset)
	idx.removeLSASidecars()
	stats, err := idx.runInitPipeline(ctx, rootPath, parallel, prepStartedAt)
	if ctx.Err() != nil {
		fmt.Fprint(os.Stderr, "\nRebuild interrupted. Run 'codebase update --modified=false' again to finish the rebuild (incremental update does not restore relations).\n")
	}
	return stats, err
}

// removeLSASidecars удаляет sidecar-файлы LSA-модели (spec_lsa_model.bin,
// spec_lsa_state.json, spec_lsa_embeddings.bin). После усечения spec_vocab/spec_embeddings загруженное
// устаревшее состояние могло бы привести к пропуску ретрейна по fingerprint.
func (idx *Indexer) removeLSASidecars() {
	for _, path := range []string{config.SpecLSAModelPath(), config.SpecLSAStatePath(), config.SpecLSAEmbeddingsPath()} {
		if err := os.Remove(path); err != nil && !os.IsNotExist(err) {
			idx.logError(path, "spec-lsa: sidecar remove error: %v", err)
		}
	}
}

// runPostProcessingParallel запускает все независимые пост-обработки параллельно.
// Каждая пост-обработка работает с разными типами relations и не конфликтует с другими.
// DELETE выполняется до запуска горутин, чтобы не конкурировать с параллельными COPY INTO relations.
func (idx *Indexer) runPostProcessingParallel(ctx context.Context, collector *statsCollector, parallel int) {
	// Пакетный резолв include-директив — первым (до PAS/SQL-calls):
	// к этому моменту все файлы прогона в files, include-граф готов для
	// любых последующих потребителей (change batch-include-resolution).
	func() {
		defer collector.Substage("include-directives")()
		idx.postProcessIncludeDirectives(ctx, collector)
	}()

	// Под-стадия callback-events охватывает DELETE и резолвер: начало — здесь,
	// конец — в горутине резолвера (дизайн D3 change progress-phase-sectioning):
	// горутина завершается своим резолвером, а не ожиданием соседних.
	endCallbacks := collector.Substage("callback-events")
	if err := idx.db.DeleteSubscribesToEventRelations(ctx); err != nil {
		idx.logError("<post-processing>", "Error deleting subscribes_to_event relations: %v", err)
		collector.Add(func(stats *model.ScanStats) { stats.Errors++ })
	}

	var wg sync.WaitGroup
	wg.Add(7)
	go func() {
		defer wg.Done()
		defer collector.Substage("pas-references")()
		idx.postProcessPASPending(ctx, collector)
	}()
	go func() {
		defer wg.Done()
		defer collector.Substage("sql-calls")()
		idx.postProcessSQLProcedureCallRelations(ctx, collector, parallel)
	}()
	go func() {
		defer wg.Done()
		defer endCallbacks()
		idx.postProcessCallbackEventRelations(ctx, collector)
	}()
	go func() {
		defer wg.Done()
		defer collector.Substage("retcodes")()
		idx.postProcessRetCodeConstants(ctx, collector)
	}()
	go func() {
		defer wg.Done()
		defer collector.Substage("sql-fragments")()
		idx.postProcessAllFragmentRelations(ctx, collector)
	}()
	go func() {
		defer wg.Done()
		defer collector.Substage("spec-mentions")()
		idx.postProcessSpecCodeMentions(ctx, collector)
	}()
	go func() {
		defer wg.Done()
		defer collector.Substage("spec-deps")()
		idx.postProcessSpecDependencies(ctx, collector)
	}()
	wg.Wait()

	// Профиль продукта запускается после всех spec-постпроцессоров,
	// т.к. CrossRefStyle зависит от depends_on_capability relations.
	func() {
		defer collector.Substage("spec-profiles")()
		idx.postProcessSpecProductProfiles(ctx, collector)
	}()

	// LSA-обучение запускается после всех spec-постпроцессоров,
	// т.к. зависит от финального состояния spec_capabilities.
	// Под-стадию spec-lsa открывает и закрывает сама postProcessSpecLSA —
	// до всех ранних выходов, чтобы исход решения попал в деталь и отчёт.
	idx.postProcessSpecLSA(ctx, collector)

	// LSA корпуса описаний — отдельная модель (desc_lsa_model.bin),
	// зависит от финального состояния sql_procedures/api_contracts.
	// Под-стадию desc-lsa открывает и закрывает сама postProcessDescLSA.
	idx.postProcessDescLSA(ctx, collector)
}
