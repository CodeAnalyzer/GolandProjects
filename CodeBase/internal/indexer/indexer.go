package indexer

import (
	"context"
	dbsql "database/sql"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/codebase/internal/config"
	"github.com/codebase/internal/encoding"
	"github.com/codebase/internal/fswalk"
	"github.com/codebase/internal/model"
	"github.com/codebase/internal/parser/apimacro"
	"github.com/codebase/internal/parser/dfm"
	"github.com/codebase/internal/parser/dsxml"
	"github.com/codebase/internal/parser/h"
	jsparser "github.com/codebase/internal/parser/js"
	rptparser "github.com/codebase/internal/parser/rpt"
	smfparser "github.com/codebase/internal/parser/smf"
	sqlparser "github.com/codebase/internal/parser/sql"
	tprparser "github.com/codebase/internal/parser/tpr"
	"github.com/codebase/internal/store"
)

var progressInterval = 250 * time.Millisecond

// SetProgressInterval устанавливает интервал вывода прогресса (мс).
func SetProgressInterval(ms int) {
	if ms > 0 {
		progressInterval = time.Duration(ms) * time.Millisecond
	}
}

// Indexer индексатор файлов
type Indexer struct {
	db          *store.DB
	config      *config.Config
	errorLogger *log.Logger
	shared      *indexerSharedState
	// specConfigPending — локальная копия кэша spec-конфигураций для
	// текущей файловой транзакции (заполняется в processFileTx, nil у
	// корневого Indexer): miss-ключи фиксируются в shared после COMMIT.
	specConfigPending *specConfigPending
	// profile — пофайловый профилировщик; nil = профилирование выключено
	// (замеров нет, накладных расходов ноль). Создаётся в New из
	// [logging] per_file_profile_enabled, записи добавляет processFileCtx
	// корневого индексера (клоны его не трогают).
	profile *fileProfileCollector
	// spawnLSARetrain — точка подмены запуска отсоединённого процесса
	// lsa-retrain в тестах; nil = реальный spawnLSARetrainProcess.
	spawnLSARetrain func(model string, jobID int64) error
	// specMentions — данные текущего прогона для инкрементальной пост-
	// обработки spec_code_mentions (change spec-mentions-incremental-resolve);
	// создаётся beginSpecMentionsRun в пайплайне, nil вне пайплайна = полный
	// резолв (см. indexer_spec_mentions_run.go).
	specMentions *specMentionsRunState
	// specLookups — seam name-based lookup'ов стадии spec-mentions для тестов
	// (заглушка с ошибкой → all-or-nothing); nil = idx.db (design D8).
	specLookups specMentionNameResolver
}

// indexerSharedState — состояние, разделяемое между корневым Indexer и его
// per-file клонами, работающими в bound-транзакции (см. processFile).
type indexerSharedState struct {
	pendingMu sync.Mutex
	// Для пост-обработки методов с отсутствующими классами
	pendingClasses  []*PendingClass
	pendingMethods  []*PendingMethod
	pendingSQLCalls []*PendingSQLCallFile
	// Фаза 4: накопленные refs для глобального резолва в пост-обработке
	pendingFragmentRefs      []*PendingFragmentRef
	pendingJSCallRefs        []*PendingJSCallRef
	pendingT01SubscriberRefs []*PendingT01SubscriberRef
	pendingAPIMacroRefs      []*PendingAPIMacroRef
	// Include-директивы, записанные файловыми транзакциями с NULL-резолвом:
	// глобальный пакетный резолв — postProcessIncludeDirectives
	// (change batch-include-resolution).
	pendingIncludeRefs []*PendingIncludeRef
	// interned — интерн идентификаторов, попадающих в pending (change
	// indexer-memory-footprint, design D2): копия вместо среза исходного
	// текста и один экземпляр данных на повторяющееся имя. Доступ — только
	// под pendingMu.
	interned internTable
	// includeCandidates — интернинг списков кандидатов include (design D4):
	// набор детерминирован тройкой (класс расширения источника, каталог
	// источника, include-путь), поэтому все директивы с одной тройкой делят
	// один неизменяемый слайс вместо ≤17×(24 B + путь) на каждую. Доступ —
	// только под pendingMu.
	includeCandidates map[includeCandidatesKey][]IncludePathCandidate
	// Кэш ds_products: продуктов десятки, файлов — десятки тысяч,
	// поэтому upsert в БД делаем только на промахе кэша.
	dsProductMu    sync.Mutex
	dsProductCache map[string]int64
	// Кэш разрешения spec-конфигураций по (ds_product_id, root_dir):
	// полный путь (advisory-lock + SELECT + INSERT) выполняется только
	// на промахе. Фиксация отложенная — локальная pending-копия
	// транзакции файла публикуется в shared только после её COMMIT
	// (см. processFileTx, resolveSpecConfigID).
	specConfigMu    sync.Mutex
	specConfigCache map[specConfigKey]int64
	// Префиксная карта git-источников (discovery до обхода файлов):
	// файлы из каталогов источников привязываются к продукту и линии.
	sourceRegistry *sourceRegistry
}

// includeCandidatesKey — ключ интернинга списка кандидатов include: набор
// кандидатов строится по разным правилам для PAS/INC и прочих пайплайнов
// (buildIncludePathCandidates), поэтому класс расширения источника входит в
// ключ — .pas и .sql одного каталога с одной директивой списками не делятся.
type includeCandidatesKey struct {
	ext     string // strings.ToLower(filepath.Ext(sourcePath))
	dir     string // filepath.Dir(sourcePath)
	include string // include-путь после TrimSpace и '\'→'/'
}

func newIndexerSharedState() *indexerSharedState {
	return &indexerSharedState{
		pendingClasses:           make([]*PendingClass, 0),
		pendingMethods:           make([]*PendingMethod, 0),
		pendingSQLCalls:          make([]*PendingSQLCallFile, 0),
		pendingFragmentRefs:      make([]*PendingFragmentRef, 0),
		pendingJSCallRefs:        make([]*PendingJSCallRef, 0),
		pendingT01SubscriberRefs: make([]*PendingT01SubscriberRef, 0),
		pendingAPIMacroRefs:      make([]*PendingAPIMacroRef, 0),
		pendingIncludeRefs:       make([]*PendingIncludeRef, 0),
		dsProductCache:           make(map[string]int64),
		specConfigCache:          make(map[specConfigKey]int64),
		sourceRegistry:           newSourceRegistry(),
	}
}

// PendingSQLCallFile — вызовы процедур одного SQL-файла, ожидающие глобального
// резолва в пост-обработке. С change indexer-memory-footprint (design D3)
// хранит компактную проекцию: процедуры-источники — имя, границы строк и id
// (Description, Params, BodyHash парсерного model.SQLProcedure не удерживаются),
// вызовы — value-слайс; карта имён → id не нужна: id источника заполняется при
// регистрации по тому же ключу lower(trim(name)), по которому работала карта
// FindSQLProcedureIDsByFile. Имена — интернированные копии (design D2).
type PendingSQLCallFile struct {
	FileID   int64
	FilePath string
	Procs    []pendingProcRef
	Calls    []pendingCallRef
}

// pendingProcRef — проекция процедуры-источника, необходимая резолву вызовов.
type pendingProcRef struct {
	Name      string
	ID        int64
	LineStart int
	LineEnd   int
}

// pendingCallRef — текстовый вызов процедуры из парсера (caller, callee, строка).
type pendingCallRef struct {
	Caller     string
	Callee     string
	LineNumber int
}

// PendingFragmentRef — накопленный fragment ref для глобального
// резолва table/proc references в пост-обработке.
type PendingFragmentRef struct {
	FragmentID       int64
	LineNumber       int
	TablesReferenced []string
	ProcCalls        []string
}

// PendingJSCallRef — накопленный JS proc call для глобального резолва.
type PendingJSCallRef struct {
	SourceID   int64
	ProcName   string
	LineNumber int
}

// PendingT01SubscriberRef — накопленный T01 subscriber call для глобального резолва.
type PendingT01SubscriberRef struct {
	SourceID   int64
	CalleeName string
	LineNumber int
}

// PendingAPIMacroRef — накопленный API macro invocation для глобального резолва.
type PendingAPIMacroRef struct {
	SourceID   int64
	MacroType  string
	TargetName string
	LineNumber int
}

// IncludePathCandidate — кандидат точного резолва include-директивы в
// исходном виде (нормализация выполняется при регистрации в pending).
// Level — близость каталога-кандидата к каталогу источника: 0 — same-dir
// и базовые кандидаты SQL-ветки, каждый шаг к предку источника добавляет
// уровень; при нескольких совпадениях выбирается минимальный уровень,
// при равенстве — максимальный id (SQL-кандидаты все level 0 — прежнее
// правило max id).
type IncludePathCandidate struct {
	Path  string
	Level int
}

// PendingIncludeRef — include-директива, записанная файловой транзакцией с
// NULL-резолвом. Кандидаты путей — уже в поисковой нормализации пакетного
// резолва (store.NormalizeLookupPath: lower + '\'→'/' + TrimSpace), чтобы
// lookup по ним совпадал с ключами store.FindLatestFileIDsByLowerPaths;
// IncludePath хранится сырым — basename для H-fallback нормализуется на месте.
type PendingIncludeRef struct {
	DirectiveID int64
	IncludePath string
	Candidates  []IncludePathCandidate
}

// substageDef — строка канонического списка под-стадий пост-обработки.
type substageDef struct {
	id         model.SubstageID
	updateOnly bool
}

const (
	substageSpecLSA model.SubstageID = "spec-lsa"
	substageDescLSA model.SubstageID = "desc-lsa"
	// skippedNote — заметка под-стадии, не начавшей работы к моменту выхода из прогона.
	skippedNote = "skipped: not run"
)

// postSubstages — канонический набор и порядок под-стадий пост-обработки
// (дизайн D3 change progress-phase-sectioning): 15 для инкрементального
// update, 13 для init/rebuild. Порядок списка — порядок имён в строке
// прогресса и в Stage timings.
var postSubstages = []substageDef{
	{id: "reconcile", updateOnly: true},
	{id: "stale-files", updateOnly: true},
	{id: "fts-backfill"},
	{id: "include-directives"},
	{id: "pas-references"},
	{id: "sql-calls"},
	{id: "callback-events"},
	{id: "retcodes"},
	{id: "sql-fragments"},
	{id: "spec-mentions"},
	{id: "spec-deps"},
	{id: "spec-profiles"},
	{id: substageSpecLSA},
	{id: substageDescLSA},
	{id: "cleanup-branches"},
}

// statsCollector — накопитель статистики прогона. Помимо счётчиков файлов
// хранит состояние под-стадий пост-обработки (дизайн D2
// change progress-phase-sectioning): активные под-стадии публикуются в
// снапшот новым срезом PostRunning (copy-on-write), тайминги и заметки
// остаются в коллекторе и выдаются только в финальный отчёт.
// Нулевое значение готово к работе и соответствует режиму init/rebuild.
type statsCollector struct {
	mu    sync.RWMutex
	stats model.ScanStats

	postIDs      []model.SubstageID       // канонический список режима прогона
	postIndex    map[model.SubstageID]int // id → индекс в postIDs/postTimes
	postActive   map[model.SubstageID]struct{}
	postStart    map[model.SubstageID]time.Time
	postRan      []bool           // под-стадия начиналась
	postTimes    []int64          // elapsed закрытых под-стадий, мс
	postNotes    []string         // заметки для финального отчёта
	postDetailID model.SubstageID // под-стадия — владелец stats.PostDetail
	// probe — сэмплер памяти прогона (change indexer-memory-footprint);
	// запускается пайплайном явно (StartMemoryProbe), нулевое значение — no-op.
	probe memoryProbe
}

type indexedFileJob struct {
	file   fswalk.FileInfo
	fileID int64
}

func (c *statsCollector) Add(update func(*model.ScanStats)) {
	c.mu.Lock()
	defer c.mu.Unlock()
	update(&c.stats)
}

func (c *statsCollector) Snapshot() model.ScanStats {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.stats
}

// newStatsCollector создаёт коллектор с каноническим списком под-стадий
// режима прогона: isUpdate=true — инкрементальный update (N=15), иначе
// init/rebuild (N=13).
func newStatsCollector(isUpdate bool) *statsCollector {
	c := &statsCollector{}
	c.mu.Lock()
	c.initPostSubstagesLocked(isUpdate)
	c.mu.Unlock()
	return c
}

// initPostSubstagesLocked строит канонический список режима; вызывается один
// раз — до первого обращения к под-стадиям.
func (c *statsCollector) initPostSubstagesLocked(isUpdate bool) {
	c.postIndex = make(map[model.SubstageID]int, len(postSubstages))
	c.postActive = make(map[model.SubstageID]struct{})
	c.postStart = make(map[model.SubstageID]time.Time)
	for _, def := range postSubstages {
		if def.updateOnly && !isUpdate {
			continue
		}
		c.postIndex[def.id] = len(c.postIDs)
		c.postIDs = append(c.postIDs, def.id)
		c.postRan = append(c.postRan, false)
		c.postTimes = append(c.postTimes, 0)
		c.postNotes = append(c.postNotes, "")
	}
	c.stats.PostTotal = len(c.postIDs)
}

// ensurePostLocked — ленивая инициализация нулевого значения (init/rebuild).
func (c *statsCollector) ensurePostLocked() {
	if c.postIndex != nil {
		return
	}
	c.initPostSubstagesLocked(false)
}

// publishRunningLocked пересобирает опубликованный срез PostRunning в
// каноническом порядке: читатели старых снапшотов держат прежний срез.
func (c *statsCollector) publishRunningLocked() {
	if len(c.postActive) == 0 {
		c.stats.PostRunning = nil
		return
	}
	running := make([]model.SubstageID, 0, len(c.postActive))
	for _, def := range postSubstages {
		if _, active := c.postActive[def.id]; active {
			running = append(running, def.id)
		}
	}
	c.stats.PostRunning = running
}

// SetPhase переключает фазу прогона для прогресс-репортера.
func (c *statsCollector) SetPhase(p model.RunPhase) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.stats.Phase = p
}

// Substage открывает под-стадию пост-обработки и возвращает функцию её
// закрытия для defer. Идентификатор вне списка режима прогона (например,
// reconcile в init) игнорируется — возвращается no-op.
func (c *statsCollector) Substage(id model.SubstageID) func() {
	c.mu.Lock()
	c.ensurePostLocked()
	idx, known := c.postIndex[id]
	if !known {
		c.mu.Unlock()
		return func() {}
	}
	c.postActive[id] = struct{}{}
	c.postStart[id] = time.Now()
	c.publishRunningLocked()
	c.mu.Unlock()

	var once sync.Once
	return func() {
		once.Do(func() {
			c.mu.Lock()
			c.ensurePostLocked()
			if _, active := c.postActive[id]; !active {
				c.mu.Unlock()
				return
			}
			delete(c.postActive, id)
			c.postTimes[idx] = time.Since(c.postStart[id]).Milliseconds()
			delete(c.postStart, id)
			c.postRan[idx] = true
			c.stats.PostDone++
			if c.postDetailID == id {
				c.postDetailID = ""
				c.stats.PostDetail = ""
			}
			c.publishRunningLocked()
			c.mu.Unlock()
		})
	}
}

// SubstageDetail задаёт текущий шаг активной под-стадии (например, "svd").
// Для неактивной под-стадии вызов игнорируется: деталь показывается только
// вместе с именем под-стадии.
func (c *statsCollector) SubstageDetail(id model.SubstageID, detail string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.ensurePostLocked()
	if _, active := c.postActive[id]; !active {
		return
	}
	c.postDetailID = id
	c.stats.PostDetail = detail
}

// SubstageNote задаёт заметку под-стадии для финального отчёта (исход
// решения LSA: enqueued / already-running / skipped / deferred / failed).
func (c *statsCollector) SubstageNote(id model.SubstageID, note string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.ensurePostLocked()
	if idx, known := c.postIndex[id]; known {
		c.postNotes[idx] = note
	}
}

// SubstageTimings возвращает тайминги под-стадий в каноническом порядке для
// финального отчёта; не начатые к моменту вызова помечаются skipped.
func (c *statsCollector) SubstageTimings() []model.SubstageTiming {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.ensurePostLocked()
	out := make([]model.SubstageTiming, 0, len(c.postIDs))
	for i, id := range c.postIDs {
		timing := model.SubstageTiming{ID: id, Ms: c.postTimes[i], Note: c.postNotes[i]}
		// Явная заметка невыполнявшейся под-стадии (например, «skipped:
		// disabled») информативнее общей пометки и сохраняется.
		if !c.postRan[i] && timing.Note == "" {
			timing.Note = skippedNote
		}
		out = append(out, timing)
	}
	return out
}

func mergeScanStats(dst *model.ScanStats, src *model.ScanStats) {
	dst.FilesScanned += src.FilesScanned
	dst.FilesIndexed += src.FilesIndexed
	dst.FilesUpdated += src.FilesUpdated
	dst.FilesAdded += src.FilesAdded
	dst.FilesDeleted += src.FilesDeleted
	dst.SQLFiles += src.SQLFiles
	dst.PASFiles += src.PASFiles
	dst.JSFiles += src.JSFiles
	dst.HFiles += src.HFiles
	dst.DFMFiles += src.DFMFiles
	dst.SMFFiles += src.SMFFiles
	dst.TPRFiles += src.TPRFiles
	dst.RPTFiles += src.RPTFiles
	dst.XMLFiles += src.XMLFiles
	dst.APIContracts += src.APIContracts
	dst.APIParams += src.APIParams
	dst.APITables += src.APITables
	dst.APITableFields += src.APITableFields
	dst.APITableIndexes += src.APITableIndexes
	dst.MDFiles += src.MDFiles
	dst.YAMLFiles += src.YAMLFiles
	dst.LSTFiles += src.LSTFiles
	dst.INCFiles += src.INCFiles
	dst.SpecConfigs += src.SpecConfigs
	dst.SpecCapabilities += src.SpecCapabilities
	dst.SpecRequirements += src.SpecRequirements
	dst.SpecScenarios += src.SpecScenarios
	dst.SpecUsecases += src.SpecUsecases
	dst.SpecChanges += src.SpecChanges
	dst.Procedures += src.Procedures
	dst.Tables += src.Tables
	dst.Columns += src.Columns
	dst.Units += src.Units
	dst.Classes += src.Classes
	dst.Methods += src.Methods
	dst.PASFields += src.PASFields
	dst.JSFunctions += src.JSFunctions
	dst.SMFInstruments += src.SMFInstruments
	dst.Forms += src.Forms
	dst.Defines += src.Defines
	dst.ReportFields += src.ReportFields
	dst.ReportParams += src.ReportParams
	dst.VBFunctions += src.VBFunctions
	dst.QueryFragments += src.QueryFragments
	dst.Relations += src.Relations
	dst.Errors += src.Errors
	dst.PostProcessed += src.PostProcessed
	dst.PreFilteredFiles += src.PreFilteredFiles
	dst.EncodingRefined += src.EncodingRefined
	dst.XMLSkipped += src.XMLSkipped
	dst.SaveMs += src.SaveMs
	dst.ParseMs += src.ParseMs
}

func normalizeParallel(parallel int) int {
	if parallel <= 0 {
		return 1
	}
	return parallel
}

func (idx *Indexer) processFilesWorkerPoolInit(ctx context.Context, parallel int, filesCh <-chan fswalk.FileInfo, scanRunID int64, collector *statsCollector) {
	workerCount := normalizeParallel(parallel)
	var wg sync.WaitGroup
	wg.Add(workerCount)

	for i := 0; i < workerCount; i++ {
		go func() {
			defer wg.Done()
			for {
				select {
				case <-ctx.Done():
					return
				case file, ok := <-filesCh:
					if !ok {
						return
					}
					collector.Add(func(stats *model.ScanStats) { stats.FilesScanned++ })
					if file.EncodingRefined {
						collector.Add(func(stats *model.ScanStats) { stats.EncodingRefined++ })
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

					localStats := &model.ScanStats{}
					parseStart := time.Now()
					if err := idx.processFileCtx(ctx, file, fileID, localStats); err != nil {
						idx.logError(file.Path, "Error processing file: %v", err)
						localStats.Errors++
					}
					localStats.ParseMs += time.Since(parseStart).Milliseconds()
					collector.Add(func(stats *model.ScanStats) {
						mergeScanStats(stats, localStats)
					})
				}
			}
		}()
	}

	wg.Wait()
}

func (idx *Indexer) processFilesWorkerPool(ctx context.Context, parallel int, jobs <-chan indexedFileJob, collector *statsCollector) {
	workerCount := normalizeParallel(parallel)
	var wg sync.WaitGroup
	wg.Add(workerCount)

	for i := 0; i < workerCount; i++ {
		go func() {
			defer wg.Done()
			for {
				select {
				case <-ctx.Done():
					return
				case job, ok := <-jobs:
					if !ok {
						return
					}
					localStats := &model.ScanStats{}
					parseStart := time.Now()
					if err := idx.processFileCtx(ctx, job.file, job.fileID, localStats); err != nil {
						idx.logError(job.file.Path, "Error processing file: %v", err)
						localStats.Errors++
					}
					localStats.ParseMs += time.Since(parseStart).Milliseconds()
					collector.Add(func(stats *model.ScanStats) {
						mergeScanStats(stats, localStats)
					})
				}
			}
		}()
	}

	wg.Wait()
}

// New создаёт новый индексатор
func New(db *store.DB, cfg *config.Config) *Indexer {
	idx := &Indexer{
		db:     db,
		config: cfg,
		shared: newIndexerSharedState(),
	}
	if cfg.Logging.PerFileProfileEnabled {
		idx.profile = newFileProfileCollector(cfg.Logging.PerFileProfileOut)
	}

	// Создаем файл для логирования ошибок в каталоге с исполняемым файлом
	exePath, err := os.Executable()
	if err != nil {
		log.Printf("Failed to get executable path: %v", err)
		idx.errorLogger = log.New(os.Stderr, "ERROR: ", log.LstdFlags)
		return idx
	}
	exeDir := filepath.Dir(exePath)
	errorLogName := fmt.Sprintf("indexer_errors_%s.log", time.Now().Format("20060102_150405"))
	errorLogPath := filepath.Join(exeDir, errorLogName)
	errorFile, err := os.OpenFile(errorLogPath, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0666)
	if err != nil {
		log.Printf("Failed to create error log file: %v", err)
		// Если не удалось создать файл, используем стандартный лог
		idx.errorLogger = log.New(os.Stderr, "ERROR: ", log.LstdFlags)
		return idx
	}

	idx.errorLogger = log.New(errorFile, "", log.LstdFlags)
	return idx
}

// logError логирует ошибку с указанием файла и увеличивает счетчик ошибок
func (idx *Indexer) logError(filePath string, format string, args ...interface{}) {
	// Добавляем путь файла к сообщению об ошибке
	message := fmt.Sprintf("File: %s - %s", filePath, fmt.Sprintf(format, args...))
	idx.errorLogger.Print(message)
}

// addPendingSQLCalls регистрирует вызовы процедур файла для глобального резолва.
// Сигнатура прежняя (парсерный результат + карта имён), накопителю нужна только
// проекция (design D3): имя процедуры через интерн, id — из procedureIDs по ключу
// lower(trim(name)) (та же карта, по которой работал lookup в пост-обработке),
// границы строк; nil-элементы пропускаются (пост-обработка их и так skipping'ала).
func (idx *Indexer) addPendingSQLCalls(fileID int64, filePath string, procedures []*model.SQLProcedure, procedureIDs map[string]int64, calls []*model.SQLProcedureCall) {
	if len(calls) == 0 {
		return
	}
	idx.shared.pendingMu.Lock()
	defer idx.shared.pendingMu.Unlock()
	procs := make([]pendingProcRef, 0, len(procedures))
	for _, proc := range procedures {
		if proc == nil {
			continue
		}
		procs = append(procs, pendingProcRef{
			Name:      idx.shared.interned.intern(proc.ProcName),
			ID:        procedureIDs[strings.ToLower(strings.TrimSpace(proc.ProcName))],
			LineStart: proc.LineStart,
			LineEnd:   proc.LineEnd,
		})
	}
	projCalls := make([]pendingCallRef, 0, len(calls))
	for _, call := range calls {
		if call == nil {
			continue
		}
		projCalls = append(projCalls, pendingCallRef{
			Caller:     idx.shared.interned.intern(call.CallerName),
			Callee:     idx.shared.interned.intern(call.CalleeName),
			LineNumber: call.LineNumber,
		})
	}
	idx.shared.pendingSQLCalls = append(idx.shared.pendingSQLCalls, &PendingSQLCallFile{
		FileID:   fileID,
		FilePath: filePath,
		Procs:    procs,
		Calls:    projCalls,
	})
}

func (idx *Indexer) snapshotPendingSQLCalls() []*PendingSQLCallFile {
	idx.shared.pendingMu.Lock()
	defer idx.shared.pendingMu.Unlock()
	pending := append([]*PendingSQLCallFile(nil), idx.shared.pendingSQLCalls...)
	idx.shared.pendingSQLCalls = nil
	return pending
}

func (idx *Indexer) addPendingFragmentRefs(refs []*PendingFragmentRef) {
	if len(refs) == 0 {
		return
	}
	idx.shared.pendingMu.Lock()
	defer idx.shared.pendingMu.Unlock()
	// Интерн имён (design D2): копия без среза строки/стейтмента файла, одно
	// хранилище данных на повторяющееся имя.
	for _, ref := range refs {
		if ref == nil {
			continue
		}
		ref.TablesReferenced = idx.shared.interned.internStrings(ref.TablesReferenced)
		ref.ProcCalls = idx.shared.interned.internStrings(ref.ProcCalls)
	}
	idx.shared.pendingFragmentRefs = append(idx.shared.pendingFragmentRefs, refs...)
}

func (idx *Indexer) snapshotPendingFragmentRefs() []*PendingFragmentRef {
	idx.shared.pendingMu.Lock()
	defer idx.shared.pendingMu.Unlock()
	refs := append([]*PendingFragmentRef(nil), idx.shared.pendingFragmentRefs...)
	idx.shared.pendingFragmentRefs = nil
	return refs
}

func (idx *Indexer) addPendingJSCallRefs(refs []*PendingJSCallRef) {
	if len(refs) == 0 {
		return
	}
	idx.shared.pendingMu.Lock()
	defer idx.shared.pendingMu.Unlock()
	for _, ref := range refs {
		if ref != nil {
			ref.ProcName = idx.shared.interned.intern(ref.ProcName)
		}
	}
	idx.shared.pendingJSCallRefs = append(idx.shared.pendingJSCallRefs, refs...)
}

func (idx *Indexer) snapshotPendingJSCallRefs() []*PendingJSCallRef {
	idx.shared.pendingMu.Lock()
	defer idx.shared.pendingMu.Unlock()
	refs := append([]*PendingJSCallRef(nil), idx.shared.pendingJSCallRefs...)
	idx.shared.pendingJSCallRefs = nil
	return refs
}

func (idx *Indexer) addPendingT01SubscriberRefs(refs []*PendingT01SubscriberRef) {
	if len(refs) == 0 {
		return
	}
	idx.shared.pendingMu.Lock()
	defer idx.shared.pendingMu.Unlock()
	for _, ref := range refs {
		if ref != nil {
			ref.CalleeName = idx.shared.interned.intern(ref.CalleeName)
		}
	}
	idx.shared.pendingT01SubscriberRefs = append(idx.shared.pendingT01SubscriberRefs, refs...)
}

func (idx *Indexer) snapshotPendingT01SubscriberRefs() []*PendingT01SubscriberRef {
	idx.shared.pendingMu.Lock()
	defer idx.shared.pendingMu.Unlock()
	refs := append([]*PendingT01SubscriberRef(nil), idx.shared.pendingT01SubscriberRefs...)
	idx.shared.pendingT01SubscriberRefs = nil
	return refs
}

func (idx *Indexer) addPendingAPIMacroRefs(refs []*PendingAPIMacroRef) {
	if len(refs) == 0 {
		return
	}
	idx.shared.pendingMu.Lock()
	defer idx.shared.pendingMu.Unlock()
	for _, ref := range refs {
		if ref != nil {
			ref.TargetName = idx.shared.interned.intern(ref.TargetName)
		}
	}
	idx.shared.pendingAPIMacroRefs = append(idx.shared.pendingAPIMacroRefs, refs...)
}

func (idx *Indexer) snapshotPendingAPIMacroRefs() []*PendingAPIMacroRef {
	idx.shared.pendingMu.Lock()
	defer idx.shared.pendingMu.Unlock()
	refs := append([]*PendingAPIMacroRef(nil), idx.shared.pendingAPIMacroRefs...)
	idx.shared.pendingAPIMacroRefs = nil
	return refs
}

// addPendingIncludeRef регистрирует include-директиву для глобального резолва.
// Список нормализованных кандидатов интернится по ключу (класс расширения
// источника, каталог источника, include-путь) — design D4 change
// indexer-memory-footprint: директивы с одинаковой тройкой делят один слайс,
// сырой include-путь хранится интернированной копией. Нормализация кандидатов
// выполняется только на промахе (code-review L1): на попадании — основная масса
// директив — готовый список просто переиспользуется.
func (idx *Indexer) addPendingIncludeRef(directiveID int64, sourcePath string, includePath string, candidates []IncludePathCandidate) {
	key := includeCandidatesKey{
		ext:     strings.ToLower(filepath.Ext(sourcePath)),
		dir:     filepath.Dir(sourcePath),
		include: strings.ReplaceAll(strings.TrimSpace(includePath), `\`, "/"),
	}
	idx.shared.pendingMu.Lock()
	defer idx.shared.pendingMu.Unlock()
	shared, ok := idx.shared.includeCandidates[key]
	if !ok {
		shared = make([]IncludePathCandidate, 0, len(candidates))
		for _, candidate := range candidates {
			shared = append(shared, IncludePathCandidate{
				Path:  store.NormalizeLookupPath(candidate.Path),
				Level: candidate.Level,
			})
		}
		if idx.shared.includeCandidates == nil {
			idx.shared.includeCandidates = make(map[includeCandidatesKey][]IncludePathCandidate)
		}
		idx.shared.includeCandidates[key] = shared
	}
	idx.shared.pendingIncludeRefs = append(idx.shared.pendingIncludeRefs, &PendingIncludeRef{
		DirectiveID: directiveID,
		IncludePath: idx.shared.interned.intern(includePath),
		Candidates:  shared,
	})
}

func (idx *Indexer) snapshotPendingIncludeRefs() []*PendingIncludeRef {
	idx.shared.pendingMu.Lock()
	defer idx.shared.pendingMu.Unlock()
	refs := append([]*PendingIncludeRef(nil), idx.shared.pendingIncludeRefs...)
	idx.shared.pendingIncludeRefs = nil
	return refs
}

// decodeIndexedFileContent декодирует уже прочитанные walker'ом байты файла
// в UTF-8 строку по кодировке, определённой по расширению.
func decodeIndexedFileContent(file fswalk.FileInfo) (string, error) {
	return encoding.DecodeBytes(file.Content, encoding.Encoding(file.Encoding))
}

func (idx *Indexer) parseHFile(ctx context.Context, file fswalk.FileInfo, fileID int64, stats *model.ScanStats) error {
	path := file.Path
	content, err := decodeIndexedFileContent(file)
	if err != nil {
		return fmt.Errorf("failed to decode H file: %w", err)
	}
	lines := strings.Split(content, "\n")

	hParser := h.NewParser()
	result, err := hParser.ParseContent(content)
	if err != nil {
		return fmt.Errorf("failed to parse H file: %w", err)
	}

	definesBatch := make([]*model.HDefine, 0, len(result.Defines))
	symbolsBatch := make([]*model.Symbol, 0, len(result.Defines))

	for _, define := range result.Defines {
		define.FileID = fileID
		definesBatch = append(definesBatch, define)
		symbolsBatch = append(symbolsBatch, &model.Symbol{
			FileID:     fileID,
			SymbolName: define.DefineName,
			SymbolType: "define",
			EntityType: "h",
			LineNumber: define.LineNumber,
			Signature:  define.DefineValue,
		})
	}

	if err := idx.db.BatchInsertHDefines(ctx, definesBatch, idx.config.Indexer.BatchSize); err != nil {
		return err
	}
	defineIDs, err := idx.db.FindHDefineIDsByFile(ctx, fileID)
	if err != nil {
		return fmt.Errorf("failed to resolve H define ids for symbols: %w", err)
	}
	for _, symbol := range symbolsBatch {
		symbol.EntityID = defineIDs[store.BuildHDefineLookupKey(symbol.SymbolName, symbol.LineNumber)]
	}
	if err := idx.db.BatchInsertSymbols(ctx, symbolsBatch, idx.config.Indexer.BatchSize); err != nil {
		return err
	}
	stats.Defines += len(definesBatch)

	// H-файлы в Diasoft 5NT часто содержат определения SQL-процедур через DCL_PROC_BEGIN.
	// Парсим их SQL-парсером, но отбрасываем процедуры, попавшие внутрь #define-макросов
	// (например, #define DCL_PROC_BEGIN(NAME) ... или #define ARC_PROC_BEGIN(p) DCL_PROC_BEGIN(p)).
	// Pre-check: SQL-парсер запускается только при наличии маркеров процедур
	// (~5% .h-файлов по FA) либо маркера реестра таблиц __REG_TABLE_NAME__
	// (code-review C2: реестр из .h также вставляется в reg_table_name,
	// симметрично .sql-пайплайну и backfill'у из фрагментов);
	// файлы без маркеров не дают ни процедур, ни вызовов.
	if hasHFileSQLProcedureMarkers(content) || strings.Contains(content, "__REG_TABLE_NAME__") {
		sqlParser := sqlparser.NewParser()
		sqlResult, err := sqlParser.ParseContent(content)
		if err != nil {
			idx.logError(path, "Error parsing H file as SQL for procedures: %v", err)
		} else {
			// Схема .sql-пайплайна (indexer_sql_pas.go): из результата SQL-разбора
			// .h используются процедуры, таблицы, колонки и фрагменты; Defines
			// игнорируются — их извлекает H-парсер (иначе дубли в h_files_defines).
			procBatch := make([]*model.SQLProcedure, 0, len(sqlResult.Procedures))
			symbolsBatch := make([]*model.Symbol, 0, len(sqlResult.Procedures)+len(sqlResult.Tables))
			tablesBatch := make([]*model.SQLTable, 0, len(sqlResult.Tables))
			columnsBatch := make([]*model.SQLColumn, 0, len(sqlResult.Columns))
			regTablesBatch := make([]*model.SQLRegTable, 0, len(sqlResult.RegTables))
			fragmentsBatch := make([]*model.QueryFragment, 0, len(sqlResult.Fragments))

			for _, proc := range sqlResult.Procedures {
				if isLineInsideMacroDefinition(lines, proc.LineStart) {
					continue
				}
				proc.FileID = fileID
				procBatch = append(procBatch, proc)
				symbolsBatch = append(symbolsBatch, &model.Symbol{
					FileID:     fileID,
					SymbolName: proc.ProcName,
					SymbolType: "procedure",
					EntityType: "sql",
					LineNumber: proc.LineStart,
					Signature:  proc.ProcName,
				})
			}

			for _, table := range sqlResult.Tables {
				if table == nil {
					continue
				}
				table.FileID = fileID
				tablesBatch = append(tablesBatch, table)
				symbolsBatch = append(symbolsBatch, &model.Symbol{
					FileID:     fileID,
					SymbolName: table.TableName,
					SymbolType: "table",
					EntityType: "sql",
					LineNumber: table.LineNumber,
					SQLContext: table.Context,
					Signature:  table.TableName,
				})
			}

			for _, column := range sqlResult.Columns {
				if column == nil {
					continue
				}
				column.FileID = fileID
				columnsBatch = append(columnsBatch, column)
			}

			for _, regTable := range sqlResult.RegTables {
				if regTable == nil {
					continue
				}
				regTable.FileID = fileID
				regTablesBatch = append(regTablesBatch, regTable)
			}

			for _, fragment := range sqlResult.Fragments {
				if fragment == nil {
					continue
				}
				fragment.FileID = fileID
				fragment.QueryHash = computeQueryHash(fragment.QueryText)
				fragment.ParentType = "sql_file"
				fragment.ParentID = 0
				tablesReferenced := make([]string, 0)
				for _, table := range sqlResult.Tables {
					if table == nil {
						continue
					}
					if table.LineNumber < fragment.LineNumber {
						continue
					}
					if fragment.LineEnd > 0 && table.LineNumber > fragment.LineEnd {
						continue
					}
					tablesReferenced = append(tablesReferenced, table.TableName)
				}
				fragment.TablesReferenced = uniqueStrings(tablesReferenced)
				fragmentsBatch = append(fragmentsBatch, fragment)
			}

			if len(procBatch) > 0 {
				if err := idx.db.BatchInsertSQLProcedures(ctx, procBatch, idx.config.Indexer.BatchSize); err != nil {
					idx.logError(path, "Error batch inserting H-file procedures: %v", err)
					stats.Errors += len(procBatch)
					return err
				}
				stats.Procedures += len(procBatch)
			}

			if len(tablesBatch) > 0 {
				if err := idx.db.BatchInsertSQLTables(ctx, tablesBatch, idx.config.Indexer.BatchSize); err != nil {
					idx.logError(path, "Error batch inserting H-file tables: %v", err)
					stats.Errors += len(tablesBatch)
					return err
				}
				stats.Tables += len(tablesBatch)
			}

			if len(columnsBatch) > 0 {
				if err := idx.db.BatchInsertSQLColumns(ctx, columnsBatch, idx.config.Indexer.BatchSize); err != nil {
					idx.logError(path, "Error batch inserting H-file columns: %v", err)
					stats.Errors += len(columnsBatch)
					return err
				}
				stats.Columns += len(columnsBatch)
			}

			if len(regTablesBatch) > 0 {
				if err := idx.db.BatchInsertRegTables(ctx, regTablesBatch, idx.config.Indexer.BatchSize); err != nil {
					idx.logError(path, "Error batch inserting H-file registry tables: %v", err)
					stats.Errors += len(regTablesBatch)
					return err
				}
			}

			procedureIDs, err := idx.db.FindSQLProcedureIDsByFile(ctx, fileID)
			if err != nil {
				return fmt.Errorf("failed to resolve H-file SQL procedure ids for symbols: %w", err)
			}
			tableIDs, err := idx.db.FindSQLTableIDsByFileAndLine(ctx, fileID)
			if err != nil {
				return fmt.Errorf("failed to resolve H-file SQL table ids for symbols: %w", err)
			}
			for _, symbol := range symbolsBatch {
				switch symbol.SymbolType {
				case "procedure":
					symbol.EntityID = procedureIDs[strings.ToLower(strings.TrimSpace(symbol.SymbolName))]
				case "table":
					key := store.BuildSQLTableLookupKey(symbol.SymbolName, symbol.SQLContext, symbol.LineNumber)
					symbol.EntityID = tableIDs[key]
				}
			}
			// Parent-binding фрагментов к содержащим их процедурам
			for _, fragment := range fragmentsBatch {
				if fragment == nil {
					continue
				}
				for _, proc := range procBatch {
					if proc == nil {
						continue
					}
					if fragment.LineNumber < proc.LineStart || (proc.LineEnd > 0 && fragment.LineNumber > proc.LineEnd) {
						continue
					}
					fragment.ParentType = "sql_procedure"
					fragment.ParentID = procedureIDs[strings.ToLower(strings.TrimSpace(proc.ProcName))]
					fragment.ComponentName = proc.ProcName
					fragment.ComponentType = "sql_procedure"
					break
				}
				if fragment.ParentID == 0 && strings.TrimSpace(fragment.ComponentName) == "" {
					fragment.ComponentName = "sql_script"
				}
				if fragment.ParentID == 0 && strings.TrimSpace(fragment.ComponentType) == "" {
					fragment.ComponentType = "sql_script"
				}
			}

			if len(symbolsBatch) > 0 {
				if err := idx.db.BatchInsertSymbols(ctx, symbolsBatch, idx.config.Indexer.BatchSize); err != nil {
					idx.logError(path, "Error batch inserting H-file SQL symbols: %v", err)
					stats.Errors += len(symbolsBatch)
					return err
				}
			}
			if len(fragmentsBatch) > 0 {
				if err := idx.db.BatchInsertQueryFragments(ctx, fragmentsBatch, idx.config.Indexer.BatchSize); err != nil {
					idx.logError(path, "Error batch inserting H-file SQL query fragments: %v", err)
					stats.Errors += len(fragmentsBatch)
					return err
				}
				stats.QueryFragments += len(fragmentsBatch)
			}

			// Исходящие вызовы процедур (резолвятся глобальной пост-обработкой)
			idx.addPendingSQLCalls(fileID, path, procBatch, procedureIDs, sqlResult.Calls)

			relations, err := buildSQLProcedureTableRelations(procedureIDs, tableIDs, procBatch, tablesBatch)
			if err != nil {
				return fmt.Errorf("failed to build H-file SQL relations: %w", err)
			}
			queryRelations, err := idx.buildQueryFragmentRelations(ctx, fileID, fragmentsBatch)
			if err != nil {
				return fmt.Errorf("failed to build H-file SQL query relations: %w", err)
			}
			relations = append(relations, queryRelations...)
			if err := idx.saveRelations(ctx, relations, path, stats); err != nil {
				return err
			}
		}
	}
	if err := idx.saveIncludeDirectives(ctx, fileID, path, includeDirectiveLines(result.Includes)); err != nil {
		return fmt.Errorf("failed to save include directives: %w", err)
	}

	return nil
}

// hasHFileSQLProcedureMarkers возвращает true, если контент H-файла содержит
// маркеры SQL-процедур. Пере-включителен: маркер внутри #define-макроса тоже
// даёт true (лишний парс ~5% файлов), но не влияет на корректность — джанк
// из тел макросов гасится парсером и isLineInsideMacroDefinition.
func hasHFileSQLProcedureMarkers(content string) bool {
	return strings.Contains(content, "DCL_PROC_BEGIN(") || strings.Contains(content, "__BEGIN_PROCEDURE__(")
}

// isLineInsideMacroDefinition возвращает true, если строка lineNum (1-индексированная)
// является частью многострочного #define-макроса.
func isLineInsideMacroDefinition(lines []string, lineNum int) bool {
	if lineNum < 1 || lineNum > len(lines) {
		return false
	}
	idx := lineNum - 1
	if strings.HasPrefix(strings.TrimSpace(lines[idx]), "#define") {
		return true
	}
	for i := idx - 1; i >= 0; i-- {
		if strings.HasPrefix(strings.TrimSpace(lines[i]), "#define") {
			allContinued := true
			for j := i; j < idx; j++ {
				if !strings.HasSuffix(strings.TrimRight(lines[j], " \t\r\n"), "\\") {
					allContinued = false
					break
				}
			}
			return allContinued
		}
	}
	return false
}

func (idx *Indexer) parseDFMFile(ctx context.Context, file fswalk.FileInfo, fileID int64, stats *model.ScanStats) error {
	path := file.Path
	content, err := decodeIndexedFileContent(file)
	if err != nil {
		return fmt.Errorf("failed to decode DFM file: %w", err)
	}
	parser := dfm.NewParser()
	result, err := parser.ParseContent(content)
	if err != nil {
		return fmt.Errorf("failed to parse DFM file: %w", err)
	}

	formsBatch := make([]*model.DFMForm, 0, len(result.Forms))
	componentsBatch := make([]*model.DFMComponent, 0, len(result.Components))
	fragmentsBatch := make([]*model.QueryFragment, 0, len(result.Queries))
	tablesBatch := make([]*model.SQLTable, 0, len(result.Tables))
	symbolsBatch := make([]*model.Symbol, 0, len(result.Forms)+len(result.Components))

	for _, form := range result.Forms {
		form.FileID = fileID
		formsBatch = append(formsBatch, form)
		symbolsBatch = append(symbolsBatch, &model.Symbol{
			FileID:     fileID,
			SymbolName: form.FormName,
			SymbolType: "form",
			EntityType: "dfm",
			LineNumber: form.LineStart,
			Signature:  form.FormClass,
		})
	}

	for _, query := range result.Queries {
		tablesReferenced := make([]string, 0)
		for _, table := range result.Tables {
			if table.LineNumber == query.LineNumber {
				tablesReferenced = append(tablesReferenced, table.TableName)
			}
		}
		fragmentsBatch = append(fragmentsBatch, &model.QueryFragment{
			FileID:           fileID,
			ParentType:       "dfm_form",
			ParentID:         0,
			ComponentName:    query.ComponentName,
			ComponentType:    query.ComponentType,
			QueryText:        query.QueryText,
			QueryHash:        computeQueryHash(query.QueryText),
			TablesReferenced: tablesReferenced,
			Context:          "dfm_query",
			LineNumber:       query.LineNumber,
		})
	}

	for _, table := range result.Tables {
		table.FileID = fileID
		tablesBatch = append(tablesBatch, table)
	}

	if err := idx.db.BatchInsertDFMForms(ctx, formsBatch, idx.config.Indexer.BatchSize); err != nil {
		return err
	}
	formIDs, err := idx.db.FindDFMFormIDsByFile(ctx, fileID)
	if err != nil {
		return fmt.Errorf("failed to resolve DFM form ids for symbols: %w", err)
	}
	for _, symbol := range symbolsBatch {
		symbol.EntityID = formIDs[store.BuildDFMFormLookupKey(symbol.SymbolName, symbol.LineNumber)]
	}
	formIDByName := make(map[string]int64)
	// formClassByID — класс формы по её id: материализованный владелец
	// component-символов (класс родительской формы того же файла), без
	// дополнительного lookup — данные уже в formsBatch этого parse-прохода.
	formClassByID := make(map[int64]string)
	for _, form := range formsBatch {
		if form == nil {
			continue
		}
		formID := formIDs[store.BuildDFMFormLookupKey(form.FormName, form.LineStart)]
		if formID > 0 {
			formIDByName[strings.ToLower(strings.TrimSpace(form.FormName))] = formID
			formClassByID[formID] = form.FormClass
		}
	}
	for _, component := range result.Components {
		if component == nil {
			continue
		}
		component.FileID = fileID
		component.FormID = formIDByName[strings.ToLower(strings.TrimSpace(component.FormName))]
		if component.FormID == 0 {
			continue
		}
		componentsBatch = append(componentsBatch, component)
	}
	for _, fragment := range fragmentsBatch {
		if fragment == nil || fragment.ParentType != "dfm_form" || fragment.ParentID > 0 {
			continue
		}
		formID, err := idx.db.FindDFMFormIDByFileAndLine(ctx, fileID, fragment.LineNumber)
		if err != nil {
			if err == dbsql.ErrNoRows {
				continue
			}
			return fmt.Errorf("failed to resolve DFM form for query fragment: %w", err)
		}
		fragment.ParentID = formID
	}
	if err := idx.db.BatchInsertQueryFragments(ctx, fragmentsBatch, idx.config.Indexer.BatchSize); err != nil {
		return err
	}
	if err := idx.db.BatchInsertDFMComponents(ctx, componentsBatch, idx.config.Indexer.BatchSize); err != nil {
		return err
	}
	// Cache FindDFMComponentIDsByForm per unique FormID to avoid N+1 queries.
	componentIDsCache := make(map[int64]map[string]int64)
	for _, component := range componentsBatch {
		if _, cached := componentIDsCache[component.FormID]; !cached {
			ids, err := idx.db.FindDFMComponentIDsByForm(ctx, component.FormID)
			if err != nil {
				return fmt.Errorf("failed to resolve DFM component ids for symbols: %w", err)
			}
			componentIDsCache[component.FormID] = ids
		}
		componentIDs := componentIDsCache[component.FormID]
		componentID := componentIDs[store.BuildDFMComponentLookupKey(component.ComponentName, component.LineStart)]
		if componentID == 0 {
			continue
		}
		signature := component.ComponentType
		if strings.TrimSpace(component.Caption) != "" {
			signature = strings.TrimSpace(signature + " " + component.Caption)
		}
		symbolsBatch = append(symbolsBatch, &model.Symbol{
			FileID:     fileID,
			SymbolName: component.ComponentName,
			SymbolType: "component",
			EntityType: "dfm",
			EntityID:   componentID,
			LineNumber: component.LineStart,
			Signature:  signature,
			// Владелец — класс родительской формы того же файла (сырое значение;
			// санитизация выполняется в store при вставке). FormID резолвнут
			// выше, поэтому владелец всегда именованный.
			OwnerName: formClassByID[component.FormID],
		})
	}
	if err := idx.db.BatchInsertSQLTables(ctx, tablesBatch, idx.config.Indexer.BatchSize); err != nil {
		return err
	}
	if err := idx.db.BatchInsertSymbols(ctx, symbolsBatch, idx.config.Indexer.BatchSize); err != nil {
		return err
	}
	relations, err := idx.buildQueryFragmentRelations(ctx, fileID, fragmentsBatch)
	if err != nil {
		return fmt.Errorf("failed to build DFM query relations: %w", err)
	}
	if err := idx.saveRelations(ctx, relations, path, stats); err != nil {
		return err
	}

	stats.Forms += len(formsBatch)
	stats.QueryFragments += len(fragmentsBatch)
	stats.Tables += len(tablesBatch)
	return nil
}

func (idx *Indexer) parseJSFile(ctx context.Context, file fswalk.FileInfo, fileID int64, stats *model.ScanStats) error {
	path := file.Path
	content, err := decodeIndexedFileContent(file)
	if err != nil {
		return fmt.Errorf("failed to decode JS file: %w", err)
	}
	parser := jsparser.NewParser()
	result, err := parser.ParseContent(content)
	if err != nil {
		return fmt.Errorf("failed to parse JS file: %w", err)
	}

	functionsBatch := make([]*model.JSFunction, 0, len(result.Functions))
	fragmentsBatch := make([]*model.QueryFragment, 0, len(result.QueryCalls))
	symbolsBatch := make([]*model.Symbol, 0, len(result.Functions))

	for _, fn := range result.Functions {
		fn.FileID = fileID
		functionsBatch = append(functionsBatch, fn)
		symbolsBatch = append(symbolsBatch, &model.Symbol{
			FileID:     fileID,
			SymbolName: fn.FunctionName,
			SymbolType: "function",
			EntityType: "js",
			LineNumber: fn.LineStart,
			Signature:  fn.Signature,
		})
	}

	// Preload JS function ranges for local resolution (avoids N+1 DB queries)
	funcRanges, err := idx.db.FindJSFunctionIDRangesByFile(ctx, fileID)
	if err != nil {
		return fmt.Errorf("failed to load JS function ranges: %w", err)
	}

	for _, query := range result.QueryCalls {
		parentType := "js_file"
		parentID := int64(0)
		functionID, err := resolveJSFunctionByLine(funcRanges, query.LineNumber)
		if err == nil {
			parentType = "js_function"
			parentID = functionID
		} else if err != dbsql.ErrNoRows {
			return fmt.Errorf("failed to resolve JS function for query fragment: %w", err)
		}
		fragmentsBatch = append(fragmentsBatch, &model.QueryFragment{
			FileID:        fileID,
			ParentType:    parentType,
			ParentID:      parentID,
			ComponentName: query.ObjectName,
			ComponentType: "js_object",
			QueryText:     query.QueryText,
			QueryHash:     computeQueryHash(query.QueryText),
			Context:       "js_query",
			LineNumber:    query.LineNumber,
		})
	}

	if err := idx.db.BatchInsertJSFunctions(ctx, functionsBatch, idx.config.Indexer.BatchSize); err != nil {
		return err
	}
	functionIDs, err := idx.db.FindJSFunctionIDsByFile(ctx, fileID)
	if err != nil {
		return fmt.Errorf("failed to resolve JS function ids for symbols: %w", err)
	}
	for _, symbol := range symbolsBatch {
		symbol.EntityID = functionIDs[store.BuildJSFunctionLookupKey(symbol.SymbolName, symbol.LineNumber)]
	}
	if err := idx.db.BatchInsertQueryFragments(ctx, fragmentsBatch, idx.config.Indexer.BatchSize); err != nil {
		return err
	}
	if err := idx.saveJSConstantSymbols(ctx, fileID, result.Constants); err != nil {
		return err
	}
	if err := idx.db.BatchInsertSymbols(ctx, symbolsBatch, idx.config.Indexer.BatchSize); err != nil {
		return err
	}
	relations, err := idx.buildQueryFragmentRelations(ctx, fileID, fragmentsBatch)
	if err != nil {
		return fmt.Errorf("failed to build JS query relations: %w", err)
	}
	procedureRelations, err := idx.buildJSProcedureCallRelations(ctx, fileID, result.ProcedureCalls)
	if err != nil {
		return fmt.Errorf("failed to build JS procedure call relations: %w", err)
	}
	relations = append(relations, procedureRelations...)
	if err := idx.saveRelations(ctx, relations, path, stats); err != nil {
		return err
	}

	stats.JSFunctions += len(functionsBatch)
	stats.QueryFragments += len(fragmentsBatch)
	return nil
}

func (idx *Indexer) saveJSConstantSymbols(ctx context.Context, fileID int64, constants []*model.JSConstant) error {
	for _, constant := range constants {
		if constant == nil {
			continue
		}
		constant.FileID = fileID
	}
	if err := idx.db.BatchInsertJSConstants(ctx, constants, idx.config.Indexer.BatchSize); err != nil {
		return fmt.Errorf("failed to save JS constants: %w", err)
	}
	constantIDs, err := idx.db.FindJSConstantIDsByFile(ctx, fileID)
	if err != nil {
		return fmt.Errorf("failed to resolve JS constant ids for symbols: %w", err)
	}
	symbolsBatch := make([]*model.Symbol, 0, len(constants))
	for _, constant := range constants {
		if constant == nil {
			continue
		}
		constantID := constantIDs[store.BuildJSConstantLookupKey(constant.Name, constant.LineNumber)]
		if constantID == 0 {
			continue
		}
		symbolsBatch = append(symbolsBatch, &model.Symbol{
			FileID:     fileID,
			SymbolName: constant.Name,
			SymbolType: "constant",
			EntityType: "js",
			EntityID:   constantID,
			LineNumber: constant.LineNumber,
			Signature:  constant.Value,
		})
	}
	if len(symbolsBatch) == 0 {
		return nil
	}
	if err := idx.db.BatchInsertSymbols(ctx, symbolsBatch, idx.config.Indexer.BatchSize); err != nil {
		return fmt.Errorf("failed to save JS constant symbols: %w", err)
	}
	return nil
}

func (idx *Indexer) parseTPRFile(ctx context.Context, file fswalk.FileInfo, fileID int64, stats *model.ScanStats) error {
	path := file.Path
	parser := tprparser.NewParser()
	result, err := parser.ParseBytes(file.Content, path)
	if err != nil {
		return fmt.Errorf("failed to parse TPR file: %w", err)
	}

	result.Form.FileID = fileID
	if err := idx.db.BatchInsertReportForms(ctx, []*model.ReportForm{result.Form}, idx.config.Indexer.BatchSize); err != nil {
		return err
	}
	reportFormID, err := idx.db.FindReportFormIDByFileAndLine(ctx, fileID, result.Form.LineStart)
	if err != nil {
		return fmt.Errorf("failed to resolve report form id: %w", err)
	}

	for _, field := range result.Fields {
		field.ReportFormID = reportFormID
	}
	for _, param := range result.Params {
		param.ReportFormID = reportFormID
	}
	symbolsBatch := make([]*model.Symbol, 0, 1+len(result.Params))
	symbolsBatch = append(symbolsBatch, &model.Symbol{
		FileID:     fileID,
		SymbolName: result.Form.ReportName,
		SymbolType: "report_form",
		EntityType: "report",
		LineNumber: result.Form.LineStart,
		Signature:  strings.ToUpper(result.Form.ReportType),
	})
	for _, param := range result.Params {
		symbolsBatch = append(symbolsBatch, &model.Symbol{
			FileID:     fileID,
			SymbolName: param.ParamName,
			SymbolType: "report_param",
			EntityType: "report",
			LineNumber: param.LineNumber,
			Signature:  param.DataType,
		})
	}
	for _, fragment := range result.Fragments {
		fragment.FileID = fileID
		fragment.ParentType = "report_form"
		fragment.ParentID = reportFormID
		fragment.QueryHash = computeQueryHash(fragment.QueryText)
	}

	tablesBatch, columnsBatch, err := idx.enrichQueryFragmentsWithSQL(fileID, result.Fragments)
	if err != nil {
		return fmt.Errorf("failed to parse TPR embedded SQL: %w", err)
	}

	if err := idx.db.BatchInsertReportFields(ctx, result.Fields, idx.config.Indexer.BatchSize); err != nil {
		return err
	}
	if err := idx.db.BatchInsertReportParams(ctx, result.Params, idx.config.Indexer.BatchSize); err != nil {
		return err
	}
	paramIDs, err := idx.db.FindReportParamIDsByForm(ctx, reportFormID)
	if err != nil {
		return fmt.Errorf("failed to resolve TPR report param ids for symbols: %w", err)
	}
	for _, symbol := range symbolsBatch {
		switch symbol.SymbolType {
		case "report_form":
			symbol.EntityID = reportFormID
		case "report_param":
			symbol.EntityID = paramIDs[store.BuildReportParamLookupKey(symbol.SymbolName, symbol.LineNumber)]
		}
	}
	if err := idx.db.BatchInsertSymbols(ctx, symbolsBatch, idx.config.Indexer.BatchSize); err != nil {
		return err
	}
	if err := idx.db.BatchInsertQueryFragments(ctx, result.Fragments, idx.config.Indexer.BatchSize); err != nil {
		return err
	}
	if err := idx.db.BatchInsertSQLTables(ctx, tablesBatch, idx.config.Indexer.BatchSize); err != nil {
		return err
	}
	if err := idx.db.BatchInsertSQLColumns(ctx, columnsBatch, idx.config.Indexer.BatchSize); err != nil {
		return err
	}
	if err := idx.saveIncludeDirectives(ctx, fileID, path, includeDirectiveLines(result.Includes)); err != nil {
		return fmt.Errorf("failed to save include directives: %w", err)
	}
	relations, err := idx.buildQueryFragmentRelations(ctx, fileID, result.Fragments)
	if err != nil {
		return fmt.Errorf("failed to build TPR query relations: %w", err)
	}
	if err := idx.saveRelations(ctx, relations, path, stats); err != nil {
		return err
	}
	structureRelations, err := idx.buildReportStructureRelations(ctx, reportFormID, result.Fields, result.Params)
	if err != nil {
		return fmt.Errorf("failed to build TPR report structure relations: %w", err)
	}
	if err := idx.saveRelations(ctx, structureRelations, path, stats); err != nil {
		return err
	}
	paramRelations, err := idx.buildReportParamUsageRelations(ctx, fileID, reportFormID, result.Fragments, result.Params)
	if err != nil {
		return fmt.Errorf("failed to build TPR param usage relations: %w", err)
	}
	if err := idx.saveRelations(ctx, paramRelations, path, stats); err != nil {
		return err
	}

	stats.Forms++
	stats.ReportFields += len(result.Fields)
	stats.ReportParams += len(result.Params)
	stats.QueryFragments += len(result.Fragments)
	stats.Tables += len(tablesBatch)
	stats.Columns += len(columnsBatch)
	return nil
}

func (idx *Indexer) parseRPTFile(ctx context.Context, file fswalk.FileInfo, fileID int64, stats *model.ScanStats) error {
	path := file.Path
	content, err := decodeIndexedFileContent(file)
	if err != nil {
		return fmt.Errorf("failed to decode RPT file: %w", err)
	}
	parser := rptparser.NewParser()
	result, err := parser.ParseContent(content, path)
	if err != nil {
		return fmt.Errorf("failed to parse RPT file: %w", err)
	}

	result.Form.FileID = fileID
	if err := idx.db.BatchInsertReportForms(ctx, []*model.ReportForm{result.Form}, idx.config.Indexer.BatchSize); err != nil {
		return err
	}
	reportFormID, err := idx.db.FindReportFormIDByFileAndLine(ctx, fileID, result.Form.LineStart)
	if err != nil {
		return fmt.Errorf("failed to resolve report form id: %w", err)
	}

	for _, param := range result.Params {
		param.ReportFormID = reportFormID
	}
	symbolsBatch := make([]*model.Symbol, 0, 1+len(result.Params)+len(result.Functions))
	symbolsBatch = append(symbolsBatch, &model.Symbol{
		FileID:     fileID,
		SymbolName: result.Form.ReportName,
		SymbolType: "report_form",
		EntityType: "report",
		LineNumber: result.Form.LineStart,
		Signature:  strings.ToUpper(result.Form.ReportType),
	})
	for _, param := range result.Params {
		symbolsBatch = append(symbolsBatch, &model.Symbol{
			FileID:     fileID,
			SymbolName: param.ParamName,
			SymbolType: "report_param",
			EntityType: "report",
			LineNumber: param.LineNumber,
			Signature:  param.DataType,
		})
	}
	for _, fn := range result.Functions {
		fn.ReportFormID = reportFormID
		fn.BodyHash = computeQueryHash(fn.BodyText)
		symbolsBatch = append(symbolsBatch, &model.Symbol{
			FileID:     fileID,
			SymbolName: fn.FunctionName,
			SymbolType: "vb_function",
			EntityType: "report",
			LineNumber: fn.LineStart,
			Signature:  fn.Signature,
		})
	}
	for _, fragment := range result.Fragments {
		fragment.FileID = fileID
		fragment.ParentType = "report_form"
		fragment.ParentID = reportFormID
		fragment.QueryHash = computeQueryHash(fragment.QueryText)
	}

	tablesBatch, columnsBatch, err := idx.enrichQueryFragmentsWithSQL(fileID, result.Fragments)
	if err != nil {
		return fmt.Errorf("failed to parse RPT embedded SQL: %w", err)
	}

	if err := idx.db.BatchInsertReportParams(ctx, result.Params, idx.config.Indexer.BatchSize); err != nil {
		return err
	}
	if err := idx.db.BatchInsertVBFunctions(ctx, result.Functions, idx.config.Indexer.BatchSize); err != nil {
		return err
	}
	paramIDs, err := idx.db.FindReportParamIDsByForm(ctx, reportFormID)
	if err != nil {
		return fmt.Errorf("failed to resolve RPT report param ids for symbols: %w", err)
	}
	vbFunctionIDs, err := idx.db.FindVBFunctionIDsByForm(ctx, reportFormID)
	if err != nil {
		return fmt.Errorf("failed to resolve RPT vb function ids for symbols: %w", err)
	}
	for _, symbol := range symbolsBatch {
		switch symbol.SymbolType {
		case "report_form":
			symbol.EntityID = reportFormID
		case "report_param":
			symbol.EntityID = paramIDs[store.BuildReportParamLookupKey(symbol.SymbolName, symbol.LineNumber)]
		case "vb_function":
			symbol.EntityID = vbFunctionIDs[store.BuildVBFunctionLookupKey(symbol.SymbolName, symbol.LineNumber)]
		}
	}
	if err := idx.db.BatchInsertSymbols(ctx, symbolsBatch, idx.config.Indexer.BatchSize); err != nil {
		return err
	}
	if err := idx.db.BatchInsertQueryFragments(ctx, result.Fragments, idx.config.Indexer.BatchSize); err != nil {
		return err
	}
	if err := idx.db.BatchInsertSQLTables(ctx, tablesBatch, idx.config.Indexer.BatchSize); err != nil {
		return err
	}
	if err := idx.db.BatchInsertSQLColumns(ctx, columnsBatch, idx.config.Indexer.BatchSize); err != nil {
		return err
	}
	relations, err := idx.buildQueryFragmentRelations(ctx, fileID, result.Fragments)
	if err != nil {
		return fmt.Errorf("failed to build RPT query relations: %w", err)
	}
	if err := idx.saveRelations(ctx, relations, path, stats); err != nil {
		return err
	}
	structureRelations, err := idx.buildReportStructureRelations(ctx, reportFormID, nil, result.Params)
	if err != nil {
		return fmt.Errorf("failed to build RPT report structure relations: %w", err)
	}
	if err := idx.saveRelations(ctx, structureRelations, path, stats); err != nil {
		return err
	}
	paramRelations, err := idx.buildReportParamUsageRelations(ctx, fileID, reportFormID, result.Fragments, result.Params)
	if err != nil {
		return fmt.Errorf("failed to build RPT param usage relations: %w", err)
	}
	if err := idx.saveRelations(ctx, paramRelations, path, stats); err != nil {
		return err
	}
	vbRelations, err := idx.buildVBFunctionQueryRelations(ctx, fileID, reportFormID, result.Functions, result.Fragments)
	if err != nil {
		return fmt.Errorf("failed to build RPT vb-function query relations: %w", err)
	}
	if err := idx.saveRelations(ctx, vbRelations, path, stats); err != nil {
		return err
	}

	stats.Forms++
	stats.ReportParams += len(result.Params)
	stats.VBFunctions += len(result.Functions)
	stats.QueryFragments += len(result.Fragments)
	stats.Tables += len(tablesBatch)
	stats.Columns += len(columnsBatch)
	return nil
}

func (idx *Indexer) parseSMFFile(ctx context.Context, file fswalk.FileInfo, fileID int64, stats *model.ScanStats) error {
	path := file.Path
	parser := smfparser.NewParser()
	result, err := parser.ParseBytes(file.Content, path)
	if err != nil {
		return fmt.Errorf("failed to parse SMF file: %w", err)
	}

	// Резолвим ID инструмента один раз — используется и для symbol, и для prequery.
	var instrumentID int64
	if result.Instrument != nil {
		result.Instrument.FileID = fileID
		if err := idx.db.BatchInsertSMFInstruments(ctx, []*model.SMFInstrument{result.Instrument}, idx.config.Indexer.BatchSize); err != nil {
			return err
		}
		stats.SMFInstruments++

		instrumentID, err = idx.db.FindLatestSMFInstrumentIDByFile(ctx, fileID)
		if err != nil {
			if err != dbsql.ErrNoRows {
				return fmt.Errorf("failed to resolve SMF instrument id for symbol: %w", err)
			}
			instrumentID = 0
		}
		symbol := &model.Symbol{
			FileID:     fileID,
			SymbolName: result.Instrument.InstrumentName,
			SymbolType: "smf_instrument",
			EntityType: "smf",
			EntityID:   instrumentID,
			LineNumber: 0,
			Signature:  result.Instrument.ScenarioType,
		}
		if err := idx.db.BatchInsertSymbols(ctx, []*model.Symbol{symbol}, idx.config.Indexer.BatchSize); err != nil {
			return fmt.Errorf("failed to save SMF instrument symbol: %w", err)
		}
	}

	if strings.TrimSpace(result.PrequerySQL) != "" {
		fragment := &model.QueryFragment{
			FileID:        fileID,
			ParentType:    "smf_instrument",
			ParentID:      instrumentID,
			ComponentName: "prequery",
			ComponentType: "smf",
			QueryText:     result.PrequerySQL,
			QueryHash:     computeQueryHash(result.PrequerySQL),
			Context:       "smf_prequery",
			LineNumber:    1,
		}
		if err := idx.db.BatchInsertQueryFragments(ctx, []*model.QueryFragment{fragment}, idx.config.Indexer.BatchSize); err != nil {
			return err
		}
		stats.QueryFragments++
		relations, err := idx.buildQueryFragmentRelations(ctx, fileID, []*model.QueryFragment{fragment})
		if err != nil {
			return fmt.Errorf("failed to build SMF query relations: %w", err)
		}
		if err := idx.saveRelations(ctx, relations, path, stats); err != nil {
			return err
		}
	}

	if len(result.Includes) > 0 {
		smfLines := make([]includeDirectiveLine, len(result.Includes))
		for i, inc := range result.Includes {
			smfLines[i] = includeDirectiveLine{IncludePath: inc, LineNumber: 1}
		}
		if err := idx.saveIncludeDirectives(ctx, fileID, path, smfLines); err != nil {
			return fmt.Errorf("failed to save include directives: %w", err)
		}
	}

	if result.JSResult != nil {
		functionsBatch := make([]*model.JSFunction, 0, len(result.JSResult.Functions))
		symbolsBatch := make([]*model.Symbol, 0, len(result.JSResult.Functions))
		for _, fn := range result.JSResult.Functions {
			fn.FileID = fileID
			functionsBatch = append(functionsBatch, fn)
			symbolsBatch = append(symbolsBatch, &model.Symbol{
				FileID:     fileID,
				SymbolName: fn.FunctionName,
				SymbolType: "function",
				EntityType: "js",
				LineNumber: fn.LineStart,
				Signature:  fn.Signature,
			})
		}
		if err := idx.db.BatchInsertJSFunctions(ctx, functionsBatch, idx.config.Indexer.BatchSize); err != nil {
			return err
		}
		functionIDs, err := idx.db.FindJSFunctionIDsByFile(ctx, fileID)
		if err != nil {
			return fmt.Errorf("failed to resolve SMF JS function ids for symbols: %w", err)
		}
		for _, symbol := range symbolsBatch {
			symbol.EntityID = functionIDs[store.BuildJSFunctionLookupKey(symbol.SymbolName, symbol.LineNumber)]
		}
		if err := idx.saveJSConstantSymbols(ctx, fileID, result.JSResult.Constants); err != nil {
			return err
		}
		if err := idx.db.BatchInsertSymbols(ctx, symbolsBatch, idx.config.Indexer.BatchSize); err != nil {
			return err
		}
		procedureRelations, err := idx.buildJSProcedureCallRelations(ctx, fileID, result.JSResult.ProcedureCalls)
		if err != nil {
			return fmt.Errorf("failed to build SMF JS procedure call relations: %w", err)
		}
		if err := idx.saveRelations(ctx, procedureRelations, path, stats); err != nil {
			return err
		}
		stats.JSFunctions += len(functionsBatch)
	}

	return nil
}

func (idx *Indexer) parseXMLFile(ctx context.Context, file fswalk.FileInfo, fileID int64, stats *model.ScanStats) error {
	path := file.Path
	parser := dsxml.NewParser()
	result, err := parser.ParseBytes(file.Content, path)
	if err != nil {
		return fmt.Errorf("failed to parse XML file: %w", err)
	}
	if result.Skipped {
		// Graceful-skip (message/fasdocument, неизвестный корень, корень вне
		// своей path-ветки): файл индексируется без DSArchitect-сущностей,
		// в errors_count не попадает — считаем отдельным счётчиком.
		stats.XMLSkipped++
		return nil
	}
	if result.Recovered {
		// Recovery битой вложенности («element closed by»): файл разобран
		// после автозакрытия незакрытых элементов — предупреждение в
		// error-лог (не в errors_count, не в консоль со спиннером).
		idx.errorLogger.Printf("WARNING: File: %s - %s", path, result.RecoveryNote)
	}
	for _, item := range result.BusinessObjects {
		item.FileID = fileID
	}
	for _, item := range result.Contracts {
		item.FileID = fileID
	}
	for _, item := range result.BusinessObjectParams {
		item.FileID = fileID
	}
	for _, item := range result.BusinessObjectTables {
		item.FileID = fileID
	}
	if err := idx.db.BatchInsertAPIBusinessObjects(ctx, result.BusinessObjects, idx.config.Indexer.BatchSize); err != nil {
		return err
	}
	businessObjectIDs, err := idx.db.FindAPIBusinessObjectIDsByFile(ctx, fileID)
	if err != nil {
		return err
	}
	businessObjectSymbolsBatch := make([]*model.Symbol, 0, len(result.BusinessObjects))
	for _, item := range result.BusinessObjects {
		if item == nil {
			continue
		}
		businessObjectID := businessObjectIDs[strings.ToLower(strings.TrimSpace(item.BusinessObject))]
		if businessObjectID == 0 {
			continue
		}
		businessObjectSymbolsBatch = append(businessObjectSymbolsBatch, &model.Symbol{
			FileID:     fileID,
			SymbolName: item.BusinessObject,
			SymbolType: "api_business_object",
			EntityType: "api",
			EntityID:   businessObjectID,
			LineNumber: item.LineStart,
			Signature:  item.ModuleName,
		})
	}
	if len(businessObjectSymbolsBatch) > 0 {
		if err := idx.db.BatchInsertSymbols(ctx, businessObjectSymbolsBatch, idx.config.Indexer.BatchSize); err != nil {
			return fmt.Errorf("failed to save API business object symbols: %w", err)
		}
	}
	for _, item := range result.Contracts {
		if item.BusinessObject != "" {
			item.BusinessObjectID = businessObjectIDs[strings.ToLower(strings.TrimSpace(item.BusinessObject))]
		}
	}
	if err := idx.db.BatchInsertAPIContracts(ctx, result.Contracts, idx.config.Indexer.BatchSize); err != nil {
		return err
	}
	contractIDs, err := idx.db.FindAPIContractIDsByFile(ctx, fileID)
	if err != nil {
		return err
	}
	for _, item := range result.Params {
		if len(result.Contracts) > 0 {
			key := store.BuildAPIContractLookupKey(result.Contracts[0].ContractName, result.Contracts[0].ContractKind)
			item.ContractID = contractIDs[key]
		}
	}
	for _, item := range result.Tables {
		if len(result.Contracts) > 0 {
			key := store.BuildAPIContractLookupKey(result.Contracts[0].ContractName, result.Contracts[0].ContractKind)
			item.ContractID = contractIDs[key]
		}
	}
	for _, item := range result.ReturnValues {
		if len(result.Contracts) > 0 {
			key := store.BuildAPIContractLookupKey(result.Contracts[0].ContractName, result.Contracts[0].ContractKind)
			item.ContractID = contractIDs[key]
		}
	}
	for _, item := range result.Contexts {
		if len(result.Contracts) > 0 {
			key := store.BuildAPIContractLookupKey(result.Contracts[0].ContractName, result.Contracts[0].ContractKind)
			item.ContractID = contractIDs[key]
		}
	}
	if err := idx.db.BatchInsertAPIContractParams(ctx, result.Params, idx.config.Indexer.BatchSize); err != nil {
		return err
	}
	if err := idx.db.BatchInsertAPIContractTables(ctx, result.Tables, idx.config.Indexer.BatchSize); err != nil {
		return err
	}
	contractTableIDs, err := idx.db.FindAPIContractTableIDsByFile(ctx, fileID)
	if err != nil {
		return err
	}
	for _, item := range result.TableFields {
		key := store.BuildAPIContractTableLookupKey(item.ParentDirection, item.ParentTableName)
		item.ContractTableID = contractTableIDs[key]
	}
	if err := idx.db.BatchInsertAPIContractTableFields(ctx, result.TableFields, idx.config.Indexer.BatchSize); err != nil {
		return err
	}
	if err := idx.db.BatchInsertAPIContractReturnValues(ctx, result.ReturnValues, idx.config.Indexer.BatchSize); err != nil {
		return err
	}
	if err := idx.db.BatchInsertAPIContractContexts(ctx, result.Contexts, idx.config.Indexer.BatchSize); err != nil {
		return err
	}
	if err := idx.db.BatchInsertAPIBusinessObjectParams(ctx, result.BusinessObjectParams, idx.config.Indexer.BatchSize); err != nil {
		return err
	}
	if err := idx.db.BatchInsertAPIBusinessObjectTables(ctx, result.BusinessObjectTables, idx.config.Indexer.BatchSize); err != nil {
		return err
	}
	businessTableIDs, err := idx.db.FindAPIBusinessObjectTableIDsByFile(ctx, fileID)
	if err != nil {
		return err
	}
	for _, item := range result.BusinessTableFields {
		key := store.BuildAPIBusinessObjectTableLookupKey(item.BusinessObject, item.ParentTableName)
		item.BusinessTableID = businessTableIDs[key]
	}
	for _, item := range result.BusinessTableIndexes {
		key := store.BuildAPIBusinessObjectTableLookupKey(item.BusinessObject, item.ParentTableName)
		item.BusinessTableID = businessTableIDs[key]
	}
	if err := idx.db.BatchInsertAPIBusinessObjectTableFields(ctx, result.BusinessTableFields, idx.config.Indexer.BatchSize); err != nil {
		return err
	}
	if err := idx.db.BatchInsertAPIBusinessObjectTableIndexes(ctx, result.BusinessTableIndexes, idx.config.Indexer.BatchSize); err != nil {
		return err
	}
	businessTableIndexIDs, err := idx.db.FindAPIBusinessObjectTableIndexIDsByFile(ctx, fileID)
	if err != nil {
		return err
	}
	// Добавить API table indexes в symbols для unified search
	for _, item := range result.BusinessTableIndexes {
		key := store.BuildAPIBusinessObjectTableIndexLookupKey(item.BusinessObject, item.ParentTableName, item.IndexName)
		if indexID, exists := businessTableIndexIDs[key]; exists {
			result.Symbols = append(result.Symbols, &model.Symbol{
				FileID:     fileID,
				SymbolName: item.IndexName,
				SymbolType: "api_table_index",
				EntityType: "api",
				EntityID:   indexID,
				LineNumber: item.LineNumber,
				Signature:  item.IndexName,
			})
		}
	}
	for _, item := range result.BusinessIndexFields {
		key := store.BuildAPIBusinessObjectTableIndexLookupKey(item.BusinessObject, item.ParentTableName, item.ParentIndexName)
		item.TableIndexID = businessTableIndexIDs[key]
	}
	if err := idx.db.BatchInsertAPIBusinessObjectTableIndexFields(ctx, result.BusinessIndexFields, idx.config.Indexer.BatchSize); err != nil {
		return err
	}
	for _, symbol := range result.Symbols {
		symbol.FileID = fileID
		if symbol.EntityType == "xml" && len(result.Contracts) > 0 {
			if id, ok := contractIDs[store.BuildAPIContractLookupKey(result.Contracts[0].ContractName, result.Contracts[0].ContractKind)]; ok {
				symbol.EntityID = id
			}
		}
	}
	if err := idx.db.BatchInsertSymbols(ctx, result.Symbols, idx.config.Indexer.BatchSize); err != nil {
		return err
	}
	for _, item := range result.InternalPTables {
		item.FileID = fileID
	}
	if err := idx.db.BatchInsertSQLTables(ctx, result.InternalPTables, idx.config.Indexer.BatchSize); err != nil {
		return err
	}
	for _, col := range result.InternalPTableColumns {
		col.FileID = fileID
	}
	if err := idx.db.BatchInsertSQLColumnDefinitions(ctx, result.InternalPTableColumns, idx.config.Indexer.BatchSize); err != nil {
		return err
	}
	for _, idxDef := range result.InternalPTableIndexes {
		idxDef.FileID = fileID
	}
	if err := idx.db.BatchInsertSQLIndexDefinitions(ctx, result.InternalPTableIndexes, idx.config.Indexer.BatchSize); err != nil {
		return err
	}
	if len(result.InternalPTableIndexFields) > 0 {
		indexIDs, err := idx.db.FindSQLIndexDefinitionIDsByFile(ctx, fileID)
		if err != nil {
			return fmt.Errorf("failed to resolve SQL index definition ids for internal p-table indexes: %w", err)
		}
		fieldsToPersist := make([]*model.SQLIndexDefinitionField, 0, len(result.InternalPTableIndexFields))
		for _, field := range result.InternalPTableIndexFields {
			if field == nil {
				continue
			}
			key := store.BuildSQLIndexDefinitionLookupKey(field.ParentTableName, field.ParentIndexName, field.LineNumber)
			field.TableIndexID = indexIDs[key]
			if field.TableIndexID == 0 {
				continue
			}
			fieldsToPersist = append(fieldsToPersist, field)
		}
		if len(fieldsToPersist) > 0 {
			if err := idx.db.BatchInsertSQLIndexDefinitionFields(ctx, fieldsToPersist, idx.config.Indexer.BatchSize); err != nil {
				return err
			}
		}
	}
	stats.APIContracts += len(result.Contracts)
	stats.APIParams += len(result.Params) + len(result.BusinessObjectParams)
	stats.APITables += len(result.Tables) + len(result.BusinessObjectTables)
	stats.APITableFields += len(result.TableFields) + len(result.BusinessTableFields)
	stats.APITableIndexes += len(result.BusinessTableIndexes)
	stats.Tables += len(result.InternalPTables)
	return nil
}

func (idx *Indexer) parseT01File(ctx context.Context, file fswalk.FileInfo, fileID int64, stats *model.ScanStats) error {
	return idx.parseSQLLikeFile(ctx, file, fileID, stats, false, true)
}

func (idx *Indexer) indexAPIMacros(ctx context.Context, path string, content string, fileID int64) ([]*model.Relation, error) {
	parser := apimacro.NewParser()
	result, err := parser.ParseContent(path, content)
	if err != nil {
		return nil, err
	}
	if len(result.Invocations) == 0 {
		return nil, nil
	}
	procedureIDs, err := idx.db.FindSQLProcedureIDsByFile(ctx, fileID)
	if err != nil {
		procedureIDs = map[string]int64{}
	}
	for _, invocation := range result.Invocations {
		invocation.FileID = fileID
	}
	if err := idx.db.BatchInsertAPIMacroInvocations(ctx, result.Invocations, idx.config.Indexer.BatchSize); err != nil {
		return nil, err
	}

	// Накапливаем refs для глобального резолва в пост-обработке
	pendingRefs := make([]*PendingAPIMacroRef, 0, len(result.Invocations))
	for _, invocation := range result.Invocations {
		sourceID := procedureIDs[strings.ToLower(strings.TrimSpace(invocation.ProcedureName))]
		if sourceID == 0 {
			continue
		}
		targetName := strings.TrimSpace(invocation.TargetName)
		if targetName == "" {
			continue
		}
		pendingRefs = append(pendingRefs, &PendingAPIMacroRef{
			SourceID:   sourceID,
			MacroType:  invocation.MacroType,
			TargetName: targetName,
			LineNumber: invocation.LineNumber,
		})
	}

	idx.addPendingAPIMacroRefs(pendingRefs)
	return nil, nil
}

// processFile обрабатывает файл в одной транзакции: все batch-вставки
// и SELECT-back резолвы файла идут через bound-tx (один COMMIT на файл
// вместо COMMIT на каждый BatchInsert*). Клон разделяет с корневым
// Indexer pending-состояние и кэши через shared. При включённом
// профилировании замеры TxProfile укладываются в коллектор записью на файл.
func (idx *Indexer) processFileCtx(ctx context.Context, file fswalk.FileInfo, fileID int64, stats *model.ScanStats) error {
	if idx.profile == nil {
		return idx.processFileTx(ctx, file, fileID, stats, nil)
	}
	prof := &store.TxProfile{}
	err := idx.processFileTx(ctx, file, fileID, stats, prof)
	idx.profile.addRecord(file, prof, stats)
	return err
}

func (idx *Indexer) processFileTx(ctx context.Context, file fswalk.FileInfo, fileID int64, stats *model.ScanStats, prof *store.TxProfile) error {
	// Локальный pending кэша spec-конфигураций: промахи фиксируются
	// в shared-кэш только после успешного COMMIT файла (откат файла,
	// создавшего конфигурацию, не должен публиковать её id); при ошибке
	// отсутствия конфигурации used-ключи инвалидируются.
	pending := newSpecConfigPending()
	err := idx.db.WithBatchTxCtxProfiled(ctx, prof, func(txdb *store.DB) error {
		fileIdx := &Indexer{
			db:                txdb,
			config:            idx.config,
			errorLogger:       idx.errorLogger,
			shared:            idx.shared,
			specConfigPending: pending,
		}
		return fileIdx.processFileInTx(ctx, file, fileID, stats)
	})
	if err == nil {
		idx.shared.publishSpecConfigPending(pending)
		return nil
	}
	if isSpecConfigError(err) {
		idx.shared.invalidateSpecConfigPending(pending)
	}
	return err
}

func (idx *Indexer) processFileInTx(ctx context.Context, file fswalk.FileInfo, fileID int64, stats *model.ScanStats) error {
	switch strings.ToUpper(file.Language) {
	case "SQL":
		stats.SQLFiles++
		if err := idx.parseSQLFile(ctx, file, fileID, stats); err != nil {
			return err
		}
		stats.FilesIndexed++
	case "PAS":
		stats.PASFiles++
		if err := idx.parsePASFile(ctx, file, fileID, stats); err != nil {
			return err
		}
		stats.FilesIndexed++
	case "INC":
		// INC-фрагменты Diasoft — Pascal без unit-декларации: парсятся
		// PAS-пайплайном (сущности — под псевдо-юнитом с именем файла).
		stats.INCFiles++
		if err := idx.parsePASFile(ctx, file, fileID, stats); err != nil {
			return err
		}
		stats.FilesIndexed++
	case "JS":
		stats.JSFiles++
		if err := idx.parseJSFile(ctx, file, fileID, stats); err != nil {
			return err
		}
		stats.FilesIndexed++
	case "H":
		stats.HFiles++
		if err := idx.parseHFile(ctx, file, fileID, stats); err != nil {
			return err
		}
		stats.FilesIndexed++
	case "DFM":
		stats.DFMFiles++
		if err := idx.parseDFMFile(ctx, file, fileID, stats); err != nil {
			return err
		}
		stats.FilesIndexed++
	case "SMF":
		stats.SMFFiles++
		if err := idx.parseSMFFile(ctx, file, fileID, stats); err != nil {
			return err
		}
		stats.FilesIndexed++
	case "TPR":
		stats.TPRFiles++
		if err := idx.parseTPRFile(ctx, file, fileID, stats); err != nil {
			return err
		}
		stats.FilesIndexed++
	case "RPT":
		stats.RPTFiles++
		if err := idx.parseRPTFile(ctx, file, fileID, stats); err != nil {
			return err
		}
		stats.FilesIndexed++
	case "XML":
		if strings.Contains(filepath.ToSlash(file.Path), "/DSArchitectData/") {
			stats.XMLFiles++
			if err := idx.parseXMLFile(ctx, file, fileID, stats); err != nil {
				return err
			}
			stats.FilesIndexed++
		}
	case "T01":
		if err := idx.parseT01File(ctx, file, fileID, stats); err != nil {
			return err
		}
		stats.FilesIndexed++
	case "MD":
		stats.MDFiles++
		if err := idx.parseMDFile(ctx, file, fileID, stats); err != nil {
			return err
		}
		stats.FilesIndexed++
	case "YAML":
		stats.YAMLFiles++
		if err := idx.parseYAMLFile(ctx, file, fileID, stats); err != nil {
			return err
		}
		stats.FilesIndexed++
	case "LST":
		stats.LSTFiles++
		if err := idx.parseLSTFile(ctx, file, fileID, stats); err != nil {
			return err
		}
		stats.FilesIndexed++
	}

	return nil
}

func (idx *Indexer) resolveDSProductID(ctx context.Context, productName string) (int64, error) {
	idx.shared.dsProductMu.Lock()
	defer idx.shared.dsProductMu.Unlock()
	if id, ok := idx.shared.dsProductCache[productName]; ok {
		return id, nil
	}
	productID, err := idx.db.GetOrCreateDSProductIDByName(ctx, productName)
	if err != nil {
		return 0, err
	}
	idx.shared.dsProductCache[productName] = productID
	return productID, nil
}

func (idx *Indexer) saveFileCtx(ctx context.Context, file fswalk.FileInfo, scanRunID int64) (int64, error) {
	var dsProductID interface{}
	var dsProductBranchID interface{}
	if binding := idx.shared.sourceRegistry.match(file.Path); binding != nil {
		// Файл из git-источника: продукт и линия — из discovery-карты,
		// эвристика по имени каталога не применяется (имена вроде
		// fa-contracts-11017 больше не порождают псевдопродуктов).
		dsProductID = binding.ProductID
		dsProductBranchID = binding.BranchID
	} else if productName := extractCanonicalDSProductName(file.Path, file.RelPath); productName != "" {
		productID, err := idx.resolveDSProductID(ctx, productName)
		if err != nil {
			return 0, fmt.Errorf("failed to resolve ds product id for %q: %w", productName, err)
		}
		dsProductID = productID
	}

	var id int64
	err := idx.db.QueryRowContext(ctx, `
		INSERT INTO files (scan_run_id, ds_product_id, ds_product_branch_id, path, rel_path, extension, size_bytes, hash_sha256, modified_at, encoding, language, is_generated)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12)
		RETURNING id
	`,
		scanRunID,
		dsProductID,
		dsProductBranchID,
		file.Path,
		file.RelPath,
		file.Extension,
		file.Size,
		file.Hash,
		file.ModifiedAt,
		file.Encoding,
		file.Language,
		file.IsGenerated,
	).Scan(&id)
	if err != nil {
		return 0, err
	}
	return id, nil
}

func extractCanonicalDSProductName(path string, relPath string) string {
	if product := extractCanonicalDSProductFromPath(relPath); product != "" {
		return product
	}
	return extractCanonicalDSProductFromPath(path)
}

func extractCanonicalDSProductFromPath(path string) string {
	normalized := strings.ToLower(strings.TrimSpace(path))
	if normalized == "" {
		return ""
	}
	normalized = strings.ReplaceAll(normalized, `\\`, "/")
	parts := strings.Split(normalized, "/")
	for _, part := range parts {
		segment := strings.TrimSpace(part)
		if !strings.HasPrefix(segment, "fa-") {
			continue
		}
		tokens := strings.Split(segment, "-")
		if len(tokens) < 2 || tokens[0] != "fa" {
			return ""
		}
		if len(tokens) >= 3 {
			return strings.Join(tokens[:3], "-")
		}
		return strings.Join(tokens, "-")
	}
	return ""
}

// includeDirectiveLine — include-директива файла для батч-вставки.
type includeDirectiveLine struct {
	IncludePath string
	LineNumber  int
}

// includeDirectiveLines конвертирует директивы парсера в строки батча.
func includeDirectiveLines(includes []model.IncludeRef) []includeDirectiveLine {
	if len(includes) == 0 {
		return nil
	}
	lines := make([]includeDirectiveLine, len(includes))
	for i, inc := range includes {
		lines[i] = includeDirectiveLine{IncludePath: inc.IncludePath, LineNumber: inc.LineNumber}
	}
	return lines
}

// saveIncludeDirectives вставляет все include-директивы файла одним
// statement (unnest-мультиinsert) в файловой транзакции с NULL-резолвом
// и регистрирует ссылки в pendingIncludeRefs. Резолв выполняется
// пакетно в пост-обработке по полному состоянию files (порядконезависимость,
// change batch-include-resolution). Идентификаторы строк маппятся по ключу
// (include_path, line_number): порядок RETURNING PostgreSQL не
// гарантирует, а ключ уникален в пределах файла; одинаковые пары
// (path, line) образуют multimap — id распределяются по экземплярам,
// для одинаковых директив они неразличимы. Откат транзакции файла
// удаляет все вставленные строки; UPDATE по отсутствующему id в
// пост-обработке даёт 0 rows — чистка pending при откате не нужна.
// Пустой срез — без обращения к БД.
func (idx *Indexer) saveIncludeDirectives(ctx context.Context, fileID int64, path string, directives []includeDirectiveLine) error {
	if len(directives) == 0 {
		return nil
	}
	includePaths := make([]string, len(directives))
	lineNumbers := make([]int32, len(directives))
	for i, d := range directives {
		includePaths[i] = d.IncludePath
		lineNumbers[i] = int32(d.LineNumber)
	}
	inserted, err := idx.db.BatchInsertIncludeDirectives(ctx, fileID, includePaths, lineNumbers)
	if err != nil {
		return err
	}
	type includeKey struct {
		path string
		line int32
	}
	ids := make(map[includeKey][]int64, len(inserted))
	for _, row := range inserted {
		key := includeKey{path: row.IncludePath, line: row.LineNumber}
		ids[key] = append(ids[key], row.ID)
	}
	next := make(map[includeKey]int, len(directives))
	for _, d := range directives {
		key := includeKey{path: d.IncludePath, line: int32(d.LineNumber)}
		queue := ids[key]
		i := next[key]
		if i >= len(queue) {
			return fmt.Errorf("include directive batch: missing id for %q line %d", d.IncludePath, d.LineNumber)
		}
		next[key] = i + 1
		idx.addPendingIncludeRef(queue[i], path, d.IncludePath, idx.buildIncludePathCandidates(path, d.IncludePath))
	}
	return nil
}

// includeCandidateAncestorLevels — максимум уровней вверх по каталогам-
// предкам источника для Intf-семейства кандидатов PAS-ветки.
const includeCandidateAncestorLevels = 4

// buildIncludePathCandidates строит кандидатов точного резолва include-
// директивы с уровнями близости к каталогу источника. Ветвление по
// расширению источника:
//   - PAS/INC: same-dir (уровень 0) + Intf-семейство каталогов-предков
//     источника (≤4 уровней вверх): <anc>/Intf/<base>,
//     <anc>/Intf/{Required,Public,Private}/<base>, уровни 1-4. Bare-
//     кандидата нет: покрытие подтверждено dry-run 2026-12-06.
//   - прочие пайплайны (SQL/H/TPR/SMF): прежний набор — bare, same-dir,
//     <parent>/Include/<base>, все уровень 0.
func (idx *Indexer) buildIncludePathCandidates(sourcePath string, includePath string) []IncludePathCandidate {
	normalizedInclude := strings.ReplaceAll(strings.TrimSpace(includePath), `\`, "/")
	if normalizedInclude == "" {
		return nil
	}

	baseDir := filepath.Dir(sourcePath)

	seen := make(map[string]struct{})
	candidates := make([]IncludePathCandidate, 0, 8)
	addCandidate := func(candidate string, level int) {
		normalized := filepath.ToSlash(filepath.Clean(strings.TrimSpace(candidate)))
		if normalized == "" {
			return
		}
		if _, exists := seen[normalized]; exists {
			return
		}
		seen[normalized] = struct{}{}
		candidates = append(candidates, IncludePathCandidate{Path: normalized, Level: level})
	}

	if ext := strings.ToLower(filepath.Ext(sourcePath)); ext == ".pas" || ext == ".inc" {
		addCandidate(filepath.Join(baseDir, normalizedInclude), 0)
		base := filepath.Base(normalizedInclude)
		ancestor := baseDir
		for level := 1; level <= includeCandidateAncestorLevels; level++ {
			ancestor = filepath.Dir(ancestor)
			addCandidate(filepath.Join(ancestor, "Intf", base), level)
			addCandidate(filepath.Join(ancestor, "Intf", "Required", base), level)
			addCandidate(filepath.Join(ancestor, "Intf", "Public", base), level)
			addCandidate(filepath.Join(ancestor, "Intf", "Private", base), level)
		}
		return candidates
	}

	addCandidate(normalizedInclude, 0)
	addCandidate(filepath.Join(baseDir, normalizedInclude), 0)
	parentDir := filepath.Dir(baseDir)
	addCandidate(filepath.Join(parentDir, "Include", filepath.Base(normalizedInclude)), 0)

	return candidates
}

// progressLineWidth — бюджет длины строки фазы post-processing (спека
// «Агрегатор под-стадий пост-обработки»).
const progressLineWidth = 120

// renderProgressLine строит кадр строки прогресса по снапшоту и возвращает
// ключ фазы (preparing / indexing / post-processing / finalizing). Чистая
// функция (дизайн D1/D4/D9): репортер только печатает строку по тику.
// Только ASCII: не-ASCII в перенаправленном выводе консоли Windows
// превращается в '?'.
func renderProgressLine(frame rune, stats model.ScanStats) (line string, phase string) {
	switch {
	case stats.Phase == model.RunPhaseFinalizing:
		line = fmt.Sprintf("finalizing %c", frame)
		if stats.Stage != "" {
			line += " " + stats.Stage
		}
		return line, "finalizing"
	case stats.Phase == model.RunPhasePostProcessing:
		return renderPostProcessingLine(frame, stats), "post-processing"
	case stats.Stage != "":
		// Подготовительная стадия «preparing: …»: фаза — префикс до «: »,
		// деталь — остаток. Стадия без «: » целиком считается фазой.
		prefix, detail, found := strings.Cut(stats.Stage, ": ")
		if !found {
			return fmt.Sprintf(" %c %s", frame, stats.Stage), stats.Stage
		}
		return fmt.Sprintf("%s %c %s", prefix, frame, detail), prefix
	default:
		// unchanged — файлы, пройденные обходом, но не индексировавшиеся:
		// пропуск по mtime+size плюс совпавший хеш содержимого (дизайн D5).
		return fmt.Sprintf("indexing %c scanned=%d indexed=%d unchanged=%d errors=%d",
			frame, stats.FilesScanned, stats.FilesIndexed,
			stats.PreFilteredFiles+stats.HashUnchangedFiles, stats.Errors), "indexing"
	}
}

// renderPostProcessingLine — агрегатор под-стадий пост-обработки:
// `post-processing <кадр> done k/N | running: a, b: <деталь> | errors=N`.
// При переполнении бюджета список running сокращается с хвостом `+N`, затем
// деталь усекается с «...». Сегмент errors= не опускается никогда: строка
// фазы всегда содержит общее число ошибок прогона (спека).
func renderPostProcessingLine(frame rune, stats model.ScanStats) string {
	header := fmt.Sprintf("post-processing %c done %d/%d", frame, stats.PostDone, stats.PostTotal)
	errorsSeg := fmt.Sprintf(" | errors=%d", stats.Errors)
	if len(stats.PostRunning) == 0 {
		return header + errorsSeg
	}

	// Деталь одна (LSA идут последовательно) и принадлежит последнему
	// активному имени в каноническом порядке.
	items := make([]string, len(stats.PostRunning))
	for i, id := range stats.PostRunning {
		items[i] = string(id)
	}
	if stats.PostDetail != "" {
		items[len(items)-1] += ": " + stats.PostDetail
	}

	assemble := func(n int, withErrors bool) string {
		line := header + " | running: " + strings.Join(items[:n], ", ")
		if hidden := len(items) - n; hidden > 0 {
			line += fmt.Sprintf(" +%d", hidden)
		}
		if withErrors {
			line += errorsSeg
		}
		return line
	}

	for n := len(items); n >= 1; n-- {
		if line := assemble(n, true); len(line) <= progressLineWidth {
			return line
		}
	}
	// Осталось одно имя и всё ещё не влезает — усекается только деталь.
	// Деталь показывается у единственного активного имени (len(items)==1):
	// при нескольких активных сокращение списка раньше скрыло имя владельца.
	line := assemble(1, true)
	if len(items) == 1 && stats.PostDetail != "" {
		// Доступная ширина детали: из строки без детали вычитается суффикс «...».
		available := progressLineWidth - (len(line) - len(stats.PostDetail)) - len("...")
		if available < 0 {
			available = 0
		}
		items[0] = string(stats.PostRunning[0]) + ": " + stats.PostDetail[:available] + "..."
		line = assemble(1, true)
	}
	return line
}

// renderClosingFrame — закрывающий кадр фазы перед её фиксацией: строка
// предыдущей фазы по актуальному снапшоту. Между последним тиком и сменой
// фазы счётчики успевают дойти до итоговых значений (scanned=N, k=N), а
// напечатанный кадр их уже не покажет. Для фаз без счётчиков (preparing,
// finalizing) закрывающий кадр не нужен.
func renderClosingFrame(frame rune, stats model.ScanStats, phase string) string {
	switch phase {
	case "indexing":
		closing := stats
		closing.Phase, closing.Stage = model.RunPhaseDefault, ""
		line, _ := renderProgressLine(frame, closing)
		return line
	case "post-processing":
		closing := stats
		closing.Phase = model.RunPhasePostProcessing
		return renderPostProcessingLine(frame, closing)
	}
	return ""
}

func startProgressReporter(snapshot func() model.ScanStats) func() {
	done := make(chan struct{})
	var closeOnce sync.Once
	var wg sync.WaitGroup
	frames := []rune{'|', '/', '-', '\\'}
	wg.Add(1)

	go func() {
		defer wg.Done()
		ticker := time.NewTicker(progressInterval)
		defer ticker.Stop()
		frameIndex := 0
		lastLen := 0 // длина предыдущего кадра: новый дополняется пробелами,
		// чтобы затирать более длинный предыдущий кадр (артефакты \r)
		currentPhase := ""
		printed := false // был ли напечатан хотя бы один кадр: перевод строки
		// перед ПЕРВОЙ фазой не печатается — строка прогресса ещё пуста (cmd
		// мог оставить курсор в начале затёртой prep-строки схемы), лишний \n
		// создал бы пустую строку/зафиксировал бы её с несрезанным хвостом.

		for {
			select {
			case <-done:
				// Затирание строки гарантированно выполнено до первой строки
				// итогового отчёта: stop() ждёт завершения горутины (дизайн D8).
				clear := lastLen
				if clear < 80 {
					clear = 80
				}
				fmt.Printf("\r%s\r", strings.Repeat(" ", clear))
				return
			case <-ticker.C:
				frame := frames[frameIndex%len(frames)]
				stats := snapshot()
				line, phase := renderProgressLine(frame, stats)
				// Каждая фаза живёт на собственной строке и не удлиняет строку
				// другой фазы (иначе кадр шире консоли переносится и \r-тики
				// множат хвосты): смена фазы фиксирует предыдущую строку —
				// после закрывающего кадра с итоговыми счётчиками.
				if phase != currentPhase && printed {
					if closing := renderClosingFrame(frame, stats, currentPhase); closing != "" {
						if len(closing) < lastLen {
							closing += strings.Repeat(" ", lastLen-len(closing))
						}
						fmt.Printf("\r%s", closing)
					}
					fmt.Print("\n")
					lastLen = 0
				}
				currentPhase = phase
				if len(line) < lastLen {
					line += strings.Repeat(" ", lastLen-len(line))
				}
				lastLen = len(line)
				fmt.Printf("\r%s", line)
				printed = true
				frameIndex++
			}
		}
	}()

	return func() {
		closeOnce.Do(func() {
			close(done)
			wg.Wait()
		})
	}
}
