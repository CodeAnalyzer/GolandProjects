package indexer

import (
	"bufio"
	"encoding/json"
	"fmt"
	"os"
	"sort"
	"sync"
	"time"

	"github.com/codebase/internal/fswalk"
	"github.com/codebase/internal/model"
	"github.com/codebase/internal/store"
)

// ProfileRecord — пофайловая запись профилировщика (транзакция файла).
// CPUMs — остаток parse_ms минус сумма бакетов: CPU-парсинг и Go-код между
// обращениями к БД; время Rollback не меряется и попадает в остаток.
type ProfileRecord struct {
	Path      string  `json:"path"`
	Language  string  `json:"language"`
	SizeBytes int64   `json:"size_bytes"`
	ParseMs   float64 `json:"parse_ms"`
	CopyMs    float64 `json:"copy_ms"`
	QueryMs   float64 `json:"query_ms"`
	ExecMs    float64 `json:"exec_ms"`
	CommitMs  float64 `json:"commit_ms"`
	CPUMs     float64 `json:"cpu_ms"`
	Failed    bool    `json:"failed"`
	Entities  int64   `json:"entities"`
}

// Индексы метрик сводки (значения в мс).
const (
	profParse = iota
	profCopy
	profQuery
	profExec
	profCommit
	profCPU
	profMetricCount
)

var profMetricNames = [profMetricCount]string{"parse", "copy", "query", "exec", "commit", "cpu"}

// ProfileSummary — снимок сводки прогона: агрегаты min/median/max/total по
// метрикам, число записей/неуспехов, поязыковая разбивка и top-N по parse_ms.
type ProfileSummary struct {
	Count   int
	Failed  int
	ByLang  map[string]int
	Metrics [profMetricCount]MetricAgg
	Top     []ProfileRecord
}

// MetricAgg — агрегат одной метрики (мс).
type MetricAgg struct {
	Min    float64
	Median float64
	Max    float64
	Total  float64
}

// MetricName — имя метрики по индексу (для печати сводки в cmd).
func MetricName(i int) string {
	if i < 0 || i >= profMetricCount {
		return "?"
	}
	return profMetricNames[i]
}

// MetricCount — число метрик сводки (для итерации в cmd).
func MetricCount() int {
	return profMetricCount
}

// TopProfileLimit — размер топа тяжёлых файлов в сводке.
const TopProfileLimit = 20

const profileFlushEvery = 512

// ndjsonWriter — инкрементальный NDJSON-дамп: буферизованная запись под
// мьютексом коллектора, периодический flush, финальный flush в Close.
type ndjsonWriter struct {
	f   *os.File
	buf *bufio.Writer
	enc *json.Encoder
	n   int // записано записей (для периодического flush)
}

func newNDJSONWriter(path string) (*ndjsonWriter, error) {
	f, err := os.Create(path)
	if err != nil {
		return nil, fmt.Errorf("create profile dump %s: %w", path, err)
	}
	buf := bufio.NewWriter(f)
	return &ndjsonWriter{f: f, buf: buf, enc: json.NewEncoder(buf)}, nil
}

func (w *ndjsonWriter) write(rec ProfileRecord) error {
	if err := w.enc.Encode(rec); err != nil {
		return err
	}
	w.n++
	if w.n%profileFlushEvery == 0 {
		return w.buf.Flush()
	}
	return nil
}

func (w *ndjsonWriter) close() error {
	if err := w.buf.Flush(); err != nil {
		_ = w.f.Close()
		return err
	}
	return w.f.Close()
}

// fileProfileCollector — накапливает пофайловые записи профилировщика.
// Числовые метрики хранятся компактными срезами (min/median/max + total),
// пути — только в top-N тяжёлых файлах: память O(метрики×файлы), полный
// дамп пишется инкрементально в NDJSON. Первая ошибка записи отключает
// дамп (ошибка хранится для предупреждения в cmd), сбор метрик продолжается.
type fileProfileCollector struct {
	mu      sync.Mutex
	metrics [profMetricCount][]float64
	top     []ProfileRecord
	count   int
	failed  int
	byLang  map[string]int
	w       *ndjsonWriter
	werr    error
}

// newFileProfileCollector создаёт коллектор; outPath != "" включает NDJSON-дамп.
// Ошибка открытия файла дампа не фатальна: запоминается в коллекторе
// (возвращается ProfileWriteErr), сводка продолжает собираться.
func newFileProfileCollector(outPath string) *fileProfileCollector {
	c := &fileProfileCollector{byLang: make(map[string]int)}
	if outPath == "" {
		return c
	}
	w, err := newNDJSONWriter(outPath)
	if err != nil {
		c.werr = err
		return c
	}
	c.w = w
	return c
}

// addRecord строит запись из TxProfile завершённой транзакции файла и
// localStats (сущности) и кладёт её в коллектор. Вызывается для каждого
// файла, прошедшего файловую транзакцию, включая неуспешные (Failed).
func (c *fileProfileCollector) addRecord(file fswalk.FileInfo, prof *store.TxProfile, stats *model.ScanStats) {
	bucketsNs := prof.CopyNs + prof.QueryNs + prof.ExecNs + prof.CommitNs
	rec := ProfileRecord{
		Path:      file.Path,
		Language:  file.Language,
		SizeBytes: file.Size,
		ParseMs:   nsToMs(prof.ParseNs),
		CopyMs:    nsToMs(prof.CopyNs),
		QueryMs:   nsToMs(prof.QueryNs),
		ExecMs:    nsToMs(prof.ExecNs),
		CommitMs:  nsToMs(prof.CommitNs),
		CPUMs:     nsToMs(prof.ParseNs - bucketsNs),
		Failed:    prof.Failed,
		Entities:  scanStatsEntityCount(stats),
	}

	c.mu.Lock()
	defer c.mu.Unlock()
	if c.w != nil && c.werr == nil {
		if err := c.w.write(rec); err != nil {
			c.werr = fmt.Errorf("write profile dump: %w", err)
			_ = c.w.close()
			c.w = nil
		}
	}
	c.metrics[profParse] = append(c.metrics[profParse], rec.ParseMs)
	c.metrics[profCopy] = append(c.metrics[profCopy], rec.CopyMs)
	c.metrics[profQuery] = append(c.metrics[profQuery], rec.QueryMs)
	c.metrics[profExec] = append(c.metrics[profExec], rec.ExecMs)
	c.metrics[profCommit] = append(c.metrics[profCommit], rec.CommitMs)
	c.metrics[profCPU] = append(c.metrics[profCPU], rec.CPUMs)
	c.count++
	if rec.Failed {
		c.failed++
	}
	c.byLang[rec.Language]++
	c.pushTop(rec)
}

// pushTop поддерживает top-N записей по parse_ms (вызывается под мьютексом).
func (c *fileProfileCollector) pushTop(rec ProfileRecord) {
	if len(c.top) < TopProfileLimit {
		c.top = append(c.top, rec)
		return
	}
	// Заменяем минимум топа, если новая запись тяжелее.
	minIdx := 0
	for i := 1; i < len(c.top); i++ {
		if c.top[i].ParseMs < c.top[minIdx].ParseMs {
			minIdx = i
		}
	}
	if rec.ParseMs > c.top[minIdx].ParseMs {
		c.top[minIdx] = rec
	}
}

// Close финализирует дамп (flush + close файла). Вызывается по завершении
// пайплайна (в т.ч. при отмене — записанное остаётся в файле) и безопасна
// при повторном вызове.
func (c *fileProfileCollector) Close() {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.w == nil {
		return
	}
	w := c.w
	c.w = nil
	if err := w.close(); err != nil && c.werr == nil {
		c.werr = fmt.Errorf("close profile dump: %w", err)
	}
}

// Summary возвращает снимок агрегатов; nil при пустом наборе.
func (c *fileProfileCollector) Summary() *ProfileSummary {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.count == 0 {
		return nil
	}
	s := &ProfileSummary{
		Count:  c.count,
		Failed: c.failed,
		ByLang: make(map[string]int, len(c.byLang)),
		Top:    append([]ProfileRecord(nil), c.top...),
	}
	// Топ отдаётся ранжированным по убыванию parse_ms (в коллекторе — набор
	// из TopProfileLimit записей, порядок замещения не значим).
	sort.Slice(s.Top, func(i, j int) bool { return s.Top[i].ParseMs > s.Top[j].ParseMs })
	for lang, n := range c.byLang {
		s.ByLang[lang] = n
	}
	for i := 0; i < profMetricCount; i++ {
		s.Metrics[i] = metricAgg(c.metrics[i])
	}
	return s
}

// WriteErr возвращает первую ошибку записи дампа (nil при успехе).
func (c *fileProfileCollector) WriteErr() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.werr
}

func metricAgg(values []float64) MetricAgg {
	sorted := append([]float64(nil), values...)
	sort.Float64s(sorted)
	agg := MetricAgg{Min: sorted[0], Max: sorted[len(sorted)-1]}
	for _, v := range sorted {
		agg.Total += v
	}
	agg.Median = medianSorted(sorted)
	return agg
}

func medianSorted(sorted []float64) float64 {
	n := len(sorted)
	if n == 0 {
		return 0
	}
	if n%2 == 1 {
		return sorted[n/2]
	}
	return (sorted[n/2-1] + sorted[n/2]) / 2
}

func nsToMs(ns int64) float64 {
	return float64(ns) / float64(time.Millisecond)
}

// ProfileSummary возвращает снимок сводки профилировщика прогона
// (nil — профилирование выключено или записей нет). Вызывается cmd после
// завершения пайплайна; при отмене прогона cmd сводку не печатает.
func (idx *Indexer) ProfileSummary() *ProfileSummary {
	if idx.profile == nil {
		return nil
	}
	return idx.profile.Summary()
}

// ProfileWriteErr возвращает ошибку записи NDJSON-дампа (nil при успехе
// или выключенном дампе) — для предупреждения на stderr в cmd.
func (idx *Indexer) ProfileWriteErr() error {
	if idx.profile == nil {
		return nil
	}
	return idx.profile.WriteErr()
}

// closeProfile финализирует дамп профилировщика (flush + close). Вызывается
// пайплайнами в defer: работает и при отмене (частичный дамп остаётся в
// файле), не зависит от контекста. Идемпотентна, nil-профиль игнорирует.
func (idx *Indexer) closeProfile() {
	if idx.profile != nil {
		idx.profile.Close()
	}
}

// scanStatsEntityCount суммирует счётчики вставленных сущностей localStats
// (поле entities записи профиля). Файловые счётчики и книжки
// (FilesIndexed, Errors, тайминги) в сумму не входят.
func scanStatsEntityCount(stats *model.ScanStats) int64 {
	return int64(stats.Procedures) +
		int64(stats.Tables) +
		int64(stats.Columns) +
		int64(stats.Units) +
		int64(stats.Classes) +
		int64(stats.Methods) +
		int64(stats.PASFields) +
		int64(stats.JSFunctions) +
		int64(stats.SMFInstruments) +
		int64(stats.Forms) +
		int64(stats.Defines) +
		int64(stats.ReportFields) +
		int64(stats.ReportParams) +
		int64(stats.VBFunctions) +
		int64(stats.QueryFragments) +
		int64(stats.Relations) +
		int64(stats.APIContracts) +
		int64(stats.APIParams) +
		int64(stats.APITables) +
		int64(stats.APITableFields) +
		int64(stats.APITableIndexes) +
		int64(stats.SpecConfigs) +
		int64(stats.SpecCapabilities) +
		int64(stats.SpecRequirements) +
		int64(stats.SpecScenarios) +
		int64(stats.SpecUsecases) +
		int64(stats.SpecChanges)
}
