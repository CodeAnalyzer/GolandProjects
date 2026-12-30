package indexer

import (
	"math"
	"runtime"
	"strings"
	"sync"
	"time"

	"github.com/codebase/internal/model"
)

// memoryProbeInterval — интервал сэмплов памяти прогона (change
// indexer-memory-footprint, design D1): 1 с независимо от интервала строки
// прогресса. Переменная — для тестов (инъекция интервала).
var memoryProbeInterval = time.Second

// memorySample — сэмпл памяти процесса: живая куча (HeapAlloc) и память,
// полученная runtime у ОС (Sys), в целых MiB, с меткой момента.
type memorySample struct {
	heapMB int
	sysMB  int
	at     string
}

// memoryPeaks — итог пробы для финального отчёта.
type memoryPeaks struct {
	indexingEnd    memorySample
	hasIndexingEnd bool
	peak           memorySample
	hasPeak        bool
}

// memoryProbe — фоновый сэмплер памяти прогона на statsCollector. Жизненный
// цикл только явный: start / stop (stop идемпотентен, для незапущенной пробы —
// no-op); автозапуска в конструкторе коллектора нет, поэтому нулевой
// коллектор и тесты без stop не оставляют горутин. Проба не обращается к c.mu:
// Snapshot() читается тикером вне блокировки коллектора, markIndexingEnd
// вызывается пайплайном вне его Lock (RWMutex не реентерабелен).
type memoryProbe struct {
	interval time.Duration
	mu       sync.Mutex
	stopCh   chan struct{}
	doneCh   chan struct{}
	started  bool
	stopped  bool
	peak     memorySample
	peakSet  bool
	// indexingEnd — сэмпл к границе индексация → пост-обработка; indexingSet
	// отличает «сэмпла не было» от нулевых значений.
	indexingEnd memorySample
	indexingSet bool
}

// start запускает горутину сэмплера (идемпотентен); interval ≤ 0 —
// memoryProbeInterval.
func (p *memoryProbe) start(interval time.Duration, snapshot func() model.ScanStats) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.started {
		return
	}
	if interval <= 0 {
		interval = memoryProbeInterval
	}
	p.interval = interval
	p.stopCh = make(chan struct{})
	p.doneCh = make(chan struct{})
	p.started = true
	go p.loop(snapshot)
}

func (p *memoryProbe) loop(snapshot func() model.ScanStats) {
	defer close(p.doneCh)
	ticker := time.NewTicker(p.interval)
	defer ticker.Stop()
	for {
		select {
		case <-p.stopCh:
			return
		case <-ticker.C:
			stats := snapshot()
			p.record(readMemorySample(memoryProbeLabel(stats)))
		}
	}
}

// record обновляет общий пик: куча и Sys — независимо (максимумы могут
// приходиться на разные моменты), метка — момента максимума кучи.
func (p *memoryProbe) record(sample memorySample) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.recordLocked(sample)
}

// markIndexingEnd фиксирует пик к концу фазы индексации одним внеплановым
// сэмплом (метка границы — «indexing») и учитывает его в общем пике.
// Вызывается пайплайном после SetPhase(PostProcessing), вне Lock коллектора;
// для незапущенной или остановленной пробы — no-op.
func (p *memoryProbe) markIndexingEnd() {
	p.mu.Lock()
	active := p.started && !p.stopped
	p.mu.Unlock()
	if !active {
		return
	}
	sample := readMemorySample("indexing")
	p.mu.Lock()
	defer p.mu.Unlock()
	p.indexingEnd = sample
	p.indexingSet = true
	p.recordLocked(sample)
}

func (p *memoryProbe) recordLocked(sample memorySample) {
	if !p.peakSet || sample.heapMB > p.peak.heapMB {
		p.peak.heapMB = sample.heapMB
		p.peak.at = sample.at
	}
	if sample.sysMB > p.peak.sysMB {
		p.peak.sysMB = sample.sysMB
	}
	p.peakSet = true
}

// stop останавливает горутину и ждёт её завершения (идемпотентен; для
// незапущенной пробы — no-op).
func (p *memoryProbe) stop() {
	p.mu.Lock()
	if !p.started || p.stopped {
		p.mu.Unlock()
		return
	}
	p.stopped = true
	close(p.stopCh)
	done := p.doneCh
	p.mu.Unlock()
	// Ждём вне блокировки: горутина может находиться в record() и ждать mu.
	<-done
}

// peaks возвращает сэмпл границы индексации (если markIndexingEnd был) и
// общий пик (если взят хотя бы один сэмпл).
func (p *memoryProbe) peaks() memoryPeaks {
	p.mu.Lock()
	defer p.mu.Unlock()
	return memoryPeaks{
		indexingEnd:    p.indexingEnd,
		hasIndexingEnd: p.indexingSet,
		peak:           p.peak,
		hasPeak:        p.peakSet,
	}
}

// readMemorySample — один ReadMemStats (stop-the-world) с конвертацией в
// целые MiB через существующий bytesToMB (lsa_retrain_worker.go) и math.Round.
func readMemorySample(label string) memorySample {
	var ms runtime.MemStats
	runtime.ReadMemStats(&ms)
	return memorySample{
		heapMB: int(math.Round(bytesToMB(ms.HeapAlloc))),
		sysMB:  int(math.Round(bytesToMB(ms.Sys))),
		at:     label,
	}
}

// memoryProbeLabel — метка момента сэмпла: фаза по правилу строки прогресса
// (renderProgressLine: Phase; при пустом Phase — префикс Stage до «: », при
// пустом Stage — indexing), затем через «/» активные под-стадии пост-обработки
// в каноническом порядке через запятую (они идут параллельно); при пустом
// PostRunning — только фаза.
func memoryProbeLabel(stats model.ScanStats) string {
	var phase string
	switch {
	case stats.Phase == model.RunPhaseFinalizing:
		phase = "finalizing"
	case stats.Phase == model.RunPhasePostProcessing:
		phase = "post-processing"
	case stats.Stage != "":
		prefix, _, found := strings.Cut(stats.Stage, ": ")
		if !found {
			prefix = stats.Stage
		}
		phase = prefix
	default:
		phase = "indexing"
	}
	if len(stats.PostRunning) == 0 {
		return phase
	}
	items := make([]string, len(stats.PostRunning))
	for i, id := range stats.PostRunning {
		items[i] = string(id)
	}
	return phase + "/" + strings.Join(items, ", ")
}

// StartMemoryProbe запускает сэмплер памяти прогона (идемпотентен) —
// пайплайн вызывает сразу после создания коллектора; остановка —
// StopMemoryProbe через defer. Нулевой коллектор готов к вызову.
func (c *statsCollector) StartMemoryProbe() {
	c.probe.start(0, c.Snapshot)
}

// StartMemoryProbeInterval — то же с явным интервалом (тесты).
func (c *statsCollector) StartMemoryProbeInterval(interval time.Duration) {
	c.probe.start(interval, c.Snapshot)
}

// StopMemoryProbe останавливает сэмплер и ждёт горутину (идемпотентен; для
// незапущенной пробы — no-op).
func (c *statsCollector) StopMemoryProbe() {
	c.probe.stop()
}

// MarkIndexingEnd фиксирует пик к концу фазы индексации; вызывается пайплайном
// сразу после SetPhase(PostProcessing), вне блокировки коллектора.
func (c *statsCollector) MarkIndexingEnd() {
	c.probe.markIndexingEnd()
}

// MemoryPeaks возвращает итог пробы для финального отчёта.
func (c *statsCollector) MemoryPeaks() memoryPeaks {
	return c.probe.peaks()
}
