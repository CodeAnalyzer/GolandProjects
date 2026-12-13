package indexer

import (
	"fmt"
	"io"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/codebase/internal/model"
)

// captureStdout подменяет os.Stdout на пайп и возвращает функцию чтения
// накопленного вывода (репортер пишет через fmt.Printf → os.Stdout).
func captureStdout(t *testing.T) func() string {
	t.Helper()
	r, w, err := os.Pipe()
	if err != nil {
		t.Fatalf("pipe: %v", err)
	}
	old := os.Stdout
	os.Stdout = w

	var buf strings.Builder
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		_, _ = io.Copy(&buf, r)
	}()

	return func() string {
		os.Stdout = old
		_ = w.Close()
		// Читающий конец закрывается после копирования: закрытие r раньше
		// сбрасывает ещё не прочитанные данные пайпа.
		wg.Wait()
		_ = r.Close()
		return buf.String()
	}
}

// TestRenderProgressLine — табличный тест чистой функции рендера кадра по
// сценариям спек «Строка прогресса с именованными стадиями» и «Агрегатор
// под-стадий пост-обработки» (change progress-phase-sectioning, дизайн D4/D9).
func TestRenderProgressLine(t *testing.T) {
	sevenParallel := []model.SubstageID{
		"pas-references", "sql-calls", "callback-events", "retcodes",
		"sql-fragments", "spec-mentions", "spec-deps",
	}
	// Все семь резолверов активны; старт — в обратном порядке.
	seven := newStatsCollector(true)
	for i := len(sevenParallel) - 1; i >= 0; i-- {
		seven.Substage(sevenParallel[i])
	}
	sevenStats := seven.Snapshot()
	sevenStats.Phase = model.RunPhasePostProcessing

	cases := []struct {
		name  string
		frame rune
		stats model.ScanStats
		line  string
		phase string
	}{
		{
			name:  "prep stage unchanged",
			frame: '/',
			stats: model.ScanStats{Stage: "preparing: git detection 1/2"},
			line:  "preparing / git detection 1/2",
			phase: "preparing",
		},
		{
			name:  "init indexing line with unchanged=0",
			frame: '|',
			line:  "indexing | scanned=0 indexed=0 unchanged=0 errors=0",
			phase: "indexing",
		},
		{
			name:  "no-op update: all files unchanged by pre-filter",
			frame: '\\',
			stats: model.ScanStats{FilesScanned: 206559, PreFilteredFiles: 206559},
			line:  "indexing \\ scanned=206559 indexed=0 unchanged=206559 errors=0",
			phase: "indexing",
		},
		{
			name:  "unchanged = pre-filter + hash match",
			frame: '|',
			stats: model.ScanStats{FilesScanned: 15, FilesIndexed: 3, PreFilteredFiles: 10, HashUnchangedFiles: 2, Errors: 1},
			line:  "indexing | scanned=15 indexed=3 unchanged=12 errors=1",
			phase: "indexing",
		},
		{
			name:  "post-processing without active substages omits running",
			frame: '-',
			stats: model.ScanStats{Phase: model.RunPhasePostProcessing, PostDone: 3, PostTotal: 15},
			line:  "post-processing - done 3/15 | errors=0",
			phase: "post-processing",
		},
		{
			name:  "seven parallel substages fit budget with +N",
			frame: '/',
			stats: sevenStats,
			line:  "post-processing / done 0/15 | running: pas-references, sql-calls, callback-events, retcodes, sql-fragments +2 | errors=0",
			phase: "post-processing",
		},
		{
			name:  "LSA substage with step detail",
			frame: '-',
			stats: model.ScanStats{Phase: model.RunPhasePostProcessing, PostDone: 12, PostTotal: 15, PostRunning: []model.SubstageID{substageSpecLSA}, PostDetail: "svd (may take 1-2 min)"},
			line:  "post-processing - done 12/15 | running: spec-lsa: svd (may take 1-2 min) | errors=0",
			phase: "post-processing",
		},
		{
			name:  "finalizing with detail",
			frame: '|',
			stats: model.ScanStats{Phase: model.RunPhaseFinalizing, Stage: "analyze"},
			line:  "finalizing | analyze",
			phase: "finalizing",
		},
		{
			name:  "finalizing without detail",
			frame: '/',
			stats: model.ScanStats{Phase: model.RunPhaseFinalizing},
			line:  "finalizing /",
			phase: "finalizing",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			line, phase := renderProgressLine(tc.frame, tc.stats)
			if line != tc.line {
				t.Errorf("line = %q, want %q", line, tc.line)
			}
			if phase != tc.phase {
				t.Errorf("phase = %q, want %q", phase, tc.phase)
			}
			if len(line) > progressLineWidth && tc.phase == "post-processing" {
				t.Errorf("line length %d exceeds budget %d", len(line), progressLineWidth)
			}
			for _, r := range line {
				if r > 127 {
					t.Errorf("line contains non-ASCII symbol %q: %q", r, line)
					break
				}
			}
			if strings.Contains(line, "post-processed=") {
				t.Errorf("line contains removed field post-processed=: %q", line)
			}
		})
	}
}

// TestRenderPostProcessingLineBudget — переполнение бюджета 120 символов:
// список running сокращается с хвостом +N (хотя бы одно имя остаётся), затем
// деталь усекается с «...». Сегмент errors= сохраняется всегда, в том числе
// с нулевыми ошибками (спека: строка фазы SHALL содержать errors=).
func TestRenderPostProcessingLineBudget(t *testing.T) {
	longDetail := strings.Repeat("x", 200)

	zeroErrors := model.ScanStats{Phase: model.RunPhasePostProcessing, PostDone: 13, PostTotal: 15, PostRunning: []model.SubstageID{substageDescLSA}, PostDetail: longDetail}
	line, _ := renderProgressLine('|', zeroErrors)
	if len(line) > progressLineWidth {
		t.Errorf("line length %d exceeds budget %d", len(line), progressLineWidth)
	}
	if !strings.HasSuffix(line, "... | errors=0") {
		t.Errorf("zero errors segment must be kept with truncated detail: %q", line)
	}
	if !strings.HasPrefix(line, "post-processing | done 13/15 | running: desc-lsa: ") {
		t.Errorf("unexpected truncated line: %q", line)
	}

	nonZeroErrors := zeroErrors
	nonZeroErrors.Errors = 3
	line, _ = renderProgressLine('|', nonZeroErrors)
	if len(line) > progressLineWidth {
		t.Errorf("line length %d exceeds budget %d", len(line), progressLineWidth)
	}
	if !strings.HasSuffix(line, "... | errors=3") {
		t.Errorf("non-zero errors must be kept with truncated detail: %q", line)
	}

	// Кадр с реальным SVD desc-lsa на корпусе FA — деталь усекается
	// минимально (суффикс «...»), errors= сохраняется.
	svd := model.ScanStats{Phase: model.RunPhasePostProcessing, PostDone: 13, PostTotal: 15, PostRunning: []model.SubstageID{substageDescLSA},
		PostDetail: fmt.Sprintf("svd (%d docs x %d terms, k=%d; first run may take a long time)", 206559, 123456, 200)}
	line, _ = renderProgressLine('/', svd)
	if len(line) > progressLineWidth {
		t.Errorf("SVD frame length %d exceeds budget %d", len(line), progressLineWidth)
	}
	if want := "post-processing / done 13/15 | running: desc-lsa: "; !strings.HasPrefix(line, want) {
		t.Errorf("SVD frame = %q, want prefix %q", line, want)
	}
	if !strings.Contains(line, "svd (206559 docs x 123456 terms, k=200;") {
		t.Errorf("unexpected SVD frame: %q", line)
	}
	if !strings.HasSuffix(line, "... | errors=0") || len(line) != progressLineWidth {
		t.Errorf("SVD frame must fill the budget exactly with truncated detail and errors=: %q", line)
	}

	// Деталь, заполняющая строку ровно до бюджета, не усекается.
	prefix := "post-processing / done 13/15 | running: desc-lsa: "
	exact := model.ScanStats{Phase: model.RunPhasePostProcessing, PostDone: 13, PostTotal: 15, PostRunning: []model.SubstageID{substageDescLSA},
		PostDetail: strings.Repeat("y", progressLineWidth-len(prefix)-len(" | errors=0"))}
	line, _ = renderProgressLine('/', exact)
	if want := prefix + exact.PostDetail + " | errors=0"; line != want {
		t.Errorf("exact-budget frame = %q, want %q", line, want)
	}

	// Несколько активных имён и деталь у последнего: сокращение списка
	// скрывает имя владельца детали вместе с деталью.
	all := newStatsCollector(true)
	for _, def := range postSubstages {
		if def.id == substageSpecLSA || def.id == substageDescLSA {
			continue
		}
		all.Substage(def.id)
	}
	all.Substage(substageDescLSA)
	all.SubstageDetail(substageDescLSA, "load corpus")
	many := all.Snapshot()
	many.Phase = model.RunPhasePostProcessing
	line, _ = renderProgressLine('|', many)
	if len(line) > progressLineWidth {
		t.Errorf("line length %d exceeds budget %d", len(line), progressLineWidth)
	}
	if !strings.Contains(line, " +") || strings.Contains(line, "load corpus") {
		t.Errorf("hidden detail owner must be reported by count only: %q", line)
	}
	if !strings.HasSuffix(line, " | errors=0") {
		t.Errorf("errors segment must be kept: %q", line)
	}
}

// lastProgressFrame возвращает последний напечатанный кадр строки фазы
// (кадры разделены \r, фаза живёт на одной строке).
func lastProgressFrame(out, phase string) string {
	for _, line := range strings.Split(out, "\n") {
		if strings.HasPrefix(strings.TrimLeft(line, "\r"), phase+" ") {
			frames := strings.Split(line, "\r")
			return frames[len(frames)-1]
		}
	}
	return ""
}

// TestRenderClosingFrame — закрывающий кадр предыдущей фазы строится по
// актуальному снапшоту: счётчики indexing и k/N агрегатора итоговые;
// для preparing и finalizing закрывающий кадр не нужен.
func TestRenderClosingFrame(t *testing.T) {
	final := model.ScanStats{
		Phase: model.RunPhaseFinalizing, Stage: "analyze",
		FilesScanned: 206559, FilesIndexed: 3, PreFilteredFiles: 206500, HashUnchangedFiles: 56, Errors: 1,
		PostDone: 15, PostTotal: 15,
	}
	if got := renderClosingFrame('|', final, "indexing"); got != "indexing | scanned=206559 indexed=3 unchanged=206556 errors=1" {
		t.Errorf("indexing closing frame = %q", got)
	}
	if got := renderClosingFrame('/', final, "post-processing"); got != "post-processing / done 15/15 | errors=1" {
		t.Errorf("post-processing closing frame = %q", got)
	}
	for _, phase := range []string{"preparing", "finalizing"} {
		if got := renderClosingFrame('|', final, phase); got != "" {
			t.Errorf("closing frame for %q = %q, want empty", phase, got)
		}
	}
}

// TestProgressReporterStageRendering — рендер подготовительных стадий
// (change update-startup-visibility): все prep-стадии имеют общий префикс
// «preparing» и живут на ОДНОЙ строке прогресса — смена детали (счётчик
// детекции, registry, safety-net, load state) перезаписывает её на месте;
// перевод строки — только при переходе к строке `indexing`.
func TestProgressReporterStageRendering(t *testing.T) {
	SetProgressInterval(20)
	defer SetProgressInterval(250)

	read := captureStdout(t)
	collector := &statsCollector{}
	setStage := func(stage string) {
		collector.Add(func(stats *model.ScanStats) { stats.Stage = stage })
	}
	setStage("preparing: git detection 1/2")
	stop := startProgressReporter(collector.Snapshot)

	// Счётчик детекции растёт в деталях одной prep-строки.
	time.Sleep(80 * time.Millisecond)
	setStage("preparing: git detection 2/2")
	time.Sleep(80 * time.Millisecond)
	// Пост-детекционная работа — деталь той же строки, без счётчика.
	setStage("preparing: source registry upsert")
	time.Sleep(80 * time.Millisecond)
	setStage("preparing: safety-net duplicates")
	time.Sleep(80 * time.Millisecond)
	setStage("preparing: load state files")
	time.Sleep(80 * time.Millisecond)
	// Переход к строке indexing — фиксация prep-строки и новая строка.
	setStage("")
	collector.Add(func(stats *model.ScanStats) { stats.FilesScanned = 7 })
	time.Sleep(80 * time.Millisecond)

	stop()
	out := read()

	for _, want := range []string{"preparing", "git detection", "1/2", "2/2", "source registry", "upsert", "safety-net", "duplicates", "load state", "files", "indexing", "scanned=7", "indexed=0", "unchanged=0", "errors=0"} {
		if !strings.Contains(out, want) {
			t.Errorf("reporter output missing %q:\n%q", want, out)
		}
	}
	if strings.Contains(out, "post-processed=") {
		t.Errorf("reporter output contains removed field post-processed=:\n%q", out)
	}
	// Prep-фазы — одна строка: единственный перевод строки фиксирует её
	// при переходе к строке indexing (финальное затирание при stop
	// переводов строки не печатает).
	if got := strings.Count(out, "\n"); got != 1 {
		t.Errorf("phase-fixing newlines = %d, want exactly 1 (prep-строка → indexing):\n%q", got, out)
	}
	// Стадия без «: » отрисовалась бы пустым префиксом («\r | деталь») —
	// все стадии обязательны в форме «фаза: деталь».
	if strings.Contains(out, "\r | ") {
		t.Errorf("stage rendered with empty phase prefix:\n%q", out)
	}
}

// TestProgressReporterPhaseFixing — последовательность фаз preparing →
// indexing → post-processing (desc-lsa без переобучения) → finalizing:
// по одному переводу строки на фазу, без повторной строки indexing; после
// stop() остаётся только затирание, и текст, напечатанный после stop(),
// остаётся целым (дизайн D8).
func TestProgressReporterPhaseFixing(t *testing.T) {
	SetProgressInterval(20)
	defer SetProgressInterval(250)

	read := captureStdout(t)
	collector := newStatsCollector(true)
	setStage := func(stage string) {
		collector.Add(func(stats *model.ScanStats) { stats.Stage = stage })
	}
	setStage("preparing: load state files")
	stop := startProgressReporter(collector.Snapshot)

	time.Sleep(80 * time.Millisecond)
	setStage("")
	collector.Add(func(stats *model.ScanStats) { stats.FilesScanned = 206559; stats.PreFilteredFiles = 206559 })
	time.Sleep(80 * time.Millisecond)

	collector.SetPhase(model.RunPhasePostProcessing)
	// Ранее немой этап FTS-backfill виден именем в списке активных.
	endFts := collector.Substage("fts-backfill")
	time.Sleep(80 * time.Millisecond)
	endFts()
	endDesc := collector.Substage(substageDescLSA)
	collector.SubstageDetail(substageDescLSA, "skipped: corpus unchanged")
	time.Sleep(80 * time.Millisecond)
	collector.SubstageNote(substageDescLSA, "skipped: corpus unchanged")
	endDesc()
	// Смена фазы сразу после закрытия под-стадии — до следующего тика:
	// итоговый k=1 виден только в закрывающем кадре.

	collector.SetPhase(model.RunPhaseFinalizing)
	setStage("analyze")
	time.Sleep(80 * time.Millisecond)

	stop()
	fmt.Print("REPORT LINE\n")
	out := read()
	body, _, _ := strings.Cut(out, "REPORT LINE")

	// Кадр спиннера зависит от момента тика — проверяем содержимое без него.
	for _, want := range []string{"preparing", "load state files", "indexing ", "scanned=206559 indexed=0 unchanged=206559 errors=0", "post-processing", "desc-lsa", "skipped: corpus unchanged", "finalizing ", "analyze"} {
		if !strings.Contains(body, want) {
			t.Errorf("reporter output missing %q:\n%q", want, out)
		}
	}
	if got := strings.Count(body, "\n"); got != 3 {
		t.Errorf("phase-fixing newlines = %d, want exactly 3 (preparing → indexing → post-processing → finalizing):\n%q", got, out)
	}
	// Возврата к строке indexing после пост-обработки нет.
	post := strings.Index(body, "post-processing")
	if post < 0 || strings.LastIndex(body, "indexing") > post {
		t.Errorf("indexing line repeated after post-processing:\n%q", out)
	}
	// Закрывающий кадр post-processing: зафиксированная строка показывает
	// итог k=2 (fts-backfill + desc-lsa) из N без активных под-стадий.
	postLine := lastProgressFrame(body, "post-processing")
	if !strings.Contains(postLine, "done 2/15 | errors=0") || strings.Contains(postLine, "running:") {
		t.Errorf("closing post-processing frame = %q, want done 2/15 without running", postLine)
	}
	// Этап FTS-backfill поименован в строке фазы.
	if !strings.Contains(body, "running: fts-backfill") {
		t.Errorf("fts-backfill substage not named in post-processing line:\n%q", out)
	}
	if indexLine := lastProgressFrame(body, "indexing"); !strings.Contains(indexLine, "scanned=206559 indexed=0 unchanged=206559 errors=0") {
		t.Errorf("closing indexing frame = %q, want final counters", indexLine)
	}
	if strings.Contains(out, "post-processed=") {
		t.Errorf("reporter output contains removed field post-processed=:\n%q", out)
	}
	// После stop(): только затирание, затем неповреждённый текст отчёта.
	if want := "\r" + strings.Repeat(" ", 80) + "\rREPORT LINE\n"; !strings.HasSuffix(out, want) {
		t.Errorf("output after stop() = %q, want suffix %q", out, want)
	}
}
