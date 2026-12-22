package cmd

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/codebase/internal/rti"
	"github.com/codebase/internal/trc"
)

// lineProgress — одна строка прогресса в stderr: кадр каждые interval,
// содержимое — render(). stop затирает строку и ждёт горутину, поэтому
// итоговый отчёт печатается в чистую строку (семантика reviewProgress).
type lineProgress struct {
	interval time.Duration
	render   func(frame string) string
	stopCh   chan struct{}
	done     chan struct{}
	stopOnce sync.Once
}

func startLineProgress(interval time.Duration, render func(frame string) string) *lineProgress {
	p := &lineProgress{
		interval: interval,
		render:   render,
		stopCh:   make(chan struct{}),
		done:     make(chan struct{}),
	}
	go func() {
		defer close(p.done)
		t := time.NewTicker(interval)
		defer t.Stop()
		for i := 0; ; i++ {
			select {
			case <-p.stopCh:
				fmt.Fprintf(os.Stderr, "\r\033[K")
				return
			case <-t.C:
				fmt.Fprintf(os.Stderr, "\r\033[K%s", p.render(spinnerFrames[i%len(spinnerFrames)]))
			}
		}
	}()
	return p
}

// stop идемпотентен: закрывает горутину и дожидается её завершения.
func (p *lineProgress) stop() {
	if p == nil {
		return
	}
	p.stopOnce.Do(func() {
		close(p.stopCh)
		<-p.done
	})
}

// stderrStat — seam для тестов (перенаправленный stderr в тесте — не терминал).
var stderrStat = func() (os.FileInfo, error) { return os.Stderr.Stat() }

func stderrIsTerminal() bool {
	fi, err := stderrStat()
	return err == nil && fi.Mode()&os.ModeCharDevice != 0
}

// parseProgressEnabled — показывать ли однострочный прогресс: только
// интерактивный CLI без --json и при stderr-терминале.
func parseProgressEnabled(outputJSON bool) bool {
	return !outputJSON && stderrIsTerminal()
}

// formatBytes форматирует размер в двоичных единицах с ASCII-суффиксами
// (B/KB/MB/GB/TB) — строка прогресса не зависит от кодировки консоли.
func formatBytes(n int64) string {
	if n < 1024 {
		return fmt.Sprintf("%d B", n)
	}
	units := []string{"KB", "MB", "GB", "TB"}
	v := float64(n)
	idx := -1
	for v >= 1024 && idx < len(units)-1 {
		v /= 1024
		idx++
	}
	if v >= 100 {
		return fmt.Sprintf("%.0f %s", v, units[idx])
	}
	return fmt.Sprintf("%.2f %s", v, units[idx])
}

// thousands форматирует целое с разделителями разрядов (1,234,567).
func thousands(n int64) string {
	neg := n < 0
	if neg {
		n = -n
	}
	s := fmt.Sprintf("%d", n)
	if len(s) <= 3 {
		if neg {
			return "-" + s
		}
		return s
	}
	var b strings.Builder
	if neg {
		b.WriteByte('-')
	}
	pre := len(s) % 3
	if pre > 0 {
		b.WriteString(s[:pre])
		if len(s) > pre {
			b.WriteByte(',')
		}
	}
	for i := pre; i < len(s); i += 3 {
		if i > pre {
			b.WriteByte(',')
		}
		b.WriteString(s[i : i+3])
	}
	return b.String()
}

// pct возвращает процент done от total (0..100), 0 при total <= 0.
func pct(done, total int64) int {
	if total <= 0 || done <= 0 {
		return 0
	}
	if done >= total {
		return 100
	}
	return int(done * 100 / total)
}

func trcParseLine(frame, fileName string, s trc.LoadProgress) string {
	name := filepath.Base(fileName)
	switch s.Phase {
	case "hash", "read":
		return fmt.Sprintf("trc parse %s %s | %s %s / %s (%d%%)", frame, name, s.Phase,
			formatBytes(s.BytesRead), formatBytes(s.FileSize), pct(s.BytesRead, s.FileSize))
	case "prepare":
		return fmt.Sprintf("trc parse %s %s | prepare", frame, name)
	case "analyze":
		return fmt.Sprintf("trc parse %s %s | analyze", frame, name)
	default: // "load"
		if est := s.EstimatedTotal(); est > 0 {
			return fmt.Sprintf("trc parse %s %s | load batch %d events=%s / ~%s (%d%%)", frame, name,
				s.BatchesWritten, thousands(int64(s.EventsWritten)), thousands(int64(est)),
				pct(int64(s.EventsWritten), int64(est)))
		}
		return fmt.Sprintf("trc parse %s %s | load batch %d events=%s", frame, name,
			s.BatchesWritten, thousands(int64(s.EventsWritten)))
	}
}

func rtiParseLine(frame, fileName string, s rti.LoadProgress) string {
	name := filepath.Base(fileName)
	switch s.Phase {
	case "hash", "read":
		return fmt.Sprintf("rti parse %s %s | %s %s / %s (%d%%)", frame, name, s.Phase,
			formatBytes(s.BytesRead), formatBytes(s.FileSize), pct(s.BytesRead, s.FileSize))
	case "decode":
		return fmt.Sprintf("rti parse %s %s | decode", frame, name)
	case "save":
		return fmt.Sprintf("rti parse %s %s | save %s (stage %d/%d)", frame, name,
			s.SaveStage, s.SaveStageIndex, s.SaveStageTotal)
	case "analyze":
		return fmt.Sprintf("rti parse %s %s | analyze", frame, name)
	default: // "parse"
		return fmt.Sprintf("rti parse %s %s | parse lines=%s (%d%%)", frame, name,
			thousands(int64(s.Lines)), pct(int64(s.BytesRead), int64(s.ContentSize)))
	}
}

func trcDeleteLine(frame string, s trc.LoadProgress) string {
	total := s.SessionTotal
	if total < 1 {
		total = 1
	}
	return fmt.Sprintf("trc delete %s | session %d (%d/%d) | delete",
		frame, s.SessionID, s.SessionIndex, total)
}

func rtiDeleteLine(frame string, s rti.LoadProgress) string {
	total := s.SessionTotal
	if total < 1 {
		total = 1
	}
	return fmt.Sprintf("rti delete %s | session %d (%d/%d) | delete",
		frame, s.SessionID, s.SessionIndex, total)
}
