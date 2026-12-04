package cmd

import (
	"fmt"
	"os"
	"sort"
	"strings"

	"github.com/codebase/internal/config"
	"github.com/codebase/internal/indexer"
)

// profileOut — разовый флаг --profile-out у init/update: перекрывает
// per_file_profile_out из конфига до создания индексера.
var profileOut string

// overrideProfileOut применяет флаг --profile-out к конфигу до indexer.New.
// Возвращает false, если профилирование выключено: флаг игнорируется,
// cmd печатает предупреждение на stderr (файл не создаётся).
func overrideProfileOut(cfg *config.Config, flagOut string) bool {
	if flagOut == "" {
		return cfg.Logging.PerFileProfileEnabled
	}
	if !cfg.Logging.PerFileProfileEnabled {
		return false
	}
	cfg.Logging.PerFileProfileOut = flagOut
	return true
}

// printProfileSummary печатает сводку пофайлового профилировщика сразу после
// таймингов фаз (stdout) и предупреждение об ошибке записи дампа (stderr).
// При выключенном профилировании, пустом наборе записей — не печатается.
func printProfileSummary(idx *indexer.Indexer) {
	if err := idx.ProfileWriteErr(); err != nil {
		fmt.Fprintf(os.Stderr, "\nWarning: per-file profile dump write failed: %v\n", err)
	}
	summary := idx.ProfileSummary()
	if summary == nil {
		return
	}
	fmt.Print(formatProfileSummary(summary))
}

// formatProfileSummary — текст сводки: min/median/max по бакетам и остатку,
// поязыковая разбивка числа файлов, top-N тяжёлых файлов по parse_ms.
func formatProfileSummary(s *indexer.ProfileSummary) string {
	var b strings.Builder
	fmt.Fprintf(&b, "\nPer-file profile (%d files, %d failed):\n", s.Count, s.Failed)
	for i := 0; i < indexer.MetricCount(); i++ {
		m := s.Metrics[i]
		fmt.Fprintf(&b, "  %-8s min/median/max: %8.2f / %8.2f / %8.2f ms (Σ %10.1f)\n",
			indexer.MetricName(i), m.Min, m.Median, m.Max, m.Total)
	}
	if len(s.ByLang) > 0 {
		langs := make([]string, 0, len(s.ByLang))
		for lang := range s.ByLang {
			langs = append(langs, lang)
		}
		sort.Strings(langs)
		parts := make([]string, 0, len(langs))
		for _, lang := range langs {
			parts = append(parts, fmt.Sprintf("%s=%d", lang, s.ByLang[lang]))
		}
		fmt.Fprintf(&b, "  files by language: %s\n", strings.Join(parts, ", "))
	}
	if len(s.Top) > 0 {
		fmt.Fprintf(&b, "  top %d by parse_ms:\n", len(s.Top))
		for _, rec := range s.Top {
			fmt.Fprintf(&b, "    %8.2f ms (copy %7.2f | query %7.2f | exec %7.2f | commit %6.2f | cpu %8.2f) %s\n",
				rec.ParseMs, rec.CopyMs, rec.QueryMs, rec.ExecMs, rec.CommitMs, rec.CPUMs, rec.Path)
		}
	}
	fmt.Fprintf(&b, "  legend: cpu = parse − Σ(copy+query+exec+commit); rollback time counts into cpu; entities = inserted rows\n")
	return b.String()
}
