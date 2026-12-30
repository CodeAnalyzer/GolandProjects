package cmd

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/codebase/internal/config"
	"github.com/codebase/internal/errs"
	"github.com/codebase/internal/indexer"
	"github.com/codebase/internal/model"
	"github.com/codebase/internal/store"
	"github.com/codebase/internal/systemsvc"
	"github.com/spf13/cobra"
)

var (
	rootPath  string
	parallel  int
	noConfirm bool
)

// formatPipelineTimings формирует текст отчёта «Stage timings» по снимку
// статистики прогона (change progress-phase-sectioning): подготовительные
// фазы, walk, пост-обработка с под-стадиями в каноническом порядке,
// финализация, Total и Unaccounted. Подписи Walk+save files, Save, Parse,
// Parallel efficiency, Parse+insert не меняются — отчёт сравним с историей
// прогонов.
func formatPipelineTimings(stats *model.ScanStats) string {
	var b strings.Builder
	b.WriteString("\nStage timings:\n")
	// Подготовительные фазы до walk (change update-startup-visibility):
	// суммарно покрывают окно между стартом прогона и первым кадром
	// счётчиков; печатаются только непустые (init без load state).
	if stats.PrepMiscMs > 0 {
		fmt.Fprintf(&b, "  Prep misc:        %d ms (db connect, schema check/migrations, scan run)\n", stats.PrepMiscMs)
	}
	if stats.DiscoveryMs > 0 {
		fmt.Fprintf(&b, "  Prep discovery:   %d ms (git detection + registry + backfill)\n", stats.DiscoveryMs)
	}
	if stats.PrepPathsMs > 0 {
		fmt.Fprintf(&b, "  Prep rel-path:    %d ms (rel_path backfill; --files: list canonicalize)\n", stats.PrepPathsMs)
	}
	if stats.SafetyNetMs > 0 {
		fmt.Fprintf(&b, "  Prep safety-net:  %d ms\n", stats.SafetyNetMs)
	}
	if stats.StateLoadMs > 0 {
		fmt.Fprintf(&b, "  Prep load state:  %d ms\n", stats.StateLoadMs)
	}
	fmt.Fprintf(&b, "  Walk+save files: %d ms (wall-clock, только фаза walk)\n", stats.WalkSaveMs)
	if stats.SaveMs > 0 || stats.ParseMs > 0 {
		fmt.Fprintf(&b, "  Save (Σ workers):  %d ms\n", stats.SaveMs)
		fmt.Fprintf(&b, "  Parse (Σ workers): %d ms\n", stats.ParseMs)
		// Знаменатель — полное wall-clock время работы воркеров:
		// для init ProcessMs=0 (воркеры в окне WalkSaveMs),
		// для update воркеры продолжают работать в фазе ProcessMs (post-walk).
		// База знаменателя изменилась (WalkSaveMs больше не включает
		// подготовительные фазы — change update-startup-visibility):
		// сравнение с историей прогонов требует пере-замера.
		workerWallMs := stats.WalkSaveMs + stats.ProcessMs
		if workerWallMs > 0 {
			ratio := float64(stats.SaveMs+stats.ParseMs) / float64(workerWallMs)
			fmt.Fprintf(&b, "  Parallel efficiency: %.1fx (Σ / wall-clock)\n", ratio)
		}
	}
	if stats.ProcessMs > 0 {
		fmt.Fprintf(&b, "  Parse+insert:    %d ms (wall-clock, post-walk)\n", stats.ProcessMs)
	}
	fmt.Fprintf(&b, "  Post-processing: %d ms\n", stats.PostProcessMs)
	// Под-стадии печатаются все и в одном порядке — отчёт построчно сравним
	// между прогонами. Семь резолверов идут параллельно, поэтому сумма строк
	// с отступом может превышать Post-processing (wall-clock); в балансе
	// Total/Unaccounted участвует только Post-processing.
	for _, st := range stats.PostSubstageMs {
		note := ""
		if st.Note != "" {
			note = " (" + st.Note + ")"
		}
		fmt.Fprintf(&b, "    %-20s%9d ms%s\n", st.ID+":", st.Ms, note)
	}
	fmt.Fprintf(&b, "  Finalizing:       %d ms (scan run, ANALYZE, VACUUM %d ms)\n", stats.FinalizingMs, stats.VacuumMs)
	fmt.Fprintf(&b, "  Total:            %d ms\n", stats.TotalMs)
	fmt.Fprintf(&b, "  Unaccounted:      %d ms\n", stats.UnaccountedMs)
	b.WriteString(formatMemoryPeakLines(stats))
	return b.String()
}

// formatMemoryPeakLines — строки памяти в конце блока Stage timings (change
// indexer-memory-footprint): пик к концу фазы индексации и общий пик с меткой
// момента (фаза[/активные под-стадии]); нулевые значения — сэмплов не было
// (проба не запускалась: тесты без пайплайна) — печатается n/a, состав
// остального отчёта не меняется.
func formatMemoryPeakLines(stats *model.ScanStats) string {
	var b strings.Builder
	indexing := "n/a"
	if stats.MemIndexingHeapMB > 0 || stats.MemIndexingSysMB > 0 {
		indexing = fmt.Sprintf("heap %d MB, sys %d MB", stats.MemIndexingHeapMB, stats.MemIndexingSysMB)
	}
	fmt.Fprintf(&b, "  Memory (indexing): %s\n", indexing)
	peak := "n/a"
	if stats.MemPeakHeapMB > 0 || stats.MemPeakSysMB > 0 {
		peak = fmt.Sprintf("heap %d MB, sys %d MB", stats.MemPeakHeapMB, stats.MemPeakSysMB)
		if stats.MemPeakAt != "" {
			peak += " (" + stats.MemPeakAt + ")"
		}
	}
	fmt.Fprintf(&b, "  Memory (peak):     %s\n", peak)
	return b.String()
}

func printPipelineTimings(stats *model.ScanStats) {
	fmt.Print(formatPipelineTimings(stats))
}

var initCmd = &cobra.Command{
	Use:   "init [root_path]",
	Short: "Full scan and index building",
	Long: `Performs a full scan of the source code directory (Diasoft 5NT),
parses files (SQL, H, PAS, INC, JS, SMF, DFM) and builds an index in PostgreSQL.

Arguments:
  root_path - project root directory (defaults to config)`,
	Args: cobra.MaximumNArgs(1),
	RunE: func(cmd *cobra.Command, args []string) error {
		ctx := cmd.Context()
		// Путь можно передать либо аргументом CLI, либо через --path,
		// либо взять из конфигурации как fallback.
		if len(args) > 0 {
			rootPath = args[0]
		}

		if rootPath == "" {
			cfg := config.Get()
			if cfg == nil || cfg.RootPath == "" {
				return fmt.Errorf("root path not specified. Use 'codebase init <path>' or set root_path in config")
			}
			rootPath = cfg.RootPath
		}

		// Нормализация корня как в update (Abs+Clean): files.path init- и
		// update-прогонов единый. Относительный root_path без Abs породил бы
		// расхождение ключей поколений при первом update после init.
		if abs, err := filepath.Abs(rootPath); err == nil {
			rootPath = abs
		}

		// Ранняя валидация пути позволяет завершиться до подключения к БД,
		// если пользователь передал некорректный каталог исходников.
		if _, err := os.Stat(rootPath); os.IsNotExist(err) {
			return fmt.Errorf("path does not exist: %s", rootPath)
		}

		cfg := config.Get()
		if cfg == nil {
			return errs.ErrConfigNotLoaded
		}

		effectiveParallel := parallel
		if !cmd.Flags().Changed("parallel") && cfg.Indexer.Parallel > 0 {
			effectiveParallel = cfg.Indexer.Parallel
		}

		// --profile-out разово перекрывает per_file_profile_out ДО
		// indexer.New; при выключенном профилировании — предупреждение
		// до старта прогона, файл не создаётся.
		if profileOut != "" && !overrideProfileOut(cfg, profileOut) {
			fmt.Fprintf(os.Stderr, "\nWarning: --profile-out is set, but per_file_profile_enabled = false in config; the profile dump is disabled.\n")
		}

		// Баннер — ДО NewDB/InitSchema (change update-startup-visibility):
		// миграции схемы видимы, без тихого окна до баннера. Строка схемы —
		// первая деталь ЕДИНОЙ prep-строки «preparing | ...» (без перевода
		// строки): после InitSchema строка очищается, репортер продолжает
		// её же деталями (git detection и т.д.); очистка нужна, т.к. кадры
		// репортера короче строки схемы и \r-перезапись оставила бы хвост.
		startedAt := time.Now()
		fmt.Printf("\nIndexing started: %s\n", startedAt.Format("2006-01-02 15:04:05"))
		fmt.Printf("rootPath=%s parallel=%d\n", rootPath, effectiveParallel)
		fmt.Printf("preparing | schema check/migrations... ")
		// init всегда работает через новый DB handle, чтобы команда была
		// полностью самодостаточной и не зависела от внешнего состояния процесса.
		db, err := store.NewDB(cfg.DB)
		if err != nil {
			// Незавершённая строка индикации схемы завершается и в ветке
			// ошибки, иначе сообщение stderr приклеивается к ней (code
			// review п.5).
			fmt.Printf("failed\n")
			return fmt.Errorf("failed to connect to database: %w", err)
		}
		defer db.Close()

		// Схема — с контекстом команды: поблочная миграция (ALTER TABLE с
		// переписыванием таблиц) может занимать минуты, Ctrl+C обязан
		// прерывать её на границе таблицы, а не ждать окончания.
		if err := db.InitSchemaCtx(ctx); err != nil {
			fmt.Printf("failed\n")
			if errors.Is(err, context.Canceled) {
				return fmt.Errorf("schema initialization cancelled: %w", err)
			}
			return fmt.Errorf("failed to init schema: %w", err)
		}
		fmt.Printf("done\r%s\r", strings.Repeat(" ", 64))

		hasCompletedInit, err := db.HasCompletedInit(ctx)
		if err != nil {
			return fmt.Errorf("failed to check init state: %w", err)
		}
		if hasCompletedInit {
			return fmt.Errorf("primary initialization has already been completed. Use 'codebase update' for further updates. To rebuild from scratch, manually delete the database and run 'codebase init' again")
		}

		// Indexer инкапсулирует весь pipeline (конвейер): walk -> parse -> persist.
		idx := indexer.New(db, cfg)
		stats, err := idx.InitCtxStartedAt(ctx, rootPath, effectiveParallel, startedAt)
		if err != nil {
			if errors.Is(err, context.Canceled) {
				fmt.Fprintf(os.Stderr, "\nIndexing canceled by user.\n")
				if stats != nil {
					fmt.Fprintf(os.Stderr, "Partial stats: scanned=%d indexed=%d errors=%d\n", stats.FilesScanned, stats.FilesIndexed, stats.Errors)
				}
				return nil
			}
			return fmt.Errorf("indexing failed: %w", err)
		}

		finishedAt := time.Now()
		fmt.Printf("\nIndexing completed: %s\n", finishedAt.Format("2006-01-02 15:04:05"))
		printPipelineTimings(stats)
		printProfileSummary(idx)
		fmt.Printf("\nStats:\n")
		fmt.Printf("  Files scanned:  %d\n", stats.FilesScanned)
		fmt.Printf("  Encoding refined: %d\n", stats.EncodingRefined)
		fmt.Printf("  XML skipped:    %d\n", stats.XMLSkipped)
		fmt.Printf("  Files indexed:  %d\n", stats.FilesIndexed)
		fmt.Printf("  SQL files:      %d\n", stats.SQLFiles)
		fmt.Printf("  PAS files:      %d\n", stats.PASFiles)
		fmt.Printf("  JS files:       %d\n", stats.JSFiles)
		fmt.Printf("  H files:        %d\n", stats.HFiles)
		fmt.Printf("  XML files:      %d\n", stats.XMLFiles)
		fmt.Printf("  DFM files:      %d\n", stats.DFMFiles)
		fmt.Printf("  SMF files:      %d\n", stats.SMFFiles)
		fmt.Printf("  TPR files:      %d\n", stats.TPRFiles)
		fmt.Printf("  RPT files:      %d\n", stats.RPTFiles)
		fmt.Printf("  MD files:       %d\n", stats.MDFiles)
		fmt.Printf("  YAML files:     %d\n", stats.YAMLFiles)
		fmt.Printf("  LST files:      %d\n", stats.LSTFiles)
		fmt.Printf("  INC files:      %d\n", stats.INCFiles)
		fmt.Printf("\n")
		fmt.Printf("SQL Entities:\n")
		fmt.Printf("  Procedures:     %d\n", stats.Procedures)
		fmt.Printf("  Tables:         %d\n", stats.Tables)
		fmt.Printf("  Columns:        %d\n", stats.Columns)
		fmt.Printf("  Defines:        %d\n", stats.Defines)
		fmt.Printf("\n")
		fmt.Printf("Pascal Entities:\n")
		fmt.Printf("  Units:          %d\n", stats.Units)
		fmt.Printf("  Classes:        %d\n", stats.Classes)
		fmt.Printf("  Methods:        %d\n", stats.Methods)
		fmt.Printf("  Fields:         %d\n", stats.PASFields)
		fmt.Printf("\n")
		fmt.Printf("Embedded SQL:\n")
		fmt.Printf("  Query fragments:%d\n", stats.QueryFragments)
		fmt.Printf("\n")
		fmt.Printf("Report Entities:\n")
		fmt.Printf("  Forms:          %d\n", stats.Forms)
		fmt.Printf("  Report fields:  %d\n", stats.ReportFields)
		fmt.Printf("  Report params:  %d\n", stats.ReportParams)
		fmt.Printf("  VB functions:   %d\n", stats.VBFunctions)
		fmt.Printf("\n")
		fmt.Printf("API XML Entities:\n")
		fmt.Printf("  Contracts:      %d\n", stats.APIContracts)
		fmt.Printf("  Params:         %d\n", stats.APIParams)
		fmt.Printf("  Tables:         %d\n", stats.APITables)
		fmt.Printf("  Table fields:   %d\n", stats.APITableFields)
		fmt.Printf("  Table indexes:  %d\n", stats.APITableIndexes)
		fmt.Printf("\n")
		fmt.Printf("Spec Entities:\n")
		fmt.Printf("  Configs:        %d\n", stats.SpecConfigs)
		fmt.Printf("  Capabilities:   %d\n", stats.SpecCapabilities)
		fmt.Printf("  Requirements:   %d\n", stats.SpecRequirements)
		fmt.Printf("  Scenarios:      %d\n", stats.SpecScenarios)
		fmt.Printf("  Usecases:       %d\n", stats.SpecUsecases)
		fmt.Printf("  Changes:        %d\n", stats.SpecChanges)
		fmt.Printf("\n")
		fmt.Printf("Errors:           %d\n", stats.Errors)

		if err := systemsvc.RefreshStats(db); err != nil {
			fmt.Fprintf(os.Stderr, "\nWarning: failed to refresh stats snapshot: %v\n", err)
		}

		return nil
	},
}

func init() {
	initCmd.Flags().StringVarP(&rootPath, "path", "p", "", "root path to scan")
	initCmd.Flags().IntVarP(&parallel, "parallel", "j", 4, "number of parallel workers")
	initCmd.Flags().BoolVar(&noConfirm, "yes", false, "skip confirmation prompts")
	initCmd.Flags().StringVar(&profileOut, "profile-out", "", "per-file profile NDJSON dump path (overrides logging.per_file_profile_out; requires per_file_profile_enabled)")
	rootCmd.AddCommand(initCmd)
}
