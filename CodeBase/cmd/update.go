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
	"github.com/codebase/internal/filelist"
	"github.com/codebase/internal/fswalk"
	"github.com/codebase/internal/indexer"
	"github.com/codebase/internal/store"
	"github.com/codebase/internal/systemsvc"
	"github.com/spf13/cobra"
)

var (
	onlyModified bool
	updatePath   string
	updateFiles  string
)

var updateCmd = &cobra.Command{
	Use:   "update",
	Short: "Incremental index update",
	Long: `Scans files and updates only changed entries in the index.
Uses file hashes to detect changes.
Scope flags: -p <dir> limits the walk to a directory inside root_path
(rel_path, product bindings and scan history stay root-wide);
--files <list.txt> indexes exactly the files listed (one path per line).`,
	RunE: func(cmd *cobra.Command, args []string) error {
		ctx := cmd.Context()
		// update опирается на уже сохранённый root_path в config,
		// потому что должен обновлять тот же индекс, который был создан init-ом.
		cfg := config.Get()
		if cfg == nil || cfg.RootPath == "" {
			return fmt.Errorf("root path not configured")
		}

		// identityRoot — корень конфигурации во всех режимах: rel_path,
		// discovery, привязки и scan_runs.root_path считаются от него
		// (change update-files-batch). Абсолютизация и Clean: относительный
		// root_path конфига резолвится от cwd.
		identityRoot, err := filepath.Abs(cfg.RootPath)
		if err != nil {
			return fmt.Errorf("invalid root path %q: %w", cfg.RootPath, err)
		}

		// Валидация скоуп-флагов ДО баннера и NewDB (design D8): конфликты
		// флагов, пустой список и -p вне корня — ошибки без побочных
		// эффектов (полная пересборка не сбрасывает таблицы до проверки).
		scope, err := buildUpdateScope(identityRoot)
		if err != nil {
			return err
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
		// разовое применение миграций (CREATE INDEX по ~сотням тысяч строк)
		// не создаёт тихое окно до баннера. Строка схемы — первая деталь
		// ЕДИНОЙ prep-строки «preparing | ...» (без перевода строки):
		// после завершения InitSchema строка очищается, и репортер
		// продолжает её же деталями (git detection и т.д.); очистка нужна,
		// т.к. кадры репортера короче строки схемы и \r-перезапись
		// оставляла бы видимый хвост.
		startedAt := time.Now()
		fmt.Printf("\nUpdating started: %s\n", startedAt.Format("2006-01-02 15:04:05"))
		fmt.Printf("rootPath=%s walkScope=%s parallel=%d\n", identityRoot, scope, effectiveParallel)
		fmt.Printf("preparing | schema check/migrations... ")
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

		// onlyModified позволяет переключаться между настоящим incremental update
		// и принудительным повторным проходом по всем файлам без полной re-init операции.
		idx := indexer.New(db, cfg)
		stats, err := idx.UpdateScopedStartedAt(ctx, identityRoot, scope, onlyModified, effectiveParallel, startedAt)
		if err != nil {
			if errors.Is(err, context.Canceled) {
				fmt.Fprintf(os.Stderr, "\nUpdating canceled by user.\n")
				if stats != nil {
					fmt.Fprintf(os.Stderr, "Partial stats: scanned=%d indexed=%d errors=%d\n", stats.FilesScanned, stats.FilesIndexed, stats.Errors)
				}
				return nil
			}
			return fmt.Errorf("update failed: %w", err)
		}

		finishedAt := time.Now()
		fmt.Printf("\nUpdating completed: %s\n", finishedAt.Format("2006-01-02 15:04:05"))
		printPipelineTimings(stats)
		printProfileSummary(idx)
		fmt.Printf("\nStats:\n")
		fmt.Printf("  Files scanned:  %d\n", stats.FilesScanned)
		fmt.Printf("  Files indexed:  %d\n", stats.FilesIndexed)
		fmt.Printf("  Files updated:  %d\n", stats.FilesUpdated)
		fmt.Printf("  Files added:    %d\n", stats.FilesAdded)
		fmt.Printf("  Files deleted:  %d\n", stats.FilesDeleted)
		fmt.Printf("  Pre-filtered:   %d\n", stats.PreFilteredFiles)
		fmt.Printf("  Hash unchanged: %d\n", stats.HashUnchangedFiles)
		fmt.Printf("  Encoding refined: %d\n", stats.EncodingRefined)
		fmt.Printf("  XML skipped:    %d\n", stats.XMLSkipped)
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
	updateCmd.Flags().BoolVar(&onlyModified, "modified", true, "true = scan only modified files; false = full rebuild of codebase index (TRUNCATE codebase tables; RTI/TRC sessions and scan history are kept)")
	updateCmd.Flags().StringVarP(&updatePath, "path", "p", "", "limit the walk to this directory inside root_path (identity: rel_path, product bindings and scan runs stay root-wide)")
	updateCmd.Flags().StringVar(&updateFiles, "files", "", "index exactly the files from this list (one path per line; relative entries are resolved from root_path)")
	updateCmd.Flags().IntVarP(&parallel, "parallel", "j", 4, "number of parallel workers")
	updateCmd.Flags().StringVar(&profileOut, "profile-out", "", "per-file profile NDJSON dump path (overrides logging.per_file_profile_out; requires per_file_profile_enabled)")
	rootCmd.AddCommand(updateCmd)
}

// buildUpdateScope строит walk-скоуп прогона по флагам: full (без скоуп-флагов
// или -p == root), dir (-p внутрь корня, канонизирован заякоренно от
// identityRoot — включая снап регистра префикса корня к конфигурационному),
// files (--files; канонизация путей выполняется в прогоне). Все проверки —
// до баннера и NewDB: конфликт флагов, пустой список, несуществующий каталог,
// -p вне корня (регистронезависимо, по компонентам).
func buildUpdateScope(identityRoot string) (indexer.WalkScope, error) {
	if updateFiles != "" && updatePath != "" {
		return indexer.WalkScope{}, fmt.Errorf("--files and -p are mutually exclusive")
	}
	if !onlyModified && (updateFiles != "" || updatePath != "") {
		return indexer.WalkScope{}, fmt.Errorf("full rebuild (--modified=false) is incompatible with scope flags -p/--files")
	}
	if updateFiles != "" {
		paths, err := filelist.ReadFileList(updateFiles)
		if err != nil {
			return indexer.WalkScope{}, fmt.Errorf("--files: %w", err)
		}
		if len(paths) == 0 {
			return indexer.WalkScope{}, fmt.Errorf("--files: file list is empty: %s", updateFiles)
		}
		return indexer.FilesWalkScope(paths), nil
	}
	if updatePath == "" {
		return indexer.FullWalkScope(), nil
	}

	// Относительный -p — Abs+Clean (резолв от cwd, как прежняя семантика
	// «подмены» корня; записи --files, в отличие от них, резолвятся от root).
	p := updatePath
	if !filepath.IsAbs(p) {
		if abs, err := filepath.Abs(p); err != nil {
			return indexer.WalkScope{}, fmt.Errorf("invalid path %q: %w", p, err)
		} else {
			p = abs
		}
	} else {
		p = filepath.Clean(p)
	}
	if _, err := os.Stat(p); os.IsNotExist(err) {
		return indexer.WalkScope{}, fmt.Errorf("path does not exist: %s", p)
	}

	// Канонизация заякоренно от identityRoot: несуществующий хвост сохраняется
	// как записан; путь вне корня — единственная ошибка (регистронезависимо).
	canonical, canonicalErrs := fswalk.CanonicalizeList([]string{p}, identityRoot)
	if len(canonicalErrs) > 0 {
		return indexer.WalkScope{}, fmt.Errorf("%v", canonicalErrs[0])
	}
	dir := canonical[0]
	// -p == корню (регистронезависимо, по компонентам) — полный скоуп.
	if fswalk.IsPathWithin(dir, identityRoot) && fswalk.IsPathWithin(identityRoot, dir) {
		return indexer.FullWalkScope(), nil
	}
	return indexer.DirWalkScope(dir), nil
}
