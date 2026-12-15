package cmd

import (
	"fmt"
	"io"
	"os"
	"path/filepath"
	"time"

	"github.com/codebase/internal/config"
	"github.com/codebase/internal/errs"
	"github.com/codebase/internal/indexer"
	"github.com/codebase/internal/store"
	"github.com/spf13/cobra"
)

var (
	lsaRetrainModel string
	lsaRetrainJobID int64
)

// lsaRetrainCmd — служебная скрытая команда фонового обучения LSA-модели
// (change lsa-retrain-off-critical-path, design D1/D8). Запускается
// отсоединённым дочерним процессом из постановки задачи в пост-обработке
// init/update; конфиг передаётся глобальным флагом --config.
var lsaRetrainCmd = &cobra.Command{
	Use:    "lsa-retrain",
	Short:  "Run a background LSA retrain job (internal)",
	Hidden: true,
	RunE: func(cmd *cobra.Command, args []string) error {
		if lsaRetrainModel != store.LSARetrainModelSpec && lsaRetrainModel != store.LSARetrainModelDesc {
			return fmt.Errorf("lsa-retrain: unknown --model %q", lsaRetrainModel)
		}
		if lsaRetrainJobID <= 0 {
			return fmt.Errorf("lsa-retrain: --job-id must be positive")
		}
		cfg := config.Get()
		if cfg == nil {
			return errs.ErrConfigNotLoaded
		}
		db, err := store.NewDB(cfg.DB)
		if err != nil {
			return fmt.Errorf("lsa-retrain: connect database: %w", err)
		}
		defer db.Close()

		var out io.Writer = os.Stderr
		if f := openLSARetrainLog(lsaRetrainModel); f != nil {
			defer f.Close()
			out = f
		}
		if err := indexer.RunLSARetrainJob(cmd.Context(), db, cfg, lsaRetrainJobID, out); err != nil {
			return err
		}
		return nil
	},
}

// openLSARetrainLog открывает файл лога фонового обучения рядом с binary:
// lsa_retrain_YYYYMMDD_HHMMSS.log (design D8). Если имя уже занято другим
// фоновым процессом (spec и desc стартуют в одну секунду), используется
// уникальный суффикс модели: lsa_retrain_YYYYMMDD_HHMMSS_<model>.log.
// При недоступном для записи каталоге binary лог пишется в os.TempDir().
// nil — создать файл не удалось ни в одном каталоге.
func openLSARetrainLog(model string) *os.File {
	base := "lsa_retrain_" + time.Now().Format("20060102_150405")
	candidates := []string{base + ".log", base + "_" + model + ".log"}
	for i := 2; i <= 9; i++ {
		candidates = append(candidates, fmt.Sprintf("%s_%s_%d.log", base, model, i))
	}
	dirs := make([]string, 0, 2)
	if exe, err := os.Executable(); err == nil {
		dirs = append(dirs, filepath.Dir(exe))
	}
	dirs = append(dirs, os.TempDir())
	for _, dir := range dirs {
		for _, name := range candidates {
			f, err := os.OpenFile(filepath.Join(dir, name), os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0666)
			if err == nil {
				return f
			}
			if !os.IsExist(err) {
				break // каталог недоступен для записи — пробуем следующий
			}
		}
	}
	return nil
}

func init() {
	lsaRetrainCmd.Flags().StringVar(&lsaRetrainModel, "model", "", "model to train: spec or desc")
	lsaRetrainCmd.Flags().Int64Var(&lsaRetrainJobID, "job-id", 0, "lsa_retrain_jobs id")
	rootCmd.AddCommand(lsaRetrainCmd)
}
