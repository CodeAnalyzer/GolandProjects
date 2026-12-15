package indexer

import (
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"

	"github.com/codebase/internal/config"
)

// spawnLSARetrainProcess запускает отсоединённый дочерний процесс
// `codebase lsa-retrain` (change lsa-retrain-off-critical-path, design D1):
// родитель не ждёт его и не держит; stdio не наследуется (os.DevNull).
// Активный конфиг родителя передаётся флагом --config абсолютным путём,
// если он задан (иначе дочерний процесс ищет codebase.toml рядом с binary).
func spawnLSARetrainProcess(model string, jobID int64) error {
	exe, err := os.Executable()
	if err != nil {
		return fmt.Errorf("resolve executable: %w", err)
	}
	args := []string{"lsa-retrain", "--model", model, "--job-id", strconv.FormatInt(jobID, 10)}
	if cfgFile := config.GetConfigFile(); cfgFile != "" {
		abs, absErr := filepath.Abs(cfgFile)
		if absErr != nil {
			abs = cfgFile
		}
		args = append(args, "--config", abs)
	}
	cmd := exec.Command(exe, args...)
	configureDetachedCmd(cmd)
	if err := cmd.Start(); err != nil {
		return fmt.Errorf("start lsa-retrain: %w", err)
	}
	_ = cmd.Process.Release()
	return nil
}
