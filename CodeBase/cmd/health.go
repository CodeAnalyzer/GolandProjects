package cmd

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"strings"
	"time"

	"github.com/codebase/internal/config"
	"github.com/codebase/internal/errs"
	"github.com/codebase/internal/store"
	"github.com/codebase/internal/systemsvc"
	"github.com/spf13/cobra"
)

type healthCheck struct {
	Name    string `json:"name"`
	Status  string `json:"status"`
	Message string `json:"message,omitempty"`
}

// healthStorageTable — DTO строки секции storage (зеркалит поля
// store.ChurnTableStorageStats; CLI имеет собственный DTO с ручным маппингом,
// MCP отдаёт HealthResult как есть — имена полей у них общие).
type healthStorageTable struct {
	Table               string     `json:"table"`
	NLiveTup            int64      `json:"n_live_tup"`
	NDeadTup            int64      `json:"n_dead_tup"`
	DeadPct             float64    `json:"dead_pct"`
	AutovacuumThreshold *float64   `json:"autovacuum_threshold,omitempty"`
	ThresholdFillPct    *float64   `json:"threshold_fill_pct,omitempty"`
	LastVacuum          *time.Time `json:"last_vacuum,omitempty"`
	LastAutovacuum      *time.Time `json:"last_autovacuum,omitempty"`
	LastAnalyze         *time.Time `json:"last_analyze,omitempty"`
}

// healthStorage — DTO секции storage: мёртвые кортежи и заполнение порога
// autovacuum churn-таблиц; при ошибке запроса сериализуется единственным
// полем error (тот же контракт, что у systemsvc.StorageSection).
type healthStorage struct {
	Status string              `json:"status"`
	Tables []healthStorageTable `json:"tables,omitempty"`
	Error  string              `json:"error,omitempty"`
}

func (s healthStorage) MarshalJSON() ([]byte, error) {
	if s.Error != "" {
		return json.Marshal(struct {
			Error string `json:"error"`
		}{s.Error})
	}
	type plain healthStorage
	return json.Marshal(plain(s))
}

// healthStatsEpoch — DTO секции stats_epoch: эпоха статистики сервера; при
// ошибке — единственное поле error.
type healthStatsEpoch struct {
	ServerStartedAt time.Time  `json:"server_started_at"`
	StatsReset      *time.Time `json:"stats_reset,omitempty"`
	UncleanRestart  bool       `json:"unclean_restart"`
	Error           string     `json:"error,omitempty"`
}

func (s healthStatsEpoch) MarshalJSON() ([]byte, error) {
	if s.Error != "" {
		return json.Marshal(struct {
			Error string `json:"error"`
		}{s.Error})
	}
	type plain healthStatsEpoch
	return json.Marshal(plain(s))
}

type healthResponse struct {
	Success       bool                                  `json:"success"`
	FormatVersion string                                `json:"format_version"`
	Command       string                                `json:"command"`
	Status        string                                `json:"status"`
	Checks        []healthCheck                         `json:"checks"`
	LSARetrain    map[string]store.LSARetrainStatusInfo `json:"lsa_retrain,omitempty"`
	Storage       *healthStorage                        `json:"storage,omitempty"`
	StatsEpoch    *healthStatsEpoch                     `json:"stats_epoch,omitempty"`
}

type healthErrorResponse struct {
	Success       bool           `json:"success"`
	FormatVersion string         `json:"format_version"`
	Command       string         `json:"command"`
	Error         queryErrorBody `json:"error"`
}

var healthOutputJSON bool

var healthCmd = &cobra.Command{
	Use:   "health",
	Short: "Check CLI and index readiness",
	Long:  `Runs basic health checks for configuration, database connectivity, schema availability and index readiness.`,
	RunE: func(cmd *cobra.Command, args []string) error {
		response, err := executeHealth(cmd.Context())
		if err != nil {
			return err
		}
		if healthOutputJSON {
			return writeJSON(os.Stdout, response)
		}
		fmt.Printf("Health status: %s\n\n", response.Status)
		for _, check := range response.Checks {
			fmt.Printf("- %s: %s", check.Name, check.Status)
			if check.Message != "" {
				fmt.Printf(" (%s)", check.Message)
			}
			fmt.Printf("\n")
		}
		if len(response.LSARetrain) > 0 {
			fmt.Printf("\n")
			printLSARetrainStatuses(response.LSARetrain)
		}
		fmt.Print(formatHealthSections(response))
		return nil
	},
}

// buildHealthResponse маппит HealthResult в CLI envelope (DTO секций
// зеркалит systemsvc поимённо — ручной маппинг, как у checks).
func buildHealthResponse(result systemsvc.HealthResult) healthResponse {
	response := healthResponse{
		Success:       true,
		FormatVersion: "1.0",
		Command:       "health",
		Status:        result.Status,
		Checks:        make([]healthCheck, 0, len(result.Checks)),
		LSARetrain:    result.LSARetrain,
	}
	for _, check := range result.Checks {
		response.Checks = append(response.Checks, healthCheck{
			Name:    check.Name,
			Status:  check.Status,
			Message: check.Message,
		})
	}
	if s := result.Storage; s != nil {
		storage := &healthStorage{Status: s.Status, Error: s.Error}
		for _, t := range s.Tables {
			storage.Tables = append(storage.Tables, healthStorageTable{
				Table:               t.Table,
				NLiveTup:            t.NLiveTup,
				NDeadTup:            t.NDeadTup,
				DeadPct:             t.DeadPct,
				AutovacuumThreshold: t.AutovacuumThreshold,
				ThresholdFillPct:    t.ThresholdFillPct,
				LastVacuum:          t.LastVacuum,
				LastAutovacuum:      t.LastAutovacuum,
				LastAnalyze:         t.LastAnalyze,
			})
		}
		response.Storage = storage
	}
	if e := result.StatsEpoch; e != nil {
		response.StatsEpoch = &healthStatsEpoch{
			ServerStartedAt: e.ServerStartedAt,
			StatsReset:      e.StatsReset,
			UncleanRestart:  e.UncleanRestart,
			Error:           e.Error,
		}
	}
	return response
}

// formatHealthSections — текстовое представление информационных секций
// (storage, stats_epoch); пусто, если секций нет.
func formatHealthSections(response healthResponse) string {
	if response.Storage == nil && response.StatsEpoch == nil {
		return ""
	}
	var b strings.Builder
	if s := response.Storage; s != nil {
		if s.Error != "" {
			fmt.Fprintf(&b, "\nStorage: error (%s)\n", s.Error)
		} else {
			fmt.Fprintf(&b, "\nStorage: %s\n", s.Status)
			for _, t := range s.Tables {
				fmt.Fprintf(&b, "  %s: dead=%d of %d (%.1f%%)", t.Table, t.NDeadTup, t.NLiveTup+t.NDeadTup, t.DeadPct)
				if t.AutovacuumThreshold != nil && t.ThresholdFillPct != nil {
					fmt.Fprintf(&b, ", autovacuum threshold %.0f, fill %.1f%%", *t.AutovacuumThreshold, *t.ThresholdFillPct)
				} else {
					b.WriteString(", autovacuum threshold n/a")
				}
				fmt.Fprintf(&b, ", last vacuum %s, last autovacuum %s, last analyze %s\n",
					formatHealthTime(t.LastVacuum), formatHealthTime(t.LastAutovacuum), formatHealthTime(t.LastAnalyze))
			}
		}
	}
	if e := response.StatsEpoch; e != nil {
		if e.Error != "" {
			fmt.Fprintf(&b, "Stats epoch: error (%s)\n", e.Error)
		} else {
			fmt.Fprintf(&b, "Stats epoch: server started %s, stats reset %s, unclean restart: %s\n",
				e.ServerStartedAt.Format(time.DateTime), formatHealthTime(e.StatsReset), yesNo(e.UncleanRestart))
		}
	}
	return b.String()
}

// formatHealthTime — время или «-» для NULL.
func formatHealthTime(t *time.Time) string {
	if t == nil {
		return "-"
	}
	return t.Format(time.DateTime)
}

func yesNo(v bool) string {
	if v {
		return "yes"
	}
	return "no"
}

func executeHealth(ctx context.Context) (healthResponse, error) {
	cfg := config.Get()
	if cfg == nil {
		return healthResponse{}, errs.ErrConfigNotLoaded
	}
	db, err := store.NewDB(cfg.DB)
	if err != nil {
		return healthResponse{}, fmt.Errorf("%w: %w", errs.ErrDBConnect, err)
	}
	defer db.Close()
	// Read-only политика: схема не создаётся, только проверяется готовность
	// (readonly-schema-policy). Ошибка версии пробрасывается как есть.
	if err := db.CheckSchemaVersion(ctx); err != nil {
		return healthResponse{}, err
	}
	result, err := systemsvc.ExecuteHealth(db)
	if err != nil {
		return healthResponse{}, err
	}
	return buildHealthResponse(result), nil
}

func writeHealthErrorResponse(err error) error {
	response := healthErrorResponse{
		Success:       false,
		FormatVersion: "1.0",
		Command:       "health",
		Error: queryErrorBody{
			Code:    classifyHealthError(err),
			Message: err.Error(),
		},
	}
	return writeJSON(os.Stdout, response)
}

func classifyHealthError(err error) string {
	switch {
	case errors.Is(err, errs.ErrConfigNotLoaded):
		return "config_error"
	case errors.Is(err, errs.ErrDBConnect):
		return "database_unavailable"
	case errors.Is(err, store.ErrSchemaNotInitialized):
		return "schema_not_initialized"
	case errors.Is(err, store.ErrSchemaUpdateRequired):
		return "schema_update_required"
	case errors.Is(err, errs.ErrHealthCheckFailed):
		return "health_check_failed"
	case containsAny(err.Error(), "failed to ping default database", "failed to ping database", "connection refused", "dial tcp"):
		return "database_unavailable"
	default:
		return "internal_error"
	}
}

func init() {
	healthCmd.Flags().BoolVar(&healthOutputJSON, "json", false, "output as JSON")
	rootCmd.AddCommand(healthCmd)
}
