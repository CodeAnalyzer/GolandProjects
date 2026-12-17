package systemsvc

import (
	"context"
	"fmt"
	"log"
	"time"

	"github.com/codebase/internal/config"
	"github.com/codebase/internal/errs"
	"github.com/codebase/internal/specfts"
	"github.com/codebase/internal/store"
)

type HealthCheck struct {
	Name    string `json:"name"`
	Status  string `json:"status"`
	Message string `json:"message,omitempty"`
}

type HealthResult struct {
	Status string        `json:"status"`
	Checks []HealthCheck `json:"checks"`
	// LSARetrain — информационный статус фонового переобучения LSA-моделей;
	// не влияет на Status readiness (design D7).
	LSARetrain map[string]store.LSARetrainStatusInfo `json:"lsa_retrain,omitempty"`
	// Storage и StatsEpoch — информационные секции (change
	// reduce-incremental-update-dead-tuples): мёртвые кортежи/заполнение
	// порога autovacuum churn-таблиц и эпоха статистики сервера. На Status
	// readiness и exit code не влияют; ошибка запроса — поле error в секции.
	Storage    *StorageSection    `json:"storage,omitempty"`
	StatsEpoch *StatsEpochSection `json:"stats_epoch,omitempty"`
}

func ExecuteHealth(db *store.DB) (HealthResult, error) {
	result := HealthResult{
		Status: "ok",
		Checks: make([]HealthCheck, 0, 4),
	}

	cfg := config.Get()
	if cfg == nil {
		return result, errs.ErrConfigNotLoaded
	}
	result.Checks = append(result.Checks, HealthCheck{Name: "config", Status: "ok"})
	result.Checks = append(result.Checks, HealthCheck{Name: "database", Status: "ok"})
	result.Checks = append(result.Checks, HealthCheck{Name: "schema", Status: "ok"})
	result.LSARetrain = lsaRetrainStatuses(context.Background(), db)
	// Информационные секции заполняются при любом исходе readiness.
	result.Storage = storageSection(db)
	result.StatsEpoch = statsEpochSection(db)

	hasIndex, err := db.HasCompletedInit(context.Background())
	if err != nil {
		return result, fmt.Errorf("%w: %w", errs.ErrHealthCheckFailed, err)
	}
	if hasIndex {
		result.Checks = append(result.Checks, HealthCheck{Name: "index", Status: "ok"})
		return result, nil
	}

	result.Status = "degraded"
	result.Checks = append(result.Checks, HealthCheck{
		Name:    "index",
		Status:  "missing",
		Message: "no completed scan run found",
	})
	return result, nil
}

func ExecuteStats(db *store.DB) (*store.Stats, error) {
	cfg := config.Get()
	if cfg == nil {
		return nil, errs.ErrConfigNotLoaded
	}

	// Активные поколения LSA — из sidecar-state спек- и desc-моделей: метрики
	// полнотекстовых слоёв считаются по активным поколениям, а не по сумме
	// удерживаемых. Недоступный или повреждённый state — фолбэк на полный счёт.
	stats, err := db.GetStats(context.Background(),
		lsaStateGeneration(config.SpecLSAStatePath()),
		lsaStateGeneration(config.DescLSAStatePath()))
	if err != nil {
		return nil, fmt.Errorf("%w: %w", errs.ErrStatsFailed, err)
	}
	// Статус фонового переобучения читается напрямую из lsa_retrain_jobs на
	// каждый вызов (read-only, не кэшируется в снапшоте stats).
	stats.LSARetrain = lsaRetrainStatuses(context.Background(), db)
	return stats, nil
}

// lsaRetrainStatuses читает последние задачи фонового переобучения LSA-моделей
// (spec и desc) напрямую из lsa_retrain_jobs, не изменяя записи: протухший
// heartbeat показывается как failed на лету (EffectiveStatus/EffectiveError).
// Ошибка чтения не ломает stats/health — логируется, секция опускается.
func lsaRetrainStatuses(ctx context.Context, db *store.DB) map[string]store.LSARetrainStatusInfo {
	latest, err := db.LatestLSARetrainJobs(ctx)
	if err != nil {
		log.Printf("systemsvc: read lsa retrain status: %v", err)
		return nil
	}
	now := time.Now()
	out := make(map[string]store.LSARetrainStatusInfo, 2)
	for _, model := range []string{store.LSARetrainModelSpec, store.LSARetrainModelDesc} {
		job := latest[model]
		info := store.LSARetrainStatusInfo{State: "none"}
		if job != nil {
			info.State = job.EffectiveStatus(now)
			if !job.StartedAt.IsZero() {
				info.StartedAt = job.StartedAt.Format(time.RFC3339)
			}
			switch {
			case info.State == store.LSARetrainStatusRunning:
				info.ElapsedMs = now.Sub(job.StartedAt).Milliseconds()
			case !job.FinishedAt.IsZero():
				info.ElapsedMs = job.FinishedAt.Sub(job.StartedAt).Milliseconds()
			default:
				// Протухшая running-задача (виртуальный failed): длительность
				// до момента чтения, запись в БД не меняется.
				info.ElapsedMs = now.Sub(job.StartedAt).Milliseconds()
			}
			info.Generation = job.Generation
			info.Error = job.EffectiveError(now)
			info.PID = job.PID
		}
		out[model] = info
	}
	return out
}

// RefreshStats пересчитывает статистику живым подсчётом и перезаписывает снапшот.
// Вызывается по завершении init/update, чтобы `stats` читал снапшот без пересчёта.
func RefreshStats(db *store.DB) error {
	cfg := config.Get()
	if cfg == nil {
		return errs.ErrConfigNotLoaded
	}
	if err := db.RefreshStatsSnapshot(context.Background(),
		lsaStateGeneration(config.SpecLSAStatePath()),
		lsaStateGeneration(config.DescLSAStatePath())); err != nil {
		return fmt.Errorf("%w: %w", errs.ErrStatsFailed, err)
	}
	return nil
}

// lsaStateGeneration возвращает активное поколение LSA из sidecar-state модели.
// Отсутствующий, пустой или повреждённый state — "" (фолбэк на полный счёт).
func lsaStateGeneration(modelPath string) string {
	st, err := specfts.LoadLSAState(modelPath)
	if err != nil || st == nil {
		return ""
	}
	return st.Generation
}
