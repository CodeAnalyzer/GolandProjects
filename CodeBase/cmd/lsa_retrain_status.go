package cmd

import (
	"fmt"
	"strings"

	"github.com/codebase/internal/store"
)

// lsaRetrainStatusLine — текстовая строка статуса фонового переобучения
// LSA-модели для вывода CLI stats/health.
func lsaRetrainStatusLine(info store.LSARetrainStatusInfo) string {
	state := info.State
	if state == "" {
		state = "none"
	}
	if state == "none" {
		return state
	}
	var parts []string
	if info.StartedAt != "" {
		parts = append(parts, "started "+info.StartedAt)
	}
	if info.ElapsedMs > 0 {
		parts = append(parts, fmt.Sprintf("elapsed %d ms", info.ElapsedMs))
	}
	if info.PID > 0 {
		parts = append(parts, fmt.Sprintf("pid %d", info.PID))
	}
	if info.Generation != "" {
		parts = append(parts, "generation "+info.Generation)
	}
	if info.Error != "" {
		parts = append(parts, "error: "+info.Error)
	}
	if len(parts) == 0 {
		return state
	}
	return state + " (" + strings.Join(parts, ", ") + ")"
}

// printLSARetrainStatuses печатает секцию статуса фонового переобучения
// LSA-моделей (spec, desc) в текстовом выводе stats/health.
func printLSARetrainStatuses(statuses map[string]store.LSARetrainStatusInfo) {
	if len(statuses) == 0 {
		return
	}
	fmt.Printf("Background LSA retrain:\n")
	for _, model := range []string{store.LSARetrainModelSpec, store.LSARetrainModelDesc} {
		info, ok := statuses[model]
		if !ok {
			continue
		}
		label := "Spec"
		if model == store.LSARetrainModelDesc {
			label = "Desc"
		}
		fmt.Printf("  %s: %s\n", label, lsaRetrainStatusLine(info))
	}
}
