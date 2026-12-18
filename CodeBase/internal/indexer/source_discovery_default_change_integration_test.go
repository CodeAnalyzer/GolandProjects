//go:build integration

package indexer

import (
	"context"
	"testing"
)

// TestDiscovery_DefaultBranchChangeMarksPending (change
// spec-mentions-incremental-resolve, задача 2.6): переворот default-ветки
// продукта обнаруживается сравнением снимков линий до upsert'ов и после
// SetDefaultBranch — все прогоны помечаются незавершёнными (следующая
// пост-обработка — полный резолв), состояние прогона фиксирует смену.
// Неизменившийся default (включая сброс is_default при path-конфликте с
// восстановлением тем же default) сменой не считается.
func TestDiscovery_DefaultBranchChangeMarksPending(t *testing.T) {
	if !gitAvailable() {
		t.Skip("git is not in PATH")
	}
	ctx := context.Background()
	root := t.TempDir()
	seedGitSource(t, root, "fa-contracts", "fa-contracts", "develop", "CREATE PROCEDURE DevelopProc AS RETURN 0\n")
	seedGitSource(t, root, "fa-contracts-11017", "fa-contracts", "FA-Contracts-11-01-7-SP", "CREATE PROCEDURE SpProc AS RETURN 1\n")

	idx := newDiscoveryIndexer(t, []string{"*.sql"})
	if _, err := idx.UpdateCtx(ctx, root, true, 1); err != nil {
		t.Fatalf("update: %v", err)
	}
	// Прошлые прогоны завершены корректно.
	if _, err := idx.db.Exec(`UPDATE scan_runs SET spec_mentions_pending = FALSE`); err != nil {
		t.Fatalf("clear pending: %v", err)
	}

	// Неизменившийся default: повторная discovery тем же default не помечает
	// прогоны (path-конфликт-сброс is_default с восстановлением — не смена).
	idx.beginSpecMentionsRun(0)
	idx.discoverGitSources(ctx, root, newGitDetector(), 1, &statsCollector{})
	if idx.specMentions.DefaultBranchChanged {
		t.Fatalf("неизменившийся default ошибочно отмечен как смена")
	}
	var pending int
	if err := idx.db.QueryRow(`SELECT count(*) FROM scan_runs WHERE spec_mentions_pending`).Scan(&pending); err != nil {
		t.Fatalf("count pending: %v", err)
	}
	if pending != 0 {
		t.Fatalf("после неизменившейся discovery pending = %d, want 0", pending)
	}

	// Переворот default: конфигурационный default_branch теперь SP-линия.
	idx.config.Indexer.DefaultBranch = "FA-Contracts-11-01-7-SP"
	idx.beginSpecMentionsRun(0)
	idx.discoverGitSources(ctx, root, newGitDetector(), 1, &statsCollector{})
	if !idx.specMentions.DefaultBranchChanged {
		t.Fatalf("переворот default не обнаружен")
	}
	if err := idx.db.QueryRow(`SELECT count(*) FROM scan_runs WHERE spec_mentions_pending`).Scan(&pending); err != nil {
		t.Fatalf("count pending: %v", err)
	}
	var total int
	if err := idx.db.QueryRow(`SELECT count(*) FROM scan_runs`).Scan(&total); err != nil {
		t.Fatalf("count total: %v", err)
	}
	if pending != total || total == 0 {
		t.Fatalf("после переворота default pending = %d из %d, want все", pending, total)
	}
	for _, b := range productBranchRows(t, idx, "fa-contracts") {
		if b.branchKey == "fa-contracts-11-01-7" && !b.isDefault {
			t.Fatalf("SP-линия не стала default: %+v", b)
		}
	}
}
