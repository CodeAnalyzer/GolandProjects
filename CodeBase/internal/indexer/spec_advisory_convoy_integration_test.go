//go:build integration

package indexer

import (
	"context"
	"fmt"
	"io"
	"log"
	"os"
	"path/filepath"
	"reflect"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/codebase/internal/config"
	"github.com/codebase/internal/store/testutil"
)

// convoySpecDoc — spec.md минимальной валидной структуры: по одному
// требованию и сценарию на имя из requirements.
func convoySpecDoc(title string, extras string, requirements ...string) string {
	var b strings.Builder
	fmt.Fprintf(&b, "# %s\n\n## Purpose\n\nPurpose of %s.\n\n", title, title)
	if extras != "" {
		b.WriteString(extras)
	}
	b.WriteString("## Requirements\n\n")
	for i, r := range requirements {
		fmt.Fprintf(&b, "### Requirement: %s\n\nСистема SHALL %s.\n\n#### Scenario: S%d\n\n- **WHEN** action\n- **THEN** result\n\n", r, r, i+1)
	}
	return b.String()
}

// specRelationsSnapshot — отсортированный состав spec-отношений по
// бизнесным именам (стабилен между прогонами, ids требований не входят).
func specRelationsSnapshot(t *testing.T, idx *Indexer) []string {
	t.Helper()
	rows, err := idx.db.Query(`
		SELECT 'dep|' || src.capability_name || '|' || COALESCE(tgt.capability_name, '') || '|' || r.confidence
		FROM relations r
		JOIN spec_capabilities src ON src.id = r.source_id AND r.source_type = 'spec_capability'
		LEFT JOIN spec_capabilities tgt ON tgt.id = r.target_id AND r.target_type = 'spec_capability'
		WHERE r.relation_type = 'depends_on_capability'
		UNION ALL
		SELECT 'chg|' || c.change_name || '|' || cap.capability_name || '|' || r.confidence
		FROM relations r
		JOIN spec_changes c ON c.id = r.source_id AND r.source_type = 'spec_change'
		JOIN spec_capabilities cap ON cap.id = r.target_id AND r.target_type = 'spec_capability'
		WHERE r.relation_type = 'change_modifies'
		UNION ALL
		SELECT 'ref|' || r.source_type || '|' || r.target_type || '|' || r.target_id::text
		FROM relations r
		WHERE r.relation_type = 'references_code'`)
	if err != nil {
		t.Fatalf("load spec relations: %v", err)
	}
	defer rows.Close()
	var snapshot []string
	for rows.Next() {
		var line string
		if err := rows.Scan(&line); err != nil {
			t.Fatalf("scan spec relation: %v", err)
		}
		snapshot = append(snapshot, line)
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("spec relations rows: %v", err)
	}
	sort.Strings(snapshot)
	return snapshot
}

// TestInitUpdate_SpecTreeLockFreeUpdate (change
// spec-advisory-convoy-cleanup, D1–D3): Init временного openspec-дерева
// с parallel=12 строит spec-сущности, иерархию и relations; Update
// изменённого spec.md завершается при удерживаемом в другой сессии
// advisory-локе ключа его строки spec-config/<configID>/<capability_name> —
// общие строки уже существуют и разрешаются чтением.
//
// Каталог источника назван по каноническому продукту (fa-*): файлы
// резолвятся в ds_products, и spec_config один на корень. Для корня без
// продукта GetOrCreateSpecConfig не сериализует создание (ds_product_id
// NULL вне уникального индекса) — первая параллельная волна файлов
// создала бы по строке spec_configs на файл.
func TestInitUpdate_SpecTreeLockFreeUpdate(t *testing.T) {
	db := testutil.Open(t)
	root := filepath.Join(t.TempDir(), "fa-convoy")
	ctx := context.Background()

	write := func(rel, content string) {
		t.Helper()
		path := filepath.Join(root, filepath.FromSlash(rel))
		if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
			t.Fatalf("mkdir for %s: %v", rel, err)
		}
		if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
			t.Fatalf("write %s: %v", rel, err)
		}
	}

	write("openspec/config.yaml", "schema: spec-driven\n")
	write("db/convoy_probe.sql", "CREATE PROCEDURE convoy_probe_prc\r\nAS\r\nRETURN 0\r\n")

	specs := map[string]string{
		"a":     convoySpecDoc("A", "", "A1", "A2"),
		"a/b":   convoySpecDoc("B", "", "B1"),
		"a/b/c": convoySpecDoc("C", "## Notes\n\nСвязан с доменами `a/b/d`, `a/e`\n\n## Related code\n\n- `convoy_probe_prc`\n\n", "C1", "C2"),
		"a/b/d": convoySpecDoc("D", "", "D1"),
		"a/e":   convoySpecDoc("E", "", "E1"),
		"a/f/g": convoySpecDoc("G", "", "G1"),
		"x":     convoySpecDoc("X", "", "X1"),
		"x/y":   convoySpecDoc("Y", "", "Y1"),
	}
	for slug, content := range specs {
		write("openspec/specs/"+slug+"/spec.md", content)
	}
	const changes = 8
	for i := 0; i < changes; i++ {
		name := fmt.Sprintf("chg-%02d", i)
		write(fmt.Sprintf("openspec/changes/%s/proposal.md", name),
			"## Why\n\nReason.\n\n## Capabilities\n\n### Modified Capabilities\n\n- `a/b/c`: touch\n")
		write(fmt.Sprintf("openspec/changes/%s/tasks.md", name), "## 1. Group\n\n- [ ] 1.1 Do\n")
		write(fmt.Sprintf("openspec/changes/%s/design.md", name), "## Context\n\nText.\n")
		write(fmt.Sprintf("openspec/changes/%s/specs/a/b/spec.md", name),
			"## ADDED Requirements\n\n### Requirement: Delta "+name+"\n\nSystem SHALL add "+name+".\n\n#### Scenario: Delta scenario\n\n- **WHEN** x\n- **THEN** y\n")
	}

	idx := &Indexer{
		db: db,
		config: &config.Config{Indexer: config.IndexerConfig{
			Parallel:        12,
			BatchSize:       100,
			IncludePatterns: []string{"*.sql", "*.md", "*.yaml"},
		}},
		errorLogger: log.New(io.Discard, "", 0),
		shared:      newIndexerSharedState(),
	}

	stats, err := idx.InitCtx(ctx, root, 12)
	if err != nil {
		t.Fatalf("InitCtx: %v", err)
	}
	if stats.Errors != 0 {
		t.Fatalf("InitCtx errors = %d, want 0", stats.Errors)
	}
	if stats.SpecCapabilities != len(specs) || stats.SpecRequirements != 10 || stats.SpecScenarios != 10 ||
		stats.SpecChanges != changes {
		t.Fatalf("InitCtx spec counters: capabilities=%d (want %d), requirements=%d (want 10), scenarios=%d (want 10), changes=%d (want %d)",
			stats.SpecCapabilities, len(specs), stats.SpecRequirements, stats.SpecScenarios, stats.SpecChanges, changes)
	}

	count := func(query string, args ...interface{}) int {
		t.Helper()
		var n int
		if err := db.QueryRow(query, args...).Scan(&n); err != nil {
			t.Fatalf("count (%s): %v", query, err)
		}
		return n
	}
	// 8 capability-файлов + контейнер «a/f» без своего spec.md.
	if n := count(`SELECT count(*) FROM spec_capabilities`); n != len(specs)+1 {
		t.Fatalf("spec_capabilities = %d, want %d", n, len(specs)+1)
	}
	if n := count(`SELECT count(*) FROM spec_change_delta`); n != changes {
		t.Fatalf("spec_change_delta = %d, want %d", n, changes)
	}
	if n := count(`SELECT count(*) FROM spec_changes`); n != changes {
		dumpRows, dumpErr := db.Query(`SELECT c.spec_config_id, c.change_name, f.rel_path FROM spec_changes c LEFT JOIN files f ON f.id = c.file_id ORDER BY c.id`)
		if dumpErr == nil {
			for dumpRows.Next() {
				var cfgID int64
				var name, rel string
				_ = dumpRows.Scan(&cfgID, &name, &rel)
				t.Logf("spec_changes row: config=%d name=%q file=%q", cfgID, name, rel)
			}
			dumpRows.Close()
		}
		t.Fatalf("spec_changes after init = %d, want %d", n, changes)
	}
	if n := count(`SELECT count(*) FROM spec_configs`); n != 1 {
		t.Fatalf("spec_configs after init = %d, want 1", n)
	}

	// Иерархия: родитель каждой строки — родительский сегмент slug'а.
	hierarchyRows, err := db.Query(`
		SELECT c.capability_name, COALESCE(p.capability_name, '')
		FROM spec_capabilities c
		LEFT JOIN spec_capabilities p ON p.id = c.parent_id`)
	if err != nil {
		t.Fatalf("load hierarchy: %v", err)
	}
	hierarchy := map[string]string{}
	for hierarchyRows.Next() {
		var name, parent string
		if err := hierarchyRows.Scan(&name, &parent); err != nil {
			t.Fatalf("scan hierarchy: %v", err)
		}
		wantParent := ""
		if i := strings.LastIndex(name, "/"); i >= 0 {
			wantParent = name[:i]
		}
		if parent != wantParent {
			t.Fatalf("capability %q: parent = %q, want %q", name, parent, wantParent)
		}
		hierarchy[name] = parent
	}
	if err := hierarchyRows.Err(); err != nil {
		t.Fatalf("hierarchy rows: %v", err)
	}
	hierarchyRows.Close()
	if _, ok := hierarchy["a/f"]; !ok {
		t.Fatal("container «a/f» without own spec.md was not created")
	}

	before := specRelationsSnapshot(t, idx)
	hasPrefix := func(prefix string) bool {
		for _, line := range before {
			if strings.HasPrefix(line, prefix) {
				return true
			}
		}
		return false
	}
	if !hasPrefix("dep|a/b/c|a/b/d|") || !hasPrefix("dep|a/b/c|a/e|") {
		t.Fatalf("depends_on_capability from a/b/c not built: %v", before)
	}
	if !hasPrefix("chg|") {
		t.Fatalf("change_modifies not built: %v", before)
	}
	if !hasPrefix("ref|spec_capability|sql_procedure|") {
		t.Fatalf("references_code from capability not built: %v", before)
	}

	// В другом соединении удерживается advisory-лок строки «x/y».
	var configID int64
	if err := db.QueryRow(`SELECT id FROM spec_configs`).Scan(&configID); err != nil {
		t.Fatalf("read spec_config id: %v", err)
	}
	holder, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatalf("begin lock holder: %v", err)
	}
	t.Cleanup(func() { _ = holder.Rollback() })
	if _, err := holder.Exec(`SELECT pg_advisory_xact_lock(hashtextextended($1, 0))`, fmt.Sprintf("spec-config/%d/x/y", configID)); err != nil {
		t.Fatalf("hold advisory lock: %v", err)
	}

	// Изменённый spec.md: добавлено требование Y2.
	changedPath := filepath.Join(root, "openspec", "specs", "x", "y", "spec.md")
	if err := os.WriteFile(changedPath, []byte(convoySpecDoc("Y", "", "Y1", "Y2")), 0o644); err != nil {
		t.Fatalf("rewrite spec.md: %v", err)
	}
	stamp := time.Now().Add(5 * time.Second)
	if err := os.Chtimes(changedPath, stamp, stamp); err != nil {
		t.Fatalf("touch spec.md: %v", err)
	}

	updateCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	start := time.Now()
	updateStats, err := idx.UpdateCtx(updateCtx, root, true, 12)
	if err != nil {
		t.Fatalf("UpdateCtx under held advisory lock: %v", err)
	}
	if updateStats.Errors != 0 {
		t.Fatalf("UpdateCtx errors = %d, want 0", updateStats.Errors)
	}
	t.Logf("UpdateCtx under held advisory lock finished in %v", time.Since(start))

	if n := count(`SELECT count(*) FROM spec_requirements r JOIN spec_capabilities c ON c.id = r.capability_id WHERE c.capability_name = 'x/y'`); n != 2 {
		t.Fatalf("requirements of x/y after update = %d, want 2", n)
	}
	if n := count(`SELECT count(*) FROM spec_requirements`); n != 11 {
		t.Fatalf("total requirements after update = %d, want 11", n)
	}
	if n := count(`SELECT count(*) FROM spec_capabilities`); n != len(specs)+1 {
		t.Fatalf("spec_capabilities after update = %d, want %d", n, len(specs)+1)
	}
	if n := count(`SELECT count(*) FROM spec_changes`); n != changes {
		dumpRows, dumpErr := db.Query(`SELECT c.id, c.spec_config_id, c.change_name, c.file_id, f.rel_path FROM spec_changes c LEFT JOIN files f ON f.id = c.file_id ORDER BY c.id`)
		if dumpErr == nil {
			for dumpRows.Next() {
				var id, cfgID, fileID int64
				var name, rel string
				_ = dumpRows.Scan(&id, &cfgID, &name, &fileID, &rel)
				t.Logf("spec_changes row: id=%d config=%d name=%q file=%d rel=%q", id, cfgID, name, fileID, rel)
			}
			dumpRows.Close()
		}
		t.Fatalf("spec_changes after update = %d, want %d", n, changes)
	}
	if after := specRelationsSnapshot(t, idx); !reflect.DeepEqual(before, after) {
		t.Fatalf("spec relations changed after update:\nbefore = %v\nafter  = %v", before, after)
	}

	if err := holder.Rollback(); err != nil {
		t.Fatalf("release advisory lock: %v", err)
	}
}
