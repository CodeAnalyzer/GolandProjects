//go:build integration

package store_test

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"github.com/codebase/internal/store/testutil"
	"github.com/lib/pq"
)

// TestSpecFileIDIndexes_ExplainUsesIndex (change
// spec-mentions-incremental-resolve, задача 1.4): при enable_seqscan = off
// выборка упоминаний, сценариев и usecase'ов по списку file_id и каскадное
// удаление строки files обслуживаются индексами *_file_id, без Seq Scan по
// spec_code_mentions / spec_scenarios / spec_usecases.
func TestSpecFileIDIndexes_ExplainUsesIndex(t *testing.T) {
	db := testutil.Open(t)
	ctx := context.Background()
	scanID, err := db.CreateScanRun(ctx, "/repo")
	if err != nil {
		t.Fatalf("CreateScanRun: %v", err)
	}
	// Заполнение: одна строка files с упоминанием, сценарием и usecase.
	var fileID int64
	if err := db.QueryRow(`INSERT INTO files (scan_run_id, path, rel_path, extension, hash_sha256, modified_at) VALUES ($1, '/repo/a/spec.md', 'a/spec.md', 'md', 'h', NOW()) RETURNING id`, scanID).Scan(&fileID); err != nil {
		t.Fatalf("insert file: %v", err)
	}
	var cfgID, capID, reqID int64
	if err := db.QueryRow(`INSERT INTO spec_configs (product_name, root_dir, file_id) VALUES ('p', '/repo/a/openspec', $1) RETURNING id`, fileID).Scan(&cfgID); err != nil {
		t.Fatalf("insert spec_config: %v", err)
	}
	if err := db.QueryRow(`INSERT INTO spec_capabilities (file_id, spec_config_id, capability_name) VALUES ($1, $2, 'demo') RETURNING id`, fileID, cfgID).Scan(&capID); err != nil {
		t.Fatalf("insert capability: %v", err)
	}
	if err := db.QueryRow(`INSERT INTO spec_requirements (file_id, capability_id, requirement_name, body_text) VALUES ($1, $2, 'R', 'body') RETURNING id`, fileID, capID).Scan(&reqID); err != nil {
		t.Fatalf("insert requirement: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO spec_scenarios (file_id, requirement_id, scenario_name) VALUES ($1, $2, 'S')`, fileID, reqID); err != nil {
		t.Fatalf("insert scenario: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO spec_usecases (file_id, spec_config_id, usecase_name) VALUES ($1, $2, 'U')`, fileID, cfgID); err != nil {
		t.Fatalf("insert usecase: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO spec_code_mentions (file_id, source_type, source_id, mention_name, mention_kind, line_number) VALUES ($1, 'spec_capability', $2, 'Proc', 'procedure', 3)`, fileID, capID); err != nil {
		t.Fatalf("insert mention: %v", err)
	}

	if _, err := db.Exec(`SET enable_seqscan = off`); err != nil {
		t.Fatalf("SET enable_seqscan: %v", err)
	}
	defer func() { _, _ = db.Exec(`SET enable_seqscan = on`) }()

	cases := []struct {
		name     string
		query    string
		args     []interface{}
		wantIdx  string
		noSeqTab string
	}{
		{
			name:     "mentions by file_id",
			query:    `SELECT id, file_id FROM spec_code_mentions WHERE file_id = ANY($1)`,
			args:     []interface{}{pq.Array([]int64{fileID})},
			wantIdx:  "idx_spec_code_mentions_file_id",
			noSeqTab: "Seq Scan on spec_code_mentions",
		},
		{
			name:     "scenarios by file_id",
			query:    `SELECT id, requirement_id, scn_order FROM spec_scenarios WHERE file_id = $1`,
			args:     []interface{}{fileID},
			wantIdx:  "idx_spec_scenarios_file_id",
			noSeqTab: "Seq Scan on spec_scenarios",
		},
		{
			name:     "usecases by file_id",
			query:    `SELECT id FROM spec_usecases WHERE file_id = $1`,
			args:     []interface{}{fileID},
			wantIdx:  "idx_spec_usecases_file_id",
			noSeqTab: "Seq Scan on spec_usecases",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			plan := explainPlanParams(t, db, tc.query, tc.args...)
			if !strings.Contains(plan, tc.wantIdx) || !strings.Contains(plan, "Index") {
				t.Fatalf("план не использует %s:\n%s", tc.wantIdx, plan)
			}
			if strings.Contains(plan, tc.noSeqTab) {
				t.Fatalf("план содержит %s:\n%s", tc.noSeqTab, plan)
			}
		})
	}

	// Каскадное удаление строки files: обычный EXPLAIN DELETE не показывает
	// RI-запросы триггеров внешних ключей, поэтому проверяется план той
	// формы запроса, которую PostgreSQL выполняет для ON DELETE CASCADE
	// (ri_restrict.c: SELECT 1 FROM ONLY <table> x WHERE $1 = file_id
	// FOR KEY SHARE OF x) — для каждой таблицы с новым индексом.
	for _, table := range []string{"spec_code_mentions", "spec_scenarios", "spec_usecases"} {
		plan := explainPlanParams(t, db, fmt.Sprintf(`SELECT 1 FROM ONLY %s x WHERE $1 = file_id FOR KEY SHARE OF x`, table), fileID)
		if want := "idx_" + table + "_file_id"; !strings.Contains(plan, want) {
			t.Fatalf("RI-запрос каскадного удаления %s не использует %s:\n%s", table, want, plan)
		}
		if strings.Contains(plan, "Seq Scan on "+table) {
			t.Fatalf("RI-запрос каскадного удаления содержит Seq Scan по %s:\n%s", table, plan)
		}
	}
}
