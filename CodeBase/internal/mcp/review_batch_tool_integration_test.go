//go:build integration

package mcp

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/codebase/internal/store"
	"github.com/codebase/internal/store/testutil"
)

// batchFixture — SQL с гарантированным срабатыванием useSelectAll.
const batchFixture = "create procedure %s\nas\nbegin\n  select * from %s\nend\n"

// batchEnvelopeMirror — зеркало batch-конверта для чтения output-файла в тестах.
type batchEnvelopeMirror struct {
	Success       bool             `json:"success"`
	FormatVersion string           `json:"format_version"`
	Command       string           `json:"command"`
	Mode          string           `json:"mode"`
	Count         int              `json:"count"`
	Items         []map[string]any `json:"items"`
	Summary       struct {
		Total      int            `json:"total"`
		ByRule     map[string]int `json:"by_rule"`
		BySeverity map[string]int `json:"by_severity"`
	} `json:"summary"`
	Files struct {
		Total     int `json:"total"`
		Succeeded int `json:"succeeded"`
		Failed    int `json:"failed"`
		Results   []struct {
			File   string `json:"file"`
			Status string `json:"status"`
			Count  int    `json:"count"`
			Error  *struct {
				Code    string `json:"code"`
				Message string `json:"message"`
			} `json:"error"`
		} `json:"results"`
	} `json:"files"`
	Meta struct {
		Rules       []string `json:"rules"`
		MinSeverity int      `json:"min_severity"`
	} `json:"meta"`
}

// seedBatchFiles индексирует (напрямую в files) набор SQL-файлов и возвращает их пути.
func seedBatchFiles(t *testing.T, db *store.DB, dir string, names []string) []string {
	t.Helper()
	ctx := context.Background()
	t.Setenv("CODEBASE_DSINFO_ID", "")
	productID, err := db.GetOrCreateDSProductIDByName(ctx, "fa-mcp-batch")
	if err != nil {
		t.Fatalf("GetOrCreateDSProductIDByName: %v", err)
	}
	scanID, err := db.CreateScanRun(ctx, "/repo-mcp-batch")
	if err != nil {
		t.Fatalf("CreateScanRun: %v", err)
	}
	var branchID int64
	if err := db.QueryRow(`
		INSERT INTO ds_products_branch (ds_product_id, branch_name, branch_key, path, is_default)
		VALUES ($1, 'develop', 'develop', '/repo-mcp-batch/fa-mcp-batch/develop', TRUE) RETURNING id`,
		productID).Scan(&branchID); err != nil {
		t.Fatalf("insert branch: %v", err)
	}

	paths := make([]string, 0, len(names))
	for _, name := range names {
		path := filepath.Join(dir, name)
		content := "create procedure Proc" + strings.TrimSuffix(name, ".sql") + "\nas\nbegin\n  select * from t\nend\n"
		if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
			t.Fatalf("write %s: %v", path, err)
		}
		if _, err := db.Exec(`
			INSERT INTO files (scan_run_id, ds_product_id, ds_product_branch_id, path, rel_path, extension, size_bytes, hash_sha256, modified_at, encoding, language)
			VALUES ($1, $2, $3, $4, $4, 'sql', 1, $5, NOW(), 'CP866', 'SQL')`,
			scanID, productID, branchID, path, "h"+name); err != nil {
			t.Fatalf("insert file %s: %v", path, err)
		}
		paths = append(paths, path)
	}
	return paths
}

func writeBatchList(t *testing.T, dir string, paths []string) string {
	t.Helper()
	var sb strings.Builder
	for _, p := range paths {
		sb.WriteString(p + "\n")
	}
	list := filepath.Join(dir, "list.txt")
	if err := os.WriteFile(list, []byte(sb.String()), 0o644); err != nil {
		t.Fatalf("write list: %v", err)
	}
	return list
}

func readBatchEnvelope(t *testing.T, path string) batchEnvelopeMirror {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read output %s: %v", path, err)
	}
	var env batchEnvelopeMirror
	if err := json.Unmarshal(data, &env); err != nil {
		t.Fatalf("unmarshal output: %v\n%s", err, data)
	}
	if !strings.HasSuffix(string(data), "\n") {
		t.Fatalf("output не завершается переводом строки")
	}
	return env
}

// TestReviewBatchTool_SuccessAndOverwrite — успешный пакет + перезапись
// существующего output-файла (task 3.1).
func TestReviewBatchTool_SuccessAndOverwrite(t *testing.T) {
	db := testutil.Open(t)
	dir := t.TempDir()
	paths := seedBatchFiles(t, db, dir, []string{"A.sql", "B.sql"})
	list := writeBatchList(t, dir, paths)
	out := filepath.Join(dir, "out.json")
	if err := os.WriteFile(out, []byte("STALE CONTENT\n"), 0o644); err != nil {
		t.Fatalf("write stale output: %v", err)
	}

	registry := buildToolRegistry(db)
	tool, ok := registry["codebase_review_sql_batch"]
	if !ok {
		t.Fatal("codebase_review_sql_batch не зарегистрирован")
	}
	resp, err := tool.Handler(context.Background(), map[string]interface{}{
		"files":       list,
		"output_path": out,
	})
	if err != nil {
		t.Fatalf("handler: %v", err)
	}

	// Инлайн-ответ: только счётчики и агрегаты.
	inline, ok := resp.(reviewBatchInline)
	if !ok {
		t.Fatalf("inline response type = %T, want reviewBatchInline", resp)
	}
	if inline.Total != 2 || inline.Succeeded != 2 || inline.Failed != 0 {
		t.Fatalf("inline = %#v", inline)
	}
	if inline.Findings < 1 {
		t.Fatalf("inline.Findings = %d, want >= 1", inline.Findings)
	}
	if inline.OutputFile != out {
		t.Fatalf("inline.OutputFile = %q, want %q", inline.OutputFile, out)
	}
	if len(inline.ByRule) == 0 || len(inline.BySeverity) == 0 {
		t.Fatalf("inline агрегаты пусты: %#v", inline)
	}

	// Output-файл: CLI-совместимый конверт, STALE перезаписан.
	env := readBatchEnvelope(t, out)
	if !env.Success || env.Mode != "batch" || env.Command != "review" || env.FormatVersion != "1.0" {
		t.Fatalf("envelope header = %#v", env)
	}
	if env.Files.Total != 2 || env.Files.Succeeded != 2 || env.Files.Failed != 0 {
		t.Fatalf("envelope files = %#v", env.Files)
	}
	if len(env.Files.Results) != 2 {
		t.Fatalf("files.results = %d, want 2", len(env.Files.Results))
	}
	for _, r := range env.Files.Results {
		if r.Status != "ok" || r.Error != nil {
			t.Fatalf("file result = %#v", r)
		}
	}
	if env.Count != inline.Findings || env.Count < 1 {
		t.Fatalf("envelope count = %d, inline findings = %d", env.Count, inline.Findings)
	}
	if len(env.Items) != env.Count {
		t.Fatalf("items = %d, count = %d", len(env.Items), env.Count)
	}
	// meta: нормализованный min_severity (3), rules отсутствует (omitempty).
	if env.Meta.MinSeverity != 3 {
		t.Fatalf("meta.min_severity = %d, want 3", env.Meta.MinSeverity)
	}
	if env.Meta.Rules != nil {
		t.Fatalf("meta.rules = %#v, want nil", env.Meta.Rules)
	}

	stale, err := os.ReadFile(out)
	if err != nil || strings.Contains(string(stale), "STALE") {
		t.Fatalf("output не перезаписан: %v", err)
	}
}

// TestReviewBatchTool_PartialSuccess — ошибки файлов не ломают вызов (task 3.1).
func TestReviewBatchTool_PartialSuccess(t *testing.T) {
	db := testutil.Open(t)
	dir := t.TempDir()
	paths := seedBatchFiles(t, db, dir, []string{"A.sql"})
	missing := filepath.Join(dir, "Missing.sql")
	list := writeBatchList(t, dir, []string{paths[0], missing})
	out := filepath.Join(dir, "out.json")

	registry := buildToolRegistry(db)
	tool := registry["codebase_review_sql_batch"]
	resp, err := tool.Handler(context.Background(), map[string]interface{}{
		"files":       list,
		"output_path": out,
	})
	if err != nil {
		t.Fatalf("частичный успех не должен быть tool-error: %v", err)
	}

	inline, ok := resp.(reviewBatchInline)
	if !ok {
		t.Fatalf("inline response type = %T", resp)
	}
	if inline.Total != 2 || inline.Succeeded != 1 || inline.Failed != 1 {
		t.Fatalf("inline = %#v", inline)
	}

	env := readBatchEnvelope(t, out)
	if env.Success {
		t.Fatal("envelope success = true, want false при failed > 0")
	}
	if len(env.Files.Results) != 2 {
		t.Fatalf("files.results = %d", len(env.Files.Results))
	}
	if env.Files.Results[1].Status != "error" || env.Files.Results[1].Error == nil || env.Files.Results[1].Error.Code == "" {
		t.Fatalf("результат отсутствующего файла = %#v", env.Files.Results[1])
	}
	// Findings успешного файла включены.
	if env.Count < 1 || len(env.Items) < 1 {
		t.Fatalf("findings успешного файла потеряны: count=%d items=%d", env.Count, len(env.Items))
	}
	if env.Files.Results[0].Status != "ok" {
		t.Fatalf("первый файл = %#v", env.Files.Results[0])
	}
}

// TestReviewBatchTool_MinSeverityAndRules — опции прокидываются: rules/min_severity.
func TestReviewBatchTool_MinSeverityAndRules(t *testing.T) {
	db := testutil.Open(t)
	dir := t.TempDir()
	paths := seedBatchFiles(t, db, dir, []string{"A.sql"})
	list := writeBatchList(t, dir, paths)
	out := filepath.Join(dir, "out.json")

	registry := buildToolRegistry(db)
	tool := registry["codebase_review_sql_batch"]
	if _, err := tool.Handler(context.Background(), map[string]interface{}{
		"files":        list,
		"output_path":  out,
		"rules":        []interface{}{"useSelectAll"},
		"min_severity": float64(0), // нормализация → 3
	}); err != nil {
		t.Fatalf("handler: %v", err)
	}
	env := readBatchEnvelope(t, out)
	if env.Meta.MinSeverity != 3 {
		t.Fatalf("meta.min_severity = %d, want 3 (нормализация)", env.Meta.MinSeverity)
	}
	if len(env.Meta.Rules) != 1 || env.Meta.Rules[0] != "useSelectAll" {
		t.Fatalf("meta.rules = %#v", env.Meta.Rules)
	}

	// Неизвестное правило — ошибка валидации, output не пишется.
	out2 := filepath.Join(dir, "out2.json")
	if _, err := tool.Handler(context.Background(), map[string]interface{}{
		"files":       list,
		"output_path": out2,
		"rules":       []interface{}{"noSuchRule"},
	}); err == nil || !strings.Contains(err.Error(), "noSuchRule") {
		t.Fatalf("err = %v, want unknown rule", err)
	}
	if _, statErr := os.Stat(out2); statErr == nil {
		t.Fatal("output создан при ошибке валидации rules")
	}
}
