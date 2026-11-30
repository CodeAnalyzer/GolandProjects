package mcp

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/codebase/internal/config"
)

// TestReviewBatchTool_Registry — инструмент зарегистрирован, схема содержит
// ключевые поля, required корректен, описание осмысленное (task 2.5).
func TestReviewBatchTool_Registry(t *testing.T) {
	tool, ok := toolRegistry["codebase_review_sql_batch"]
	if !ok {
		t.Fatal("codebase_review_sql_batch отсутствует в toolRegistry")
	}
	if tool.Definition.Name != "codebase_review_sql_batch" {
		t.Fatalf("name = %q", tool.Definition.Name)
	}
	for _, keyword := range []string{"batch", "output_path", "review_timeout_sec"} {
		if !strings.Contains(tool.Definition.Description, keyword) {
			t.Fatalf("description не содержит %q: %s", keyword, tool.Definition.Description)
		}
	}
	if len(tool.Definition.Description) < 100 {
		t.Fatalf("description подозрительно короткая: %q", tool.Definition.Description)
	}

	schema := tool.Definition.InputSchema
	props, ok := schema["properties"].(map[string]interface{})
	if !ok {
		t.Fatalf("inputSchema без properties: %#v", schema)
	}
	for _, key := range []string{"files", "output_path", "rules", "min_severity", "dsinfo_id"} {
		if _, ok := props[key]; !ok {
			t.Fatalf("inputSchema.properties не содержит %q: %#v", key, props)
		}
	}
	required, ok := schema["required"].([]string)
	if !ok || len(required) != 2 || required[0] != "files" || required[1] != "output_path" {
		t.Fatalf("required = %#v, want [files output_path]", schema["required"])
	}

	files := props["files"].(map[string]interface{})
	if files["type"] != "string" {
		t.Fatalf("files.type = %#v, want string", files["type"])
	}
	rules := props["rules"].(map[string]interface{})
	if rules["type"] != "array" {
		t.Fatalf("rules.type = %#v, want array", rules["type"])
	}
}

// TestReviewBatchTool_Profiles — профиль review отдаёт оба review-инструмента
// и базовые; query/rti/trc их не содержат (task 3.3).
func TestReviewBatchTool_Profiles(t *testing.T) {
	review, err := buildToolRegistryForProfile(nil, "review")
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := review["codebase_review_sql"]; !ok {
		t.Fatal("profile review не содержит codebase_review_sql")
	}
	if _, ok := review["codebase_review_sql_batch"]; !ok {
		t.Fatal("profile review не содержит codebase_review_sql_batch")
	}
	if _, ok := review["codebase_ping"]; !ok {
		t.Fatal("profile review не содержит базовый codebase_ping")
	}

	for _, profile := range []string{"query", "rti", "trc"} {
		registry, err := buildToolRegistryForProfile(nil, profile)
		if err != nil {
			t.Fatal(err)
		}
		if _, ok := registry["codebase_review_sql_batch"]; ok {
			t.Fatalf("profile %s содержит codebase_review_sql_batch", profile)
		}
		if _, ok := registry["codebase_review_sql"]; ok {
			t.Fatalf("profile %s содержит codebase_review_sql", profile)
		}
	}
}

// TestReviewBatchTool_MissingList — отсутствующий файл-список: tool-error.
func TestReviewBatchTool_MissingList(t *testing.T) {
	tool := toolRegistry["codebase_review_sql_batch"]
	dir := t.TempDir()
	_, err := tool.Handler(context.Background(), map[string]interface{}{
		"files":       filepath.Join(dir, "missing-list.txt"),
		"output_path": filepath.Join(dir, "out.json"),
	})
	if err == nil || !strings.Contains(err.Error(), "missing-list.txt") {
		t.Fatalf("err = %v, want ошибка отсутствия файла-списка", err)
	}
}

// TestReviewBatchTool_EmptyList — существующий, но пустой список: tool-error,
// output-файл не создаётся.
func TestReviewBatchTool_EmptyList(t *testing.T) {
	tool := toolRegistry["codebase_review_sql_batch"]
	dir := t.TempDir()
	list := filepath.Join(dir, "list.txt")
	if err := os.WriteFile(list, []byte("# only comments\n\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	out := filepath.Join(dir, "out.json")
	_, err := tool.Handler(context.Background(), map[string]interface{}{
		"files":       list,
		"output_path": out,
	})
	if err == nil || !strings.Contains(err.Error(), "empty") {
		t.Fatalf("err = %v, want ошибка пустого списка", err)
	}
	if _, statErr := os.Stat(out); statErr == nil {
		t.Fatal("output-файл создан при пустом списке")
	}
}

// TestReviewBatchTool_MissingOutputDir — родительский каталог output_path
// не существует: tool-error, output не создаётся.
func TestReviewBatchTool_MissingOutputDir(t *testing.T) {
	tool := toolRegistry["codebase_review_sql_batch"]
	dir := t.TempDir()
	list := filepath.Join(dir, "list.txt")
	if err := os.WriteFile(list, []byte("a.sql\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	out := filepath.Join(dir, "no-such-dir", "out.json")
	_, err := tool.Handler(context.Background(), map[string]interface{}{
		"files":       list,
		"output_path": out,
	})
	if err == nil || !strings.Contains(err.Error(), "output") {
		t.Fatalf("err = %v, want ошибка отсутствия родительского каталога", err)
	}
	if _, statErr := os.Stat(out); statErr == nil {
		t.Fatal("output-файл создан при отсутствующем каталоге")
	}
}

// TestReviewBatchTool_MissingRequiredArgs — required-параметры.
func TestReviewBatchTool_MissingRequiredArgs(t *testing.T) {
	tool := toolRegistry["codebase_review_sql_batch"]
	dir := t.TempDir()
	for name, args := range map[string]map[string]interface{}{
		"без files":       {"output_path": filepath.Join(dir, "out.json")},
		"без output_path": {"files": filepath.Join(dir, "list.txt")},
	} {
		if _, err := tool.Handler(context.Background(), args); err == nil {
			t.Fatalf("%s: ожидается ошибка", name)
		}
	}
}

// TestReviewBatchTimeout_Formula — формула review_timeout_sec × N,
// включая nil-конфиг (default 120), явный 0 (без ограничения) и N <= 0.
func TestReviewBatchTimeout_Formula(t *testing.T) {
	cases := []struct {
		name     string
		cfg      *config.Config
		files    int
		expected time.Duration
	}{
		{"nil cfg default", nil, 10, 1200 * time.Second},
		{"nil review_timeout_sec", &config.Config{}, 10, 1200 * time.Second},
		{"явный 120", &config.Config{MCP: config.MCPConfig{ReviewTimeoutSec: intSec(120)}}, 10, 1200 * time.Second},
		{"явный 60 x 3", &config.Config{MCP: config.MCPConfig{ReviewTimeoutSec: intSec(60)}}, 3, 180 * time.Second},
		{"явный 0 без ограничения", &config.Config{MCP: config.MCPConfig{ReviewTimeoutSec: intSec(0)}}, 100, 0},
		{"один файл", &config.Config{MCP: config.MCPConfig{ReviewTimeoutSec: intSec(120)}}, 1, 120 * time.Second},
		{"ноль файлов", nil, 0, 0},
		{"отрицательное число файлов", nil, -1, 0},
	}
	for _, c := range cases {
		if got := reviewBatchTimeout(c.cfg, c.files); got != c.expected {
			t.Fatalf("%s: reviewBatchTimeout = %v, want %v", c.name, got, c.expected)
		}
	}
}

// TestTimeoutForTool_ReviewSQLBatch — pin-тест: статическая обёртка
// timeoutForTool для пакетного инструмента обязана возвращать 0 (иначе
// default-ветка даст query_timeout_sec и обрежет пакет).
func TestTimeoutForTool_ReviewSQLBatch(t *testing.T) {
	if got := timeoutForTool("codebase_review_sql_batch", &config.Config{}); got != 0 {
		t.Fatalf("timeoutForTool(nil-поля таймаутов) = %v, want 0", got)
	}
	if got := timeoutForTool("codebase_review_sql_batch", &config.Config{MCP: config.MCPConfig{ReviewTimeoutSec: intSec(120), QueryTimeoutSec: intSec(30)}}); got != 0 {
		t.Fatalf("timeoutForTool(явные таймауты) = %v, want 0", got)
	}
	// Одиночный инструмент не затронут.
	if got := timeoutForTool("codebase_review_sql", &config.Config{MCP: config.MCPConfig{ReviewTimeoutSec: intSec(120)}}); got != 120*time.Second {
		t.Fatalf("timeoutForTool(codebase_review_sql) = %v, want 120s", got)
	}
}
