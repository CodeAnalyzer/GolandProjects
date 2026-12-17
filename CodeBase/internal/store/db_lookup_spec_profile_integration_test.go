//go:build integration

package store_test

import (
	"context"
	"encoding/json"
	"strings"
	"testing"

	"github.com/codebase/internal/store/testutil"
)

// explainNode — подмножество EXPLAIN (ANALYZE, FORMAT JSON) для проверки плана.
type explainNode struct {
	NodeType    string        `json:"Node Type"`
	IndexName   string        `json:"Index Name"`
	ActualRows  float64       `json:"Actual Rows"`
	Relation    string        `json:"Relation Name"`
	Plans       []explainNode `json:"Plans"`
	IndexCond   string        `json:"Index Cond"`
	Filter      string        `json:"Filter"`
	TotalCost   float64       `json:"Total Cost"`
	ScanMethod  string        `json:"Scan Method"` // Index Only Scan
}

func walkPlan(n explainNode, fn func(explainNode)) {
	fn(n)
	for _, c := range n.Plans {
		walkPlan(c, fn)
	}
}

// TestDetectSpecDirectories_ScopeByRootPrefix — детекция audit/adr по префиксу
// корня (change optimize-spec-profiles-detection): файлы корня видимы
// независимо от scan_run_id (config.yaml — другой прогон), сегментный regex
// (`auditor`, `adr-spec` не считаются), диапазон использует
// idx_files_lower_rel_path и читает только файлы под корнем (5 000
// посторонних строк с тем же scan_run_id не влияют), интервал диапазона
// эквивалентен префиксному условию (collation-сторож).
func TestDetectSpecDirectories_ScopeByRootPrefix(t *testing.T) {
	db := testutil.Open(t)
	ctx := context.Background()

	var runs []int64
	for i := 0; i < 3; i++ {
		var id int64
		if err := db.QueryRow(`INSERT INTO scan_runs (root_path, status) VALUES ('repo', 'completed') RETURNING id`).Scan(&id); err != nil {
			t.Fatalf("insert scan run: %v", err)
		}
		runs = append(runs, id)
	}
	insertFile := func(run int64, relPath string) {
		t.Helper()
		if _, err := db.Exec(`
			INSERT INTO files (scan_run_id, path, rel_path, extension, hash_sha256, modified_at)
			VALUES ($1, $2, $2, '.md', $2, NOW())`, run, relPath); err != nil {
			t.Fatalf("insert file %s: %v", relPath, err)
		}
	}

	const root = "products/a/openspec"
	insertFile(runs[0], root+"/audit/x.md")            // audit — сегмент
	insertFile(runs[1], root+"/specs/auditor/spec.md") // audit — подстрока, не сегмент
	insertFile(runs[1], root+"/specs/x/adr-spec.md")   // adr — подстрока, не сегмент
	insertFile(runs[1], root+"/docs/adr/y.md")         // adr — сегмент
	insertFile(runs[2], root+"/config.yaml")           // config.yaml — третий прогон
	// 5 000 посторонних файлов с тем же scan_run_id, что config.yaml, вне корня.
	if _, err := db.Exec(`
		INSERT INTO files (scan_run_id, path, rel_path, extension, hash_sha256, modified_at)
		SELECT $1, 'other/dir/file_' || g || '.md', 'other/dir/file_' || g || '.md', '.md', 'h' || g, NOW()
		FROM generate_series(1, 5000) g`, runs[2]); err != nil {
		t.Fatalf("insert noise: %v", err)
	}

	hasAudit, hasADR, err := db.DetectSpecDirectories(ctx, root)
	if err != nil {
		t.Fatalf("DetectSpecDirectories: %v", err)
	}
	if !hasAudit || !hasADR {
		t.Fatalf("root a: audit=%v adr=%v, want true/true (files of other runs must be visible)", hasAudit, hasADR)
	}

	// Нормализация корня: регистр и хвостовой '/' не влияют на результат.
	if a, d, err := db.DetectSpecDirectories(ctx, "Products/A/Openspec/"); err != nil || !a || !d {
		t.Fatalf("uppercase root with trailing slash: audit=%v adr=%v err=%v", a, d, err)
	}

	// Соседний корень с тем же префиксом-началом — пуст.
	if a, d, err := db.DetectSpecDirectories(ctx, "products/a/openspec2"); err != nil || a || d {
		t.Fatalf("sibling root: audit=%v adr=%v err=%v, want false/false", a, d, err)
	}

	// Только подстроки (auditor, adr-spec) — оба признака false.
	const rootB = "products/b/openspec"
	insertFile(runs[1], rootB+"/specs/auditor/spec.md")
	insertFile(runs[1], rootB+"/docs/adr-spec/x.md")
	if a, d, err := db.DetectSpecDirectories(ctx, rootB); err != nil || a || d {
		t.Fatalf("substring-only root: audit=%v adr=%v err=%v, want false/false", a, d, err)
	}

	// Кириллица в корне и пути: смещение SUBSTRING в рунах (utf8.RuneCountInString)
	// соответствует символьной семантике PostgreSQL — байтовая и символьная
	// длина здесь расходятся, кейс защищает рунный расчёт от регресса.
	const rootRu = "продукты/а/openspec"
	insertFile(runs[1], rootRu+"/audit/x.md")
	insertFile(runs[1], rootRu+"/docs/adr/y.md")
	if a, d, err := db.DetectSpecDirectories(ctx, rootRu); err != nil || !a || !d {
		t.Fatalf("cyrillic root: audit=%v adr=%v err=%v, want true/true", a, d, err)
	}
	if a, d, err := db.DetectSpecDirectories(ctx, "Продукты/А/Openspec/"); err != nil || !a || !d {
		t.Fatalf("cyrillic root uppercase with trailing slash: audit=%v adr=%v err=%v, want true/true", a, d, err)
	}
	// Кириллический корень без каталогов — false/false (смещение не «съедает»
	// первый символ сегмента и не захватывает чужие пути).
	const rootRuEmpty = "продукты/б/openspec"
	insertFile(runs[1], rootRuEmpty+"/specs/x/spec.md")
	if a, d, err := db.DetectSpecDirectories(ctx, rootRuEmpty); err != nil || a || d {
		t.Fatalf("cyrillic root without dirs: audit=%v adr=%v err=%v, want false/false", a, d, err)
	}

	// Пустой корень — false/false; без SQL: счётчик вызовов запроса детекции в
	// pg_stat_statements не растёт (проверяется, только если расширение
	// доступно в кластере; иначе — только ранний возврат в коде).
	for _, empty := range []string{"", "/", "\\"} {
		if a, d, err := db.DetectSpecDirectories(ctx, empty); err != nil || a || d {
			t.Fatalf("empty root %q: audit=%v adr=%v err=%v, want false/false", empty, a, d, err)
		}
	}
	var hasPSS bool
	if err := db.QueryRow(`SELECT to_regclass('pg_stat_statements') IS NOT NULL`).Scan(&hasPSS); err != nil {
		t.Fatalf("check pg_stat_statements: %v", err)
	}
	if !hasPSS {
		t.Log("pg_stat_statements is not available: 'no SQL for empty root' is covered by the early return only")
	} else {
		detectCalls := func() int64 {
			var n int64
			if err := db.QueryRow(`SELECT COALESCE(sum(calls), 0) FROM pg_stat_statements
				WHERE dbid = (SELECT oid FROM pg_database WHERE datname = current_database())
				  AND query ~* 'bool_or\(root_rel_path'`).Scan(&n); err != nil {
				t.Fatalf("read pg_stat_statements: %v", err)
			}
			return n
		}
		before := detectCalls()
		for _, empty := range []string{"", "/", "\\"} {
			if _, _, err := db.DetectSpecDirectories(ctx, empty); err != nil {
				t.Fatalf("empty root %q: %v", empty, err)
			}
		}
		if after := detectCalls(); after != before {
			t.Fatalf("empty root must not run the detection query: calls %d -> %d", before, after)
		}
	}

	// План: индексный скан по idx_files_lower_rel_path, фактические строки —
	// только файлы под корнем (5), а не 5 000 посторонних с тем же scan_run_id.
	var plan string
	if err := db.QueryRow(`EXPLAIN (ANALYZE, FORMAT JSON)
		SELECT COALESCE(bool_or(root_rel_path ~* '(^|/)audit(/|$)'), false),
		       COALESCE(bool_or(root_rel_path ~* '(^|/)adr(/|$)'), false)
		FROM (
			SELECT SUBSTRING(f.rel_path, $2::int) AS root_rel_path
			FROM files f
			WHERE LOWER(f.rel_path) >= $1 || '/' AND LOWER(f.rel_path) < $1 || '0'
		) scoped`, strings.ToLower(root), len(root)+2).Scan(&plan); err != nil {
		t.Fatalf("explain: %v", err)
	}
	var doc []struct {
		Plan explainNode `json:"Plan"`
	}
	if err := json.Unmarshal([]byte(plan), &doc); err != nil || len(doc) != 1 {
		t.Fatalf("parse explain: %v (%s)", err, plan)
	}
	indexSeen := false
	walkPlan(doc[0].Plan, func(n explainNode) {
		if n.IndexName == "idx_files_lower_rel_path" {
			indexSeen = true
			if n.ActualRows > 10 {
				t.Fatalf("index scan returned %v rows, want only files under root (≈5): %s", n.ActualRows, plan)
			}
		}
		if n.Relation == "files" && n.NodeType == "Seq Scan" {
			t.Fatalf("seq scan on files in plan: %s", plan)
		}
	})
	if !indexSeen {
		t.Fatalf("plan does not use idx_files_lower_rel_path: %s", plan)
	}

	// Эквивалентность интервала [root/, root0) префиксному условию — сторож
	// collation (design D1): для корня, «шумного» каталога и кириллического корня.
	for _, r := range []string{root, "other/dir", "products", rootRu, rootRuEmpty} {
		var byRange, byPrefix int64
		lr := strings.ToLower(r)
		if err := db.QueryRow(`SELECT count(*) FROM files WHERE LOWER(rel_path) >= $1 || '/' AND LOWER(rel_path) < $1 || '0'`, lr).Scan(&byRange); err != nil {
			t.Fatal(err)
		}
		if err := db.QueryRow(`SELECT count(*) FROM files WHERE left(lower(rel_path), char_length($1) + 1) = $1 || '/'`, lr).Scan(&byPrefix); err != nil {
			t.Fatal(err)
		}
		if byRange != byPrefix {
			t.Fatalf("range/prefix mismatch for %q: %d vs %d — collation invariant broken", r, byRange, byPrefix)
		}
	}
}
