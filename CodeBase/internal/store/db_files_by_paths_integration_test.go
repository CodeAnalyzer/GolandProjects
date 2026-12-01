//go:build integration

package store_test

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"github.com/codebase/internal/model"
	"github.com/codebase/internal/store"
	"github.com/codebase/internal/store/testutil"
	"github.com/lib/pq"
)

// TestGetLatestFilesByPaths (change update-files-batch): последнее поколение
// по списку точных путей — то же DISTINCT ON (path) ORDER BY path, id DESC,
// что и GetLatestFilesByRootPath; ToSlash-нормализация входа; пути вне
// индекса — просто отсутствуют в карте; пустой список — пустая карта
// без запроса.
func TestGetLatestFilesByPaths(t *testing.T) {
	db := testutil.Open(t)
	ctx := context.Background()

	root := `D:/repo/fa-contracts`
	// Два поколения одного пути: должно победить последнее (больший id).
	seedFiles(t, db, root+`/a.sql`)
	seedFiles(t, db, root+`/a.sql`)
	seedFiles(t, db, root+`/sub/b.sql`)
	seedFiles(t, db, `D:/outside/c.sql`) // не в списке

	var latestID int64
	if err := db.QueryRow(`SELECT id FROM files WHERE path = $1 ORDER BY id DESC LIMIT 1`, root+`/a.sql`).Scan(&latestID); err != nil {
		t.Fatalf("latest id: %v", err)
	}

	files, err := db.GetLatestFilesByPaths(ctx, []string{
		root + `/a.sql`,
		root + `/sub/b.sql`,
		`D:/repo/missing.sql`, // нет в индексе
	})
	if err != nil {
		t.Fatalf("GetLatestFilesByPaths: %v", err)
	}
	if len(files) != 2 {
		t.Fatalf("files = %d, want 2: %v", len(files), keysOfFileMap(files))
	}
	if got := files[root+`/a.sql`]; got == nil || got.ID != latestID {
		t.Fatalf("a.sql generation = %+v, want id %d", got, latestID)
	}
	if files[root+`/sub/b.sql`] == nil {
		t.Fatalf("b.sql отсутствует в результате: %v", keysOfFileMap(files))
	}

	// Backslash-форма входа нормализуется ToSlash.
	files, err = db.GetLatestFilesByPaths(ctx, []string{`D:\repo\fa-contracts\a.sql`})
	if err != nil {
		t.Fatalf("GetLatestFilesByPaths (backslash): %v", err)
	}
	if len(files) != 1 || files[root+`/a.sql`] == nil {
		t.Fatalf("backslash-нормализация: %v", keysOfFileMap(files))
	}

	// Пустой список — пустая карта без ошибки.
	files, err = db.GetLatestFilesByPaths(ctx, nil)
	if err != nil {
		t.Fatalf("GetLatestFilesByPaths(nil): %v", err)
	}
	if len(files) != 0 {
		t.Fatalf("nil paths = %v, want empty", keysOfFileMap(files))
	}
}

// TestGetLatestFilesByPaths_PlanUsesIdx — канарейка sargable-предиката
// (change update-files-batch): path = ANY(...) при enable_seqscan=off
// обслуживается idx_files_path (доступность индекса планировщику,
// а не выбор по стоимости).
func TestGetLatestFilesByPaths_PlanUsesIdx(t *testing.T) {
	db := testutil.Open(t)

	paths := make([]string, 0, 122)
	for i := 0; i < 120; i++ {
		paths = append(paths, fmt.Sprintf("D:/bulk/dir%03d/file.sql", i))
	}
	paths = append(paths, "D:/bulk/narrow/a.sql", "D:/bulk/narrow/b.sql")
	seedFiles(t, db, paths...)

	if _, err := db.Exec(`SET enable_seqscan = off`); err != nil {
		t.Fatalf("SET enable_seqscan: %v", err)
	}
	defer func() { _, _ = db.Exec(`SET enable_seqscan = on`) }()

	var plan strings.Builder
	rows, err := db.Query(`
		EXPLAIN SELECT id FROM files WHERE path = ANY($1)
	`, pq.Array([]string{"D:/bulk/narrow/a.sql", "D:/bulk/narrow/b.sql"}))
	if err != nil {
		t.Fatalf("EXPLAIN: %v", err)
	}
	defer rows.Close()
	for rows.Next() {
		var line string
		if err := rows.Scan(&line); err != nil {
			t.Fatalf("scan plan line: %v", err)
		}
		plan.WriteString(line)
		plan.WriteString("\n")
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("plan rows: %v", err)
	}

	if !strings.Contains(plan.String(), "idx_files_path") {
		t.Fatalf("план path = ANY(...) не использует idx_files_path:\n%s", plan.String())
	}
	if !strings.Contains(plan.String(), "Index") {
		t.Fatalf("план не содержит Index Scan/Bitmap Index Scan:\n%s", plan.String())
	}
}

func keysOfFileMap(m map[string]*model.File) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	return out
}

// TestBackfillRelPaths (change update-files-batch, D5a): порченая строка
// rel_path (эмит от подкаталога — дефект -p) получает канонический
// substr от identity-корня без переиндексации содержимого; повторный
// вызов — no-op (IS DISTINCT FROM); by-paths форма точечно чинит только
// перечисленные пути.
func TestBackfillRelPaths(t *testing.T) {
	db := testutil.Open(t)
	ctx := context.Background()

	root := `D:/repo/fa`
	// Порченые строки: rel_path записан от подкаталога
	// (fa-contracts/Source/A.sql → 'Source/A.sql').
	seedFileWithRelPath(t, db, root+`/fa-contracts/Source/A.sql`, `Source/A.sql`)
	seedFileWithRelPath(t, db, root+`/fa-contracts/B.sql`, `fa-contracts/B.sql`) // корректная
	seedFileWithRelPath(t, db, root+`/fa-payments/P.sql`, `P.sql`)               // порченая

	n, err := db.BackfillRelPathsByRoot(ctx, root, root)
	if err != nil {
		t.Fatalf("BackfillRelPathsByRoot: %v", err)
	}
	if n != 2 {
		t.Fatalf("backfilled = %d, want 2 (только IS DISTINCT FROM)", n)
	}
	assertRelPath(t, db, root+`/fa-contracts/Source/A.sql`, `fa-contracts/Source/A.sql`)
	assertRelPath(t, db, root+`/fa-contracts/B.sql`, `fa-contracts/B.sql`)
	assertRelPath(t, db, root+`/fa-payments/P.sql`, `fa-payments/P.sql`)

	// Повторный вызов — no-op.
	n, err = db.BackfillRelPathsByRoot(ctx, root, root)
	if err != nil {
		t.Fatalf("BackfillRelPathsByRoot (repeat): %v", err)
	}
	if n != 0 {
		t.Fatalf("repeat backfilled = %d, want 0", n)
	}

	// Dir-скоуп: substr — от identity-корня, скоуп строк — LIKE каталога:
	// чинятся только строки каталога, но rel_path — identity-relative.
	seedFileWithRelPath(t, db, root+`/fa-contracts/Source/E.sql`, `E.sql`)
	seedFileWithRelPath(t, db, root+`/fa-payments/Q.sql`, `Q.sql`)
	n, err = db.BackfillRelPathsByRoot(ctx, root, root+`/fa-contracts`)
	if err != nil {
		t.Fatalf("BackfillRelPathsByRoot (dir): %v", err)
	}
	if n != 1 {
		t.Fatalf("dir backfilled = %d, want 1", n)
	}
	assertRelPath(t, db, root+`/fa-contracts/Source/E.sql`, `fa-contracts/Source/E.sql`)
	// Вне каталога скоупа не тронута.
	assertRelPath(t, db, root+`/fa-payments/Q.sql`, `Q.sql`)

	// By-paths форма: новая порченая строка чинится точечно.
	seedFileWithRelPath(t, db, root+`/fa-cards/C.sql`, `C.sql`)
	seedFileWithRelPath(t, db, root+`/fa-cards/D.sql`, `C.sql`) // порченая и вне списка
	n, err = db.BackfillRelPathsByPaths(ctx, root, []string{root + `/fa-cards/C.sql`})
	if err != nil {
		t.Fatalf("BackfillRelPathsByPaths: %v", err)
	}
	if n != 1 {
		t.Fatalf("backfilled by paths = %d, want 1", n)
	}
	assertRelPath(t, db, root+`/fa-cards/C.sql`, `fa-cards/C.sql`)
	// Вне списка не тронута.
	assertRelPath(t, db, root+`/fa-cards/D.sql`, `C.sql`)
}

func seedFileWithRelPath(t *testing.T, db *store.DB, path, relPath string) {
	t.Helper()
	var scanID int64
	if err := db.QueryRow(`INSERT INTO scan_runs (root_path, status) VALUES ('/seed', 'done') RETURNING id`).Scan(&scanID); err != nil {
		t.Fatalf("insert scan run: %v", err)
	}
	if _, err := db.Exec(`
		INSERT INTO files (scan_run_id, path, rel_path, extension, hash_sha256, modified_at, encoding, language)
		VALUES ($1, $2, $3, '.sql', 'h', NOW(), '', '')
	`, scanID, path, relPath); err != nil {
		t.Fatalf("insert file %s (rel %s): %v", path, relPath, err)
	}
}

func assertRelPath(t *testing.T, db *store.DB, path, wantRel string) {
	t.Helper()
	var got string
	if err := db.QueryRow(`SELECT rel_path FROM files WHERE path = $1`, path).Scan(&got); err != nil {
		t.Fatalf("select rel_path %s: %v", path, err)
	}
	if got != wantRel {
		t.Fatalf("rel_path(%s) = %q, want %q", path, got, wantRel)
	}
}
