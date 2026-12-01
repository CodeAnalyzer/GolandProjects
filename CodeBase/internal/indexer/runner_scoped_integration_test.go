//go:build integration

package indexer

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// writeFileScoped/mkdirScoped/removeFileScoped — локальные хелперы файла
// (writeFile уже занят в reconcile-тестах).
func writeFileScoped(path, content string) error {
	return os.WriteFile(path, []byte(content), 0o644)
}

func mkdirScoped(path string) error {
	return os.MkdirAll(path, 0o755)
}

func removeFileScoped(path string) error {
	return os.Remove(path)
}

// flipCasePath инвертирует регистр букв пути — эмуляция записи списка другим
// регистром, чем на диске.
func flipCasePath(path string) string {
	return strings.Map(func(r rune) rune {
		switch {
		case r >= 'a' && r <= 'z':
			return r - 32
		case r >= 'A' && r <= 'Z':
			return r + 32
		default:
			return r
		}
	}, path)
}

// fileRow — минимальная проекция строки files для проверок скоупированных
// прогонов: id поколения, rel_path и хеш содержимого.
type fileRow struct {
	id      int64
	relPath string
	hash    string
}

func latestFileRow(t *testing.T, idx *Indexer, path string) fileRow {
	t.Helper()
	var row fileRow
	err := idx.db.QueryRow(`
		SELECT id, COALESCE(rel_path, ''), COALESCE(hash_sha256, '')
		FROM files
		WHERE path = $1
		ORDER BY id DESC
		LIMIT 1
	`, filepath.ToSlash(path)).Scan(&row.id, &row.relPath, &row.hash)
	if err != nil {
		t.Fatalf("latest row for %s: %v", path, err)
	}
	return row
}

func fileRowCount(t *testing.T, idx *Indexer, path string) int {
	t.Helper()
	var n int
	if err := idx.db.QueryRow(`SELECT count(*) FROM files WHERE path = $1`, filepath.ToSlash(path)).Scan(&n); err != nil {
		t.Fatalf("count rows for %s: %v", path, err)
	}
	return n
}

func lastScanRunRoot(t *testing.T, idx *Indexer) string {
	t.Helper()
	var root string
	if err := idx.db.QueryRow(`SELECT root_path FROM scan_runs ORDER BY id DESC LIMIT 1`).Scan(&root); err != nil {
		t.Fatalf("last scan run: %v", err)
	}
	return root
}

// TestUpdatePathScope — каталог -p внутри чекаута: rel_path остаётся
// относительно корня конфигурации (не каталога обхода), scan_runs.root_path —
// корень конфигурации, атрибуция продукт/линия — из discovery по корню
// (без псевдопродукта), поколение изменённого файла сменяется единственной
// строкой.
func TestUpdatePathScope(t *testing.T) {
	if !gitAvailable() {
		t.Skip("git is not in PATH")
	}
	ctx := context.Background()
	root := t.TempDir()
	repoDir := seedGitSource(t, root, "fa-contracts", "fa-contracts", "develop", "CREATE PROCEDURE DevelopProc AS RETURN 0\n")
	procPath := filepath.Join(repoDir, "Proc.sql")

	idx := newDiscoveryIndexer(t, []string{"*.sql"})
	if _, err := idx.UpdateCtx(ctx, root, true, 1); err != nil {
		t.Fatalf("baseline update: %v", err)
	}
	baseline := latestFileRow(t, idx, procPath)
	if baseline.relPath != "fa-contracts/Proc.sql" {
		t.Fatalf("baseline rel_path = %q, want fa-contracts/Proc.sql", baseline.relPath)
	}

	// Изменение файла в скоупе -p (новая длина — обход pre-filter).
	if err := writeFileScoped(procPath, "CREATE PROCEDURE DevelopProc AS RETURN 100\n"); err != nil {
		t.Fatalf("modify proc: %v", err)
	}

	stats, err := idx.UpdateScopedStartedAt(ctx, root, DirWalkScope(repoDir), true, 1, time.Now())
	if err != nil {
		t.Fatalf("dir-scope update: %v", err)
	}
	if stats.FilesIndexed != 1 {
		t.Fatalf("dir-scope indexed %d files, want 1 (только файл каталога)", stats.FilesIndexed)
	}

	// rel_path — identity-relative: прежний -p писал бы "Proc.sql".
	row := latestFileRow(t, idx, procPath)
	if row.relPath != "fa-contracts/Proc.sql" {
		t.Fatalf("dir-scope rel_path = %q, want fa-contracts/Proc.sql", row.relPath)
	}
	if row.hash == baseline.hash {
		t.Fatalf("dir-scope did not index new content (hash unchanged)")
	}
	if n := fileRowCount(t, idx, procPath); n != 1 {
		t.Fatalf("dir-scope left %d generations, want 1", n)
	}
	if lastScanRunRoot(t, idx) != root {
		t.Fatalf("scan_runs.root_path = %q, want %q", lastScanRunRoot(t, idx), root)
	}

	// Атрибуция из discovery по identity-корню: реальный продукт и линия,
	// псевдопродукт не создаётся.
	var product, branchKey string
	if err := idx.db.QueryRow(`
		SELECT p.product_name, b.branch_key
		FROM files f
		JOIN ds_products p ON p.id = f.ds_product_id
		JOIN ds_products_branch b ON b.id = f.ds_product_branch_id
		WHERE f.id = $1
	`, row.id).Scan(&product, &branchKey); err != nil {
		t.Fatalf("file not bound: %v", err)
	}
	if product != "fa-contracts" || branchKey != "develop" {
		t.Fatalf("dir-scope binding: product=%q branch=%q", product, branchKey)
	}
	var pseudo int
	if err := idx.db.QueryRow(`SELECT count(*) FROM ds_products WHERE product_name <> 'fa-contracts' AND product_name LIKE 'fa-contracts%'`).Scan(&pseudo); err != nil {
		t.Fatalf("count pseudoproducts: %v", err)
	}
	if pseudo != 0 {
		t.Fatalf("pseudoproducts created: %d", pseudo)
	}
}

// TestUpdatePathScope_BackfillHeal — legacy-строки, испорченные прежними
// -p-прогонами (rel_path от каталога обхода, псевдопродукт, линия NULL),
// с неизменным mtime+size лечатся скоупированным прогоном без
// переиндексации содержимого: rel_path — скоупированным backfill'ом (D5a),
// атрибуция — discovery-backfill'ом по identity-корню (D6).
func TestUpdatePathScope_BackfillHeal(t *testing.T) {
	if !gitAvailable() {
		t.Skip("git is not in PATH")
	}
	ctx := context.Background()
	root := t.TempDir()
	repoDir := seedGitSource(t, root, "fa-contracts", "fa-contracts", "develop", "CREATE PROCEDURE DevelopProc AS RETURN 0\n")
	procPath := filepath.Join(repoDir, "Proc.sql")

	idx := newDiscoveryIndexer(t, []string{"*.sql"})
	if _, err := idx.UpdateCtx(ctx, root, true, 1); err != nil {
		t.Fatalf("baseline update: %v", err)
	}
	baseline := latestFileRow(t, idx, procPath)

	// Порча атрибуции и rel_path «прошлым -p-прогоном»: файл не читается
	// (mtime+size совпадают — pre-filter пропустит), строка — прежняя.
	legacyProductID, err := idx.db.GetOrCreateDSProductIDByName(ctx, "fa-contracts-11017")
	if err != nil {
		t.Fatalf("legacy product: %v", err)
	}
	if _, err := idx.db.Exec(`
		UPDATE files SET rel_path = 'Proc.sql', ds_product_id = $1, ds_product_branch_id = NULL
		WHERE id = $2
	`, legacyProductID, baseline.id); err != nil {
		t.Fatalf("corrupt legacy row: %v", err)
	}

	if _, err := idx.UpdateScopedStartedAt(ctx, root, DirWalkScope(repoDir), true, 1, time.Now()); err != nil {
		t.Fatalf("dir-scope update: %v", err)
	}

	// Строка та же (нового поколения нет), содержимое не переиндексировано.
	row := latestFileRow(t, idx, procPath)
	if row.id != baseline.id {
		t.Fatalf("heal created new generation: id %d → %d, want same", baseline.id, row.id)
	}
	if row.hash != baseline.hash {
		t.Fatalf("heal reindexed content (hash changed)")
	}
	if row.relPath != "fa-contracts/Proc.sql" {
		t.Fatalf("rel_path not healed: %q, want fa-contracts/Proc.sql", row.relPath)
	}
	var product, branchKey string
	if err := idx.db.QueryRow(`
		SELECT p.product_name, b.branch_key
		FROM files f
		JOIN ds_products p ON p.id = f.ds_product_id
		JOIN ds_products_branch b ON b.id = f.ds_product_branch_id
		WHERE f.id = $1
	`, row.id).Scan(&product, &branchKey); err != nil {
		t.Fatalf("row not re-bound: %v", err)
	}
	if product != "fa-contracts" || branchKey != "develop" {
		t.Fatalf("binding not healed: product=%q branch=%q", product, branchKey)
	}
}

// TestUpdateFiles — пакетный прогон --files: канонизация относительных
// записей от корня, new/modified файлы индексируются, ветка удаления
// отсутствующих не выполняется (строки вне списка и отсутствующие на диске
// строки списка живут), путь вне корня — per-file ошибка без остановки,
// повторный прогон другим регистром — канонизация к дисковому регистру без
// дублирования поколений.
func TestUpdateFiles(t *testing.T) {
	if !gitAvailable() {
		t.Skip("git is not in PATH")
	}
	ctx := context.Background()
	root := t.TempDir()
	repoDir := seedGitSource(t, root, "fa-contracts", "fa-contracts", "develop", "CREATE PROCEDURE DevelopProc AS RETURN 0\n")
	procPath := filepath.Join(repoDir, "Proc.sql")
	newProcPath := filepath.Join(repoDir, "NewProc.sql")

	// Файлы вне git-источника: обычный каталог в корне.
	miscDir := filepath.Join(root, "misc")
	if err := mkdirScoped(miscDir); err != nil {
		t.Fatalf("mkdir misc: %v", err)
	}
	otherPath := filepath.Join(miscDir, "Other.sql")
	other2Path := filepath.Join(miscDir, "Other2.sql")
	if err := writeFileScoped(otherPath, "CREATE PROCEDURE OtherProc AS RETURN 0\n"); err != nil {
		t.Fatalf("write other: %v", err)
	}
	if err := writeFileScoped(other2Path, "CREATE PROCEDURE Other2Proc AS RETURN 0\n"); err != nil {
		t.Fatalf("write other2: %v", err)
	}

	idx := newDiscoveryIndexer(t, []string{"*.sql"})
	if _, err := idx.UpdateCtx(ctx, root, true, 1); err != nil {
		t.Fatalf("baseline update: %v", err)
	}
	otherBaseline := latestFileRow(t, idx, otherPath)
	other2Baseline := latestFileRow(t, idx, other2Path)

	// Изменение файла списка, новый файл списка и отсутствующие на диске.
	if err := writeFileScoped(procPath, "CREATE PROCEDURE DevelopProc AS RETURN 100\n"); err != nil {
		t.Fatalf("modify proc: %v", err)
	}
	if err := writeFileScoped(newProcPath, "CREATE PROCEDURE NewProc AS RETURN 0\n"); err != nil {
		t.Fatalf("write new proc: %v", err)
	}
	if err := removeFileScoped(otherPath); err != nil {
		t.Fatalf("remove other: %v", err)
	}
	if err := removeFileScoped(other2Path); err != nil {
		t.Fatalf("remove other2: %v", err)
	}
	outsidePath := filepath.Join(t.TempDir(), "Outside.sql")
	if err := writeFileScoped(outsidePath, "CREATE PROCEDURE OutsideProc AS RETURN 0\n"); err != nil {
		t.Fatalf("write outside: %v", err)
	}

	// Список: абсолютный путь нового файла + его же относительная запись
	// (дедуп после канонизации — одна строка files), относительная запись
	// изменённого файла, отсутствующий на диске путь с индексированной
	// строкой, путь вне корня.
	rawPaths := []string{
		filepath.ToSlash(newProcPath),
		filepath.ToSlash(filepath.Join("fa-contracts", "NewProc.sql")),
		filepath.ToSlash(filepath.Join("fa-contracts", "Proc.sql")),
		filepath.ToSlash(other2Path),
		filepath.ToSlash(outsidePath),
	}
	stats, err := idx.UpdateScopedStartedAt(ctx, root, FilesWalkScope(rawPaths), true, 1, time.Now())
	if err != nil {
		t.Fatalf("files-scope update: %v", err)
	}

	// Изменённый и новый файлы — новые поколения, rel_path identity-relative.
	procRow := latestFileRow(t, idx, procPath)
	if procRow.relPath != "fa-contracts/Proc.sql" {
		t.Fatalf("proc rel_path = %q, want fa-contracts/Proc.sql", procRow.relPath)
	}
	if n := fileRowCount(t, idx, procPath); n != 1 {
		t.Fatalf("proc generations = %d, want 1", n)
	}
	newRow := latestFileRow(t, idx, newProcPath)
	if newRow.relPath != "fa-contracts/NewProc.sql" {
		t.Fatalf("new proc rel_path = %q, want fa-contracts/NewProc.sql", newRow.relPath)
	}
	if n := fileRowCount(t, idx, newProcPath); n != 1 {
		t.Fatalf("new proc (abs + rel запись в списке) generations = %d, want 1 (дедуп после канонизации)", n)
	}
	if stats.FilesAdded != 1 || stats.FilesIndexed != 2 {
		t.Fatalf("files-scope: added=%d indexed=%d, want 1/2", stats.FilesAdded, stats.FilesIndexed)
	}

	// Ветка удаления отсутствующих не выполняется: строка списка, чей файл
	// исчез с диска, и строка вне списка живут.
	if n := fileRowCount(t, idx, otherPath); n != 1 {
		t.Fatalf("other (deleted from disk, not in list) rows = %d, want 1 (no removal)", n)
	}
	if row := latestFileRow(t, idx, otherPath); row.id != otherBaseline.id {
		t.Fatalf("other row replaced: id %d → %d", otherBaseline.id, row.id)
	}
	if row := latestFileRow(t, idx, other2Path); row.id != other2Baseline.id {
		t.Fatalf("other2 row (in list, absent on disk) replaced: id %d → %d", other2Baseline.id, row.id)
	}

	// Путь вне корня — per-file ошибка, прогон не остановлен.
	if stats.Errors < 2 {
		t.Fatalf("files-scope errors = %d, want >= 2 (outside root + absent on disk)", stats.Errors)
	}
	if lastScanRunRoot(t, idx) != root {
		t.Fatalf("scan_runs.root_path = %q, want %q", lastScanRunRoot(t, idx), root)
	}

	// Повторный прогон тем же списком другим регистром: канонизация
	// приводит к дисковому регистру, pre-filter пропускает — поколение одно.
	flipped := flipCasePath(filepath.ToSlash(newProcPath))
	repeatPaths := []string{flipped}
	repeatStats, err := idx.UpdateScopedStartedAt(ctx, root, FilesWalkScope(repeatPaths), true, 1, time.Now())
	if err != nil {
		t.Fatalf("repeat files-scope update: %v", err)
	}
	if n := fileRowCount(t, idx, newProcPath); n != 1 {
		t.Fatalf("repeat run left %d generations, want 1", n)
	}
	if repeatStats.PreFilteredFiles < 1 {
		t.Fatalf("repeat run did not pre-filter (preFiltered=%d)", repeatStats.PreFilteredFiles)
	}
}
