package cmd

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/codebase/internal/indexer"
)

// withUpdateFlags устанавливает флаги update на время теста и восстанавливает.
func withUpdateFlags(t *testing.T, modified bool, path, files string) {
	t.Helper()
	oldModified, oldPath, oldFiles := onlyModified, updatePath, updateFiles
	onlyModified, updatePath, updateFiles = modified, path, files
	t.Cleanup(func() {
		onlyModified, updatePath, updateFiles = oldModified, oldPath, oldFiles
	})
}

func TestBuildUpdateScope_Full(t *testing.T) {
	withUpdateFlags(t, true, "", "")
	scope, err := buildUpdateScope(`D:\repo`)
	if err != nil {
		t.Fatalf("full scope: %v", err)
	}
	if scope.Kind != indexer.WalkScopeFull {
		t.Fatalf("scope kind = %q, want full", scope.Kind)
	}
	if got := scope.String(); got != "full" {
		t.Fatalf("scope string = %q, want full", got)
	}
}

func TestBuildUpdateScope_FlagsConflicts(t *testing.T) {
	cases := []struct {
		name     string
		modified bool
		path     string
		files    string
		want     string
	}{
		{"files and path", true, "sub", "list.txt", "mutually exclusive"},
		{"full rebuild with path", false, "sub", "", "incompatible"},
		{"full rebuild with files", false, "", "list.txt", "incompatible"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			withUpdateFlags(t, tc.modified, tc.path, tc.files)
			_, err := buildUpdateScope(`D:\repo`)
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("err = %v, want contains %q", err, tc.want)
			}
		})
	}
}

func TestBuildUpdateScope_FilesList(t *testing.T) {
	listPath := filepath.Join(t.TempDir(), "list.txt")
	if err := os.WriteFile(listPath, []byte("D:/repo/fa/Proc.sql\n# comment\nD:/repo/fa/Other.sql\n"), 0o644); err != nil {
		t.Fatalf("write list: %v", err)
	}

	withUpdateFlags(t, true, "", listPath)
	scope, err := buildUpdateScope(`D:\repo`)
	if err != nil {
		t.Fatalf("files scope: %v", err)
	}
	if scope.Kind != indexer.WalkScopeFiles {
		t.Fatalf("scope kind = %q, want files", scope.Kind)
	}
	if len(scope.RawPaths) != 2 {
		t.Fatalf("raw paths = %v, want 2 entries", scope.RawPaths)
	}
	if !strings.Contains(scope.String(), "files:2") {
		t.Fatalf("scope string = %q, want files:2", scope.String())
	}

	// Пустой список — ошибка.
	emptyPath := filepath.Join(t.TempDir(), "empty.txt")
	if err := os.WriteFile(emptyPath, []byte("# только комментарий\n"), 0o644); err != nil {
		t.Fatalf("write empty list: %v", err)
	}
	withUpdateFlags(t, true, "", emptyPath)
	if _, err := buildUpdateScope(`D:\repo`); err == nil || !strings.Contains(err.Error(), "empty") {
		t.Fatalf("empty list err = %v, want empty-list error", err)
	}

	// Несуществующий файл списка — ошибка.
	withUpdateFlags(t, true, "", filepath.Join(t.TempDir(), "missing.txt"))
	if _, err := buildUpdateScope(`D:\repo`); err == nil {
		t.Fatalf("missing list: err = nil, want error")
	}
}

func TestBuildUpdateScope_PathScope(t *testing.T) {
	root := t.TempDir()
	// Каталог скоупа с другим регистром корневого префикса, чем root-путь
	// теста: канонизация должна снапнуть префикс к identityRoot.
	repoDir := filepath.Join(root, "fa-contracts")
	if err := os.MkdirAll(repoDir, 0o755); err != nil {
		t.Fatalf("mkdir repo: %v", err)
	}

	// -p внутрь корня: dir-скоуп, путь канонизирован (префикс — регистр
	// identityRoot, регистр компонентов ниже — дисковый).
	withUpdateFlags(t, true, filepath.ToSlash(repoDir), "")
	scope, err := buildUpdateScope(root)
	if err != nil {
		t.Fatalf("dir scope: %v", err)
	}
	if scope.Kind != indexer.WalkScopeDir {
		t.Fatalf("scope kind = %q, want dir", scope.Kind)
	}
	want := filepath.ToSlash(repoDir)
	if scope.Dir != want {
		t.Fatalf("scope dir = %q, want %q", scope.Dir, want)
	}

	// -p == корню (другим регистром) — полный скоуп, не ошибка.
	withUpdateFlags(t, true, strings.ToUpper(filepath.ToSlash(root)), "")
	scope, err = buildUpdateScope(root)
	if err != nil {
		t.Fatalf("dir == root: %v", err)
	}
	if scope.Kind != indexer.WalkScopeFull {
		t.Fatalf("dir == root scope kind = %q, want full", scope.Kind)
	}

	// -p вне корня — ошибка (регистронезависимо).
	outside := filepath.Join(t.TempDir(), "elsewhere")
	if err := os.MkdirAll(outside, 0o755); err != nil {
		t.Fatalf("mkdir outside: %v", err)
	}
	withUpdateFlags(t, true, filepath.ToSlash(outside), "")
	if _, err := buildUpdateScope(root); err == nil || !strings.Contains(err.Error(), "outside root") {
		t.Fatalf("outside root err = %v, want outside-root error", err)
	}

	// Несуществующий каталог — ошибка.
	withUpdateFlags(t, true, filepath.Join(filepath.ToSlash(root), "missing-dir"), "")
	if _, err := buildUpdateScope(root); err == nil || !strings.Contains(err.Error(), "does not exist") {
		t.Fatalf("missing dir err = %v, want does-not-exist error", err)
	}
}

func TestBuildUpdateScope_PathCaseMismatch(t *testing.T) {
	// Каталог скоупа, набранный другим регистром root_path — не ошибка,
	// регистр приводится к identityRoot (сценарий дельты file-walking).
	root := t.TempDir()
	repoDir := filepath.Join(root, "fa-contracts")
	if err := os.MkdirAll(repoDir, 0o755); err != nil {
		t.Fatalf("mkdir repo: %v", err)
	}
	mismatched := strings.ToUpper(filepath.ToSlash(root)) + "/fa-contracts"
	withUpdateFlags(t, true, mismatched, "")
	scope, err := buildUpdateScope(root)
	if err != nil {
		t.Fatalf("case mismatch: %v", err)
	}
	if scope.Kind != indexer.WalkScopeDir {
		t.Fatalf("scope kind = %q, want dir", scope.Kind)
	}
	if scope.Dir != filepath.ToSlash(repoDir) {
		t.Fatalf("scope dir = %q, want %q (identityRoot case)", scope.Dir, filepath.ToSlash(repoDir))
	}
}

func TestUpdateFlagsRegistered(t *testing.T) {
	for _, flag := range []string{"modified", "path", "files", "parallel"} {
		if updateCmd.Flags().Lookup(flag) == nil {
			t.Errorf("update: flag --%s not registered", flag)
		}
	}
}
