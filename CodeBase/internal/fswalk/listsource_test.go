package fswalk

import (
	"context"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
)

// flipCase — возвращает вариант пути с инвертированным регистром
// компонентов (для тестов регистронезависимого матчинга).
func flipCase(path string) string {
	var b strings.Builder
	for _, r := range path {
		if r >= 'a' && r <= 'z' {
			b.WriteRune(r - 32)
		} else if r >= 'A' && r <= 'Z' {
			b.WriteRune(r + 32)
		} else {
			b.WriteRune(r)
		}
	}
	return b.String()
}

// TestCanonicalizeList — резолв относительных, регистронесовпадение,
// заякоренный префикс identityRoot, несуществующий хвост, дедуп.
func TestCanonicalizeList(t *testing.T) {
	root := t.TempDir()
	writeTestFile(t, filepath.Join(root, "Sub", "A.sql"), "select 1")
	// Каталог с фактическим регистром Fa-Contracts.
	writeTestFile(t, filepath.Join(root, "Fa-Contracts", "Src", "B.sql"), "select 2")

	// identityRoot в «регистре конфигурации», отличном от диска.
	cfgRoot := flipCase(root)

	cases := []struct {
		name  string
		paths []string
	}{
		{name: "абсолютный с другим регистром", paths: []string{cfgRoot + "\\sub\\a.sql"}},
		{name: "относительная запись", paths: []string{"sub/a.sql"}},
		{name: "относительная с другим регистром", paths: []string{"SUB\\A.SQL"}},
		{name: "глубже с другим регистром", paths: []string{root + "\\FA-CONTRACTS\\src\\b.sql"}},
	}

	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			got, errs := CanonicalizeList(c.paths, root)
			if len(errs) != 0 {
				t.Fatalf("CanonicalizeList errors: %v", errs)
			}
			wantPrefix := filepath.ToSlash(root) + "/"
			if len(got) != 1 || !strings.HasPrefix(got[0], wantPrefix) {
				t.Fatalf("paths = %#v, want one under %s", got, wantPrefix)
			}
		})
	}

	// Заякоренность: префикс identityRoot — дословно в регистре конфигурации,
	// компоненты ниже — в фактическом регистре диска.
	got, errs := CanonicalizeList([]string{cfgRoot + "\\sub\\a.sql"}, cfgRoot)
	if len(errs) != 0 {
		t.Fatalf("CanonicalizeList errors: %v", errs)
	}
	if len(got) != 1 {
		t.Fatalf("paths = %#v, want 1", got)
	}
	want := filepath.ToSlash(cfgRoot) + "/Sub/A.sql"
	if got[0] != want {
		t.Fatalf("canonical = %q, want %q (identityRoot prefix verbatim, disk case below)", got[0], want)
	}

	// Несуществующий хвост сохраняется как записан (канонизируется
	// длиннейший существующий префикс).
	got, errs = CanonicalizeList([]string{root + "\\Sub\\Missing\\X.sql"}, root)
	if len(errs) != 0 {
		t.Fatalf("CanonicalizeList errors: %v", errs)
	}
	if len(got) != 1 || got[0] != filepath.ToSlash(root)+"/Sub/Missing/X.sql" {
		t.Fatalf("non-existent tail = %#v", got)
	}

	// Дедуп после канонизации: относительная + абсолютная запись одного
	// файла → один канонический путь (порядок первого вхождения).
	got, errs = CanonicalizeList([]string{"sub/a.sql", root + "\\SUB\\A.sql", "sub\\a.sql"}, root)
	if len(errs) != 0 {
		t.Fatalf("CanonicalizeList errors: %v", errs)
	}
	if len(got) != 1 {
		t.Fatalf("dedup = %#v, want 1 entry", got)
	}

	// Путь вне корня — per-file ошибка, не блокирует остальные.
	got, errs = CanonicalizeList([]string{root + "\\Sub\\A.sql", root + "\\..\\Outside\\x.sql"}, root)
	if len(got) != 1 {
		t.Fatalf("paths = %#v, want 1 (outside filtered)", got)
	}
	if len(errs) != 1 || !strings.Contains(errs[0].Error(), "outside root") {
		t.Fatalf("errs = %v, want one outside-root error", errs)
	}

	// Повторный прогон того же списка — стабильные ключи.
	got2, _ := CanonicalizeList([]string{"sub/a.sql"}, root)
	if len(got2) != 1 || got2[0] != got[0] {
		t.Fatalf("unstable canonicalization: %#v vs %#v", got2, got)
	}
}

// TestCanonicalizeList_ConfigRootCaseMismatch — root_path в конфиге другим
// регистром, чем на диске: канонизированный путь совпадает с path, который
// записал бы Walker (WalkDir сохраняет корень как передан — префикс
// identityRoot дословно, хвост — фактический регистр диска).
func TestCanonicalizeList_ConfigRootCaseMismatch(t *testing.T) {
	root := t.TempDir()
	writeTestFile(t, filepath.Join(root, "Sub", "A.sql"), "select 1")
	cfgRoot := flipCase(root)

	got, errs := CanonicalizeList([]string{cfgRoot + "\\Sub\\A.sql"}, cfgRoot)
	if len(errs) != 0 {
		t.Fatalf("CanonicalizeList errors: %v", errs)
	}
	want := filepath.ToSlash(cfgRoot) + "/Sub/A.sql"
	if len(got) != 1 || got[0] != want {
		t.Fatalf("canonical = %#v, want [%s]", got, want)
	}
}

func TestIsPathWithin(t *testing.T) {
	cases := []struct {
		sub, root string
		want      bool
	}{
		{`D:\FA\fa-contracts`, `D:\FA`, true},
		{`D:\FA`, `D:\FA`, true},
		{`d:\fa\fa-contracts`, `D:\FA`, true},               // регистр
		{`D:\FA\fa-contracts`, `d:/fa`, true},               // смешанные сепараторы
		{`D:\FAx\file.sql`, `D:\FA`, false},                 // граница компоненты
		{`C:\FA\fa-contracts`, `D:\FA`, false},              // другой том
		{`D:\FA`, `D:\FA\fa-contracts`, false},              // корень выше
		{`D:\FA\fa-contracts-2`, `D:\FA\fa-contracts`, false}, // общий префикс, не родитель
	}
	for _, c := range cases {
		if got := IsPathWithin(c.sub, c.root); got != c.want {
			t.Fatalf("IsPathWithin(%q, %q) = %v, want %v", c.sub, c.root, got, c.want)
		}
	}
}

// TestListSource_Basics — идентичность FileInfo с Walker, несуществующие
// пути, неподдерживаемое расширение, вне-корневой путь.
func TestListSource_Basics(t *testing.T) {
	root := t.TempDir()
	writeTestFile(t, filepath.Join(root, "Sub", "A.sql"), "select 1")

	// Эталон: тот же файл через Walker полного режима.
	walker := NewWalker(root, root, nil, nil)
	walkerFiles := walkAll(t, walker)
	if len(walkerFiles) != 1 {
		t.Fatalf("walker files = %#v, want 1", walkerFiles)
	}
	ref := walkerFiles[0]

	paths, errs := CanonicalizeList([]string{filepath.Join(root, "Sub", "A.sql")}, root)
	if len(errs) != 0 {
		t.Fatalf("CanonicalizeList errors: %v", errs)
	}

	src := NewListSource(root, paths, nil, nil)
	files := walkAll(t, src)
	if len(files) != 1 {
		t.Fatalf("list source files = %#v, want 1", files)
	}
	got := files[0]
	if got.Path != ref.Path || got.RelPath != ref.RelPath || got.Hash != ref.Hash ||
		got.Encoding != ref.Encoding || got.Language != ref.Language || got.Extension != ref.Extension ||
		got.Size != ref.Size || got.IsGenerated != ref.IsGenerated || got.EncodingRefined != ref.EncodingRefined {
		t.Fatalf("FileInfo differs from Walker: got %+v, want %+v", got, ref)
	}
	if !got.ModifiedAt.Equal(ref.ModifiedAt) {
		t.Fatalf("ModifiedAt = %v, want %v", got.ModifiedAt, ref.ModifiedAt)
	}
	if !reflect.DeepEqual(got.Content, ref.Content) {
		t.Fatal("Content differs from Walker")
	}
}

// TestListSource_MissingPaths — несуществующий путь поддерживаемого
// расширения — per-file ошибка; неподдерживаемого — skip без ошибки.
func TestListSource_MissingPaths(t *testing.T) {
	root := t.TempDir()
	writeTestFile(t, filepath.Join(root, "A.sql"), "select 1")

	src := NewListSource(root, []string{
		filepath.ToSlash(filepath.Join(root, "A.sql")),
		filepath.ToSlash(filepath.Join(root, "Missing.sql")), // поддерживаемое, несуществует
		filepath.ToSlash(filepath.Join(root, "Missing.txt")), // неподдерживаемое, несуществует
	}, nil, nil)
	filesCh, errsCh := src.WalkParallelCtx(context.Background(), 2)

	var files []FileInfo
	for f := range filesCh {
		files = append(files, f)
	}
	var errs []error
	for err := range errsCh {
		if err != nil {
			errs = append(errs, err)
		}
	}
	if len(files) != 1 || files[0].RelPath != "A.sql" {
		t.Fatalf("files = %#v, want A.sql only", files)
	}
	if len(errs) != 1 || !strings.Contains(errs[0].Error(), "failed to stat") {
		t.Fatalf("errs = %v, want one stat error", errs)
	}
}

// TestListSource_PreFilter — совпадение mtime+size → FileInfo с Hash=""
// и без Content.
func TestListSource_PreFilter(t *testing.T) {
	root := t.TempDir()
	file := filepath.Join(root, "A.sql")
	writeTestFile(t, file, "select 1")
	info, err := os.Stat(file)
	if err != nil {
		t.Fatalf("stat: %v", err)
	}

	paths, _ := CanonicalizeList([]string{file}, root)
	src := NewListSource(root, paths, nil, nil)
	src.SetPreFilter(map[string]FileFingerprint{
		filepath.ToSlash(file): {Size: info.Size(), ModTime: info.ModTime()},
	})
	files := walkAll(t, src)
	if len(files) != 1 {
		t.Fatalf("files = %#v, want 1", files)
	}
	got := files[0]
	if got.Hash != "" {
		t.Fatalf("Hash = %q, want empty (pre-filter marker)", got.Hash)
	}
	if got.Content != nil {
		t.Fatal("Content is not nil, want no disk read")
	}
	if got.Size != info.Size() || !got.ModifiedAt.Equal(info.ModTime()) {
		t.Fatalf("metadata = %+v, want from stat", got)
	}
}

// TestListSource_ExtPriorityOverExistence — порядок «расширение →
// существование»: несуществующий путь неподдерживаемого расширения не
// порождает stat-ошибку.
func TestListSource_ExtPriorityOverExistence(t *testing.T) {
	root := t.TempDir()
	src := NewListSource(root, []string{filepath.ToSlash(filepath.Join(root, "Nope.txt"))}, nil, nil)
	filesCh, errsCh := src.WalkParallelCtx(context.Background(), 1)
	var count int
	for range filesCh {
		count++
	}
	for err := range errsCh {
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
	}
	if count != 0 {
		t.Fatalf("files = %d, want 0", count)
	}
}

// TestListSource_MissingPathsPatternScope — несуществующие пути вне скоупа
// паттернов прогона (вне include-паттернов / под exclude) пропускаются без
// stat-ошибки: расширенный список прогона не индексировал бы их и для
// существующих файлов. Несуществующий путь в скоупе — per-file stat-ошибка.
func TestListSource_MissingPathsPatternScope(t *testing.T) {
	root := t.TempDir()

	src := NewListSource(root, []string{
		filepath.ToSlash(filepath.Join(root, "Missing.h")),        // вне include (*.sql)
		filepath.ToSlash(filepath.Join(root, "backup", "M2.sql")), // под exclude
		filepath.ToSlash(filepath.Join(root, "Missing.sql")),      // в скоупе — stat-ошибка
	}, []string{"*.sql"}, []string{"backup/*"})
	filesCh, errsCh := src.WalkParallelCtx(context.Background(), 2)

	for range filesCh {
	}
	var errs []error
	for err := range errsCh {
		if err != nil {
			errs = append(errs, err)
		}
	}
	if len(errs) != 1 || !strings.Contains(errs[0].Error(), "failed to stat") {
		t.Fatalf("errs = %v, want one stat error (Missing.sql only)", errs)
	}
}

// TestListSource_Filters — include/exclude применяются к identity-relative
// rel_path.
func TestListSource_Filters(t *testing.T) {
	root := t.TempDir()
	writeTestFile(t, filepath.Join(root, "Sub", "A.sql"), "select 1")
	writeTestFile(t, filepath.Join(root, "Sub", "B.txt"), "skip")
	writeTestFile(t, filepath.Join(root, "backup", "C.sql"), "skip")

	paths, _ := CanonicalizeList([]string{
		filepath.Join(root, "Sub", "A.sql"),
		filepath.Join(root, "Sub", "B.txt"),
		filepath.Join(root, "backup", "C.sql"),
	}, root)
	src := NewListSource(root, paths, []string{"*.sql"}, []string{"backup/*"})
	files := walkAll(t, src)
	if len(files) != 1 || files[0].RelPath != "Sub/A.sql" {
		t.Fatalf("files = %#v, want Sub/A.sql only", files)
	}
}
