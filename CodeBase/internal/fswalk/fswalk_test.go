package fswalk

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"testing"
	"time"

	"golang.org/x/text/encoding/charmap"
)

func TestPatternToRegexp(t *testing.T) {
	tests := []struct {
		name    string
		pattern string
		match   string
		miss    string
	}{
		{name: "extension", pattern: "*.sql", match: "test.sql", miss: "test.pas"},
		{name: "directory", pattern: "temp/*", match: "temp/file.sql", miss: "other/file.sql"},
		{name: "question", pattern: "file?.h", match: "file1.h", miss: "file10.h"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			re := patternToRegexp(tt.pattern)
			if re == nil {
				t.Fatalf("patternToRegexp returned nil")
			}
			if !re.MatchString(tt.match) {
				t.Fatalf("regexp for %q must match %q", tt.pattern, tt.match)
			}
			if re.MatchString(tt.miss) {
				t.Fatalf("regexp for %q must not match %q", tt.pattern, tt.miss)
			}
		})
	}
}

func TestWalkerIncludeExclude(t *testing.T) {
	w := NewWalker("root", "root", []string{"*.sql", "src/*.pas"}, []string{"*.bak", "temp/*"})

	if !w.isIncluded("query.sql") {
		t.Fatalf("expected query.sql to be included")
	}
	if !w.isIncluded("src/unit.pas") {
		t.Fatalf("expected src/unit.pas to be included")
	}
	if w.isIncluded("readme.txt") {
		t.Fatalf("expected readme.txt to be excluded by include list")
	}
	if !w.isExcluded("old.bak") {
		t.Fatalf("expected old.bak to be excluded")
	}
	if !w.isExcluded("temp/file.sql") {
		t.Fatalf("expected temp/file.sql to be excluded")
	}
}

func TestWalkerEmptyIncludeAllowsAll(t *testing.T) {
	w := NewWalker("root", "root", nil, nil)
	if !w.isIncluded("readme.txt") {
		t.Fatalf("expected empty include list to allow file")
	}
}

func TestComputeHashBytes(t *testing.T) {
	got := computeHashBytes([]byte("abc"))
	want := "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
	if got != want {
		t.Fatalf("hash = %q, want %q", got, want)
	}
}

func TestGetEncodingAndLanguage(t *testing.T) {
	tests := []struct {
		ext          string
		wantEncoding string
		wantLanguage string
	}{
		{ext: "sql", wantEncoding: "CP866", wantLanguage: "SQL"},
		{ext: "h", wantEncoding: "CP866", wantLanguage: "H"},
		{ext: "pas", wantEncoding: "WIN1251", wantLanguage: "PAS"},
		{ext: "inc", wantEncoding: "WIN1251", wantLanguage: "INC"},
		{ext: "js", wantEncoding: "WIN1251", wantLanguage: "JS"},
		{ext: "smf", wantEncoding: "WIN1251", wantLanguage: "SMF"},
		{ext: "dfm", wantEncoding: "WIN1251", wantLanguage: "DFM"},
		{ext: "tpr", wantEncoding: "CP866", wantLanguage: "TPR"},
		{ext: "rpt", wantEncoding: "WIN1251", wantLanguage: "RPT"},
		{ext: "xml", wantEncoding: "UTF8", wantLanguage: "XML"},
		{ext: "t01", wantEncoding: "CP866", wantLanguage: "T01"},
		{ext: "md", wantEncoding: "AUTO", wantLanguage: "MD"},
		{ext: "yaml", wantEncoding: "UTF8", wantLanguage: "YAML"},
		{ext: "txt", wantEncoding: "UTF8", wantLanguage: "UNKNOWN"},
	}

	for _, tt := range tests {
		t.Run(tt.ext, func(t *testing.T) {
			gotEncoding, gotLanguage := getEncodingAndLanguage(tt.ext)
			if gotEncoding != tt.wantEncoding || gotLanguage != tt.wantLanguage {
				t.Fatalf("getEncodingAndLanguage(%q) = %q, %q; want %q, %q", tt.ext, gotEncoding, gotLanguage, tt.wantEncoding, tt.wantLanguage)
			}
		})
	}
}

func TestGetSupportedExtensions(t *testing.T) {
	want := []string{".sql", ".h", ".pas", ".inc", ".js", ".smf", ".dfm", ".tpr", ".rpt", ".xml", ".t01", ".md", ".yaml", ".lst"}
	if got := GetSupportedExtensions(); !reflect.DeepEqual(got, want) {
		t.Fatalf("GetSupportedExtensions() = %v, want %v", got, want)
	}
}

func TestWalkReturnsIncludedFiles(t *testing.T) {
	root := t.TempDir()
	writeTestFile(t, filepath.Join(root, "query.sql"), "select 1")
	writeTestFile(t, filepath.Join(root, "unit.pas"), "unit Test;")
	writeTestFile(t, filepath.Join(root, "skip.txt"), "skip")
	writeTestFile(t, filepath.Join(root, "old.bak"), "skip")
	writeTestFile(t, filepath.Join(root, ".hidden", "hidden.sql"), "skip")

	w := NewWalker(root, root, []string{"*.sql", "*.pas"}, []string{"*.bak"})
	filesChan, errorsChan := w.Walk()

	var files []FileInfo
	for file := range filesChan {
		files = append(files, file)
	}
	for err := range errorsChan {
		if err != nil {
			t.Fatalf("Walk returned error: %v", err)
		}
	}

	byRelPath := map[string]FileInfo{}
	for _, file := range files {
		byRelPath[file.RelPath] = file
	}
	if len(byRelPath) != 2 {
		t.Fatalf("walked files = %v, want 2 files", byRelPath)
	}
	if byRelPath["query.sql"].Encoding != "CP866" || byRelPath["query.sql"].Language != "SQL" {
		t.Fatalf("unexpected query.sql metadata: %+v", byRelPath["query.sql"])
	}
	if byRelPath["unit.pas"].Encoding != "WIN1251" || byRelPath["unit.pas"].Language != "PAS" {
		t.Fatalf("unexpected unit.pas metadata: %+v", byRelPath["unit.pas"])
	}
}

func writeTestFile(t *testing.T, path string, content string) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0755); err != nil {
		t.Fatalf("create dir: %v", err)
	}
	if err := os.WriteFile(path, []byte(content), 0644); err != nil {
		t.Fatalf("write file: %v", err)
	}
}

func TestWalkParallelReturnsIncludedFiles(t *testing.T) {
	root := t.TempDir()
	writeTestFile(t, filepath.Join(root, "a.sql"), "select 1")
	writeTestFile(t, filepath.Join(root, "b.sql"), "select 2")
	writeTestFile(t, filepath.Join(root, "c.pas"), "unit C;")
	writeTestFile(t, filepath.Join(root, "skip.txt"), "skip")

	w := NewWalker(root, root, []string{"*.sql", "*.pas"}, nil)
	filesChan, errorsChan := w.WalkParallel(4)

	var files []FileInfo
	for file := range filesChan {
		files = append(files, file)
	}
	for err := range errorsChan {
		if err != nil {
			t.Fatalf("WalkParallel returned error: %v", err)
		}
	}

	byRelPath := map[string]FileInfo{}
	for _, file := range files {
		byRelPath[file.RelPath] = file
	}
	if len(byRelPath) != 3 {
		t.Fatalf("walked files = %d, want 3", len(byRelPath))
	}
	for _, f := range files {
		if f.Hash == "" {
			t.Fatalf("file %s has empty hash (no pre-filter set)", f.RelPath)
		}
		if len(f.Content) == 0 {
			t.Fatalf("file %s has empty content", f.RelPath)
		}
	}
}

func TestWalkParallelPreFilterSkipsUnchanged(t *testing.T) {
	root := t.TempDir()
	writeTestFile(t, filepath.Join(root, "unchanged.sql"), "select 1")
	writeTestFile(t, filepath.Join(root, "modified.sql"), "select 2")

	// Получаем метаданные файла для pre-filter
	info1, _ := os.Stat(filepath.Join(root, "unchanged.sql"))

	// Pre-filter: unchanged.sql совпадает, modified.sql — нет (разный размер)
	normalizedPath := filepath.ToSlash(filepath.Join(root, "unchanged.sql"))
	w := NewWalker(root, root, []string{"*.sql"}, nil)
	w.SetPreFilter(map[string]FileFingerprint{
		normalizedPath: {Size: info1.Size(), ModTime: info1.ModTime()},
	})

	filesChan, errorsChan := w.WalkParallel(2)

	var files []FileInfo
	for file := range filesChan {
		files = append(files, file)
	}
	for err := range errorsChan {
		if err != nil {
			t.Fatalf("WalkParallel returned error: %v", err)
		}
	}

	byRelPath := map[string]FileInfo{}
	for _, file := range files {
		byRelPath[file.RelPath] = file
	}
	if len(byRelPath) != 2 {
		t.Fatalf("walked files = %d, want 2", len(byRelPath))
	}

	// unchanged.sql — pre-filtered: Hash пустой, Content nil
	uc := byRelPath["unchanged.sql"]
	if uc.Hash != "" {
		t.Fatalf("unchanged.sql Hash = %q, want empty (pre-filtered)", uc.Hash)
	}
	if uc.Content != nil {
		t.Fatalf("unchanged.sql Content should be nil (pre-filtered)")
	}

	// modified.sql — прочитан нормально: Hash непустой, Content есть
	mod := byRelPath["modified.sql"]
	if mod.Hash == "" {
		t.Fatalf("modified.sql Hash is empty, expected real hash")
	}
	if len(mod.Content) == 0 {
		t.Fatalf("modified.sql Content is empty")
	}
}

func TestWalkParallelPreFilterSizeMismatchReadsFile(t *testing.T) {
	root := t.TempDir()
	writeTestFile(t, filepath.Join(root, "changed.sql"), "select 1")

	info, _ := os.Stat(filepath.Join(root, "changed.sql"))
	normalizedPath := filepath.ToSlash(filepath.Join(root, "changed.sql"))

	// Pre-filter с неверным размером — файл должен быть прочитан
	w := NewWalker(root, root, []string{"*.sql"}, nil)
	w.SetPreFilter(map[string]FileFingerprint{
		normalizedPath: {Size: info.Size() + 999, ModTime: info.ModTime()},
	})

	filesChan, _ := w.WalkParallel(1)

	var files []FileInfo
	for file := range filesChan {
		files = append(files, file)
	}

	if len(files) != 1 {
		t.Fatalf("expected 1 file, got %d", len(files))
	}
	if files[0].Hash == "" {
		t.Fatalf("file should have real hash (size mismatch in pre-filter)")
	}
}

func TestWalkParallelPreFilterModTimeMismatchReadsFile(t *testing.T) {
	root := t.TempDir()
	writeTestFile(t, filepath.Join(root, "touched.sql"), "select 1")

	info, _ := os.Stat(filepath.Join(root, "touched.sql"))
	normalizedPath := filepath.ToSlash(filepath.Join(root, "touched.sql"))

	// Pre-filter с неверным mtime — файл должен быть прочитан
	w := NewWalker(root, root, []string{"*.sql"}, nil)
	w.SetPreFilter(map[string]FileFingerprint{
		normalizedPath: {Size: info.Size(), ModTime: info.ModTime().Add(-1 * time.Hour)},
	})

	filesChan, _ := w.WalkParallel(1)

	var files []FileInfo
	for file := range filesChan {
		files = append(files, file)
	}

	if len(files) != 1 {
		t.Fatalf("expected 1 file, got %d", len(files))
	}
	if files[0].Hash == "" {
		t.Fatalf("file should have real hash (mtime mismatch in pre-filter)")
	}
}

func TestWalkParallelPreFilterMicrosecondSkewMatches(t *testing.T) {
	root := t.TempDir()
	writeTestFile(t, filepath.Join(root, "db.sql"), "select 1")

	info, _ := os.Stat(filepath.Join(root, "db.sql"))
	normalizedPath := filepath.ToSlash(filepath.Join(root, "db.sql"))

	// Pre-filter с mtime сдвинутым на 500µs (имитация потери точности в PostgreSQL)
	w := NewWalker(root, root, []string{"*.sql"}, nil)
	w.SetPreFilter(map[string]FileFingerprint{
		normalizedPath: {Size: info.Size(), ModTime: info.ModTime().Add(500 * time.Microsecond)},
	})

	filesChan, _ := w.WalkParallel(1)

	var files []FileInfo
	for file := range filesChan {
		files = append(files, file)
	}

	if len(files) != 1 {
		t.Fatalf("expected 1 file, got %d", len(files))
	}
	// 500µs < 1ms tolerance → pre-filter должен сработать
	if files[0].Hash != "" {
		t.Fatalf("file should be pre-filtered (500µs skew < 1ms tolerance), got hash %q", files[0].Hash)
	}
}

func TestWalkParallelCtx_CancelStopsPipeline(t *testing.T) {
	root := t.TempDir()
	// Создаём много файлов, чтобы заполнить буфер каналов
	for i := 0; i < 200; i++ {
		writeTestFile(t, filepath.Join(root, fmt.Sprintf("file_%03d.sql", i)), "select 1")
	}

	ctx, cancel := context.WithCancel(context.Background())
	w := NewWalker(root, root, []string{"*.sql"}, nil)
	filesChan, errorsChan := w.WalkParallelCtx(ctx, 2)

	// Читаем первый файл, затем отменяем
	<-filesChan
	cancel()

	// Должны получить закрытые каналы (не зависнуть)
	done := make(chan struct{})
	go func() {
		for range filesChan {
		}
		for range errorsChan {
		}
		close(done)
	}()

	select {
	case <-done:
		// OK — каналы закрылись после отмены
	case <-time.After(5 * time.Second):
		t.Fatal("WalkParallelCtx hung after context cancellation")
	}
}

func TestWalkParallelCtx_PreFilterNoPanic(t *testing.T) {
	root := t.TempDir()
	// Создаём 100 файлов — все будут pre-filtered (mtime+size совпадают)
	for i := 0; i < 100; i++ {
		writeTestFile(t, filepath.Join(root, fmt.Sprintf("file_%03d.sql", i)), "select 1")
	}

	// Собираем fingerprints для всех файлов → все pre-filtered
	preFilter := make(map[string]FileFingerprint, 100)
	for i := 0; i < 100; i++ {
		p := filepath.Join(root, fmt.Sprintf("file_%03d.sql", i))
		info, err := os.Stat(p)
		if err != nil {
			t.Fatalf("stat %s: %v", p, err)
		}
		preFilter[filepath.ToSlash(p)] = FileFingerprint{Size: info.Size(), ModTime: info.ModTime()}
	}

	w := NewWalker(root, root, []string{"*.sql"}, nil)
	w.SetPreFilter(preFilter)

	// 1 воркер — fileQueue будет пуст, read worker выйдет быстро.
	// WalkDir отправляет pre-filtered файлы напрямую в filesChan.
	// Без фикса: closer закрывает filesChan пока WalkDir ещё работает → panic.
	filesChan, errorsChan := w.WalkParallelCtx(context.Background(), 1)

	var count int
	for range filesChan {
		count++
	}
	for err := range errorsChan {
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
	}

	if count != 100 {
		t.Fatalf("expected 100 pre-filtered files, got %d", count)
	}
}

func TestWalkMarkdownAndYamlFiles(t *testing.T) {
	root := t.TempDir()
	// openspec-спека в UTF-8 (типичный случай)
	writeTestFile(t, filepath.Join(root, "fa-cards", "openspec", "specs", "card-limits", "spec.md"), "# Карта\n\n## Purpose\n\nЛимиты по операциям.\n")
	// посторонний README в CP1251 (legacy)
	cp1251Data, err := charmap.Windows1251.NewEncoder().Bytes([]byte("# Привет из legacy README\n"))
	if err != nil {
		t.Fatalf("encode CP1251: %v", err)
	}
	if err := os.MkdirAll(filepath.Join(root, "docs"), 0755); err != nil {
		t.Fatalf("create docs dir: %v", err)
	}
	if err := os.WriteFile(filepath.Join(root, "docs", "readme.md"), cp1251Data, 0644); err != nil {
		t.Fatalf("write readme.md: %v", err)
	}
	// config.yaml openspec-корня
	writeTestFile(t, filepath.Join(root, "fa-cards", "openspec", "config.yaml"), "schema: spec-driven\n")

	w := NewWalker(root, root, []string{"*.md", "*.yaml"}, nil)
	filesChan, errorsChan := w.Walk()

	var files []FileInfo
	for file := range filesChan {
		files = append(files, file)
	}
	for err := range errorsChan {
		if err != nil {
			t.Fatalf("Walk returned error: %v", err)
		}
	}

	byRelPath := map[string]FileInfo{}
	for _, file := range files {
		byRelPath[file.RelPath] = file
	}
	if len(byRelPath) != 3 {
		t.Fatalf("walked files = %v, want 3 (spec.md, readme.md, config.yaml)", byRelPath)
	}

	spec := byRelPath["fa-cards/openspec/specs/card-limits/spec.md"]
	if spec.Language != "MD" || spec.Encoding != "UTF8" {
		t.Fatalf("spec.md metadata: language=%q encoding=%q, want MD/UTF8", spec.Language, spec.Encoding)
	}
	readme := byRelPath["docs/readme.md"]
	if readme.Language != "MD" || readme.Encoding != "WIN1251" {
		t.Fatalf("readme.md metadata: language=%q encoding=%q, want MD/WIN1251 (auto-detect)", readme.Language, readme.Encoding)
	}
	cfg := byRelPath["fa-cards/openspec/config.yaml"]
	if cfg.Language != "YAML" || cfg.Encoding != "UTF8" {
		t.Fatalf("config.yaml metadata: language=%q encoding=%q, want YAML/UTF8", cfg.Language, cfg.Encoding)
	}
}

func TestWalkPreFilterSkipsUnchangedMarkdown(t *testing.T) {
	root := t.TempDir()
	mdPath := filepath.Join(root, "openspec", "specs", "a", "spec.md")
	writeTestFile(t, mdPath, "# A\n")

	info, err := os.Stat(mdPath)
	if err != nil {
		t.Fatalf("stat: %v", err)
	}
	preFilter := map[string]FileFingerprint{
		filepath.ToSlash(mdPath): {Size: info.Size(), ModTime: info.ModTime()},
	}

	w := NewWalker(root, root, []string{"*.md"}, nil)
	w.SetPreFilter(preFilter)

	filesChan, errorsChan := w.Walk()
	var files []FileInfo
	for file := range filesChan {
		files = append(files, file)
	}
	for err := range errorsChan {
		if err != nil {
			t.Fatalf("Walk returned error: %v", err)
		}
	}

	if len(files) != 1 {
		t.Fatalf("files = %d, want 1", len(files))
	}
	if files[0].Hash != "" {
		t.Fatalf("pre-filtered spec.md must have empty Hash (not read), got %q", files[0].Hash)
	}
	if files[0].Language != "MD" {
		t.Fatalf("pre-filtered spec.md language = %q, want MD", files[0].Language)
	}
}

func TestIsGeneratedFile(t *testing.T) {
	tests := []struct {
		name string
		rel  string
		ext  string
		want bool
	}{
		{name: "upload dir upper", rel: "fa-contracts/LoanBureau/Server/UPLOAD/BaseAlg_ConsMinRest.sql", ext: "sql", want: true},
		{name: "upload dir lower", rel: "fa-contracts/API_Credit/Server/upload/BaseAlgAmrtCostSinglePmnt.t01", ext: "t01", want: true},
		{name: "t01 outside upload", rel: "fa-contracts/Consumer/SERVER/Accrual/Preproc.t01", ext: "t01", want: true},
		{name: "canonical source", rel: "fa-contracts/Consumer/SERVER/Accrual/BaseAlg_ConsMinRest.sql", ext: "sql", want: false},
		{name: "uppercase-looking name without segment", rel: "fa-contracts/Consumer/SERVER/UPLOADLIKE_Proc.sql", ext: "sql", want: false},
		{name: "ext case insensitive", rel: "fa-contracts/x/Proc.SQL", ext: "T01", want: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := isGeneratedFile(tt.rel, tt.ext); got != tt.want {
				t.Fatalf("isGeneratedFile(%q, %q) = %v, want %v", tt.rel, tt.ext, got, tt.want)
			}
		})
	}
}

func TestWalkParallelContentEncodingDetection(t *testing.T) {
	root := t.TempDir()

	// CP1251 SQL (fa-administrator-стиль): header-описание с кириллицей.
	cp1251Header := "Процедура: Начисление процентов по договору\ncreate procedure CalcPercent\nas\nbegin\n  select 1\nend\n"
	cp1251Bytes, err := charmap.Windows1251.NewEncoder().Bytes([]byte(cp1251Header))
	if err != nil {
		t.Fatalf("encode CP1251: %v", err)
	}
	writeTestFileBytes(t, filepath.Join(root, "admin", "CalcPercent.sql"), cp1251Bytes)

	// CP866 SQL: кириллический комментарий (заглавные А-Я → байты 0x80-0x9F).
	cp866Comment, err := charmap.CodePage866.NewEncoder().Bytes([]byte("-- НАЧИСЛЕНИЕ ПРОЦЕНТОВ по договору\nselect 1"))
	if err != nil {
		t.Fatalf("encode CP866: %v", err)
	}
	writeTestFileBytes(t, filepath.Join(root, "server", "Accrual.sql"), cp866Comment)

	// ASCII SQL: prior без детекции, декод identity.
	writeTestFile(t, filepath.Join(root, "plain.sql"), "select 1 -- plain")

	// PAS в CP866 (отклонение от prior WIN1251): строчные+заглавные кириллица.
	cp866Pas, err := charmap.CodePage866.NewEncoder().Bytes([]byte("// МОДУЛЬ НАЧИСЛЕНИЯ\nunit Accrual;"))
	if err != nil {
		t.Fatalf("encode CP866 PAS: %v", err)
	}
	writeTestFileBytes(t, filepath.Join(root, "unit.pas"), cp866Pas)

	w := NewWalker(root, root, []string{"*.sql", "*.pas"}, nil)
	filesChan, errorsChan := w.WalkParallel(4)

	var files []FileInfo
	for file := range filesChan {
		files = append(files, file)
	}
	for err := range errorsChan {
		if err != nil {
			t.Fatalf("Walk returned error: %v", err)
		}
	}

	byRelPath := map[string]FileInfo{}
	for _, f := range files {
		byRelPath[f.RelPath] = f
	}

	// CP1251 .sql → детекция WIN1251, refined=true.
	admin := byRelPath[filepath.ToSlash(filepath.Join("admin", "CalcPercent.sql"))]
	if admin.Encoding != "WIN1251" {
		t.Fatalf("admin/CalcPercent.sql encoding = %q, want WIN1251", admin.Encoding)
	}
	if !admin.EncodingRefined {
		t.Fatalf("admin/CalcPercent.sql EncodingRefined = false, want true")
	}

	// CP866 .sql → остаётся CP866, refined=false.
	accrual := byRelPath[filepath.ToSlash(filepath.Join("server", "Accrual.sql"))]
	if accrual.Encoding != "CP866" {
		t.Fatalf("server/Accrual.sql encoding = %q, want CP866", accrual.Encoding)
	}
	if accrual.EncodingRefined {
		t.Fatalf("server/Accrual.sql EncodingRefined = true, want false")
	}

	// ASCII .sql → prior CP866, refined=false.
	plain := byRelPath["plain.sql"]
	if plain.Encoding != "CP866" || plain.EncodingRefined {
		t.Fatalf("plain.sql encoding = %q refined = %v, want CP866/false", plain.Encoding, plain.EncodingRefined)
	}

	// CP866 .pas → детекция CP866 (отклонение от prior WIN1251), refined=true.
	unit := byRelPath["unit.pas"]
	if unit.Encoding != "CP866" {
		t.Fatalf("unit.pas encoding = %q, want CP866", unit.Encoding)
	}
	if !unit.EncodingRefined {
		t.Fatalf("unit.pas EncodingRefined = false, want true")
	}
}

func TestWalkParallelPreFilterNoEncodingRefined(t *testing.T) {
	// Pre-filtered файл (mtime+size совпали) не читается: детекция не
	// выполняется, EncodingRefined = false, кодировка — из карты.
	root := t.TempDir()
	cp1251Bytes, err := charmap.Windows1251.NewEncoder().Bytes([]byte("Процедура расчёта тип тура"))
	if err != nil {
		t.Fatalf("encode CP1251: %v", err)
	}
	path := filepath.Join(root, "unchanged.sql")
	writeTestFileBytes(t, path, cp1251Bytes)

	info, _ := os.Stat(path)
	w := NewWalker(root, root, []string{"*.sql"}, nil)
	w.SetPreFilter(map[string]FileFingerprint{
		filepath.ToSlash(path): {Size: info.Size(), ModTime: info.ModTime()},
	})

	filesChan, errorsChan := w.WalkParallel(2)
	var files []FileInfo
	for file := range filesChan {
		files = append(files, file)
	}
	for err := range errorsChan {
		if err != nil {
			t.Fatalf("Walk returned error: %v", err)
		}
	}

	if len(files) != 1 {
		t.Fatalf("files = %d, want 1", len(files))
	}
	if files[0].Encoding != "CP866" {
		t.Fatalf("pre-filtered encoding = %q, want CP866 (map value, no detection)", files[0].Encoding)
	}
	if files[0].EncodingRefined {
		t.Fatalf("pre-filtered EncodingRefined = true, want false (content not read)")
	}
}

func TestIsContentDetectedExt(t *testing.T) {
	for _, ext := range []string{"sql", "h", "tpr", "pas", "inc", "js", "smf", "dfm", "rpt"} {
		if !isContentDetectedExt(ext) {
			t.Fatalf("isContentDetectedExt(%q) = false, want true", ext)
		}
	}
	for _, ext := range []string{"md", "xml", "yaml", "t01", "txt"} {
		if isContentDetectedExt(ext) {
			t.Fatalf("isContentDetectedExt(%q) = true, want false", ext)
		}
	}
}

// encodeTestUTF16LE кодирует строку в UTF-16LE с BOM FF FE.
func encodeTestUTF16LE(t *testing.T, s string) []byte {
	t.Helper()
	out := []byte{0xFF, 0xFE}
	src := []byte(s)
	for _, r := range src {
		if r < 0x80 {
			out = append(out, byte(r), 0)
		} else {
			t.Fatalf("test helper supports ASCII only, got rune %q", r)
		}
	}
	return out
}

func TestWalkParallelUTF16Detection(t *testing.T) {
	root := t.TempDir()

	// UTF-16LE .sql с BOM (pgonline-тест TC01 в миниатюре): ASCII-структура
	// SQL даёт NUL на нечётных смещениях; кириллицу даёт детект BOM.
	src := "create procedure pTest as\nbegin\n  -- pgonline version: 5.6\n  select 1\nend\n"
	raw := encodeTestUTF16LE(t, src)
	writeTestFileBytes(t, filepath.Join(root, "TC_mini.sql"), raw)

	// UTF-16LE .t01: правило формата CP866 перекрывается пре-детектом.
	writeTestFileBytes(t, filepath.Join(root, "generated.t01"), encodeTestUTF16LE(t, "exec pSubscriber @P1 = 1\n"))

	// UTF-16LE .yaml: правило UTF-8 перекрывается пре-детектом.
	writeTestFileBytes(t, filepath.Join(root, "meta.yaml"), encodeTestUTF16LE(t, "key: value\n"))

	// XML с честной UTF-8: кодировка UTF8, не refined.
	writeTestFile(t, filepath.Join(root, "plain.xml"), `<?xml version="1.0" encoding="UTF-8"?><Object><Name>X</Name></Object>`)

	w := NewWalker(root, root, []string{"*.sql", "*.t01", "*.yaml", "*.xml"}, nil)
	filesChan, errorsChan := w.WalkParallel(4)

	var files []FileInfo
	for file := range filesChan {
		files = append(files, file)
	}
	for err := range errorsChan {
		if err != nil {
			t.Fatalf("Walk returned error: %v", err)
		}
	}

	byRelPath := map[string]FileInfo{}
	for _, f := range files {
		byRelPath[f.RelPath] = f
	}

	// UTF-16LE .sql: Encoding=UTF16LE, Content сырой, hash = SHA-256 сырых байтов.
	tc := byRelPath["TC_mini.sql"]
	if tc.Encoding != "UTF16LE" {
		t.Fatalf("TC_mini.sql encoding = %q, want UTF16LE", tc.Encoding)
	}
	if !tc.EncodingRefined {
		t.Fatal("TC_mini.sql EncodingRefined = false, want true (prior CP866)")
	}
	if !bytes.Equal(tc.Content, raw) {
		t.Fatal("TC_mini.sql Content must stay raw UTF-16LE bytes")
	}
	if want := computeHashBytes(raw); tc.Hash != want {
		t.Fatalf("TC_mini.sql hash = %q, want SHA-256 of raw bytes %q", tc.Hash, want)
	}

	// UTF-16 .t01: правило CP866 перекрыто.
	if got := byRelPath["generated.t01"].Encoding; got != "UTF16LE" {
		t.Fatalf("generated.t01 encoding = %q, want UTF16LE", got)
	}
	// UTF-16 .yaml: правило UTF-8 перекрыто (refined: prior UTF8 != UTF16LE).
	if got := byRelPath["meta.yaml"].Encoding; got != "UTF16LE" {
		t.Fatalf("meta.yaml encoding = %q, want UTF16LE", got)
	}

	// Честный UTF-8 XML без BOM: UTF8, не refined.
	plain := byRelPath["plain.xml"]
	if plain.Encoding != "UTF8" || plain.EncodingRefined {
		t.Fatalf("plain.xml encoding = %q refined = %v, want UTF8/false", plain.Encoding, plain.EncodingRefined)
	}
}

func TestWalkParallelXMLFalseDeclaration(t *testing.T) {
	// XML с декларацией UTF-8, но CP1251-байтами (GSOD-кейс): воркер
	// записывает фактическую WIN1251 в FileInfo.Encoding, EncodingRefined.
	root := t.TempDir()
	cp1251Body, err := charmap.Windows1251.NewEncoder().Bytes([]byte("<Object><ShortDescription>Создание выплат массовое</ShortDescription></Object>"))
	if err != nil {
		t.Fatalf("encode CP1251: %v", err)
	}
	data := append([]byte(`<?xml version="1.0" encoding="UTF-8"?>`), cp1251Body...)
	writeTestFileBytes(t, filepath.Join(root, "API_GSOD_mini.xml"), data)

	w := NewWalker(root, root, []string{"*.xml"}, nil)
	filesChan, errorsChan := w.WalkParallel(2)

	var files []FileInfo
	for file := range filesChan {
		files = append(files, file)
	}
	for err := range errorsChan {
		if err != nil {
			t.Fatalf("Walk returned error: %v", err)
		}
	}
	if len(files) != 1 {
		t.Fatalf("files = %d, want 1", len(files))
	}
	if files[0].Encoding != "WIN1251" {
		t.Fatalf("GSOD mini encoding = %q, want WIN1251", files[0].Encoding)
	}
	if !files[0].EncodingRefined {
		t.Fatal("GSOD mini EncodingRefined = false, want true (prior UTF8)")
	}
}

func writeTestFileBytes(t *testing.T, path string, content []byte) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0755); err != nil {
		t.Fatalf("create dir: %v", err)
	}
	if err := os.WriteFile(path, content, 0644); err != nil {
		t.Fatalf("write file: %v", err)
	}
}

// walkAll — собирает все FileInfo из каналов источника (Walker/ListSource),
// падая на ошибках.
func walkAll(t *testing.T, src FileSource) []FileInfo {
	t.Helper()
	filesCh, errsCh := src.WalkParallelCtx(context.Background(), 2)
	var files []FileInfo
	for file := range filesCh {
		files = append(files, file)
	}
	for err := range errsCh {
		if err != nil {
			t.Fatalf("Walk returned error: %v", err)
		}
	}
	return files
}

// TestRelPathRelativeToRelRoot — при каталожном скоупе (-p) walkRoot —
// подкаталог, relRoot — корень конфигурации: эмитируемый RelPath
// identity-relative (от relRoot), Path — тот же абсолютный путь, что и в
// полном прогоне (files.path не зависит от скоупа). Полный режим — без
// изменений.
func TestRelPathRelativeToRelRoot(t *testing.T) {
	root := t.TempDir()
	writeTestFile(t, filepath.Join(root, "src", "a.sql"), "select 1")
	writeTestFile(t, filepath.Join(root, "sub", "b.sql"), "select 2")

	// Полный режим: walkRoot == relRoot → RelPath от корня.
	full := NewWalker(root, root, []string{"*.sql"}, nil)
	var fullB FileInfo
	for _, f := range walkAll(t, full) {
		if f.RelPath == "sub/b.sql" {
			fullB = f
		}
	}
	if fullB.Path == "" {
		t.Fatal("full walk did not emit sub/b.sql")
	}
	if fullB.RelPath != "sub/b.sql" {
		t.Fatalf("full RelPath = %q, want sub/b.sql", fullB.RelPath)
	}

	// Каталожный скоуп: только sub/ обходим, но RelPath — от root.
	dir := NewWalker(filepath.Join(root, "sub"), root, []string{"*.sql"}, nil)
	files := walkAll(t, dir)
	if len(files) != 1 {
		t.Fatalf("dir walk files = %#v, want 1 file", files)
	}
	got := files[0]
	if got.RelPath != "sub/b.sql" {
		t.Fatalf("RelPath = %q, want sub/b.sql", got.RelPath)
	}
	if got.Path != fullB.Path {
		t.Fatalf("Path = %q, want same as full walk %q", got.Path, fullB.Path)
	}
	if got.Hash != fullB.Hash || got.Encoding != fullB.Encoding || got.Language != fullB.Language {
		t.Fatalf("dir-scope FileInfo differs from full: %+v vs %+v", got, fullB)
	}
}

// TestExcludeScopeAnchoredPatternsAtDirScope — семантика exclude при
// каталожном скоупе: якорный паттерн (exe/*) якорится к walkRoot (корню
// обхода), неякорный (*/backup/*) матчится на любой глубине walk-relative
// пути — как и в полном прогоне.
func TestExcludeScopeAnchoredPatternsAtDirScope(t *testing.T) {
	root := t.TempDir()
	sub := filepath.Join(root, "fa-contracts")
	writeTestFile(t, filepath.Join(sub, "exe", "x.sql"), "select 1")
	writeTestFile(t, filepath.Join(sub, "src", "backup", "y.sql"), "select 2")
	writeTestFile(t, filepath.Join(sub, "keep.sql"), "select 3")

	w := NewWalker(sub, root, []string{"*.sql"}, []string{"exe/*", "*/backup/*"})
	files := walkAll(t, w)
	if len(files) != 1 {
		t.Fatalf("walked files = %#v, want only keep.sql", files)
	}
	if files[0].RelPath != "fa-contracts/keep.sql" {
		t.Fatalf("RelPath = %q, want fa-contracts/keep.sql", files[0].RelPath)
	}
}
