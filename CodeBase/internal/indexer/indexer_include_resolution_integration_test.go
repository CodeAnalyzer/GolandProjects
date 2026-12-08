//go:build integration

package indexer

import (
	"context"
	"errors"
	"io"
	"log"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/codebase/internal/config"
	"github.com/codebase/internal/store"
	"github.com/codebase/internal/store/testutil"
)

// newIncludeTestIndexer — индексатор на тестовой БД с include-корпусом:
//
//	inc/common.h                 — H-цель точного и fallback-резолва
//	sub/main.sql                 — #include "inc/common.h" (точный, rel_path)
//	sub/mixed.sql                — #include "INC/COMMON.H" (смешанный регистр)
//	sub/fallback.sql             — #include "missing_dir/common.h" (H-fallback)
//	missing.sql                  — #include "ghost.h" (цель отсутствует → NULL)
//	sub/x.h, Include/x.h         — две цели кандидатов
//	sub/two.sql                  — #include "x.h" (max id по кандидатам)
func newIncludeTestIndexer(t *testing.T) (*Indexer, string) {
	t.Helper()
	db := testutil.Open(t)
	root := t.TempDir()

	writeIncludeFile(t, root, "inc/common.h", "#define LOC_1 message\n")
	writeIncludeFile(t, root, "sub/main.sql", "#include \"inc/common.h\"\n")
	writeIncludeFile(t, root, "sub/mixed.sql", "#include \"INC/COMMON.H\"\n")
	writeIncludeFile(t, root, "sub/fallback.sql", "#include \"missing_dir/common.h\"\n")
	writeIncludeFile(t, root, "missing.sql", "#include \"ghost.h\"\n")
	writeIncludeFile(t, root, "sub/x.h", "#define X_1 a\n")
	writeIncludeFile(t, root, "Include/x.h", "#define X_2 b\n")
	writeIncludeFile(t, root, "sub/two.sql", "#include \"x.h\"\n")

	idx := &Indexer{
		db: db,
		config: &config.Config{Indexer: config.IndexerConfig{
			Parallel:        1,
			BatchSize:       100,
			IncludePatterns: []string{"*.sql", "*.h"},
		}},
		errorLogger: log.New(io.Discard, "", 0),
		shared:      newIndexerSharedState(),
	}
	return idx, root
}

func writeIncludeFile(t *testing.T, root, relPath, content string) {
	t.Helper()
	target := filepath.Join(root, filepath.FromSlash(relPath))
	if err := os.MkdirAll(filepath.Dir(target), 0o755); err != nil {
		t.Fatalf("mkdir %s: %v", target, err)
	}
	if err := os.WriteFile(target, []byte(content), 0o644); err != nil {
		t.Fatalf("write %s: %v", target, err)
	}
}

// includeDirectiveRow возвращает (resolved_path, resolved_id, существует)
// include-директивы по rel_path источника и include-пути.
func includeDirectiveRow(t *testing.T, idx *Indexer, sourceRelPath, includePath string) (string, int64, bool) {
	t.Helper()
	var resolvedPath *string
	var resolvedID *int64
	var exists bool
	err := idx.db.QueryRow(`
		SELECT f.path, f.id, EXISTS(SELECT 1 FROM include_directives d2 WHERE d2.id = d.id)
		FROM include_directives d
		JOIN files s ON s.id = d.file_id
		LEFT JOIN files f ON f.id = d.resolved_file_id
		WHERE s.rel_path = $1 AND d.include_path = $2
	`, sourceRelPath, includePath).Scan(&resolvedPath, &resolvedID, &exists)
	if err != nil {
		t.Fatalf("select include directive (%s, %s): %v", sourceRelPath, includePath, err)
	}
	path := ""
	if resolvedPath != nil {
		path = *resolvedPath
	}
	var id int64
	if resolvedID != nil {
		id = *resolvedID
	}
	return path, id, exists
}

func countIncludeDirectives(t *testing.T, idx *Indexer) int {
	t.Helper()
	var n int
	if err := idx.db.QueryRow(`SELECT count(*) FROM include_directives`).Scan(&n); err != nil {
		t.Fatalf("count include_directives: %v", err)
	}
	return n
}

// TestIncludeResolution_InitRun (задачи 3.3/4.1/4.2): после init все директивы
// резолвятся по полному состоянию files независимо от порядка обработки —
// точный резолв по rel_path, смешанный регистр, H-fallback по basename,
// отсутствующая цель остаётся NULL, max id по кандидатам одной директивы.
func TestIncludeResolution_InitRun(t *testing.T) {
	idx, root := newIncludeTestIndexer(t)

	stats, err := idx.Init(root, 1)
	if err != nil {
		t.Fatalf("Init: %v", err)
	}
	if stats.Errors != 0 {
		t.Fatalf("Init errors = %d, want 0", stats.Errors)
	}

	if got := countIncludeDirectives(t, idx); got != 5 {
		t.Fatalf("include_directives = %d, want 5", got)
	}

	// Точный резолв по rel_path (порядконезависимость: цель могла быть
	// обработана позже источника).
	if path, _, ok := includeDirectiveRow(t, idx, "sub/main.sql", "inc/common.h"); !ok || !strings.HasSuffix(path, "inc/common.h") {
		t.Errorf("main.sql: resolved = %q exists=%v, want inc/common.h", path, ok)
	}

	// Смешанный регистр include-пути (Common.INC → common.inc-семантика).
	if path, _, ok := includeDirectiveRow(t, idx, "sub/mixed.sql", "INC/COMMON.H"); !ok || !strings.HasSuffix(path, "inc/common.h") {
		t.Errorf("mixed.sql: resolved = %q exists=%v, want inc/common.h (регистронезависимо)", path, ok)
	}

	// H-fallback по basename.
	if path, _, ok := includeDirectiveRow(t, idx, "sub/fallback.sql", "missing_dir/common.h"); !ok || !strings.HasSuffix(path, "inc/common.h") {
		t.Errorf("fallback.sql: resolved = %q exists=%v, want inc/common.h (H-fallback)", path, ok)
	}

	// Отсутствующая цель: директива сохранена, резолв NULL.
	if path, id, ok := includeDirectiveRow(t, idx, "missing.sql", "ghost.h"); !ok || id != 0 || path != "" {
		t.Errorf("missing.sql: resolved = (%q, %d) exists=%v, want NULL-директива", path, id, ok)
	}

	// Два кандидата совпали с разными файлами → максимальный id.
	subX := fileIDByRelPath(t, idx, "sub/x.h")
	includeX := fileIDByRelPath(t, idx, "Include/x.h")
	wantID := subX
	if includeX > wantID {
		wantID = includeX
	}
	if _, id, ok := includeDirectiveRow(t, idx, "sub/two.sql", "x.h"); !ok || id != wantID {
		t.Errorf("two.sql: resolved id = %d, want %d (max из sub/x.h=%d, Include/x.h=%d)", id, wantID, subX, includeX)
	}
}

func fileIDByRelPath(t *testing.T, idx *Indexer, relPath string) int64 {
	t.Helper()
	var id int64
	if err := idx.db.QueryRow(`SELECT id FROM files WHERE rel_path = $1 ORDER BY id DESC LIMIT 1`, relPath).Scan(&id); err != nil {
		t.Fatalf("file id %s: %v", relPath, err)
	}
	return id
}

// TestIncludeResolution_PostProcessDirect (задачи 3.3/4.3): прямой вызов
// postProcessIncludeDirectives на предзаполненном pending — заполнение
// resolved_file_id; ошибка этапа (отменённый контекст) не прерывает прогон:
// ошибка учтена, директивы остаются NULL.
func TestIncludeResolution_PostProcessDirect(t *testing.T) {
	db := testutil.Open(t)
	idx := &Indexer{
		db:          db,
		config:      &config.Config{Indexer: config.IndexerConfig{Parallel: 1, BatchSize: 100}},
		errorLogger: log.New(io.Discard, "", 0),
		shared:      newIndexerSharedState(),
	}

	// Ручное сидирование: источник, точная цель, H-fallback-цель.
	srcID := seedIncludeFileRow(t, idx, "D:/direct/src.sql", "direct/src.sql", "sql")
	exactID := seedIncludeFileRow(t, idx, "D:/direct/common.h", "direct/common.h", "h")
	fallbackID := seedIncludeFileRow(t, idx, "D:/other/ghost.h", "other/ghost.h", "h")

	dExact := insertDirectiveRow(t, idx, srcID, "common.h", nil)
	dFallback := insertDirectiveRow(t, idx, srcID, "no_dir/ghost.h", nil)
	dMissing := insertDirectiveRow(t, idx, srcID, "nowhere.h", nil)

	// Ошибка этапа: отменённый контекст — директивы остаются NULL.
	idx.shared.pendingMu.Lock()
	idx.shared.pendingIncludeRefs = []*PendingIncludeRef{
		{DirectiveID: dExact, IncludePath: "common.h", Candidates: []IncludePathCandidate{{Path: "direct/common.h"}}},
	}
	idx.shared.pendingMu.Unlock()

	canceled, cancel := context.WithCancel(context.Background())
	cancel()
	collector := &statsCollector{}
	idx.postProcessIncludeDirectives(canceled, collector)
	if snapshot := collector.Snapshot(); snapshot.Errors != 1 {
		t.Fatalf("errors после отменённого контекста = %d, want 1", snapshot.Errors)
	}
	if id := resolvedOf(t, idx, dExact); id != 0 {
		t.Fatalf("директива после ошибки резолва: resolved = %d, want 0 (NULL)", id)
	}

	// Живой контекст: точный резолв, H-fallback и NULL для отсутствующей цели.
	idx.shared.pendingMu.Lock()
	idx.shared.pendingIncludeRefs = []*PendingIncludeRef{
		{DirectiveID: dExact, IncludePath: "common.h", Candidates: []IncludePathCandidate{{Path: "direct/common.h"}}},
		{DirectiveID: dFallback, IncludePath: "no_dir/ghost.h", Candidates: []IncludePathCandidate{{Path: "no_dir/ghost.h"}}},
		{DirectiveID: dMissing, IncludePath: "nowhere.h", Candidates: []IncludePathCandidate{{Path: "nowhere.h"}}},
	}
	idx.shared.pendingMu.Unlock()

	collector = &statsCollector{}
	idx.postProcessIncludeDirectives(context.Background(), collector)
	if snapshot := collector.Snapshot(); snapshot.Errors != 0 {
		t.Fatalf("errors = %d, want 0", snapshot.Errors)
	}
	if id := resolvedOf(t, idx, dExact); id != exactID {
		t.Errorf("точный резолв: resolved = %d, want %d", id, exactID)
	}
	if id := resolvedOf(t, idx, dFallback); id != fallbackID {
		t.Errorf("H-fallback: resolved = %d, want %d", id, fallbackID)
	}
	if id := resolvedOf(t, idx, dMissing); id != 0 {
		t.Errorf("отсутствующая цель: resolved = %d, want 0", id)
	}

	// Повторный вызов на пустом pending — no-op.
	collector = &statsCollector{}
	idx.postProcessIncludeDirectives(context.Background(), collector)
	if snapshot := collector.Snapshot(); snapshot.Errors != 0 {
		t.Fatalf("no-op errors = %d, want 0", snapshot.Errors)
	}
}

// TestIncludeResolution_TxRollbackDropsDirective (задача 3.2): INSERT
// директивы в файловой транзакции откатывается вместе с ней — строка не
// остаётся в include_directives.
func TestIncludeResolution_TxRollbackDropsDirective(t *testing.T) {
	db := testutil.Open(t)
	idx := &Indexer{
		db:          db,
		config:      &config.Config{Indexer: config.IndexerConfig{Parallel: 1, BatchSize: 100}},
		errorLogger: log.New(io.Discard, "", 0),
		shared:      newIndexerSharedState(),
	}

	srcID := seedIncludeFileRow(t, idx, "D:/rollback/src.sql", "rollback/src.sql", "sql")

	err := idx.db.WithBatchTxCtx(context.Background(), func(txdb *store.DB) error {
		if _, err := txdb.ExecContext(context.Background(), `
			INSERT INTO include_directives (file_id, include_path, resolved_file_id, line_number)
			VALUES ($1, 'common.h', NULL, 1)
		`, srcID); err != nil {
			return err
		}
		return errors.New("forced failure after include insert")
	})
	if err == nil || err.Error() != "forced failure after include insert" {
		t.Fatalf("WithBatchTxCtx: err = %v, want forced failure", err)
	}

	var n int
	if err := idx.db.QueryRow(`SELECT count(*) FROM include_directives WHERE file_id = $1`, srcID).Scan(&n); err != nil {
		t.Fatalf("count directives: %v", err)
	}
	if n != 0 {
		t.Fatalf("директив после отката = %d, want 0", n)
	}
}

// TestIncludeResolution_UpdateIdempotency (задача 4.4): повторный update без
// изменений не создаёт директив (pre-filter); изменённый файл получает новые
// директивы и новый резолв.
func TestIncludeResolution_UpdateIdempotency(t *testing.T) {
	idx, root := newIncludeTestIndexer(t)
	if _, err := idx.Init(root, 1); err != nil {
		t.Fatalf("Init: %v", err)
	}
	before := countIncludeDirectives(t, idx)
	beforeResolved := resolvedCount(t, idx)

	// Повторный update без изменений: отдельный прогон (свежий Indexer).
	updateIdx := &Indexer{
		db:          idx.db,
		config:      idx.config,
		errorLogger: idx.errorLogger,
		shared:      newIndexerSharedState(),
	}
	stats, err := updateIdx.UpdateCtx(context.Background(), root, true, 1)
	if err != nil {
		t.Fatalf("UpdateCtx (no changes): %v", err)
	}
	if stats.PreFilteredFiles == 0 {
		t.Fatalf("PreFilteredFiles = 0, want все файлы pre-filtered")
	}
	if got := countIncludeDirectives(t, idx); got != before {
		t.Fatalf("директив после no-op update = %d, want %d", got, before)
	}

	// Изменённый файл: новый include → новая директива с резолвом.
	writeIncludeFile(t, root, "sub/fallback.sql", "#include \"inc/common.h\"\n")
	stats, err = updateIdx.UpdateCtx(context.Background(), root, true, 1)
	if err != nil {
		t.Fatalf("UpdateCtx (changed file): %v", err)
	}
	if stats.Errors != 0 {
		t.Fatalf("UpdateCtx errors = %d, want 0", stats.Errors)
	}
	// Директива fallback.sql пересоздана: старая (missing_dir) удалена с
	// поколением, новая (inc/common.h) записана и разрешена.
	if _, id, ok := includeDirectiveRow(t, idx, "sub/fallback.sql", "inc/common.h"); !ok || id == 0 {
		t.Errorf("fallback.sql после изменения: директива inc/common.h resolved=%d exists=%v, want resolved", id, ok)
	}
	var oldDirectives int
	if err := idx.db.QueryRow(`
		SELECT count(*) FROM include_directives d
		JOIN files s ON s.id = d.file_id
		WHERE s.rel_path = 'sub/fallback.sql' AND d.include_path = 'missing_dir/common.h'
	`).Scan(&oldDirectives); err != nil {
		t.Fatalf("count old fallback directives: %v", err)
	}
	if oldDirectives != 0 {
		t.Errorf("fallback.sql: старая директива missing_dir/common.h осталась после переиндексации (%d)", oldDirectives)
	}
	if got := countIncludeDirectives(t, idx); got != before {
		t.Fatalf("директив после изменённого файла = %d, want %d (пересоздание 1:1)", got, before)
	}
	if got := resolvedCount(t, idx); got != beforeResolved {
		t.Fatalf("resolved после изменённого файла = %d, want %d", got, beforeResolved)
	}
}

// TestIncludeResolution_DuplicateDirectiveBatch (задачи 3.1/3.2, C3 ревью):
// две идентичные директивы (path, line) в одном файле (SMF-подобный случай,
// где строка не различает повторы) — мультимап раздаёт обеим собственные id,
// обе регистрируются в pending и обе резолвятся.
func TestIncludeResolution_DuplicateDirectiveBatch(t *testing.T) {
	db := testutil.Open(t)
	idx := &Indexer{
		db:          db,
		config:      &config.Config{Indexer: config.IndexerConfig{Parallel: 1, BatchSize: 100}},
		errorLogger: log.New(io.Discard, "", 0),
		shared:      newIndexerSharedState(),
	}

	srcID := seedIncludeFileRow(t, idx, "D:/dup/src.smf", "dup/src.smf", "smf")
	targetID := seedIncludeFileRow(t, idx, "D:/dup/common.h", "dup/common.h", "h")

	err := idx.saveIncludeDirectives(context.Background(), srcID, "D:/dup/src.smf", []includeDirectiveLine{
		{IncludePath: "common.h", LineNumber: 1},
		{IncludePath: "common.h", LineNumber: 1},
	})
	if err != nil {
		t.Fatalf("saveIncludeDirectives: %v", err)
	}

	var total, distinct int
	if err := idx.db.QueryRow(`
		SELECT count(*), count(DISTINCT id) FROM include_directives WHERE file_id = $1
	`, srcID).Scan(&total, &distinct); err != nil {
		t.Fatalf("count directives: %v", err)
	}
	if total != 2 || distinct != 2 {
		t.Fatalf("директив = %d (distinct id = %d), want 2 и 2", total, distinct)
	}

	idx.shared.pendingMu.Lock()
	refs := append([]*PendingIncludeRef(nil), idx.shared.pendingIncludeRefs...)
	idx.shared.pendingMu.Unlock()
	if len(refs) != 2 {
		t.Fatalf("pending refs = %d, want 2", len(refs))
	}
	if refs[0].DirectiveID == refs[1].DirectiveID || refs[0].DirectiveID == 0 || refs[1].DirectiveID == 0 {
		t.Fatalf("pending refs DirectiveID = %d и %d, want две разные ненулевые", refs[0].DirectiveID, refs[1].DirectiveID)
	}

	collector := &statsCollector{}
	idx.postProcessIncludeDirectives(context.Background(), collector)
	if snapshot := collector.Snapshot(); snapshot.Errors != 0 {
		t.Fatalf("postProcess errors = %d, want 0", snapshot.Errors)
	}
	var resolved int
	if err := idx.db.QueryRow(`
		SELECT count(*) FROM include_directives
		WHERE file_id = $1 AND resolved_file_id = $2
	`, srcID, targetID).Scan(&resolved); err != nil {
		t.Fatalf("count resolved: %v", err)
	}
	if resolved != 2 {
		t.Fatalf("резолвнуто %d директив, want 2 (обе на %d)", resolved, targetID)
	}
}

func resolvedCount(t *testing.T, idx *Indexer) int {
	t.Helper()
	var n int
	if err := idx.db.QueryRow(`SELECT count(*) FROM include_directives WHERE resolved_file_id IS NOT NULL`).Scan(&n); err != nil {
		t.Fatalf("count resolved: %v", err)
	}
	return n
}

func seedIncludeFileRow(t *testing.T, idx *Indexer, path, relPath, extension string) int64 {
	t.Helper()
	var scanID int64
	if err := idx.db.QueryRow(`INSERT INTO scan_runs (root_path, status) VALUES ('/seed', 'done') RETURNING id`).Scan(&scanID); err != nil {
		t.Fatalf("insert scan run: %v", err)
	}
	var id int64
	if err := idx.db.QueryRow(`
		INSERT INTO files (scan_run_id, path, rel_path, extension, hash_sha256, modified_at, encoding, language)
		VALUES ($1, $2, $3, $4, 'h', NOW(), '', '')
		RETURNING id
	`, scanID, path, relPath, extension).Scan(&id); err != nil {
		t.Fatalf("insert file %s: %v", path, err)
	}
	return id
}

func insertDirectiveRow(t *testing.T, idx *Indexer, fileID int64, includePath string, resolved *int64) int64 {
	t.Helper()
	var id int64
	if err := idx.db.QueryRow(`
		INSERT INTO include_directives (file_id, include_path, resolved_file_id, line_number)
		VALUES ($1, $2, $3, 1) RETURNING id
	`, fileID, includePath, resolved).Scan(&id); err != nil {
		t.Fatalf("insert directive %s: %v", includePath, err)
	}
	return id
}

func resolvedOf(t *testing.T, idx *Indexer, directiveID int64) int64 {
	t.Helper()
	var id *int64
	if err := idx.db.QueryRow(`SELECT resolved_file_id FROM include_directives WHERE id = $1`, directiveID).Scan(&id); err != nil {
		t.Fatalf("select directive %d: %v", directiveID, err)
	}
	if id == nil {
		return 0
	}
	return *id
}
