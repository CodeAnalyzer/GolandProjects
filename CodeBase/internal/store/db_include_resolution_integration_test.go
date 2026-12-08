//go:build integration

package store_test

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"github.com/codebase/internal/store"
	"github.com/codebase/internal/store/testutil"
)

// seedIncludeFile вставляет строку files с явными path/rel_path/extension и
// возвращает id (для тестов пакетного резолва include-директив).
func seedIncludeFile(t *testing.T, db *store.DB, path, relPath, extension string) int64 {
	t.Helper()
	var scanID int64
	if err := db.QueryRow(`INSERT INTO scan_runs (root_path, status) VALUES ('/seed', 'done') RETURNING id`).Scan(&scanID); err != nil {
		t.Fatalf("insert scan run: %v", err)
	}
	var id int64
	if err := db.QueryRow(`
		INSERT INTO files (scan_run_id, path, rel_path, extension, hash_sha256, modified_at, encoding, language)
		VALUES ($1, $2, $3, $4, 'h', NOW(), '', '')
		RETURNING id
	`, scanID, path, relPath, extension).Scan(&id); err != nil {
		t.Fatalf("insert file %s: %v", path, err)
	}
	return id
}

// TestIdxFilesLower_CreatedByInitSchema (change batch-include-resolution,
// задача 1.1): InitSchema создаёт оба функциональных индекса
// idx_files_lower_path / idx_files_lower_rel_path на files(LOWER(...)).
func TestIdxFilesLower_CreatedByInitSchema(t *testing.T) {
	db := testutil.Open(t)

	if _, err := db.Exec(`DROP INDEX IF EXISTS idx_files_lower_path, idx_files_lower_rel_path`); err != nil {
		t.Fatalf("drop indexes: %v", err)
	}
	testutil.ResetSchemaVersion(t, db)
	if err := db.InitSchema(); err != nil {
		t.Fatalf("InitSchema (v10): %v", err)
	}

	for indexName, column := range map[string]string{
		"idx_files_lower_path":     "lower(path)",
		"idx_files_lower_rel_path": "lower(rel_path)",
	} {
		var indexdef string
		err := db.QueryRow(`
			SELECT indexdef FROM pg_indexes
			WHERE indexname = $1 AND tablename = 'files'
		`, indexName).Scan(&indexdef)
		if err != nil {
			t.Fatalf("%s не создан InitSchema: %v", indexName, err)
		}
		if !strings.Contains(strings.ToLower(indexdef), column) {
			t.Fatalf("%s indexdef = %q, want expression %q", indexName, indexdef, column)
		}
	}
}

// TestIdxFilesLower_MigrationAndReadOnly (задача 1.2): на БД предыдущей
// версии схемы (маркер сброшен, индексы удалены — эмуляция v9) до
// ближайшего update read-only-проверка требует обновления схемы, update
// (InitSchema) применяет миграцию и возвращает CheckSchemaVersion в норму.
func TestIdxFilesLower_MigrationAndReadOnly(t *testing.T) {
	db := testutil.Open(t)

	if _, err := db.Exec(`DROP INDEX IF EXISTS idx_files_lower_path, idx_files_lower_rel_path`); err != nil {
		t.Fatalf("drop indexes: %v", err)
	}
	testutil.ResetSchemaVersion(t, db)

	if err := db.CheckSchemaVersion(context.Background()); err == nil {
		t.Fatal("CheckSchemaVersion после сброса маркера: err = nil, want ошибка необходимости обновления схемы")
	}
	if err := db.InitSchema(); err != nil {
		t.Fatalf("InitSchema (миграция v10): %v", err)
	}
	if err := db.CheckSchemaVersion(context.Background()); err != nil {
		t.Fatalf("CheckSchemaVersion после миграции: %v", err)
	}

	var count int
	if err := db.QueryRow(`
		SELECT count(*) FROM pg_indexes
		WHERE tablename = 'files' AND indexname IN ('idx_files_lower_path', 'idx_files_lower_rel_path')
	`).Scan(&count); err != nil {
		t.Fatalf("count lower indexes: %v", err)
	}
	if count != 2 {
		t.Fatalf("индексов files(LOWER(...)) = %d, want 2", count)
	}
}

// TestIdxFilesLower_ExplainUsesIndex (задача 1.2): структурная
// EXPLAIN-проверка production-формы пакетного резолва при enable_seqscan=off —
// ветка LOWER(path) = ANY(...) обслуживается idx_files_lower_path, ветка
// LOWER(rel_path) = ANY(...) — idx_files_lower_rel_path (доступность
// индекса планировщику, а не выбор по стоимости на малых данных).
func TestIdxFilesLower_ExplainUsesIndex(t *testing.T) {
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

	branches := []struct {
		predicate string
		wantIndex string
	}{
		{`SELECT id FROM files WHERE LOWER(path) = ANY(ARRAY['d:/bulk/narrow/a.sql'])`, "idx_files_lower_path"},
		{`SELECT id FROM files WHERE LOWER(rel_path) = ANY(ARRAY['d:/bulk/narrow/a.sql'])`, "idx_files_lower_rel_path"},
	}
	for _, branch := range branches {
		plan := explainQuery(t, db, branch.predicate)
		if !strings.Contains(plan, branch.wantIndex) {
			t.Fatalf("план ветки %q не использует %s:\n%s", branch.predicate, branch.wantIndex, plan)
		}
		if !strings.Contains(plan, "Index") {
			t.Fatalf("план ветки %q не содержит Index Scan/Bitmap Index Scan:\n%s", branch.predicate, plan)
		}
	}
}

func explainQuery(t *testing.T, db *store.DB, query string) string {
	t.Helper()
	rows, err := db.Query(`EXPLAIN ` + query)
	if err != nil {
		t.Fatalf("EXPLAIN %s: %v", query, err)
	}
	defer rows.Close()
	var plan strings.Builder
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
	return plan.String()
}

// TestFindLatestFileIDsByLowerPaths (задача 2.1): дубли поколений →
// максимальный id; нормализованный путь, совпавший по обеим веткам
// (path одного файла и rel_path другого) → максимальный id; отсутствующие
// пути → нет в мапе; нормализация входа (регистр, слэши, пробелы); пустой
// вход — пустая мапа без запроса.
func TestFindLatestFileIDsByLowerPaths(t *testing.T) {
	db := testutil.Open(t)
	ctx := context.Background()

	// Дубли поколений: два поколения одного пути.
	oldID := seedIncludeFile(t, db, "D:/inc/common.h", "inc/common.h", "h")
	newID := seedIncludeFile(t, db, "D:/inc/common.h", "inc/common.h", "h")

	// Совпадение по обеим веткам: path файла A равен rel_path файла B.
	pathBranchID := seedIncludeFile(t, db, "D:/exact/target.h", "other/x.sql", "h")
	bothBranchID := seedIncludeFile(t, db, "D:/other/y.sql", "D:/exact/target.h", "h")

	// Несуществующий путь.
	missing := "D:/no/such/file.h"

	ids, err := db.FindLatestFileIDsByLowerPaths(ctx, []string{
		" D:\\INC\\Common.H ", // регистр + обратные слэши + TrimSpace
		"D:/Exact/Target.H",   // совпадение по обеим веткам
		missing,               // отсутствует
		"",                    // пустой — игнорируется
	})
	if err != nil {
		t.Fatalf("FindLatestFileIDsByLowerPaths: %v", err)
	}

	if got := ids["d:/inc/common.h"]; got != newID {
		t.Errorf("дубли поколений: id = %d, want %d (старое поколение %d)", got, newID, oldID)
	}
	wantBoth := pathBranchID
	if bothBranchID > wantBoth {
		wantBoth = bothBranchID
	}
	if got := ids["d:/exact/target.h"]; got != wantBoth {
		t.Errorf("совпадение по обеим веткам: id = %d, want %d (path=%d, rel_path=%d)", got, wantBoth, pathBranchID, bothBranchID)
	}
	if _, exists := ids["d:/no/such/file.h"]; exists {
		t.Errorf("отсутствующий путь %q попал в результат", missing)
	}
	if len(ids) != 2 {
		t.Errorf("размер результата = %d, want 2: %v", len(ids), ids)
	}

	empty, err := db.FindLatestFileIDsByLowerPaths(ctx, nil)
	if err != nil {
		t.Fatalf("FindLatestFileIDsByLowerPaths(nil): %v", err)
	}
	if len(empty) != 0 {
		t.Errorf("пустой вход: размер = %d, want 0", len(empty))
	}
}

// TestFindLatestFileIDsByLowerPaths_Chunks (задача 2.1/2.2 — требование
// «Уникальных значений больше размера чанка»): 2 100 уникальных путёв
// превышают includeResolveChunkSize → резолв идёт несколькими чанками и
// возвращает все совпадения.
func TestFindLatestFileIDsByLowerPaths_Chunks(t *testing.T) {
	db := testutil.Open(t)
	ctx := context.Background()

	const total = 2100
	var scanID int64
	if err := db.QueryRow(`INSERT INTO scan_runs (root_path, status) VALUES ('/seed', 'done') RETURNING id`).Scan(&scanID); err != nil {
		t.Fatalf("insert scan run: %v", err)
	}
	paths := make([]string, total)
	for i := range paths {
		paths[i] = fmt.Sprintf("D:/chunk/dir%04d/file.h", i)
	}
	// Пакетная вставка одним CopyIn-запросом теста: VALUES-конструкция по
	// 500 строк.
	for i := 0; i < total; i += 500 {
		end := i + 500
		if end > total {
			end = total
		}
		var query strings.Builder
		query.WriteString(`INSERT INTO files (scan_run_id, path, rel_path, extension, hash_sha256, modified_at) VALUES `)
		args := make([]interface{}, 0, (end-i)*5)
		for j := i; j < end; j++ {
			if j > i {
				query.WriteString(", ")
			}
			fmt.Fprintf(&query, "($%d, $%d, $%d, 'h', 'h', NOW())", len(args)+1, len(args)+2, len(args)+3)
			args = append(args, scanID, paths[j], paths[j])
		}
		if _, err := db.Exec(query.String(), args...); err != nil {
			t.Fatalf("insert chunk rows: %v", err)
		}
	}

	ids, err := db.FindLatestFileIDsByLowerPaths(ctx, paths)
	if err != nil {
		t.Fatalf("FindLatestFileIDsByLowerPaths: %v", err)
	}
	if len(ids) != total {
		t.Fatalf("размер результата = %d, want %d (чанки потеряли значения)", len(ids), total)
	}
	for _, path := range paths {
		if id := ids[strings.ToLower(path)]; id == 0 {
			t.Fatalf("путь %s не разрешён", path)
		}
	}
}

// TestFindLatestHFileIDsByLowerBaseNames (задача 2.2): несколько H-файлов с
// одинаковым basename → максимальный id; два basename в одном запросе →
// каждый свой max id; не-H файлы не матчатся; basename отсекается от пути;
// пустой вход — пустая мапа.
func TestFindLatestHFileIDsByLowerBaseNames(t *testing.T) {
	db := testutil.Open(t)
	ctx := context.Background()

	oldAlpha := seedIncludeFile(t, db, "D:/inc/alpha.h", "inc/alpha.h", "h")
	newAlpha := seedIncludeFile(t, db, "D:/v2/alpha.h", "v2/alpha.h", "h")
	beta := seedIncludeFile(t, db, "D:/other/beta.h", "other/beta.h", "h")
	// Не-H файл с тем же basename — не должен матчиться.
	seedIncludeFile(t, db, "D:/junk/beta.sql", "junk/beta.sql", "sql")
	// H-файл с basename «gamma»: rel_path без '/' — LIKE-паттерн '%/gamma.h'
	// матчится только по path-ветке ( basename(path) = basename(rel_path)).
	gammaRel := seedIncludeFile(t, db, "D:/deep/gamma.h", "gamma.h", "h")

	ids, err := db.FindLatestHFileIDsByLowerBaseNames(ctx, []string{
		"ALPHA.H",             // регистр
		"sub/dir/beta.h",      // basename с путём — отсекается
		" D:\\Deep\\GAMMA.H ", // слэши + TrimSpace
		"",
	})
	if err != nil {
		t.Fatalf("FindLatestHFileIDsByLowerBaseNames: %v", err)
	}

	if got := ids["alpha.h"]; got != newAlpha {
		t.Errorf("alpha.h: id = %d, want %d (старый %d)", got, newAlpha, oldAlpha)
	}
	if got := ids["beta.h"]; got != beta {
		t.Errorf("beta.h: id = %d, want %d", got, beta)
	}
	if got := ids["gamma.h"]; got != gammaRel {
		t.Errorf("gamma.h (rel_path-ветка): id = %d, want %d", got, gammaRel)
	}
	if len(ids) != 3 {
		t.Errorf("размер результата = %d, want 3: %v", len(ids), ids)
	}

	empty, err := db.FindLatestHFileIDsByLowerBaseNames(ctx, nil)
	if err != nil {
		t.Fatalf("FindLatestHFileIDsByLowerBaseNames(nil): %v", err)
	}
	if len(empty) != 0 {
		t.Errorf("пустой вход: размер = %d, want 0", len(empty))
	}
}

// TestUpdateIncludeDirectiveResolutions (задача 2.3): пакетный UPDATE
// заполняет resolved_file_id существующих строк; id несуществующей строки —
// 0 rows без ошибки.
func TestUpdateIncludeDirectiveResolutions(t *testing.T) {
	db := testutil.Open(t)
	ctx := context.Background()

	fileID := seedIncludeFile(t, db, "D:/inc/src.sql", "inc/src.sql", "sql")
	targetID := seedIncludeFile(t, db, "D:/inc/common.h", "inc/common.h", "h")

	var d1, d2 int64
	if err := db.QueryRow(`
		INSERT INTO include_directives (file_id, include_path, resolved_file_id, line_number)
		VALUES ($1, 'common.h', NULL, 1) RETURNING id
	`, fileID).Scan(&d1); err != nil {
		t.Fatalf("insert directive 1: %v", err)
	}
	if err := db.QueryRow(`
		INSERT INTO include_directives (file_id, include_path, resolved_file_id, line_number)
		VALUES ($1, 'other.h', NULL, 2) RETURNING id
	`, fileID).Scan(&d2); err != nil {
		t.Fatalf("insert directive 2: %v", err)
	}

	if err := db.UpdateIncludeDirectiveResolutions(ctx, []store.IncludeDirectiveResolution{
		{ID: d1, ResolvedFileID: targetID},
		{ID: d2 + 100000, ResolvedFileID: targetID}, // несуществующая строка
	}); err != nil {
		t.Fatalf("UpdateIncludeDirectiveResolutions: %v", err)
	}

	var r1, r2 int64
	if err := db.QueryRow(`SELECT COALESCE(resolved_file_id, 0) FROM include_directives WHERE id = $1`, d1).Scan(&r1); err != nil {
		t.Fatalf("select directive 1: %v", err)
	}
	if r1 != targetID {
		t.Errorf("resolved_file_id директивы 1 = %d, want %d", r1, targetID)
	}
	if err := db.QueryRow(`SELECT COALESCE(resolved_file_id, 0) FROM include_directives WHERE id = $1`, d2).Scan(&r2); err != nil {
		t.Fatalf("select directive 2: %v", err)
	}
	if r2 != 0 {
		t.Errorf("resolved_file_id директивы 2 = %d, want 0 (не входила в пакет)", r2)
	}

	if err := db.UpdateIncludeDirectiveResolutions(ctx, nil); err != nil {
		t.Fatalf("UpdateIncludeDirectiveResolutions(nil): %v", err)
	}
}

// TestBatchInsertIncludeDirectives (change walk-phase-roundtrip-cleanup,
// задача 3.1): мультиinsert через unnest вставляет все директивы файла
// одним statement; возвращаемые id маппятся по парам
// (include_path, line_number); одинаковые пары (SMF-кейс) дают отдельные
// строки с отдельными id; пустой вход — без обращения к БД; рассинхрон
// длин массивов — ошибка.
func TestBatchInsertIncludeDirectives(t *testing.T) {
	db := testutil.Open(t)
	ctx := context.Background()

	fileID := seedIncludeFile(t, db, "D:/inc/batch.sql", "inc/batch.sql", "sql")

	// Пустой вход — nil без обращения.
	if rows, err := db.BatchInsertIncludeDirectives(ctx, fileID, nil, nil); err != nil || rows != nil {
		t.Fatalf("пустой вход: (%v, %v), want (nil, nil)", rows, err)
	}

	inserted, err := db.BatchInsertIncludeDirectives(ctx, fileID,
		[]string{"common.h", "other.h", "common.h"},
		[]int32{1, 2, 1},
	)
	if err != nil {
		t.Fatalf("BatchInsertIncludeDirectives: %v", err)
	}
	if len(inserted) != 3 {
		t.Fatalf("возвращено строк = %d, want 3", len(inserted))
	}

	// Маппинг id по ключу (include_path, line_number): одинаковые пары —
	// разные id (multimap), разные пары — по своим строкам.
	byKey := make(map[string]map[int32][]int64)
	for _, row := range inserted {
		if row.ID == 0 {
			t.Fatal("id = 0, want сгенерированный")
		}
		lines, ok := byKey[row.IncludePath]
		if !ok {
			lines = make(map[int32][]int64)
			byKey[row.IncludePath] = lines
		}
		lines[row.LineNumber] = append(lines[row.LineNumber], row.ID)
	}
	if ids := byKey["common.h"][1]; len(ids) != 2 || ids[0] == ids[1] {
		t.Errorf("common.h:1 id = %v, want 2 разных id", ids)
	}
	if ids := byKey["other.h"][2]; len(ids) != 1 {
		t.Errorf("other.h:2 id = %v, want 1", ids)
	}

	// В БД — ровно 3 строки с NULL-резолвом и правильными парами.
	var count int
	if err := db.QueryRow(`
		SELECT count(*) FROM include_directives
		WHERE file_id = $1 AND resolved_file_id IS NULL
			AND ((include_path = 'common.h' AND line_number = 1)
				OR (include_path = 'other.h' AND line_number = 2))`,
		fileID).Scan(&count); err != nil {
		t.Fatalf("count directives: %v", err)
	}
	if count != 3 {
		t.Fatalf("строк директив в БД = %d, want 3", count)
	}

	// Рассинхрон длин массивов — ошибка, без вставки.
	if _, err := db.BatchInsertIncludeDirectives(ctx, fileID, []string{"a.h"}, []int32{}); err == nil {
		t.Fatal("рассинхрон длин: err = nil, want ошибка")
	}
}
