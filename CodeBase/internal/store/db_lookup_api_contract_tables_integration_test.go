//go:build integration

package store_test

import (
	"context"
	"sort"
	"strings"
	"testing"

	"github.com/codebase/internal/store"
	"github.com/codebase/internal/store/testutil"
	"github.com/lib/pq"
)

// legacyAPIContractTablesOwnersSQL — прежняя двухпроходная форма lookup'а
// владельцев контрактных таблиц (эталон эквивалентности для однопроходной,
// change spec-mentions-incremental-resolve, задача 1.3).
const legacyAPIContractTablesOwnersSQL = `
	SELECT c.name_key, array_agg(DISTINCT c.contract_id) AS contract_ids
	FROM (
		SELECT LOWER(t.table_name) AS name_key, t.contract_id AS contract_id,
		       (NOT f.is_generated) AS not_generated
		FROM api_contract_tables t
		JOIN api_contracts c ON c.id = t.contract_id
		JOIN files f ON f.id = c.file_id
		WHERE LOWER(t.table_name) = ANY($1)
	) c
	JOIN (
		SELECT name_key, BOOL_OR(not_generated) AS has_canonical
		FROM (
			SELECT LOWER(t.table_name) AS name_key, (NOT f.is_generated) AS not_generated
			FROM api_contract_tables t
			JOIN api_contracts c ON c.id = t.contract_id
			JOIN files f ON f.id = c.file_id
			WHERE LOWER(t.table_name) = ANY($1)
		) cc
		GROUP BY name_key
	) pref ON pref.name_key = c.name_key
	WHERE (NOT pref.has_canonical) OR c.not_generated
	GROUP BY c.name_key
`

// explainPlanParams — EXPLAIN (COSTS OFF) запроса с параметрами на текущей
// сессии (после SET enable_seqscan = off).
func explainPlanParams(t *testing.T, db *store.DB, query string, args ...interface{}) string {
	t.Helper()
	rows, err := db.Query("EXPLAIN (COSTS OFF) "+query, args...)
	if err != nil {
		t.Fatalf("EXPLAIN: %v", err)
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

// TestFindAPIContractIDsByTableNames_SinglePassEquivalent — однопроходный
// lookup возвращает то же, что прежний двухпроходный, на фикстуре с копиями,
// несколькими владельцами и несколькими контрактами в одном файле.
func TestFindAPIContractIDsByTableNames_SinglePassEquivalent(t *testing.T) {
	db := testutil.Open(t)
	ctx := context.Background()
	scanID, err := db.CreateScanRun(ctx, "/repo")
	if err != nil {
		t.Fatalf("CreateScanRun: %v", err)
	}
	productID, err := db.GetOrCreateDSProductIDByName(ctx, "fa-contracts")
	if err != nil {
		t.Fatalf("product: %v", err)
	}
	canonicalFile := insertFileGen(t, db, scanID, productID, "/repo/fa-contracts/DSArchitectData/contracts.xml", false)
	otherCanonical := insertFileGen(t, db, scanID, productID, "/repo/fa-contracts/DSArchitectData/more.xml", false)
	copyFile := insertFileGen(t, db, scanID, productID, "/repo/fa-contracts/Server/UPLOAD/contracts.xml", true)

	// T_shared: два канона + копия → оба канона.
	// T_copy_only: только копия → копия возвращается.
	// T_multi_copy: две копии, канона нет → обе копии.
	// T_missing: никто не объявляет.
	insertContractWithTable(t, db, canonicalFile, "CON_A", "pAPI_T_Shared")
	insertContractWithTable(t, db, otherCanonical, "CON_B", "pAPI_T_Shared")
	insertContractWithTable(t, db, copyFile, "CON_A_Copy", "pAPI_T_Shared")
	copyOnly := insertContractWithTable(t, db, copyFile, "CON_Only", "pAPI_T_Copy_Only")
	insertContractWithTable(t, db, copyFile, "CON_MC1", "pAPI_T_Multi_Copy")
	insertContractWithTable(t, db, copyFile, "CON_MC2", "pAPI_T_Multi_Copy")

	names := []string{"pAPI_T_Shared", "papi_t_copy_only", "PAPI_T_MULTI_COPY", "pAPI_T_Missing"}
	got, err := db.FindAPIContractIDsByTableNames(ctx, names)
	if err != nil {
		t.Fatalf("FindAPIContractIDsByTableNames: %v", err)
	}
	want := map[string][]int64{}
	rows, err := db.Query(legacyAPIContractTablesOwnersSQL, pq.Array([]string{"papi_t_shared", "papi_t_copy_only", "papi_t_multi_copy", "papi_t_missing"}))
	if err != nil {
		t.Fatalf("legacy lookup: %v", err)
	}
	for rows.Next() {
		var name string
		var ids pq.Int64Array
		if err := rows.Scan(&name, &ids); err != nil {
			t.Fatalf("scan legacy: %v", err)
		}
		want[name] = []int64(ids)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		t.Fatalf("legacy rows: %v", err)
	}

	if len(got) != len(want) {
		t.Fatalf("ключи отличаются: got %v, want %v", got, want)
	}
	sorted := func(ids []int64) []int64 {
		out := append([]int64(nil), ids...)
		sort.Slice(out, func(i, j int) bool { return out[i] < out[j] })
		return out
	}
	for name, wantIDs := range want {
		gotIDs := sorted(got[name])
		wantIDs = sorted(wantIDs)
		if len(gotIDs) != len(wantIDs) {
			t.Fatalf("%s: owners got %v, want %v", name, gotIDs, wantIDs)
		}
		for i := range gotIDs {
			if gotIDs[i] != wantIDs[i] {
				t.Fatalf("%s: owners got %v, want %v", name, gotIDs, wantIDs)
			}
		}
	}
	// Явные ожидания ключевых случаев (не только «как раньше»).
	if ids := got["papi_t_shared"]; len(ids) != 2 {
		t.Fatalf("shared table: got %v, want 2 canonical owners", ids)
	}
	if ids := got["papi_t_copy_only"]; len(ids) != 1 || ids[0] != copyOnly {
		t.Fatalf("copy-only table: got %v, want [%d]", ids, copyOnly)
	}
	if ids := got["papi_t_multi_copy"]; len(ids) != 2 {
		t.Fatalf("multi-copy table: got %v, want 2 copy owners (канона нет)", ids)
	}
	if _, ok := got["papi_t_missing"]; ok {
		t.Fatalf("missing table must be absent, got %v", got["papi_t_missing"])
	}
}

// TestFindAPIContractIDsByTableNames_UsesIndex — план-проверка при
// enable_seqscan = off: предикат LOWER(table_name) = ANY(...) в production-
// форме lookup обслуживается idx_api_contract_tables_lower_table_name.
func TestFindAPIContractIDsByTableNames_UsesIndex(t *testing.T) {
	db := testutil.Open(t)
	ctx := context.Background()
	scanID, err := db.CreateScanRun(ctx, "/repo")
	if err != nil {
		t.Fatalf("CreateScanRun: %v", err)
	}
	productID, err := db.GetOrCreateDSProductIDByName(ctx, "fa-contracts")
	if err != nil {
		t.Fatalf("product: %v", err)
	}
	for i := 0; i < 40; i++ {
		f := insertFileGen(t, db, scanID, productID, "/repo/fa-contracts/DSArchitectData/c.xml", false)
		insertContractWithTable(t, db, f, "CON_Filler", "pAPI_Filler")
	}
	if _, err := db.Exec(`SET enable_seqscan = off`); err != nil {
		t.Fatalf("SET enable_seqscan: %v", err)
	}
	defer func() { _, _ = db.Exec(`SET enable_seqscan = on`) }()

	plan := explainPlanParams(t, db, store.APIContractTablesOwnersSQL, pq.Array([]string{"papi_filler"}))
	if !strings.Contains(plan, "idx_api_contract_tables_lower_table_name") || !strings.Contains(plan, "Index") {
		t.Fatalf("план lookup контрактных таблиц не использует idx_api_contract_tables_lower_table_name:\n%s", plan)
	}
	if strings.Contains(plan, "Seq Scan on api_contract_tables") {
		t.Fatalf("план содержит Seq Scan по api_contract_tables:\n%s", plan)
	}
}
