//go:build integration

package store_test

import (
	"context"
	"fmt"
	"sort"
	"strings"
	"testing"

	"github.com/codebase/internal/model"
	"github.com/codebase/internal/store"
	"github.com/codebase/internal/store/testutil"
	"github.com/lib/pq"
)

// preciseProbe — упоминание (источник, scope файла спеки, имя): эталон
// «результат lookup изменился» для проверки эквивалентности precise.
type preciseProbe struct {
	source store.SpecSourceRef
	scope  store.LookupScope
	name   string
}

// preciseFixture — tier-фикстура (fa-tier: develop default + SP; fa-tier-other)
// с тремя spec-файлами по скоупам и упоминаниями процедур.
type preciseFixture struct {
	db                            *store.DB
	scanID                        int64
	productID, otherProductID     int64
	devBranchID, spBranchID       int64
	devFile, spFile, otherFile    int64
	devProc, spProc, spOnly, util int64
	specDev, specSP, specOther    store.SpecSourceRef
	probes                        []preciseProbe
}

func newPreciseFixture(t *testing.T) *preciseFixture {
	t.Helper()
	db := testutil.Open(t)
	ctx := context.Background()
	f := &preciseFixture{db: db}
	f.productID, f.otherProductID, f.devBranchID, f.spBranchID, f.devProc, f.spProc, f.spOnly, f.util = seedTierLookupFixture(t, db)
	f.scanID, _ = db.CreateScanRun(ctx, "/precise")
	// Файлы фикстуры, в которых лежат процедуры (для мутаций реатрибуции).
	fileOf := func(procID int64) int64 {
		t.Helper()
		var id int64
		if err := db.QueryRow(`SELECT file_id FROM sql_procedures WHERE id = $1`, procID).Scan(&id); err != nil {
			t.Fatalf("file of proc %d: %v", procID, err)
		}
		return id
	}
	f.devFile, f.spFile, f.otherFile = fileOf(f.devProc), fileOf(f.spProc), fileOf(f.util)

	otherBranchID := int64(0)
	if err := db.QueryRow(`SELECT id FROM ds_products_branch WHERE ds_product_id = $1`, f.otherProductID).Scan(&otherBranchID); err != nil {
		t.Fatalf("other branch: %v", err)
	}

	spec := func(productID, branchID int64, path string, mentions ...string) store.SpecSourceRef {
		t.Helper()
		var fileID int64
		if err := db.QueryRow(`INSERT INTO files (scan_run_id, ds_product_id, ds_product_branch_id, path, rel_path, extension, hash_sha256, modified_at) VALUES ($1, $2, $3, $4, $4, 'md', 'h', NOW()) RETURNING id`, f.scanID, productID, branchID, path).Scan(&fileID); err != nil {
			t.Fatalf("insert spec file %s: %v", path, err)
		}
		var cfgID, capID int64
		if err := db.QueryRow(`INSERT INTO spec_configs (file_id, product_name) VALUES ($1, 'p') RETURNING id`, fileID).Scan(&cfgID); err != nil {
			t.Fatalf("insert config: %v", err)
		}
		if err := db.QueryRow(`INSERT INTO spec_capabilities (file_id, spec_config_id, capability_name) VALUES ($1, $2, $3) RETURNING id`, fileID, cfgID, path).Scan(&capID); err != nil {
			t.Fatalf("insert capability: %v", err)
		}
		for i, name := range mentions {
			if _, err := db.Exec(`INSERT INTO spec_code_mentions (file_id, source_type, source_id, mention_name, mention_kind, line_number) VALUES ($1, 'spec_capability', $2, $3, 'procedure', $4)`, fileID, capID, name, i+1); err != nil {
				t.Fatalf("insert mention %s: %v", name, err)
			}
		}
		return store.SpecSourceRef{Type: "spec_capability", ID: capID}
	}
	f.specDev = spec(f.productID, f.devBranchID, "/repo/fa-tier/openspec/specs/dev/spec.md", "TIER_MyProc", "TIER_OnlyInSP", "TIER_UTIL_X")
	f.specSP = spec(f.productID, f.spBranchID, "/repo/fa-tier-11017/openspec/specs/sp/spec.md", "TIER_MyProc", "TIER_OnlyInSP", "TIER_UTIL_X")
	f.specOther = spec(f.otherProductID, otherBranchID, "/repo/fa-tier-other/openspec/specs/o/spec.md", "TIER_MyProc")
	f.probes = []preciseProbe{
		{f.specDev, store.LookupScope{ProductID: f.productID, BranchID: f.devBranchID}, "TIER_MyProc"},
		{f.specDev, store.LookupScope{ProductID: f.productID, BranchID: f.devBranchID}, "TIER_OnlyInSP"},
		{f.specDev, store.LookupScope{ProductID: f.productID, BranchID: f.devBranchID}, "TIER_UTIL_X"},
		{f.specSP, store.LookupScope{ProductID: f.productID, BranchID: f.spBranchID}, "TIER_MyProc"},
		{f.specSP, store.LookupScope{ProductID: f.productID, BranchID: f.spBranchID}, "TIER_OnlyInSP"},
		{f.specSP, store.LookupScope{ProductID: f.productID, BranchID: f.spBranchID}, "TIER_UTIL_X"},
		{f.specOther, store.LookupScope{ProductID: f.otherProductID, BranchID: otherBranchID}, "TIER_MyProc"},
	}
	return f
}

// lookupSnapshot — текущий результат lookup'а для каждого зонда.
func (f *preciseFixture) lookupSnapshot(t *testing.T) []int64 {
	t.Helper()
	out := make([]int64, len(f.probes))
	for i, p := range f.probes {
		ids, err := f.db.FindLatestSQLProcedureIDsByNames(context.Background(), []string{p.name}, p.scope)
		if err != nil {
			t.Fatalf("lookup %s: %v", p.name, err)
		}
		out[i] = ids[strings.ToLower(p.name)]
	}
	return out
}

// syncEdges — приводит рёбра references_code источников зондов к результату
// lookup'а (то, что сделала бы стадия): precise читает победителей из relations.
func (f *preciseFixture) syncEdges(t *testing.T, lookups []int64) {
	t.Helper()
	ctx := context.Background()
	sources := store.NewSpecSourceSet()
	for _, p := range f.probes {
		sources.Add(p.source)
	}
	derived := []*model.Relation{}
	for i, p := range f.probes {
		if lookups[i] == 0 {
			continue
		}
		derived = append(derived, &model.Relation{
			SourceType: p.source.Type, SourceID: p.source.ID, TargetType: "sql_procedure", TargetID: lookups[i],
			RelationType: "references_code", Confidence: "spec_mention", LineNumber: i + 1,
		})
	}
	if err := f.db.ReplaceSpecReferenceRelationsBySources(ctx, sources.Refs(), derived, 100); err != nil {
		t.Fatalf("sync edges: %v", err)
	}
}

func refKeys(refs []store.SpecSourceRef) []string {
	keys := make([]string, 0, len(refs))
	for _, r := range refs {
		keys = append(keys, r.Key())
	}
	sort.Strings(keys)
	return keys
}

func sameKeys(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

// assertPreciseEquivalent — для мутации: precise-отбор == множеству
// источников, у которых результат lookup изменился (ground truth), с
// допущением правила 2 (победитель лежит в затронутом файле — отбор без
// сравнения, надмножество). Лог теста — таблица мутация → отобрано/изменилось.
func (f *preciseFixture) assertPreciseEquivalent(t *testing.T, mutation string, touched []int64, before, after []int64) {
	t.Helper()
	ctx := context.Background()
	precise, err := f.db.SpecSourcesAffectedByTouchedEntities(ctx, touched)
	if err != nil {
		t.Fatalf("%s: SpecSourcesAffectedByTouchedEntities: %v", mutation, err)
	}
	changed := []store.SpecSourceRef{}
	winnerInTouched := map[string]struct{}{}
	for i, p := range f.probes {
		if before[i] != after[i] {
			changed = append(changed, p.source)
		}
		if before[i] != 0 {
			var fileID int64
			if err := f.db.QueryRow(`SELECT file_id FROM sql_procedures WHERE id = $1`, before[i]).Scan(&fileID); err != nil {
				t.Fatalf("winner file: %v", err)
			}
			for _, tf := range touched {
				if tf == fileID {
					winnerInTouched[p.source.Key()] = struct{}{}
				}
			}
		}
	}
	changedSet := store.NewSpecSourceSet()
	changedSet.AddAll(changed)
	// precise ⊇ changed: ни один изменившийся источник не пропущен.
	preciseSet := store.NewSpecSourceSet()
	preciseSet.AddAll(precise)
	for _, r := range changedSet.Refs() {
		if !preciseSet.Has(r) {
			t.Fatalf("%s: precise пропустил источник с изменившимся результатом: %v (победитель %v)", mutation, r, diffLookups(f.probes, before, after))
		}
	}
	// precise ⊆ changed ∪ rule2: лишних отборов нет.
	for _, r := range precise {
		if changedSet.Has(r) {
			continue
		}
		if _, ok := winnerInTouched[r.Key()]; !ok {
			t.Fatalf("%s: precise отобрал источник без изменения результата и без победителя в затронутом файле: %v", mutation, r)
		}
	}
	t.Logf("mutation %q: precise=%v changed=%v rule2=%v", mutation, refKeys(precise), refKeys(changedSet.Refs()), winnerInTouched)
}

func diffLookups(probes []preciseProbe, before, after []int64) []string {
	var out []string
	for i := range probes {
		if before[i] != after[i] {
			out = append(out, fmt.Sprintf("%s:%d->%d", probes[i].name, before[i], after[i]))
		}
	}
	return out
}

func mustAffectedSQL(t *testing.T, targetType string) string {
	t.Helper()
	sql, ok := store.SpecSourcesAffectedSQLFor(targetType)
	if !ok {
		t.Fatalf("no precise binding for %s", targetType)
	}
	return sql
}

// TestSpecSourcesAffected_EquivalentToLookupChange (change
// spec-mentions-incremental-resolve, задача 4.5): для каждой мутации precise
// отбирает ровно те источники, у которых результат lookup изменился
// (правило 2 — осознанное надмножество без сравнения).
func TestSpecSourcesAffected_EquivalentToLookupChange(t *testing.T) {
	t.Run("better copy in own branch", func(t *testing.T) {
		f := newPreciseFixture(t)
		before := f.lookupSnapshot(t)
		f.syncEdges(t, before)
		// Новая develop-копия TIER_MyProc (тот же ранг, больший id) —
		// меняет победителя для dev-скоупа и для чужого продукта (develop
		// default-ветка бьёт SP-копию в третьем ярусе), не меняет для SP-скоупа.
		newFile := insertBranchFile(t, f.db, f.scanID, f.productID, f.devBranchID, "/repo/fa-tier/develop/MyProcDev2.sql")
		insertProcDirect(t, f.db, newFile, "TIER_MyProc")
		after := f.lookupSnapshot(t)
		f.assertPreciseEquivalent(t, "better copy", []int64{newFile}, before, after)
	})

	t.Run("copy in other branch of same product excluded", func(t *testing.T) {
		f := newPreciseFixture(t)
		before := f.lookupSnapshot(t)
		f.syncEdges(t, before)
		// SP-копия TIER_UTIL_X: для dev-скоупа не кандидат (чужая ветка того
		// же продукта), для SP-скоупа — branch match, побеждает другой продукт.
		newFile := insertBranchFile(t, f.db, f.scanID, f.productID, f.spBranchID, "/repo/fa-tier-11017/UtilXSP.sql")
		insertProcDirect(t, f.db, newFile, "TIER_UTIL_X")
		after := f.lookupSnapshot(t)
		if before[2] != after[2] || before[5] == after[5] {
			t.Fatalf("предусловие мутации нарушено: dev %d->%d (want same), sp %d->%d (want changed)", before[2], after[2], before[5], after[5])
		}
		f.assertPreciseEquivalent(t, "excluded copy", []int64{newFile}, before, after)
	})

	t.Run("unresolved becomes resolved, two mentions", func(t *testing.T) {
		f := newPreciseFixture(t)
		before := f.lookupSnapshot(t)
		if before[1] != 0 || before[4] == 0 {
			t.Fatalf("предусловие: TIER_OnlyInSP неразрешён для dev (%d) и разрешён для sp (%d)", before[1], before[4])
		}
		f.syncEdges(t, before)
		// Develop-копия TIER_OnlyInSP: dev-скоуп начинает резолвиться
		// (правило 1, источник с двумя упоминаниями отбирается точечно),
		// sp-скоуп сохраняет свою копию (branch match бьёт default-ветку).
		newFile := insertBranchFile(t, f.db, f.scanID, f.productID, f.devBranchID, "/repo/fa-tier/develop/OnlyInSPDev.sql")
		insertProcDirect(t, f.db, newFile, "TIER_OnlyInSP")
		after := f.lookupSnapshot(t)
		f.assertPreciseEquivalent(t, "unresolved resolved", []int64{newFile}, before, after)
	})

	t.Run("winner file reattributed", func(t *testing.T) {
		f := newPreciseFixture(t)
		before := f.lookupSnapshot(t)
		f.syncEdges(t, before)
		// Файл победителя SP-скоупа (SP-копия) теряет ветку: ярус «ветка
		// scope» больше не действует, ярус «продукт без линии» допускает
		// копию, но default-ветка develop-копии бьёт её — результат
		// меняется; precise отбирает источник правилом 2 (победитель в
		// затронутом файле) — и правилом 3 хватило бы.
		if _, err := f.db.Exec(`UPDATE files SET ds_product_branch_id = NULL WHERE id = $1`, f.spFile); err != nil {
			t.Fatalf("reattribute: %v", err)
		}
		after := f.lookupSnapshot(t)
		if before[3] == after[3] {
			t.Fatalf("предусловие: реатрибуция файла победителя должна менять результат SP-скоупа")
		}
		f.assertPreciseEquivalent(t, "winner reattributed", []int64{f.spFile}, before, after)
	})

	t.Run("copy in other product", func(t *testing.T) {
		f := newPreciseFixture(t)
		before := f.lookupSnapshot(t)
		f.syncEdges(t, before)
		// SP-копия TIER_MyProc с меньшим id уже есть; добавляем копию в
		// чужом продукте (default-ветка, но product_match проигрывает) —
		// ни для одного скоупа fa-tier победитель не меняется; для чужого
		// продукта own-копия побеждает (product_match) — тоже меняется.
		newFile := insertBranchFile(t, f.db, f.scanID, f.otherProductID, 0, "/repo/fa-tier-other/develop/MyProcOther.sql")
		insertProcDirect(t, f.db, newFile, "TIER_MyProc")
		after := f.lookupSnapshot(t)
		if before[0] != after[0] || before[3] != after[3] {
			t.Fatalf("предусловие: для скоупов fa-tier копия чужого продукта не меняет результат")
		}
		f.assertPreciseEquivalent(t, "other product copy", []int64{newFile}, before, after)
	})
}

// TestSpecSourcesAffected_PlanUsesIndexes (задача 4.2): при
// enable_seqscan = off precise-запрос не делает Seq Scan по таблицам
// сущностей и spec_code_mentions; стоимость растёт по затронутым файлам,
// а не по копиям popular-имени (fixture: 100 копий имени).
func TestSpecSourcesAffected_PlanUsesIndexes(t *testing.T) {
	f := newPreciseFixture(t)
	before := f.lookupSnapshot(t)
	f.syncEdges(t, before)
	// 100 копий TIER_MyProc в чужих файлах (popular-имя).
	for i := 0; i < 100; i++ {
		fw := insertBranchFile(t, f.db, f.scanID, f.otherProductID, 0, fmt.Sprintf("/repo/fa-tier-other/bulk/copy%03d.sql", i))
		insertProcDirect(t, f.db, fw, "TIER_MyProc")
	}
	newFile := insertBranchFile(t, f.db, f.scanID, f.productID, f.devBranchID, "/repo/fa-tier/develop/MyProcDev2.sql")
	insertProcDirect(t, f.db, newFile, "TIER_MyProc")

	if _, err := f.db.Exec(`SET enable_seqscan = off`); err != nil {
		t.Fatalf("SET enable_seqscan: %v", err)
	}
	defer func() { _, _ = f.db.Exec(`SET enable_seqscan = on`) }()

	plan := explainPlanParams(t, f.db, mustAffectedSQL(t, "sql_procedure"), pq.Array([]int64{newFile}), pq.Array([]string{"procedure"}), "sql_procedure")
	for _, seq := range []string{"Seq Scan on sql_procedures", "Seq Scan on spec_code_mentions"} {
		if strings.Contains(plan, seq) {
			t.Fatalf("план precise содержит %q:\n%s", seq, plan)
		}
	}
	for _, idx := range []string{"idx_sql_procedures_file_id", "idx_spec_code_mentions_name_lower"} {
		if !strings.Contains(plan, idx) {
			t.Fatalf("план precise не использует %s:\n%s", idx, plan)
		}
	}

	// Функционально: 100 копий не мешают отобрать изменившиеся источники.
	after := f.lookupSnapshot(t)
	f.assertPreciseEquivalent(t, "popular name 100 copies", []int64{newFile}, before, after)
}
