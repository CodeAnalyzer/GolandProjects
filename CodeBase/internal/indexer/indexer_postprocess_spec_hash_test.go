package indexer

import "testing"

// TestSpecRelationSetHasher — хеш множества рёбер references_code (change
// reduce-incremental-update-dead-tuples): порядок строк не влияет на хеш,
// изменение любого поля меняет хеш, каноническая строка совпадает с формой
// COPY (пять колонок через '|').
func TestSpecRelationSetHasher(t *testing.T) {
	rows := [][5]interface{}{
		{"spec_capability", int64(5), "sql_procedure", int64(101), 10},
		{"spec_scenario", int64(7), "api_contract", int64(202), 18},
		{"spec_requirement", int64(9), "sql_table", int64(303), 0},
	}
	hashOf := func(order [][5]interface{}) uint64 {
		var h specRelationSetHasher
		for _, r := range order {
			h.Add(r[0].(string), r[1].(int64), r[2].(string), r[3].(int64), r[4].(int))
		}
		return h.sum
	}
	base := hashOf(rows)
	if base == 0 {
		t.Fatal("hash of non-empty set must not be zero")
	}
	// Порядок не влияет.
	reversed := [][5]interface{}{rows[2], rows[0], rows[1]}
	if got := hashOf(reversed); got != base {
		t.Fatalf("hash depends on order: %d vs %d", got, base)
	}
	// Изменение любого поля меняет хеш.
	for i := 0; i < 5; i++ {
		mutated := [][5]interface{}{rows[0], rows[1], rows[2]}
		r := mutated[1]
		switch i {
		case 0:
			r[0] = "spec_usecase"
		case 1:
			r[1] = int64(8)
		case 2:
			r[2] = "dfm_form"
		case 3:
			r[3] = int64(203)
		case 4:
			r[4] = 19
		}
		mutated[1] = r
		if got := hashOf(mutated); got == base {
			t.Fatalf("mutation of field %d did not change hash", i)
		}
	}
	// Каноническая строка — форма COPY.
	if got, want := specRelationKey("spec_capability", 5, "sql_procedure", 101, 10),
		"spec_capability|5|sql_procedure|101|10"; got != want {
		t.Fatalf("specRelationKey = %q, want %q", got, want)
	}
	// Постатейный FNV (Add) эквивалентен FNV целой канонической строки —
	// включая нулевые и отрицательные числа (форма strconv.AppendInt).
	for _, r := range [][5]interface{}{
		{"spec_capability", int64(5), "sql_procedure", int64(101), 10},
		{"spec_scenario", int64(0), "api_contract", int64(0), 0},
		{"x", int64(-7), "y", int64(-9223372036854775808), -1},
	} {
		var h specRelationSetHasher
		h.Add(r[0].(string), r[1].(int64), r[2].(string), r[3].(int64), r[4].(int))
		if want := fnv1a64(specRelationKey(r[0].(string), r[1].(int64), r[2].(string), r[3].(int64), r[4].(int))); h.sum != want {
			t.Fatalf("Add(%v) = %d, want fnv1a64(key) = %d", r, h.sum, want)
		}
	}
	// Add не аллоцирует (комментарий контракта: ~2 млн рёбер за сравнение).
	var h specRelationSetHasher
	if allocs := testing.AllocsPerRun(1000, func() {
		h.Add("spec_capability", 5, "sql_procedure", 101, 10)
	}); allocs != 0 {
		t.Fatalf("Add allocates %v objects per call, want 0", allocs)
	}
	// Пустое множество — нулевой хеш (совпадает с пустой БД после TRUNCATE).
	if got := hashOf(nil); got != 0 {
		t.Fatalf("hash of empty set = %d, want 0", got)
	}
}
