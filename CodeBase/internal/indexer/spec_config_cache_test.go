package indexer

import (
	"fmt"
	"sync"
	"testing"

	"github.com/lib/pq"
)

// TestSpecConfigCache_PublishInvalidate: механика отложенной фиксации кеша
// spec-конфигураций — publish промахов после COMMIT, инвалидация used-ключей
// при spec_config-ошибке, конкурентный доступ под мьютексом.
func TestSpecConfigCache_PublishInvalidate(t *testing.T) {
	shared := newIndexerSharedState()
	keyA := specConfigKey{dsProductID: 1, rootDir: "D:/repo/openspec"}
	keyB := specConfigKey{dsProductID: 2, rootDir: "D:/repo/openspec"}

	// Промах: кеш пуст.
	if _, ok := shared.lookupSpecConfig(keyA); ok {
		t.Fatal("lookup на пустом кеше = hit, want miss")
	}

	// Транзакция файла: miss по keyA (полный путь), hit по keyB (из shared).
	pending := newSpecConfigPending()
	pending.misses[keyA] = 100
	pending.used[keyB] = struct{}{}
	shared.publishSpecConfigPending(pending)

	// После COMMIT промах опубликован.
	if id, ok := shared.lookupSpecConfig(keyA); !ok || id != 100 {
		t.Fatalf("lookup keyA после publish = (%d, %v), want (100, true)", id, ok)
	}
	if _, ok := shared.lookupSpecConfig(keyB); ok {
		t.Fatal("lookup keyB (только used, без промаха) = hit, want miss")
	}

	// Другая транзакция упала с ошибкой отсутствия конфигурации:
	// used-ключи инвалидируются, промахи этой транзакции не публикуются.
	failed := newSpecConfigPending()
	failed.used[keyA] = struct{}{}
	failed.used[keyB] = struct{}{}
	failed.misses[keyB] = 200
	shared.invalidateSpecConfigPending(failed)

	if _, ok := shared.lookupSpecConfig(keyA); ok {
		t.Fatal("lookup keyA после invalidate = hit, want miss")
	}

	// Повторное разрешение keyA после инвалидации — новый pending
	// публикуется и снова виден.
	recovered := newSpecConfigPending()
	recovered.misses[keyA] = 300
	shared.publishSpecConfigPending(recovered)
	if id, ok := shared.lookupSpecConfig(keyA); !ok || id != 300 {
		t.Fatalf("lookup keyA после повторного publish = (%d, %v), want (300, true)", id, ok)
	}

	// Пустые pending — no-op без паники.
	shared.publishSpecConfigPending(newSpecConfigPending())
	shared.invalidateSpecConfigPending(newSpecConfigPending())
}

// TestSpecConfigCache_ConcurrentAccess: конкурентные publish/invalidate/lookup
// из нескольких горутин не гоняют и не паникуют.
func TestSpecConfigCache_ConcurrentAccess(t *testing.T) {
	shared := newIndexerSharedState()
	const goroutines = 12
	var wg sync.WaitGroup
	for g := 0; g < goroutines; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			key := specConfigKey{dsProductID: int64(g), rootDir: fmt.Sprintf("root-%d", g)}
			pending := newSpecConfigPending()
			pending.misses[key] = int64(1000 + g)
			pending.used[key] = struct{}{}
			shared.publishSpecConfigPending(pending)
			shared.lookupSpecConfig(key)
			shared.invalidateSpecConfigPending(pending)
		}(g)
	}
	wg.Wait()
}

// TestIsSpecConfigError: распознавание ошибки отсутствия/протухания
// spec-конфигурации — явный «does not exist» и FK-нарушение spec_* →
// spec_configs (C1 ревью: внешнее удаление конфигурации в середине прогона).
func TestIsSpecConfigError(t *testing.T) {
	fkCapability := &pq.Error{
		Code:       "23503",
		Constraint: "spec_capabilities_spec_config_id_fkey",
		Message:    `insert or update on table "spec_capabilities" violates foreign key constraint "spec_capabilities_spec_config_id_fkey"`,
	}
	fkUsecase := &pq.Error{
		Code:       "23503",
		Constraint: "spec_usecases_spec_config_id_fkey",
		Message:    `insert or update on table "spec_usecases" violates foreign key constraint "spec_usecases_spec_config_id_fkey"`,
	}
	fkUnrelated := &pq.Error{
		Code:       "23503",
		Constraint: "pas_fields_unit_id_fkey",
		Message:    `insert or update on table "pas_fields" violates foreign key constraint "pas_fields_unit_id_fkey"`,
	}
	cases := []struct {
		name string
		err  error
		want bool
	}{
		{"nil", nil, false},
		{"не spec", fmt.Errorf("connection refused"), false},
		{"spec без does not exist", fmt.Errorf("query spec_config by product: duplicate"), false},
		{"upsert", fmt.Errorf("spec_config 42 does not exist in tx (fileID=7, change=%q)", "x"), true},
		{"обёрнутая", fmt.Errorf("verify spec_config in tx: %w", fmt.Errorf("spec_config 42 does not exist in tx")), true},
		{"FK capability", fkCapability, true},
		{"FK usecase", fkUsecase, true},
		{"FK обёрнутая", fmt.Errorf("insert capability: %w", fkCapability), true},
		{"FK не spec_config", fkUnrelated, false},
		{"FK не 23503", &pq.Error{Code: "23505", Constraint: "spec_configs_root_dir_key"}, false},
	}
	for _, tc := range cases {
		if got := isSpecConfigError(tc.err); got != tc.want {
			t.Errorf("isSpecConfigError(%s) = %v, want %v", tc.name, got, tc.want)
		}
	}
}
