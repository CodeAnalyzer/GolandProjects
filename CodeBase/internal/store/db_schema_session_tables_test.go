package store

import (
	"errors"
	"path/filepath"
	"testing"
)

// Проверка свободного места: каталог данных недоступен процессу → измерение
// на ближайшем доступном предке (тот же том); недоступен и корень → ошибка
// исходного пути (change speedup-session-load, дефект «Access is denied»
// на рабочем ПК, где data_directory PostgreSQL закрыт для пользователя).
func TestDiskFreeBytesNearestAccessible_DataDirAccessible(t *testing.T) {
	original := DiskFreeBytes
	t.Cleanup(func() { DiskFreeBytes = original })
	dataDir := filepath.Join(string(filepath.Separator), "pg", "data")
	DiskFreeBytes = func(p string) (uint64, error) {
		if p != dataDir {
			t.Fatalf("неожиданный путь проверки: %q", p)
		}
		return 500, nil
	}
	free, probed, err := diskFreeBytesNearestAccessible(dataDir)
	if err != nil {
		t.Fatalf("неожиданная ошибка: %v", err)
	}
	if free != 500 || probed != dataDir {
		t.Fatalf("free=%d probed=%q, ожидалось 500 и %q", free, probed, dataDir)
	}
}

func TestDiskFreeBytesNearestAccessible_FallsBackToParent(t *testing.T) {
	original := DiskFreeBytes
	t.Cleanup(func() { DiskFreeBytes = original })
	root := string(filepath.Separator)
	parent := filepath.Join(root, "pg")
	dataDir := filepath.Join(parent, "data")
	denied := errors.New("Access is denied")
	DiskFreeBytes = func(p string) (uint64, error) {
		switch p {
		case dataDir:
			return 0, denied
		case parent:
			return 700, nil
		}
		t.Fatalf("проверка должна была остановиться на предке, а дошла до %q", p)
		return 0, nil
	}
	free, probed, err := diskFreeBytesNearestAccessible(dataDir)
	if err != nil {
		t.Fatalf("неожиданная ошибка: %v", err)
	}
	if free != 700 || probed != parent {
		t.Fatalf("free=%d probed=%q, ожидалось 700 и %q", free, probed, parent)
	}
}

func TestDiskFreeBytesNearestAccessible_AllInaccessible(t *testing.T) {
	original := DiskFreeBytes
	t.Cleanup(func() { DiskFreeBytes = original })
	root := string(filepath.Separator)
	dataDir := filepath.Join(root, "pg", "data")
	denied := errors.New("Access is denied")
	probed := map[string]bool{}
	DiskFreeBytes = func(p string) (uint64, error) {
		probed[p] = true
		return 0, denied
	}
	free, last, err := diskFreeBytesNearestAccessible(dataDir)
	if !errors.Is(err, denied) {
		t.Fatalf("ожидалась ошибка исходного пути, получено %v", err)
	}
	if free != 0 || last != root {
		t.Fatalf("free=%d last=%q, ожидалось 0 и корень %q", free, last, root)
	}
	if !probed[dataDir] || !probed[root] {
		t.Fatalf("должны быть проверены и исходный путь, и корень: %v", probed)
	}
}
