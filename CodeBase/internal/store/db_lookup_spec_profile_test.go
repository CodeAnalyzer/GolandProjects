package store

import "testing"

// TestNormalizeSpecRootDir — каноническая форма корня openspec-конфигурации
// для обоих источников RootDir (сохранённый root_dir и каталог config.yaml):
// разделитель '/', без хвостового '/' (change optimize-spec-profiles-detection).
func TestNormalizeSpecRootDir(t *testing.T) {
	tests := []struct {
		in, want string
	}{
		{"fa-cards/openspec", "fa-cards/openspec"},
		{"fa-cards/openspec/", "fa-cards/openspec"},
		{`fa-cards\openspec\`, "fa-cards/openspec"},
		{`fa-cards\openspec`, "fa-cards/openspec"},
		{"fa-cards\\openspec//", "fa-cards/openspec/"},
		{"", ""},
		{"/", ""},
		{"openspec/", "openspec"},
		{"C:/NT/FA#/fa-cards/openspec", "C:/NT/FA#/fa-cards/openspec"},
	}
	for _, tc := range tests {
		if got := normalizeSpecRootDir(tc.in); got != tc.want {
			t.Errorf("normalizeSpecRootDir(%q) = %q, want %q", tc.in, got, tc.want)
		}
	}
}
