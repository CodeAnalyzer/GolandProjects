package indexer

import "testing"

// TestDefaultBranchesChanged (change spec-mentions-incremental-resolve,
// задача 2.6) — сравнение снимков линий: новый продукт (строк до upsert'ов
// не было) сменой не считается; появление/исчезновение default у продукта с
// существующими линиями — смена; тот же default после сброса — нет.
func TestDefaultBranchesChanged(t *testing.T) {
	cases := []struct {
		name   string
		before map[int64]map[int64]bool
		after  map[int64]map[int64]bool
		want   bool
	}{
		{
			name:   "new product",
			before: map[int64]map[int64]bool{},
			after:  map[int64]map[int64]bool{1: {10: true}},
			want:   false,
		},
		{
			name:   "same default, new branch row",
			before: map[int64]map[int64]bool{1: {10: true, 11: false}},
			after:  map[int64]map[int64]bool{1: {10: true, 11: false, 12: false}},
			want:   false,
		},
		{
			name:   "default flip",
			before: map[int64]map[int64]bool{1: {10: true, 11: false}},
			after:  map[int64]map[int64]bool{1: {10: false, 11: true}},
			want:   true,
		},
		{
			name:   "default appeared",
			before: map[int64]map[int64]bool{1: {11: false}},
			after:  map[int64]map[int64]bool{1: {10: true, 11: false}},
			want:   true,
		},
		{
			name:   "path-conflict reset restored",
			before: map[int64]map[int64]bool{1: {10: true, 11: false}},
			after:  map[int64]map[int64]bool{1: {10: true, 11: false}},
			want:   false,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := defaultBranchesChanged(tc.before, tc.after); got != tc.want {
				t.Fatalf("defaultBranchesChanged = %v, want %v", got, tc.want)
			}
		})
	}
}
