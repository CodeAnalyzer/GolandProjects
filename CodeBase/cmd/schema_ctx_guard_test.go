package cmd

import (
	"os"
	"strings"
	"testing"
)

// TestInitAndUpdatePassContextToInitSchema — сторож code-review
// speedup-session-load B1: init/update обязаны вызывать InitSchemaCtx с
// контекстом команды (Ctrl+C прерывает поблочную миграцию на границе
// таблицы), а не deprecated-обёртку InitSchema() с context.Background().
// Проверяется по исходникам команд: прогон CLI с отменой посреди ALTER TABLE
// в тесте не воспроизводится детерминированно, а сам факт передачи ctx —
// однострочный контракт.
func TestInitAndUpdatePassContextToInitSchema(t *testing.T) {
	for _, file := range []string{"init.go", "update.go"} {
		data, err := os.ReadFile(file)
		if err != nil {
			t.Fatalf("read %s: %v", file, err)
		}
		src := string(data)
		if strings.Contains(src, "db.InitSchema()") {
			t.Errorf("%s: вызывается deprecated db.InitSchema() без контекста — миграцию нельзя отменить по Ctrl+C", file)
		}
		if !strings.Contains(src, "db.InitSchemaCtx(ctx)") {
			t.Errorf("%s: InitSchemaCtx не получает контекст команды (ожидалось db.InitSchemaCtx(ctx))", file)
		}
		if !strings.Contains(src, "context.Canceled") {
			t.Errorf("%s: отмена инициализации схемы не сопровождается понятной ошибкой (ожидалась ветка errors.Is(err, context.Canceled))", file)
		}
	}
}
