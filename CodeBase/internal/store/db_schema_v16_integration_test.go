//go:build integration

package store_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/codebase/internal/store"
	"github.com/codebase/internal/store/testutil"
)

// TestSchemaV16_SessionDeletingSinceColumns — задача 1.1 change
// fix-session-delete-atomicity-and-timeouts: trc_sessions и rti_sessions
// получают колонку deleting_since TIMESTAMPTZ NULL (без default).
func TestSchemaV16_SessionDeletingSinceColumns(t *testing.T) {
	db := testutil.Open(t)

	for _, table := range []string{"trc_sessions", "rti_sessions"} {
		var dataType, isNullable string
		var columnDefault interface{}
		err := db.QueryRow(`
			SELECT data_type, is_nullable, column_default
			FROM information_schema.columns
			WHERE table_schema = 'public' AND table_name = $1 AND column_name = 'deleting_since'
		`, table).Scan(&dataType, &isNullable, &columnDefault)
		if err != nil {
			t.Fatalf("%s.deleting_since not found: %v", table, err)
		}
		if dataType != "timestamp with time zone" {
			t.Fatalf("%s.deleting_since data_type = %s, want timestamp with time zone", table, dataType)
		}
		if isNullable != "YES" {
			t.Fatalf("%s.deleting_since is_nullable = %s, want YES", table, isNullable)
		}
		if columnDefault != nil {
			t.Fatalf("%s.deleting_since has default %v, want none", table, columnDefault)
		}
	}
}

// TestSchemaV16_MigrationFromV15 — задача 1.2: идемпотентное добавление
// deleting_since в существующую схему (эмуляция БД версии v15: колонки нет,
// актуальный маркер отсутствует), данные сессий не изменяются, повторный
// прогон — no-op.
func TestSchemaV16_MigrationFromV15(t *testing.T) {
	db := testutil.Open(t)

	// Сессии «версии v15» — без deleting_since.
	if _, err := db.Exec(`INSERT INTO trc_sessions (file_path, session_name, total_events) VALUES ('/x/a.trc', 'a.trc', 7)`); err != nil {
		t.Fatalf("insert trc session: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO rti_sessions (file_path, session_name, total_calls) VALUES ('/x/a.rti', 'a.rti', 3)`); err != nil {
		t.Fatalf("insert rti session: %v", err)
	}
	for _, table := range []string{"trc_sessions", "rti_sessions"} {
		if _, err := db.Exec(`ALTER TABLE ` + table + ` DROP COLUMN deleting_since`); err != nil {
			t.Fatalf("drop %s.deleting_since (эмуляция v15): %v", table, err)
		}
	}
	testutil.ResetSchemaVersion(t, db)

	if err := db.InitSchemaCtx(context.Background()); err != nil {
		t.Fatalf("InitSchemaCtx (миграция v15→v16): %v", err)
	}

	for _, table := range []string{"trc_sessions", "rti_sessions"} {
		var since interface{}
		if err := db.QueryRow(`SELECT deleting_since FROM ` + table).Scan(&since); err != nil {
			t.Fatalf("select %s.deleting_since после миграции: %v", table, err)
		}
		if since != nil {
			t.Fatalf("%s.deleting_since = %v после миграции, want NULL", table, since)
		}
	}
	var events int
	if err := db.QueryRow(`SELECT total_events FROM trc_sessions`).Scan(&events); err != nil || events != 7 {
		t.Fatalf("данные trc_sessions изменены: total_events=%d err=%v", events, err)
	}
	var calls int
	if err := db.QueryRow(`SELECT total_calls FROM rti_sessions`).Scan(&calls); err != nil || calls != 3 {
		t.Fatalf("данные rti_sessions изменены: total_calls=%d err=%v", calls, err)
	}
	var marker bool
	if err := db.QueryRow(`SELECT EXISTS(SELECT 1 FROM schema_migrations WHERE version = $1)`, store.CurrentSchemaVersion).Scan(&marker); err != nil || !marker {
		t.Fatalf("маркер %s не записан: exists=%v err=%v", store.CurrentSchemaVersion, marker, err)
	}

	// Повторный прогон — no-op (fast-path).
	started := time.Now()
	if err := db.InitSchemaCtx(context.Background()); err != nil {
		t.Fatalf("повторный InitSchemaCtx: %v", err)
	}
	if elapsed := time.Since(started); elapsed > 2*time.Second {
		t.Fatalf("повторный InitSchemaCtx занял %s, want fast-path", elapsed)
	}
}

// TestSchemaV16_ReadOnlyBeforeUpdate — задача 1.3: на схеме без актуального
// маркера (v15) read-only-проверка сообщает ErrSchemaUpdateRequired.
func TestSchemaV16_ReadOnlyBeforeUpdate(t *testing.T) {
	db := testutil.Open(t)
	testutil.ResetSchemaVersion(t, db)

	err := db.CheckSchemaVersion(context.Background())
	if !errors.Is(err, store.ErrSchemaUpdateRequired) {
		t.Fatalf("CheckSchemaVersion = %v, want ErrSchemaUpdateRequired", err)
	}
}
