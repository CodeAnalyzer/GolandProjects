//go:build integration

package store_test

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/codebase/internal/model"
	"github.com/codebase/internal/parser/openspecmd"
	"github.com/codebase/internal/store"
	"github.com/codebase/internal/store/testutil"
	"github.com/lib/pq"
)

// specSeed — минимальный справочник spec-конфигурации для тестов записи:
// scan_run, spec_configs, ds_products и фабрика строк files.
type specSeed struct {
	configID  int64
	productID int64
	nextFile  func() int64
}

func seedSpecConfig(t *testing.T, db *store.DB, rootDir string) specSeed {
	t.Helper()
	var scanID int64
	if err := db.QueryRow(`INSERT INTO scan_runs (root_path, status) VALUES ('/spec-seed', 'done') RETURNING id`).Scan(&scanID); err != nil {
		t.Fatalf("insert scan run: %v", err)
	}
	seq := 0
	nextFile := func() int64 {
		t.Helper()
		seq++
		var id int64
		if err := db.QueryRow(`
			INSERT INTO files (scan_run_id, path, rel_path, extension, hash_sha256, modified_at)
			VALUES ($1, $2, $2, '.md', 'seed', NOW())
			RETURNING id`, scanID, fmt.Sprintf("seed/%s/%d.md", rootDir, seq)).Scan(&id); err != nil {
			t.Fatalf("insert file: %v", err)
		}
		return id
	}
	var configID int64
	if err := db.QueryRow(`INSERT INTO spec_configs (file_id, root_dir, schema_name) VALUES ($1, $2, 'spec-driven') RETURNING id`, nextFile(), rootDir).Scan(&configID); err != nil {
		t.Fatalf("insert spec_config: %v", err)
	}
	var productID int64
	if err := db.QueryRow(`INSERT INTO ds_products (product_name) VALUES ($1) RETURNING id`, rootDir).Scan(&productID); err != nil {
		t.Fatalf("insert ds_product: %v", err)
	}
	return specSeed{configID: configID, productID: productID, nextFile: nextFile}
}

// advisoryLockHolder держит в своём соединении транзакцию с advisory-локом
// ключа key до release (COMMIT).
type advisoryLockHolder struct {
	tx *sql.Tx
}

func holdAdvisoryLock(t *testing.T, db *store.DB, key string) *advisoryLockHolder {
	t.Helper()
	tx, err := db.BeginTx(context.Background(), nil)
	if err != nil {
		t.Fatalf("begin lock holder: %v", err)
	}
	t.Cleanup(func() { _ = tx.Rollback() })
	if _, err := tx.Exec(`SELECT pg_advisory_xact_lock(hashtextextended($1, 0))`, key); err != nil {
		t.Fatalf("hold advisory lock %q: %v", key, err)
	}
	return &advisoryLockHolder{tx: tx}
}

func (h *advisoryLockHolder) release(t *testing.T) {
	t.Helper()
	if err := h.tx.Commit(); err != nil {
		t.Fatalf("commit lock holder: %v", err)
	}
}

// holdAdvisoryLockWithin — вариант holdAdvisoryLock с таймаутом на взятие
// лока: если лок уже занят (например, открытой файловой транзакцией), тест
// получает ошибку, а не зависание. Транзакция держателя живёт до release.
func holdAdvisoryLockWithin(t *testing.T, db *store.DB, key string, timeout time.Duration) *advisoryLockHolder {
	t.Helper()
	tx, err := db.BeginTx(context.Background(), nil)
	if err != nil {
		t.Fatalf("begin lock holder: %v", err)
	}
	t.Cleanup(func() { _ = tx.Rollback() })
	stmtCtx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	if _, err := tx.ExecContext(stmtCtx, `SELECT pg_advisory_xact_lock(hashtextextended($1, 0))`, key); err != nil {
		t.Fatalf("hold advisory lock %q (взятие с таймаутом %v): %v", key, timeout, err)
	}
	return &advisoryLockHolder{tx: tx}
}

// wantBlockedByLock проверяет, что вызов упёрся в таймаут контекста
// (ожидал удерживаемого лока), а не завершился ошибкой данных.
func wantBlockedByLock(t *testing.T, err error, ctx context.Context) {
	t.Helper()
	if err == nil {
		t.Fatal("вызов под удерживаемым локом завершился успешно, ожидалось ожидание до таймаута")
	}
	if ctx.Err() == nil {
		t.Fatalf("контекст не истёк, а вызов вернул ошибку: %v", err)
	}
	if !errors.Is(err, context.DeadlineExceeded) && !strings.Contains(err.Error(), "canceling statement") {
		t.Fatalf("ошибка вызова под локом = %v, ожидалась отмена по таймауту контекста", err)
	}
}

func pqErrorCode(err error) string {
	var pqErr *pq.Error
	if errors.As(err, &pqErr) {
		return string(pqErr.Code)
	}
	return ""
}

// TestSpecContainerLookup_ExistingRowDoesNotBlock (change
// spec-advisory-convoy-cleanup, D1): существующая «полная» строка
// контейнера возвращается чтением — при удерживаемом в другой сессии
// advisory-локе ключа этой строки вызов не ждёт его освобождения.
func TestSpecContainerLookup_ExistingRowDoesNotBlock(t *testing.T) {
	handles := testutil.OpenEmptyHandles(t, 2)
	db, other := handles[0], handles[1]
	if err := db.InitSchema(); err != nil {
		t.Fatalf("InitSchema: %v", err)
	}
	seed := seedSpecConfig(t, db, "existing-row")
	ctx := context.Background()

	parentID, err := db.GetOrCreateSpecCapabilityContainer(ctx, seed.configID, seed.productID, 0, "a")
	if err != nil {
		t.Fatalf("create parent container: %v", err)
	}
	wantID, err := db.GetOrCreateSpecCapabilityContainer(ctx, seed.configID, seed.productID, parentID, "a/b")
	if err != nil {
		t.Fatalf("create container: %v", err)
	}

	holder := holdAdvisoryLock(t, other, fmt.Sprintf("spec-config/%d/a/b", seed.configID))
	callCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	start := time.Now()
	got, err := db.GetOrCreateSpecCapabilityContainer(callCtx, seed.configID, seed.productID, parentID, "a/b")
	if err != nil {
		t.Fatalf("lookup of existing row under held advisory lock: %v", err)
	}
	if elapsed := time.Since(start); elapsed >= time.Second {
		t.Fatalf("lookup waited %v: advisory lock was taken for an existing row", elapsed)
	}
	if got != wantID {
		t.Fatalf("lookup returned id = %d, want existing %d", got, wantID)
	}
	holder.release(t)

	again, err := db.GetOrCreateSpecCapabilityContainer(ctx, seed.configID, seed.productID, parentID, "a/b")
	if err != nil {
		t.Fatalf("lookup after holder commit: %v", err)
	}
	if again != wantID {
		t.Fatalf("lookup after commit returned id = %d, want %d", again, wantID)
	}
	var rows int
	if err := db.QueryRow(`SELECT count(*) FROM spec_capabilities WHERE spec_config_id = $1`, seed.configID).Scan(&rows); err != nil {
		t.Fatalf("count containers: %v", err)
	}
	if rows != 2 {
		t.Fatalf("spec_capabilities rows = %d, want 2", rows)
	}
}

// TestSpecContainerLookup_MissWaitsForLockHolder (D1): при отсутствии
// строки разрешение идёт сериализованным путём — вызов ждёт держателя
// advisory-лока ключа этой строки, после его COMMIT создаёт строку с
// ожидаемыми полями.
func TestSpecContainerLookup_MissWaitsForLockHolder(t *testing.T) {
	handles := testutil.OpenEmptyHandles(t, 2)
	db, other := handles[0], handles[1]
	if err := db.InitSchema(); err != nil {
		t.Fatalf("InitSchema: %v", err)
	}
	seed := seedSpecConfig(t, db, "lock-miss")
	ctx := context.Background()

	parentID, err := db.GetOrCreateSpecCapabilityContainer(ctx, seed.configID, seed.productID, 0, "a")
	if err != nil {
		t.Fatalf("create parent container: %v", err)
	}

	holder := holdAdvisoryLock(t, other, fmt.Sprintf("spec-config/%d/a/b", seed.configID))
	callCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	_, err = db.GetOrCreateSpecCapabilityContainer(callCtx, seed.configID, seed.productID, parentID, "a/b")
	wantBlockedByLock(t, err, callCtx)
	var rows int
	if err := db.QueryRow(`SELECT count(*) FROM spec_capabilities WHERE spec_config_id = $1 AND capability_name = 'a/b'`, seed.configID).Scan(&rows); err != nil {
		t.Fatalf("count containers: %v", err)
	}
	if rows != 0 {
		t.Fatalf("cancelled miss left %d rows, want 0", rows)
	}

	holder.release(t)
	got, err := db.GetOrCreateSpecCapabilityContainer(ctx, seed.configID, seed.productID, parentID, "a/b")
	if err != nil {
		t.Fatalf("create after holder commit: %v", err)
	}
	var dbParent, dbProduct int64
	if err := db.QueryRow(`SELECT parent_id, ds_product_id FROM spec_capabilities WHERE id = $1`, got).Scan(&dbParent, &dbProduct); err != nil {
		t.Fatalf("read created container: %v", err)
	}
	if dbParent != parentID || dbProduct != seed.productID {
		t.Fatalf("created container: parent_id = %d, ds_product_id = %d, want %d / %d", dbParent, dbProduct, parentID, seed.productID)
	}
	if err := db.QueryRow(`SELECT count(*) FROM spec_capabilities WHERE spec_config_id = $1 AND capability_name = 'a/b'`, seed.configID).Scan(&rows); err != nil {
		t.Fatalf("count containers: %v", err)
	}
	if rows != 1 {
		t.Fatalf("rows for a/b = %d, want 1", rows)
	}
}

// TestSpecContainerLookup_IncompleteRowFilledByLockedPath (D1): строка без
// parent_id/ds_product_id при заданных родителе и продукте дополняется
// сериализованным путём (ждёт держателя лока, затем заполняет поля, id
// прежний); после дополнения повторный вызов идёт чтением без лока.
func TestSpecContainerLookup_IncompleteRowFilledByLockedPath(t *testing.T) {
	handles := testutil.OpenEmptyHandles(t, 2)
	db, other := handles[0], handles[1]
	if err := db.InitSchema(); err != nil {
		t.Fatalf("InitSchema: %v", err)
	}
	seed := seedSpecConfig(t, db, "incomplete-row")
	ctx := context.Background()

	// Строка «a/b» без родителя и продукта; родитель «a» создан отдельно.
	incompleteID, err := db.GetOrCreateSpecCapabilityContainer(ctx, seed.configID, 0, 0, "a/b")
	if err != nil {
		t.Fatalf("create incomplete container: %v", err)
	}
	parentID, err := db.GetOrCreateSpecCapabilityContainer(ctx, seed.configID, seed.productID, 0, "a")
	if err != nil {
		t.Fatalf("create parent container: %v", err)
	}

	holder := holdAdvisoryLock(t, other, fmt.Sprintf("spec-config/%d/a/b", seed.configID))
	callCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	_, err = db.GetOrCreateSpecCapabilityContainer(callCtx, seed.configID, seed.productID, parentID, "a/b")
	wantBlockedByLock(t, err, callCtx)

	holder.release(t)
	got, err := db.GetOrCreateSpecCapabilityContainer(ctx, seed.configID, seed.productID, parentID, "a/b")
	if err != nil {
		t.Fatalf("fill incomplete container: %v", err)
	}
	if got != incompleteID {
		t.Fatalf("filled container id = %d, want existing %d", got, incompleteID)
	}
	var dbParent, dbProduct int64
	if err := db.QueryRow(`SELECT parent_id, ds_product_id FROM spec_capabilities WHERE id = $1`, got).Scan(&dbParent, &dbProduct); err != nil {
		t.Fatalf("read filled container: %v", err)
	}
	if dbParent != parentID || dbProduct != seed.productID {
		t.Fatalf("filled container: parent_id = %d, ds_product_id = %d, want %d / %d", dbParent, dbProduct, parentID, seed.productID)
	}

	// Строка полна — повторное разрешение не ждёт удерживаемого лока.
	holder2 := holdAdvisoryLock(t, other, fmt.Sprintf("spec-config/%d/a/b", seed.configID))
	defer func() { _ = holder2.tx.Rollback() }()
	callCtx2, cancel2 := context.WithTimeout(ctx, 2*time.Second)
	defer cancel2()
	start := time.Now()
	got2, err := db.GetOrCreateSpecCapabilityContainer(callCtx2, seed.configID, seed.productID, parentID, "a/b")
	if err != nil {
		t.Fatalf("lookup of filled row under held advisory lock: %v", err)
	}
	if elapsed := time.Since(start); elapsed >= time.Second {
		t.Fatalf("lookup of filled row waited %v: advisory lock was taken", elapsed)
	}
	if got2 != incompleteID {
		t.Fatalf("second lookup returned id = %d, want %d", got2, incompleteID)
	}
}

// TestSpecContainerLookup_RowScopedLock (D1′): ключ advisory-лока — строка
// контейнера. Остановленный создатель одной строки (имитация I/O-столла его
// короткой транзакции) не выстраивает очередь из создателей других строк
// этой же конфигурации; создатель той же строки ждёт его; одновременные
// создатели одной строки получают одну строку.
func TestSpecContainerLookup_RowScopedLock(t *testing.T) {
	handles := testutil.OpenEmptyHandles(t, 2)
	db, other := handles[0], handles[1]
	if err := db.InitSchema(); err != nil {
		t.Fatalf("InitSchema: %v", err)
	}
	seed := seedSpecConfig(t, db, "row-scoped")
	ctx := context.Background()
	countNamed := func(name string) int {
		t.Helper()
		var n int
		if err := other.QueryRow(`SELECT count(*) FROM spec_capabilities WHERE spec_config_id = $1 AND capability_name = $2`, seed.configID, name).Scan(&n); err != nil {
			t.Fatalf("count rows for %q: %v", name, err)
		}
		return n
	}

	parentID, err := db.GetOrCreateSpecCapabilityContainer(ctx, seed.configID, seed.productID, 0, "a")
	if err != nil {
		t.Fatalf("create parent container: %v", err)
	}

	t.Run("other_rows_do_not_queue_behind_stalled_creator", func(t *testing.T) {
		// Третья сессия держит ключ строки «a/stalled» — как создатель, чья
		// короткая транзакция встала на I/O.
		holder := holdAdvisoryLock(t, other, fmt.Sprintf("spec-config/%d/a/stalled", seed.configID))

		// Создатель этой строки ждёт держателя.
		blockedCtx, cancelBlocked := context.WithTimeout(ctx, 700*time.Millisecond)
		defer cancelBlocked()
		_, err = db.GetOrCreateSpecCapabilityContainer(blockedCtx, seed.configID, seed.productID, parentID, "a/stalled")
		wantBlockedByLock(t, err, blockedCtx)

		// Создатели других строк той же конфигурации проходят, не вставая
		// за ним в очередь.
		const siblings = 12
		errs := make(chan error, siblings)
		var wg sync.WaitGroup
		start := time.Now()
		for i := 0; i < siblings; i++ {
			wg.Add(1)
			go func(i int) {
				defer wg.Done()
				callCtx, cancel := context.WithTimeout(ctx, time.Second)
				defer cancel()
				name := fmt.Sprintf("a/sibling-%d", i)
				if _, err := db.GetOrCreateSpecCapabilityContainer(callCtx, seed.configID, seed.productID, parentID, name); err != nil {
					errs <- fmt.Errorf("sibling %q: %w", name, err)
				}
			}(i)
		}
		wg.Wait()
		close(errs)
		for err := range errs {
			t.Fatal(err)
		}
		if elapsed := time.Since(start); elapsed >= time.Second {
			t.Fatalf("siblings of a stalled creator queued for %v: lock key is not row-scoped", elapsed)
		}
		if n := countNamed("a/stalled"); n != 0 {
			t.Fatalf("cancelled creator left %d rows, want 0", n)
		}

		holder.release(t)
		if _, err := db.GetOrCreateSpecCapabilityContainer(ctx, seed.configID, seed.productID, parentID, "a/stalled"); err != nil {
			t.Fatalf("create after holder commit: %v", err)
		}
		var rows int
		if err := db.QueryRow(`SELECT count(*) FROM spec_capabilities WHERE spec_config_id = $1`, seed.configID).Scan(&rows); err != nil {
			t.Fatalf("count containers: %v", err)
		}
		if want := siblings + 2; rows != want {
			t.Fatalf("spec_capabilities rows = %d, want %d", rows, want)
		}
	})

	t.Run("same_row_creators_get_one_row", func(t *testing.T) {
		const creators = 12
		ids := make(chan int64, creators)
		errs := make(chan error, creators)
		var wg sync.WaitGroup
		for i := 0; i < creators; i++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				callCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
				defer cancel()
				id, err := db.GetOrCreateSpecCapabilityContainer(callCtx, seed.configID, seed.productID, parentID, "a/shared")
				if err != nil {
					errs <- err
					return
				}
				ids <- id
			}()
		}
		wg.Wait()
		close(ids)
		close(errs)
		for err := range errs {
			t.Fatal(err)
		}
		var first int64
		n := 0
		for id := range ids {
			if n == 0 {
				first = id
			} else if id != first {
				t.Fatalf("concurrent creators of one row returned ids %d and %d", first, id)
			}
			n++
		}
		if n != creators {
			t.Fatalf("creators returned = %d, want %d", n, creators)
		}
		if got := countNamed("a/shared"); got != 1 {
			t.Fatalf("rows for a/shared = %d, want 1", got)
		}
	})
}

// TestUpsertSpecChange_AuthoritativeWinsInAnyOrder (D3): строка change
// одна на уникальный ключ; file_id/status/dir_path — от авторитетного
// вызова независимо от порядка (последовательного и конкурентного);
// несуществующий конфиг — ошибка контракта isSpecConfigError.
func TestUpsertSpecChange_AuthoritativeWinsInAnyOrder(t *testing.T) {
	db := testutil.Open(t)
	seed := seedSpecConfig(t, db, "change-order")
	ctx := context.Background()

	authFile, plainFile := seed.nextFile(), seed.nextFile()
	authCall := &model.SpecChange{FileID: authFile, SpecConfigID: seed.configID, Status: "active", DirPath: "repo/openspec/changes/x"}
	plainCall := &model.SpecChange{FileID: plainFile, SpecConfigID: seed.configID, Status: "archived", DirPath: "repo/openspec/changes/archive/x"}

	assertAuthoritativeRow := func(t *testing.T, name string, id int64) {
		t.Helper()
		var rows int
		if err := db.QueryRow(`SELECT count(*) FROM spec_changes WHERE spec_config_id = $1 AND change_name = $2`, seed.configID, name).Scan(&rows); err != nil {
			t.Fatalf("count spec_changes: %v", err)
		}
		if rows != 1 {
			t.Fatalf("rows for change %q = %d, want 1", name, rows)
		}
		var fileID int64
		var status, dir string
		if err := db.QueryRow(`SELECT file_id, status, dir_path FROM spec_changes WHERE id = $1`, id).Scan(&fileID, &status, &dir); err != nil {
			t.Fatalf("read spec_change %q: %v", name, err)
		}
		if fileID != authFile || status != "active" || dir != "repo/openspec/changes/x" {
			t.Fatalf("change %q: file_id = %d, status = %q, dir = %q, want authoritative (%d, active, repo/openspec/changes/x)",
				name, fileID, status, dir, authFile)
		}
	}

	// Последовательно: авторитетный → не-авторитетный.
	authFirst := *authCall
	authFirst.ChangeName = "auth-first"
	plainFirst := *plainCall
	plainFirst.ChangeName = "auth-first"
	id, err := db.UpsertSpecChange(ctx, &authFirst, true)
	if err != nil {
		t.Fatalf("authoritative first: %v", err)
	}
	if _, err := db.UpsertSpecChange(ctx, &plainFirst, false); err != nil {
		t.Fatalf("plain after authoritative: %v", err)
	}
	assertAuthoritativeRow(t, "auth-first", id)

	// Последовательно: не-авторитетный → авторитетный.
	plainFirst2 := *plainCall
	plainFirst2.ChangeName = "plain-first"
	authFirst2 := *authCall
	authFirst2.ChangeName = "plain-first"
	if _, err := db.UpsertSpecChange(ctx, &plainFirst2, false); err != nil {
		t.Fatalf("plain first: %v", err)
	}
	id, err = db.UpsertSpecChange(ctx, &authFirst2, true)
	if err != nil {
		t.Fatalf("authoritative after plain: %v", err)
	}
	assertAuthoritativeRow(t, "plain-first", id)

	// Конкурентно: оба порядка разрешения сменяются от раунда к раунду.
	const rounds = 15
	for round := 0; round < rounds; round++ {
		name := fmt.Sprintf("concurrent-%d", round)
		authC := *authCall
		authC.ChangeName = name
		plainC := *plainCall
		plainC.ChangeName = name
		start := make(chan struct{})
		var wg sync.WaitGroup
		errs := make(chan error, 2)
		for _, call := range []struct {
			change *model.SpecChange
			auth   bool
		}{{&authC, true}, {&plainC, false}} {
			wg.Add(1)
			go func(c *model.SpecChange, auth bool) {
				defer wg.Done()
				<-start
				_, err := db.UpsertSpecChange(ctx, c, auth)
				errs <- err
			}(call.change, call.auth)
		}
		close(start)
		wg.Wait()
		close(errs)
		for err := range errs {
			if err != nil {
				t.Fatalf("concurrent round %d: %v", round, err)
			}
		}
		var id int64
		if err := db.QueryRow(`SELECT id FROM spec_changes WHERE spec_config_id = $1 AND change_name = $2`, seed.configID, name).Scan(&id); err != nil {
			t.Fatalf("read concurrent change %q: %v", name, err)
		}
		assertAuthoritativeRow(t, name, id)
	}

	// Несуществующий конфиг — ошибка контракта isSpecConfigError.
	_, err = db.UpsertSpecChange(ctx, &model.SpecChange{FileID: authFile, SpecConfigID: seed.configID + 100000, ChangeName: "orphan"}, false)
	if err == nil {
		t.Fatal("upsert with missing spec_config returned no error")
	}
	if !strings.Contains(err.Error(), "spec_config") || !strings.Contains(err.Error(), "does not exist") {
		t.Fatalf("error for missing spec_config = %v, want «spec_config … does not exist»", err)
	}
}

// TestSpecWrites_LockOrderInversion (D2.1/D4; проба F1 ревью): инверсия
// «потомок → родитель» при силе FOR UPDATE даёт 40P01; порядок «родитель
// прежде потомок» — нет; production-функции в файловых транзакциях на
// связанных строках завершаются без ошибки конкурентного доступа.
func TestSpecWrites_LockOrderInversion(t *testing.T) {
	handles := testutil.OpenEmptyHandles(t, 2)
	db, other := handles[0], handles[1]
	if err := db.InitSchema(); err != nil {
		t.Fatalf("InitSchema: %v", err)
	}
	seed := seedSpecConfig(t, db, "lock-order")
	ctx := context.Background()

	t.Run("control_inversion_causes_deadlock", func(t *testing.T) {
		parentID, err := db.GetOrCreateSpecCapabilityContainer(ctx, seed.configID, 0, 0, "ctrl")
		if err != nil {
			t.Fatalf("create parent: %v", err)
		}
		childID, err := db.GetOrCreateSpecCapabilityContainer(ctx, seed.configID, 0, parentID, "ctrl/child")
		if err != nil {
			t.Fatalf("create child: %v", err)
		}

		aLockedParent := make(chan struct{})
		bLockedChild := make(chan struct{})
		var aOnce, bOnce sync.Once
		releaseA := func() { aOnce.Do(func() { close(aLockedParent) }) }
		releaseB := func() { bOnce.Do(func() { close(bLockedChild) }) }

		stmtCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
		defer cancel()
		errs := make(chan error, 2)

		// A: родитель FOR UPDATE → потомок FOR UPDATE.
		go func() {
			defer releaseA()
			tx, err := db.BeginTx(ctx, nil)
			if err != nil {
				errs <- fmt.Errorf("A: begin: %w", err)
				return
			}
			defer func() { _ = tx.Rollback() }()
			if _, err := tx.ExecContext(stmtCtx, `SELECT id FROM spec_capabilities WHERE id = $1 FOR UPDATE`, parentID); err != nil {
				errs <- fmt.Errorf("A: lock parent: %w", err)
				return
			}
			releaseA()
			<-bLockedChild
			if _, err := tx.ExecContext(stmtCtx, `SELECT id FROM spec_capabilities WHERE id = $1 FOR UPDATE`, childID); err != nil {
				errs <- fmt.Errorf("A: lock child: %w", err)
				return
			}
			errs <- nil
		}()
		// B без pre-lock'а: потомок FOR UPDATE → родитель FOR KEY SHARE.
		go func() {
			defer releaseB()
			tx, err := other.BeginTx(ctx, nil)
			if err != nil {
				errs <- fmt.Errorf("B: begin: %w", err)
				return
			}
			defer func() { _ = tx.Rollback() }()
			<-aLockedParent
			if _, err := tx.ExecContext(stmtCtx, `SELECT id FROM spec_capabilities WHERE id = $1 FOR UPDATE`, childID); err != nil {
				errs <- fmt.Errorf("B: lock child: %w", err)
				return
			}
			releaseB()
			if _, err := tx.ExecContext(stmtCtx, `SELECT id FROM spec_capabilities WHERE id = $1 FOR KEY SHARE`, parentID); err != nil {
				errs <- fmt.Errorf("B: lock parent KEY SHARE: %w", err)
				return
			}
			errs <- nil
		}()

		deadlocks := 0
		for i := 0; i < 2; i++ {
			err := <-errs
			if err == nil {
				continue
			}
			if pqErrorCode(err) == "40P01" {
				deadlocks++
				continue
			}
			t.Fatalf("unexpected session error: %v", err)
		}
		if deadlocks != 1 {
			t.Fatalf("deadlocked sessions = %d, want exactly one (40P01)", deadlocks)
		}
	})

	t.Run("parent_first_order_is_deadlock_free", func(t *testing.T) {
		parentID, err := db.GetOrCreateSpecCapabilityContainer(ctx, seed.configID, 0, 0, "order")
		if err != nil {
			t.Fatalf("create parent: %v", err)
		}
		childID, err := db.GetOrCreateSpecCapabilityContainer(ctx, seed.configID, 0, parentID, "order/child")
		if err != nil {
			t.Fatalf("create child: %v", err)
		}

		bKeyShareHeld := make(chan struct{})
		stmtCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
		defer cancel()
		errs := make(chan error, 2)

		// B (порядок D2.1): KEY SHARE родителя → FOR UPDATE потомка → COMMIT.
		go func() {
			tx, err := other.BeginTx(ctx, nil)
			if err != nil {
				errs <- fmt.Errorf("B: begin: %w", err)
				return
			}
			defer func() { _ = tx.Rollback() }()
			if _, err := tx.ExecContext(stmtCtx, `SELECT id FROM spec_capabilities WHERE id = $1 FOR KEY SHARE`, parentID); err != nil {
				errs <- fmt.Errorf("B: KEY SHARE parent: %w", err)
				return
			}
			close(bKeyShareHeld)
			time.Sleep(300 * time.Millisecond)
			if _, err := tx.ExecContext(stmtCtx, `SELECT id FROM spec_capabilities WHERE id = $1 FOR UPDATE`, childID); err != nil {
				errs <- fmt.Errorf("B: FOR UPDATE child: %w", err)
				return
			}
			if err := tx.Commit(); err != nil {
				errs <- fmt.Errorf("B: commit: %w", err)
				return
			}
			errs <- nil
		}()
		// A: FOR UPDATE родителя (ждёт KEY SHARE держателя) → FOR UPDATE потомка.
		go func() {
			tx, err := db.BeginTx(ctx, nil)
			if err != nil {
				errs <- fmt.Errorf("A: begin: %w", err)
				return
			}
			defer func() { _ = tx.Rollback() }()
			<-bKeyShareHeld
			if _, err := tx.ExecContext(stmtCtx, `SELECT id FROM spec_capabilities WHERE id = $1 FOR UPDATE`, parentID); err != nil {
				errs <- fmt.Errorf("A: FOR UPDATE parent: %w", err)
				return
			}
			if _, err := tx.ExecContext(stmtCtx, `SELECT id FROM spec_capabilities WHERE id = $1 FOR UPDATE`, childID); err != nil {
				errs <- fmt.Errorf("A: FOR UPDATE child: %w", err)
				return
			}
			errs <- nil
		}()

		for i := 0; i < 2; i++ {
			if err := <-errs; err != nil {
				t.Fatalf("parent-first order failed: %v", err)
			}
		}
	})

	t.Run("production_functions_in_file_tx", func(t *testing.T) {
		parentID, err := db.GetOrCreateSpecCapabilityContainer(ctx, seed.configID, 0, 0, "prod")
		if err != nil {
			t.Fatalf("create parent: %v", err)
		}
		// «Неполный» контейнер: строка есть, parent_id/ds_product_id пусты.
		containerID, err := db.GetOrCreateSpecCapabilityContainer(ctx, seed.configID, 0, 0, "prod/mid")
		if err != nil {
			t.Fatalf("create incomplete container: %v", err)
		}

		aReady := make(chan struct{})
		bFinished := make(chan struct{})
		errs := make(chan error, 1)

		// A: сериализованный путь над «неполным» контейнером. После D1′ строка
		// дополнена и зафиксирована короткой транзакцией сразу; файловая
		// транзакция A остаётся открытой до конца подтеста.
		go func() {
			errs <- db.WithBatchTxCtx(ctx, func(txdb *store.DB) error {
				if _, err := txdb.GetOrCreateSpecCapabilityContainer(ctx, seed.configID, seed.productID, parentID, "prod/mid"); err != nil {
					return fmt.Errorf("A: container: %w", err)
				}
				close(aReady)
				select {
				case <-bFinished:
				case <-time.After(6 * time.Second):
					return errors.New("A: B did not finish while the container row is held")
				}
				return nil
			})
		}()

		<-aReady
		callCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
		defer cancel()
		start := time.Now()
		bErr := other.WithBatchTxCtx(callCtx, func(txdb *store.DB) error {
			_, err := txdb.UpsertSpecCapability(callCtx, &model.SpecCapability{
				FileID:         seed.nextFile(),
				SpecConfigID:   seed.configID,
				ParentID:       containerID,
				CapabilityName: "prod/mid/leaf",
				Title:          "Leaf",
				LineStart:      1,
				LineEnd:        2,
			})
			if err != nil {
				return fmt.Errorf("B: capability upsert: %w", err)
			}
			return nil
		})
		close(bFinished)
		if bErr != nil {
			t.Fatalf("lock-free upsert under open file tx of the container resolver: %v", bErr)
		}
		t.Logf("lock-free upsert while the resolver's file tx is open finished in %v", time.Since(start))
		if err := <-errs; err != nil {
			t.Fatalf("container resolution in file tx: %v", err)
		}

		var dbParent, dbProduct int64
		if err := db.QueryRow(`SELECT parent_id, ds_product_id FROM spec_capabilities WHERE id = $1`, containerID).Scan(&dbParent, &dbProduct); err != nil {
			t.Fatalf("read container: %v", err)
		}
		if dbParent != parentID || dbProduct != seed.productID {
			t.Fatalf("container after commit: parent_id = %d, ds_product_id = %d, want %d / %d", dbParent, dbProduct, parentID, seed.productID)
		}
		var leafParent int64
		if err := db.QueryRow(`SELECT parent_id FROM spec_capabilities WHERE spec_config_id = $1 AND capability_name = 'prod/mid/leaf'`, seed.configID).Scan(&leafParent); err != nil {
			t.Fatalf("read leaf capability: %v", err)
		}
		if leafParent != containerID {
			t.Fatalf("leaf parent_id = %d, want container %d", leafParent, containerID)
		}
	})
}

// TestSpecWrites_ConcurrentStress: 12 горутин в файловых транзакциях
// пишут вложенные slug'и с общими предками, дубли slug'а и общие changes
// (authoritative/не-) — без ошибок конкурентного доступа, по одной строке
// на уникальный ключ, у каждого requirement валидный capability_id.
func TestSpecWrites_ConcurrentStress(t *testing.T) {
	db := testutil.Open(t)
	seed := seedSpecConfig(t, db, "stress")
	ctx := context.Background()

	slugs := []string{"alpha", "alpha/one", "alpha/one/x", "alpha/one/y", "alpha/two", "beta", "beta/one", "beta/two", "gamma/deep/leaf"}
	const jobs = 36
	type job struct {
		fileID        int64
		slug          string
		change        string
		authoritative bool
	}
	var jobsList []job
	for i := 0; i < jobs; i++ {
		jobsList = append(jobsList, job{
			fileID:        seed.nextFile(),
			slug:          slugs[i%len(slugs)],
			change:        fmt.Sprintf("chg-%d", i%4),
			authoritative: i%5 == 0,
		})
	}

	process := func(txdb *store.DB, j job) error {
		var parentID int64
		for _, ancestor := range openspecmd.CapabilityAncestors(j.slug) {
			id, err := txdb.GetOrCreateSpecCapabilityContainer(ctx, seed.configID, 0, parentID, ancestor)
			if err != nil {
				return fmt.Errorf("container %q: %w", ancestor, err)
			}
			parentID = id
		}
		// Лист — в цепочке контейнеров, как в parseSpecMD (D1″).
		if _, err := txdb.GetOrCreateSpecCapabilityContainer(ctx, seed.configID, 0, parentID, j.slug); err != nil {
			return fmt.Errorf("container leaf %q: %w", j.slug, err)
		}
		capID, err := txdb.UpsertSpecCapability(ctx, &model.SpecCapability{
			FileID:         j.fileID,
			SpecConfigID:   seed.configID,
			ParentID:       parentID,
			CapabilityName: j.slug,
			Title:          "T-" + j.slug,
			LineStart:      1,
			LineEnd:        9,
		})
		if err != nil {
			return fmt.Errorf("capability %q: %w", j.slug, err)
		}
		if err := txdb.BatchInsertSpecRequirements(ctx, []*model.SpecRequirement{{
			FileID:          j.fileID,
			CapabilityID:    capID,
			RequirementName: "Req-" + j.slug,
			BodyText:        "System SHALL survive concurrent writes.",
			LineStart:       3,
			LineEnd:         4,
			ReqOrder:        1,
		}}, 100); err != nil {
			return fmt.Errorf("requirement for %q: %w", j.slug, err)
		}
		dir := "repo/openspec/changes/plain"
		if j.authoritative {
			dir = "repo/openspec/changes/auth"
		}
		if _, err := txdb.UpsertSpecChange(ctx, &model.SpecChange{
			FileID:       j.fileID,
			SpecConfigID: seed.configID,
			ChangeName:   j.change,
			Status:       "active",
			DirPath:      dir,
		}, j.authoritative); err != nil {
			return fmt.Errorf("change %q: %w", j.change, err)
		}
		return nil
	}

	start := make(chan struct{})
	sem := make(chan struct{}, 12)
	results := make(chan error, len(jobsList))
	var wg sync.WaitGroup
	for _, j := range jobsList {
		wg.Add(1)
		go func(j job) {
			defer wg.Done()
			<-start
			sem <- struct{}{}
			defer func() { <-sem }()
			results <- db.WithBatchTxCtx(ctx, func(txdb *store.DB) error { return process(txdb, j) })
		}(j)
	}
	close(start)
	wg.Wait()
	close(results)
	for err := range results {
		if err == nil {
			continue
		}
		if code := pqErrorCode(err); code == "40P01" || code == "23505" {
			t.Fatalf("concurrent access error (%s): %v", code, err)
		}
		t.Fatalf("job failed: %v", err)
	}

	uniqueNames := map[string]struct{}{}
	for _, slug := range slugs {
		uniqueNames[slug] = struct{}{}
		for _, ancestor := range openspecmd.CapabilityAncestors(slug) {
			uniqueNames[ancestor] = struct{}{}
		}
	}
	var rows, dupGroups int
	if err := db.QueryRow(`SELECT count(*) FROM spec_capabilities WHERE spec_config_id = $1`, seed.configID).Scan(&rows); err != nil {
		t.Fatalf("count capabilities: %v", err)
	}
	if rows != len(uniqueNames) {
		t.Fatalf("spec_capabilities rows = %d, want %d (one per unique key)", rows, len(uniqueNames))
	}
	if err := db.QueryRow(`
		SELECT count(*) FROM (
			SELECT 1 FROM spec_capabilities
			WHERE spec_config_id = $1
			GROUP BY spec_config_id, capability_name HAVING count(*) > 1
		) d`, seed.configID).Scan(&dupGroups); err != nil {
		t.Fatalf("count duplicate keys: %v", err)
	}
	if dupGroups != 0 {
		t.Fatalf("duplicate (spec_config_id, capability_name) groups = %d, want 0", dupGroups)
	}

	// Каждый requirement ссылается на capability своего slug'а.
	var orphanReqs int
	if err := db.QueryRow(`
		SELECT count(*) FROM spec_requirements r
		LEFT JOIN spec_capabilities c ON c.id = r.capability_id
		   AND c.capability_name = substring(r.requirement_name from 5)
		WHERE c.id IS NULL`).Scan(&orphanReqs); err != nil {
		t.Fatalf("count orphan requirements: %v", err)
	}
	if orphanReqs != 0 {
		t.Fatalf("requirements without own capability = %d, want 0", orphanReqs)
	}

	// Иерархия: родитель каждой строки — родительский сегмент её slug'а.
	rowsQ, err := db.Query(`
		SELECT c.capability_name, COALESCE(p.capability_name, '')
		FROM spec_capabilities c
		LEFT JOIN spec_capabilities p ON p.id = c.parent_id
		WHERE c.spec_config_id = $1`, seed.configID)
	if err != nil {
		t.Fatalf("load hierarchy: %v", err)
	}
	defer rowsQ.Close()
	for rowsQ.Next() {
		var name, parent string
		if err := rowsQ.Scan(&name, &parent); err != nil {
			t.Fatalf("scan hierarchy: %v", err)
		}
		wantParent := ""
		if idx := strings.LastIndex(name, "/"); idx >= 0 {
			wantParent = name[:idx]
		}
		if parent != wantParent {
			t.Fatalf("capability %q: parent = %q, want %q", name, parent, wantParent)
		}
	}
	if err := rowsQ.Err(); err != nil {
		t.Fatalf("hierarchy rows: %v", err)
	}

	// Changes: по одной строке на имя, атрибуты — от авторитетного вызова.
	var changeRows int
	if err := db.QueryRow(`SELECT count(*) FROM spec_changes WHERE spec_config_id = $1`, seed.configID).Scan(&changeRows); err != nil {
		t.Fatalf("count changes: %v", err)
	}
	if changeRows != 4 {
		t.Fatalf("spec_changes rows = %d, want 4", changeRows)
	}
	var wrongChanges int
	if err := db.QueryRow(`SELECT count(*) FROM spec_changes WHERE spec_config_id = $1 AND dir_path <> 'repo/openspec/changes/auth'`, seed.configID).Scan(&wrongChanges); err != nil {
		t.Fatalf("check change attributes: %v", err)
	}
	if wrongChanges != 0 {
		t.Fatalf("changes with non-authoritative attributes = %d, want 0", wrongChanges)
	}
}

// TestSpecContainerLookup_AutonomousCommit (D1′/D1″): разрешение промаха
// фиксирует строку-скелет короткой транзакцией сразу — строка видна другим
// транзакциям до COMMIT файла-создателя и читается без advisory-лока; откат
// файла её не удаляет; когда короткая транзакция невыполнима (незафиксированная
// конфигурация, исчерпанный пул), разрешение уходит в файловую транзакцию;
// скелет листа используется upsert'ом capability, и файл-потомок не ждёт
// COMMIT файла-листа.
func TestSpecContainerLookup_AutonomousCommit(t *testing.T) {
	handles := testutil.OpenEmptyHandles(t, 2)
	db, other := handles[0], handles[1]
	if err := db.InitSchema(); err != nil {
		t.Fatalf("InitSchema: %v", err)
	}
	seed := seedSpecConfig(t, db, "autonomous")
	ctx := context.Background()

	countRows := func(t *testing.T, q *store.DB, configID int64, name string) int {
		t.Helper()
		var n int
		if err := q.QueryRow(`SELECT count(*) FROM spec_capabilities WHERE spec_config_id = $1 AND capability_name = $2`, configID, name).Scan(&n); err != nil {
			t.Fatalf("count rows for %q: %v", name, err)
		}
		return n
	}

	t.Run("row_visible_before_file_tx_commit", func(t *testing.T) {
		releaseA := make(chan struct{})
		resolved := make(chan int64, 1)
		done := make(chan error, 1)
		go func() {
			done <- db.WithBatchTxCtx(ctx, func(txdb *store.DB) error {
				id, err := txdb.GetOrCreateSpecCapabilityContainer(ctx, seed.configID, seed.productID, 0, "vis")
				if err != nil {
					return err
				}
				resolved <- id
				<-releaseA
				return nil
			})
		}()
		var createdID int64
		select {
		case createdID = <-resolved:
		case err := <-done:
			t.Fatalf("file tx of the creator: %v (before resolution)", err)
		}
		defer func() {
			close(releaseA)
			if err := <-done; err != nil {
				t.Errorf("file tx of the creator: %v", err)
			}
		}()

		// Строка видна из другого соединения, хотя файловая транзакция
		// создателя ещё не зафиксирована.
		var visParent sql.NullInt64
		var visProduct int64
		if err := other.QueryRow(`SELECT parent_id, ds_product_id FROM spec_capabilities WHERE id = $1`, createdID).Scan(&visParent, &visProduct); err != nil {
			t.Fatalf("строка контейнера не видна до COMMIT файла-создателя: %v", err)
		}
		if visParent.Valid || visProduct != seed.productID {
			t.Fatalf("skeleton row: parent = %v, product = %d, want NULL / %d", visParent, visProduct, seed.productID)
		}

		// Чтение строки не требует advisory-лока: вызов под удерживаемым
		// третьей сессией ключом этой строки возвращает тот же id сразу.
		holder := holdAdvisoryLockWithin(t, other, fmt.Sprintf("spec-config/%d/vis", seed.configID), 2*time.Second)
		callCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
		defer cancel()
		start := time.Now()
		got, err := other.GetOrCreateSpecCapabilityContainer(callCtx, seed.configID, seed.productID, 0, "vis")
		if err != nil {
			t.Fatalf("lookup before creator commit under held advisory lock: %v", err)
		}
		if elapsed := time.Since(start); elapsed >= time.Second {
			t.Fatalf("lookup before creator commit waited %v", elapsed)
		}
		if got != createdID {
			t.Fatalf("lookup returned id = %d, want created %d", got, createdID)
		}
		holder.release(t)
	})

	t.Run("skeleton_survives_file_tx_rollback", func(t *testing.T) {
		parentID, err := db.GetOrCreateSpecCapabilityContainer(ctx, seed.configID, seed.productID, 0, "rb")
		if err != nil {
			t.Fatalf("create parent: %v", err)
		}
		sentinel := errors.New("rollback of the creator file tx")
		var skeletonID int64
		err = db.WithBatchTxCtx(ctx, func(txdb *store.DB) error {
			id, err := txdb.GetOrCreateSpecCapabilityContainer(ctx, seed.configID, seed.productID, parentID, "rb/leaf")
			if err != nil {
				return err
			}
			skeletonID = id
			return sentinel
		})
		if !errors.Is(err, sentinel) {
			t.Fatalf("file tx error = %v, want sentinel", err)
		}
		if n := countRows(t, other, seed.configID, "rb/leaf"); n != 1 {
			t.Fatalf("rows after file tx rollback = %d, want 1 (skeleton remains)", n)
		}
		var dbParent int64
		if err := other.QueryRow(`SELECT parent_id FROM spec_capabilities WHERE id = $1`, skeletonID).Scan(&dbParent); err != nil {
			t.Fatalf("read skeleton after rollback: %v", err)
		}
		if dbParent != parentID {
			t.Fatalf("skeleton parent_id = %d, want %d", dbParent, parentID)
		}
		again, err := db.GetOrCreateSpecCapabilityContainer(ctx, seed.configID, seed.productID, parentID, "rb/leaf")
		if err != nil {
			t.Fatalf("resolve after rollback: %v", err)
		}
		if again != skeletonID {
			t.Fatalf("resolve after rollback returned id = %d, want existing %d", again, skeletonID)
		}
		if n := countRows(t, db, seed.configID, "rb/leaf"); n != 1 {
			t.Fatalf("rows after re-resolve = %d, want 1", n)
		}
	})

	t.Run("falls_back_when_config_uncommitted", func(t *testing.T) {
		type resolvedT struct{ configID, id int64 }
		releaseA := make(chan struct{})
		ready := make(chan resolvedT, 1)
		done := make(chan error, 1)
		var secondTook time.Duration
		go func() {
			done <- db.WithBatchTxCtx(ctx, func(txdb *store.DB) error {
				var configID int64
				if err := txdb.QueryRowContext(ctx, `
					INSERT INTO spec_configs (file_id, root_dir, schema_name)
					VALUES ($1, 'uncommitted-root', 'spec-driven') RETURNING id`, seed.nextFile()).Scan(&configID); err != nil {
					return fmt.Errorf("insert spec_config in file tx: %w", err)
				}
				id, err := txdb.GetOrCreateSpecCapabilityContainer(ctx, configID, seed.productID, 0, "fb")
				if err != nil {
					return fmt.Errorf("container for uncommitted config: %w", err)
				}
				// Второй промах той же файловой транзакции: fallback уже держит
				// незафиксированные строки конфигурации, автономная попытка
				// ждала бы COMMIT самой транзакции (FK-проверка).
				secondStart := time.Now()
				if _, err := txdb.GetOrCreateSpecCapabilityContainer(ctx, configID, seed.productID, id, "fb/child"); err != nil {
					return fmt.Errorf("second container for uncommitted config: %w", err)
				}
				secondTook = time.Since(secondStart)
				ready <- resolvedT{configID, id}
				<-releaseA
				return nil
			})
		}()
		var res resolvedT
		var finished bool
		var doneErr error
		finish := func() error {
			if !finished {
				finished = true
				close(releaseA)
				doneErr = <-done
			}
			return doneErr
		}
		defer func() {
			if err := finish(); err != nil {
				t.Errorf("file tx: %v", err)
			}
		}()
		select {
		case res = <-ready:
		case err := <-done:
			t.Fatalf("file tx: %v (before resolution)", err)
		case <-time.After(5 * time.Second):
			// Горутина повисла в ожидании собственной транзакции: release её не
			// разблокирует, соединение снимет DROP DATABASE ... WITH (FORCE).
			finished = true
			t.Fatal("второй промах после fallback ждёт COMMIT собственной файловой транзакции (самоожидание)")
		}
		if secondTook >= time.Second {
			t.Fatalf("второй промах после fallback занял %v: ожидался путь в файловой транзакции без автономной попытки", secondTook)
		}

		// До COMMIT файловой транзакции строки не видны: разрешение выполнено
		// в файловой транзакции (fallback), а не автономно.
		if n := countRows(t, other, res.configID, "fb"); n != 0 {
			t.Fatalf("container for uncommitted config is visible before file tx commit: rows = %d, want 0", n)
		}
		if err := finish(); err != nil {
			t.Fatalf("file tx: %v", err)
		}
		for _, name := range []string{"fb", "fb/child"} {
			if n := countRows(t, other, res.configID, name); n != 1 {
				t.Fatalf("rows for %q after file tx commit = %d, want 1", name, n)
			}
		}
		var dbProduct int64
		if err := other.QueryRow(`SELECT ds_product_id FROM spec_capabilities WHERE id = $1`, res.id).Scan(&dbProduct); err != nil {
			t.Fatalf("read fallback container: %v", err)
		}
		if dbProduct != seed.productID {
			t.Fatalf("fallback container ds_product_id = %d, want %d", dbProduct, seed.productID)
		}
	})

	t.Run("falls_back_when_pool_exhausted", func(t *testing.T) {
		prev := db.Stats().MaxOpenConnections
		db.SetMaxOpenConns(1)
		t.Cleanup(func() { db.SetMaxOpenConns(prev) })

		type timings struct {
			firstTook, secondTook time.Duration
			firstID               int64
		}
		releaseA := make(chan struct{})
		ready := make(chan timings, 1)
		done := make(chan error, 1)
		go func() {
			done <- db.WithBatchTxCtx(ctx, func(txdb *store.DB) error {
				start := time.Now()
				firstID, err := txdb.GetOrCreateSpecCapabilityContainer(ctx, seed.configID, seed.productID, 0, "pool")
				if err != nil {
					return fmt.Errorf("container with exhausted pool: %w", err)
				}
				tm := timings{firstTook: time.Since(start), firstID: firstID}
				// Второй промах: конфигурация уже помечена (fallback) — без
				// автономной попытки и без повторного ожидания бюджета.
				secondStart := time.Now()
				if _, err := txdb.GetOrCreateSpecCapabilityContainer(ctx, seed.configID, seed.productID, firstID, "pool/child"); err != nil {
					return fmt.Errorf("second container with exhausted pool: %w", err)
				}
				tm.secondTook = time.Since(secondStart)
				t.Logf("resolution under exhausted pool: first %v (budget %v, then fallback), second %v", tm.firstTook, 2*time.Second, tm.secondTook)
				ready <- tm
				<-releaseA
				return nil
			})
		}()
		var tm timings
		var finished bool
		var doneErr error
		finish := func() error {
			if !finished {
				finished = true
				close(releaseA)
				doneErr = <-done
			}
			return doneErr
		}
		defer func() {
			if err := finish(); err != nil {
				t.Errorf("file tx: %v", err)
			}
		}()
		select {
		case tm = <-ready:
		case err := <-done:
			t.Fatalf("file tx: %v (before resolution)", err)
		case <-time.After(8 * time.Second):
			finished = true
			t.Fatal("разрешение под исчерпанным пулом не завершилось")
		}
		if tm.firstTook < 1500*time.Millisecond {
			t.Fatalf("первый промах под исчерпанным пулом занял %v: автономная попытка не ждала бюджет соединения", tm.firstTook)
		}
		if tm.secondTook >= time.Second {
			t.Fatalf("второй промах после fallback занял %v: ожидался путь в файловой транзакции", tm.secondTook)
		}

		// Единственное соединение занято файловой транзакцией, автономной
		// транзакции достаться не может; строки создаются в файловой.
		for _, name := range []string{"pool", "pool/child"} {
			if n := countRows(t, other, seed.configID, name); n != 0 {
				t.Fatalf("container %q is visible before file tx commit with exhausted pool: rows = %d, want 0", name, n)
			}
		}
		if err := finish(); err != nil {
			t.Fatalf("file tx: %v", err)
		}
		var childParent int64
		if n := countRows(t, other, seed.configID, "pool/child"); n != 1 {
			t.Fatalf("container rows after file tx commit = %d, want 1", n)
		}
		if err := other.QueryRow(`SELECT parent_id FROM spec_capabilities WHERE spec_config_id = $1 AND capability_name = 'pool/child'`, seed.configID).Scan(&childParent); err != nil {
			t.Fatalf("read fallback child container: %v", err)
		}
		if childParent != tm.firstID {
			t.Fatalf("fallback child container parent_id = %d, want %d", childParent, tm.firstID)
		}
	})

	t.Run("leaf_skeleton_reused_by_capability_upsert", func(t *testing.T) {
		parentID, err := db.GetOrCreateSpecCapabilityContainer(ctx, seed.configID, seed.productID, 0, "ls")
		if err != nil {
			t.Fatalf("create parent: %v", err)
		}
		skeletonID, err := db.GetOrCreateSpecCapabilityContainer(ctx, seed.configID, seed.productID, parentID, "ls/leaf")
		if err != nil {
			t.Fatalf("create leaf skeleton: %v", err)
		}
		fileID := seed.nextFile()
		capID, err := db.UpsertSpecCapability(ctx, &model.SpecCapability{
			FileID:         fileID,
			SpecConfigID:   seed.configID,
			DsProductID:    seed.productID,
			ParentID:       parentID,
			CapabilityName: "ls/leaf",
			Title:          "Leaf title",
			LineStart:      1,
			LineEnd:        2,
		})
		if err != nil {
			t.Fatalf("upsert capability over leaf skeleton: %v", err)
		}
		if capID != skeletonID {
			t.Fatalf("capability upsert returned id = %d, want skeleton %d (must not create a second row)", capID, skeletonID)
		}
		var dbFile, dbParent, dbProduct int64
		var title string
		if err := db.QueryRow(`SELECT file_id, parent_id, ds_product_id, title FROM spec_capabilities WHERE id = $1`, capID).Scan(&dbFile, &dbParent, &dbProduct, &title); err != nil {
			t.Fatalf("read leaf row: %v", err)
		}
		if dbFile != fileID || dbParent != parentID || dbProduct != seed.productID || title != "Leaf title" {
			t.Fatalf("leaf row: file_id = %d, parent_id = %d, ds_product_id = %d, title = %q; want %d / %d / %d / %q",
				dbFile, dbParent, dbProduct, title, fileID, parentID, seed.productID, "Leaf title")
		}
		if n := countRows(t, db, seed.configID, "ls/leaf"); n != 1 {
			t.Fatalf("rows for leaf = %d, want 1", n)
		}
	})

	t.Run("child_file_does_not_wait_for_leaf_file_commit", func(t *testing.T) {
		rootID, err := db.GetOrCreateSpecCapabilityContainer(ctx, seed.configID, seed.productID, 0, "e2e")
		if err != nil {
			t.Fatalf("create root container: %v", err)
		}
		leafFile, childFile := seed.nextFile(), seed.nextFile()
		leafResolved := make(chan struct{})
		childDone := make(chan error, 1)
		childFinished := make(chan struct{})
		leafDone := make(chan error, 1)

		// Файл-лист e2e/mid: скелет + атрибуты; его транзакция остаётся
		// открытой, пока не завершится файл-потомок.
		go func() {
			leafDone <- db.WithBatchTxCtx(ctx, func(txdb *store.DB) error {
				if _, err := txdb.GetOrCreateSpecCapabilityContainer(ctx, seed.configID, seed.productID, rootID, "e2e/mid"); err != nil {
					return fmt.Errorf("leaf skeleton: %w", err)
				}
				if _, err := txdb.UpsertSpecCapability(ctx, &model.SpecCapability{
					FileID:         leafFile,
					SpecConfigID:   seed.configID,
					DsProductID:    seed.productID,
					ParentID:       rootID,
					CapabilityName: "e2e/mid",
					Title:          "Mid",
					LineStart:      1,
					LineEnd:        2,
				}); err != nil {
					return fmt.Errorf("leaf upsert: %w", err)
				}
				close(leafResolved)
				select {
				case <-childFinished:
				case <-time.After(6 * time.Second):
					return errors.New("файл-потомок не завершился, пока открыта транзакция файла-листа")
				}
				return nil
			})
		}()
		select {
		case <-leafResolved:
		case err := <-leafDone:
			t.Fatalf("file tx of the leaf: %v (before resolution)", err)
		}

		// Файл-потомок e2e/mid/child: цепочка контейнеров как в parseSpecMD
		// (предки + лист), его файловая транзакция — другое соединение.
		go func() {
			childDone <- other.WithBatchTxCtx(ctx, func(txdb *store.DB) error {
				var parentID, midID int64
				for _, name := range []string{"e2e", "e2e/mid", "e2e/mid/child"} {
					id, err := txdb.GetOrCreateSpecCapabilityContainer(ctx, seed.configID, seed.productID, parentID, name)
					if err != nil {
						return fmt.Errorf("container %q: %w", name, err)
					}
					if name == "e2e/mid" {
						midID = id
					}
					parentID = id
				}
				_, err := txdb.UpsertSpecCapability(ctx, &model.SpecCapability{
					FileID:         childFile,
					SpecConfigID:   seed.configID,
					DsProductID:    seed.productID,
					ParentID:       midID,
					CapabilityName: "e2e/mid/child",
					Title:          "Child",
					LineStart:      1,
					LineEnd:        2,
				})
				return err
			})
			close(childFinished)
		}()
		select {
		case err := <-childDone:
			if err != nil {
				t.Fatalf("file tx of the child: %v", err)
			}
		case <-time.After(5 * time.Second):
			t.Fatal("файл-потомок ждёт COMMIT файла-листа")
		}
		if err := <-leafDone; err != nil {
			t.Fatalf("file tx of the leaf: %v", err)
		}

		var midFile, midParent int64
		var midTitle string
		if err := db.QueryRow(`SELECT file_id, parent_id, title FROM spec_capabilities WHERE spec_config_id = $1 AND capability_name = 'e2e/mid'`, seed.configID).Scan(&midFile, &midParent, &midTitle); err != nil {
			t.Fatalf("read leaf row: %v", err)
		}
		if midFile != leafFile || midParent != rootID || midTitle != "Mid" {
			t.Fatalf("leaf row: file_id = %d, parent_id = %d, title = %q; want %d / %d / %q", midFile, midParent, midTitle, leafFile, rootID, "Mid")
		}
		var childParent int64
		if err := db.QueryRow(`SELECT c.parent_id FROM spec_capabilities c WHERE c.spec_config_id = $1 AND c.capability_name = 'e2e/mid/child'`, seed.configID).Scan(&childParent); err != nil {
			t.Fatalf("read child row: %v", err)
		}
		var midID int64
		if err := db.QueryRow(`SELECT id FROM spec_capabilities WHERE spec_config_id = $1 AND capability_name = 'e2e/mid'`, seed.configID).Scan(&midID); err != nil {
			t.Fatalf("read leaf id: %v", err)
		}
		if childParent != midID {
			t.Fatalf("child parent_id = %d, want leaf %d", childParent, midID)
		}
		for _, name := range []string{"e2e", "e2e/mid", "e2e/mid/child"} {
			if n := countRows(t, db, seed.configID, name); n != 1 {
				t.Fatalf("rows for %q = %d, want 1", name, n)
			}
		}
	})
}
