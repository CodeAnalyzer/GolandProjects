package store

import (
	"context"
	"database/sql"
	"time"
)

func (db *DB) withCopyInTxCtx(ctx context.Context, fn func(tx *sql.Tx) error) (err error) {
	// В связанной транзакции (WithBatchTx) не открываем свою: все batch-вставки
	// файла идут в одной tx, commit делает внешний вызов.
	if db.boundTx != nil {
		if db.prof != nil {
			start := time.Now()
			defer func() { db.prof.addCopy(time.Since(start)) }()
		}
		return fn(db.boundTx)
	}
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() {
		if err != nil {
			_ = tx.Rollback()
			return
		}
		err = tx.Commit()
	}()
	if db.prof != nil {
		start := time.Now()
		defer func() { db.prof.addCopy(time.Since(start)) }()
	}
	return fn(tx)
}

// WithBatchTxCtx выполняет fn с DB-обёрткой, у которой все batch-вставки
// (и exec) идут в одной транзакции: один COMMIT на файл вместо COMMIT
// на каждый BatchInsert*. Commit при успехе, rollback при ошибке.
func (db *DB) WithBatchTxCtx(ctx context.Context, fn func(txdb *DB) error) (err error) {
	return db.WithBatchTxCtxProfiled(ctx, nil, fn)
}

// WithBatchTxCtxProfiled — вариант WithBatchTxCtx с замерами TxProfile:
// ParseNs — стенка всей обёртки (от входа до завершения Commit/Rollback),
// CommitNs — подынтервал фиксации; Failed отмечает незафиксированную
// транзакцию (rollback либо commit-failure). prof == nil выключает замеры,
// поведение идентично WithBatchTxCtx.
func (db *DB) WithBatchTxCtxProfiled(ctx context.Context, prof *TxProfile, fn func(txdb *DB) error) (err error) {
	if prof != nil {
		start := time.Now()
		defer func() { prof.setParse(time.Since(start)) }()
	}
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		if prof != nil {
			prof.markFailed()
		}
		return err
	}
	defer func() {
		if err != nil {
			if prof != nil {
				prof.markFailed()
			}
			_ = tx.Rollback()
			return
		}
		commitStart := time.Now()
		cerr := tx.Commit()
		if prof != nil {
			prof.addCommit(time.Since(commitStart))
			if cerr != nil {
				prof.markFailed()
			}
		}
		if cerr != nil {
			err = cerr
		}
	}()
	return fn(&DB{DB: db.DB, boundTx: tx, prof: prof})
}

// WithBatchTx — deprecated thin wrapper, использует context.Background().
func (db *DB) WithBatchTx(fn func(txdb *DB) error) (err error) {
	return db.WithBatchTxCtx(context.Background(), fn)
}

// ExecContext выполняет запрос в boundTx, если она задана, иначе напрямую.
// Замер bound-ветки при включённом профиле: exec_ns.
func (db *DB) ExecContext(ctx context.Context, query string, args ...interface{}) (sql.Result, error) {
	if db.boundTx != nil {
		if db.prof == nil {
			return db.boundTx.ExecContext(ctx, query, args...)
		}
		start := time.Now()
		res, err := db.boundTx.ExecContext(ctx, query, args...)
		db.prof.addExec(time.Since(start))
		return res, err
	}
	return db.DB.ExecContext(ctx, query, args...)
}

// Query выполняет SELECT в boundTx, если она задана, иначе напрямую.
// Это критично для Фазы 3: SELECT должен видеть незафиксированные INSERT'ы
// из той же транзакции (иначе FK-резолвы возвращают 0 → FK violations).
// Замер bound-ветки при включённом профиле: query_ns.
// Deprecated: использовать QueryContext с ctx.
func (db *DB) Query(query string, args ...interface{}) (*sql.Rows, error) {
	if db.boundTx != nil {
		if db.prof == nil {
			return db.boundTx.Query(query, args...)
		}
		start := time.Now()
		rows, err := db.boundTx.Query(query, args...)
		db.prof.addQuery(time.Since(start))
		return rows, err
	}
	return db.DB.Query(query, args...)
}

// QueryRow выполняет SELECT (одна строка) в boundTx, если она задана.
// Замер bound-ветки при включённом профиле: query_ns.
// Deprecated: использовать QueryRowContext с ctx.
func (db *DB) QueryRow(query string, args ...interface{}) *sql.Row {
	if db.boundTx != nil {
		if db.prof == nil {
			return db.boundTx.QueryRow(query, args...)
		}
		start := time.Now()
		row := db.boundTx.QueryRow(query, args...)
		db.prof.addQuery(time.Since(start))
		return row
	}
	return db.DB.QueryRow(query, args...)
}

// QueryContext выполняет SELECT с контекстом в boundTx, если она задана.
// Замер bound-ветки при включённом профиле: query_ns.
func (db *DB) QueryContext(ctx context.Context, query string, args ...interface{}) (*sql.Rows, error) {
	if db.boundTx != nil {
		if db.prof == nil {
			return db.boundTx.QueryContext(ctx, query, args...)
		}
		start := time.Now()
		rows, err := db.boundTx.QueryContext(ctx, query, args...)
		db.prof.addQuery(time.Since(start))
		return rows, err
	}
	return db.DB.QueryContext(ctx, query, args...)
}

// QueryRowContext выполняет SELECT (одна строка) с контекстом в boundTx.
// Замер bound-ветки при включённом профиле: query_ns.
func (db *DB) QueryRowContext(ctx context.Context, query string, args ...interface{}) *sql.Row {
	if db.boundTx != nil {
		if db.prof == nil {
			return db.boundTx.QueryRowContext(ctx, query, args...)
		}
		start := time.Now()
		row := db.boundTx.QueryRowContext(ctx, query, args...)
		db.prof.addQuery(time.Since(start))
		return row
	}
	return db.DB.QueryRowContext(ctx, query, args...)
}
