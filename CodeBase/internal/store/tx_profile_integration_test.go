//go:build integration

package store_test

import (
	"context"
	"errors"
	"testing"

	"github.com/codebase/internal/model"
	"github.com/codebase/internal/store"
	"github.com/codebase/internal/store/testutil"
)

// TestTxProfile_RoutingBuckets: вызовы через bound-клон копятся в
// соответствующие бакеты (exec/query), copy не затронут. Длительности
// одиночных roundtrip-ов на Windows могут измеряться нулём из-за
// гранулярности таймера, поэтому «> 0» проверяется на агрегате цикла.
func TestTxProfile_RoutingBuckets(t *testing.T) {
	db := testutil.Open(t)
	ctx := context.Background()

	const calls = 25
	prof := &store.TxProfile{}
	err := db.WithBatchTxCtxProfiled(ctx, prof, func(txdb *store.DB) error {
		var one int
		for i := 0; i < calls; i++ {
			if _, err := txdb.ExecContext(ctx, `SELECT 1`); err != nil {
				return err
			}
			rows, err := txdb.QueryContext(ctx, `SELECT 1`)
			if err != nil {
				return err
			}
			if err := rows.Close(); err != nil {
				return err
			}
			if err := txdb.QueryRowContext(ctx, `SELECT 1`).Scan(&one); err != nil {
				return err
			}
		}
		if one != 1 {
			t.Fatalf("SELECT 1 = %d", one)
		}
		return nil
	})
	if err != nil {
		t.Fatalf("WithBatchTxCtxProfiled: %v", err)
	}

	if prof.ExecCalls != calls {
		t.Errorf("ExecCalls = %d, want %d", prof.ExecCalls, calls)
	}
	if prof.QueryCalls != 2*calls {
		t.Errorf("QueryCalls = %d, want %d", prof.QueryCalls, 2*calls)
	}
	if prof.ExecNs <= 0 {
		t.Errorf("ExecNs = %d, want > 0 (агрегат %d вызовов)", prof.ExecNs, calls)
	}
	if prof.QueryNs <= 0 {
		t.Errorf("QueryNs = %d, want > 0 (агрегат %d вызовов)", prof.QueryNs, calls)
	}
	if prof.CopyCalls != 0 || prof.CopyNs != 0 {
		t.Errorf("copy bucket touched: calls=%d ns=%d", prof.CopyCalls, prof.CopyNs)
	}
	if prof.Failed {
		t.Errorf("Failed = true, want false")
	}
	if got := prof.CopyNs + prof.QueryNs + prof.ExecNs + prof.CommitNs; got > prof.ParseNs {
		t.Errorf("Σ buckets = %d > ParseNs = %d", got, prof.ParseNs)
	}
}

// TestTxProfile_NilAccumulator: nil-профиль не паникует, транзакция работает.
func TestTxProfile_NilAccumulator(t *testing.T) {
	db := testutil.Open(t)
	ctx := context.Background()

	err := db.WithBatchTxCtx(ctx, func(txdb *store.DB) error {
		if _, err := txdb.ExecContext(ctx, `SELECT 1`); err != nil {
			return err
		}
		var one int
		return txdb.QueryRowContext(ctx, `SELECT 1`).Scan(&one)
	})
	if err != nil {
		t.Fatalf("WithBatchTxCtx with nil profile: %v", err)
	}
}

// TestTxProfile_CommitMeasured: commit_ns накапливается по сериям транзакций
// (агрегат вместо одиночного вызова из-за гранулярности таймера Windows).
func TestTxProfile_CommitMeasured(t *testing.T) {
	db := testutil.Open(t)
	ctx := context.Background()

	const txs = 10
	var totalCommitNs int64
	for i := 0; i < txs; i++ {
		prof := &store.TxProfile{}
		err := db.WithBatchTxCtxProfiled(ctx, prof, func(txdb *store.DB) error {
			if _, err := txdb.ExecContext(ctx, `SELECT 1`); err != nil {
				return err
			}
			return nil
		})
		if err != nil {
			t.Fatalf("tx %d: WithBatchTxCtxProfiled: %v", i, err)
		}
		if prof.Failed {
			t.Fatalf("tx %d: Failed = true, want false", i)
		}
		if got := prof.CopyNs + prof.QueryNs + prof.ExecNs + prof.CommitNs; got > prof.ParseNs {
			t.Errorf("tx %d: Σ buckets = %d > ParseNs = %d", i, got, prof.ParseNs)
		}
		totalCommitNs += prof.CommitNs
	}
	if totalCommitNs <= 0 {
		t.Errorf("Σ CommitNs = %d over %d tx, want > 0", totalCommitNs, txs)
	}
}

// TestTxProfile_CopyIn: batch-вставка через COPY инкрементирует copy_ns
// и счётчик, query/exec не затронуты. batchSize=1 → 3 независимых
// copy-батча, агрегат надёжно ненулевой.
func TestTxProfile_CopyIn(t *testing.T) {
	db := testutil.Open(t)
	ctx := context.Background()
	_, fileID := insertScanAndFile(t, db)

	procs := []*model.SQLProcedure{
		{FileID: fileID, ProcName: "CopyInProc1", LineStart: 1, LineEnd: 2, BodyHash: "h1"},
		{FileID: fileID, ProcName: "CopyInProc2", LineStart: 3, LineEnd: 4, BodyHash: "h2"},
		{FileID: fileID, ProcName: "CopyInProc3", LineStart: 5, LineEnd: 6, BodyHash: "h3"},
	}
	prof := &store.TxProfile{}
	err := db.WithBatchTxCtxProfiled(ctx, prof, func(txdb *store.DB) error {
		return txdb.BatchInsertSQLProcedures(ctx, procs, 1)
	})
	if err != nil {
		t.Fatalf("WithBatchTxCtxProfiled: %v", err)
	}

	if prof.CopyCalls != 3 {
		t.Errorf("CopyCalls = %d, want 3", prof.CopyCalls)
	}
	if prof.CopyNs <= 0 {
		t.Errorf("CopyNs = %d, want > 0 (агрегат 3 батчей)", prof.CopyNs)
	}
	if prof.QueryCalls != 0 || prof.QueryNs != 0 {
		t.Errorf("query bucket touched: calls=%d ns=%d", prof.QueryCalls, prof.QueryNs)
	}
	if prof.ExecCalls != 0 || prof.ExecNs != 0 {
		t.Errorf("exec bucket touched: calls=%d ns=%d", prof.ExecCalls, prof.ExecNs)
	}
	if prof.Failed {
		t.Errorf("Failed = true, want false")
	}
}

// TestTxProfile_WrapperOutcomes: исходы обёртки — успех, ошибка fn (rollback),
// commit-failure.
func TestTxProfile_WrapperOutcomes(t *testing.T) {
	db := testutil.Open(t)
	ctx := context.Background()

	t.Run("success", func(t *testing.T) {
		prof := &store.TxProfile{}
		err := db.WithBatchTxCtxProfiled(ctx, prof, func(txdb *store.DB) error {
			if _, err := txdb.ExecContext(ctx, `SELECT 1`); err != nil {
				return err
			}
			return nil
		})
		if err != nil {
			t.Fatalf("WithBatchTxCtxProfiled: %v", err)
		}
		if prof.Failed {
			t.Errorf("Failed = true, want false")
		}
		if got := prof.CopyNs + prof.QueryNs + prof.ExecNs + prof.CommitNs; got > prof.ParseNs {
			t.Errorf("Σ buckets = %d > ParseNs = %d", got, prof.ParseNs)
		}
	})

	t.Run("fn_error_rollback", func(t *testing.T) {
		prof := &store.TxProfile{}
		wantErr := errors.New("boom")
		err := db.WithBatchTxCtxProfiled(ctx, prof, func(txdb *store.DB) error {
			if _, err := txdb.ExecContext(ctx, `SELECT 1`); err != nil {
				return err
			}
			// накопленный бакет должен сохраниться при rollback
			return wantErr
		})
		if !errors.Is(err, wantErr) {
			t.Fatalf("err = %v, want %v", err, wantErr)
		}
		if !prof.Failed {
			t.Errorf("Failed = false, want true")
		}
		if prof.CommitNs != 0 {
			t.Errorf("CommitNs = %d, want 0 при rollback", prof.CommitNs)
		}
		if prof.ExecCalls != 1 {
			t.Errorf("exec bucket lost: calls=%d, want 1", prof.ExecCalls)
		}
	})

	t.Run("commit_failure", func(t *testing.T) {
		prof := &store.TxProfile{}
		err := db.WithBatchTxCtxProfiled(ctx, prof, func(txdb *store.DB) error {
			// ломаем транзакцию: statement падает, ошибку игнорируем, fn успешен
			_, _ = txdb.ExecContext(ctx, `THIS IS NOT VALID SQL`)
			return nil
		})
		if err == nil {
			t.Fatal("expected commit error on aborted tx")
		}
		if !prof.Failed {
			t.Errorf("Failed = false, want true")
		}
		if prof.ExecCalls != 1 {
			t.Errorf("ExecCalls = %d, want 1 (замер упавшего statement)", prof.ExecCalls)
		}
		if prof.ParseNs <= 0 {
			t.Errorf("ParseNs = %d, want > 0", prof.ParseNs)
		}
	})
}
