package store

import "time"

// TxProfile — аккумулятор времён DB-вызовов одной файловой транзакции.
// Живёт на DB-клоне, созданном WithBatchTxCtxProfiled, в пределах одного
// воркера и умирает вместе с транзакцией: не горутинобезопасен, мьютексов
// не имеет. nil-аккумулятор означает выключенные замеры (guard в db_tx.go).
//
// Категории (см. design.md indexer-per-file-profiling, D3):
//   - CopyNs  — стенка batch-вставок (withCopyInTxCtx: Prepare + построчные
//     Exec + flush);
//   - QueryNs — вызовы Query*/QueryRow* (чтение строк может уходить в остаток);
//   - ExecNs  — мелкие exec (include_directives, UPDATE FTS, advisory-lock);
//   - CommitNs — фиксация транзакции, подынтервал ParseNs;
//   - ParseNs — стенка всей профильной обёртки (вход → завершение
//     Commit/Rollback): Σ(Copy+Query+Exec+Commit) ≤ Parse по построению,
//     остаток = CPU/код парсинга. Время Rollback не меряется и попадает
//     в остаток (легенда сводки).
//
// Failed отмечает незафиксированную транзакцию: rollback при ошибке fn
// либо падение Commit.
type TxProfile struct {
	CopyNs     int64
	QueryNs    int64
	ExecNs     int64
	CommitNs   int64
	ParseNs    int64
	CopyCalls  int64
	QueryCalls int64
	ExecCalls  int64
	Failed     bool
}

func (p *TxProfile) addCopy(d time.Duration) {
	p.CopyNs += int64(d)
	p.CopyCalls++
}

func (p *TxProfile) addQuery(d time.Duration) {
	p.QueryNs += int64(d)
	p.QueryCalls++
}

func (p *TxProfile) addExec(d time.Duration) {
	p.ExecNs += int64(d)
	p.ExecCalls++
}

func (p *TxProfile) addCommit(d time.Duration) {
	p.CommitNs += int64(d)
}

func (p *TxProfile) setParse(d time.Duration) {
	p.ParseNs = int64(d)
}

func (p *TxProfile) markFailed() {
	p.Failed = true
}
