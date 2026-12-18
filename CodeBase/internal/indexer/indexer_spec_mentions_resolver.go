package indexer

import (
	"context"

	"github.com/codebase/internal/store"
)

// specMentionNameResolver — seam name-based lookup'ов стадии
// postProcessSpecCodeMentions (change spec-mentions-incremental-resolve,
// design D8): единственная боевая реализация — *store.DB; в тестах
// подставляется заглушка, возвращающая ошибку на выбранном lookup'е, для
// проверки all-or-nothing без DELETE/COPY.
type specMentionNameResolver interface {
	FindLatestSQLProcedureIDsByNames(ctx context.Context, procNames []string, scope store.LookupScope) (map[string]int64, error)
	FindLatestSQLTableIDsByNames(ctx context.Context, tableNames []string, scope store.LookupScope) (map[string]int64, error)
	FindDFMFormIDsByNames(ctx context.Context, names []string, scope store.LookupScope) (map[string]int64, error)
	FindSMFInstrumentIDsByNames(ctx context.Context, names []string, scope store.LookupScope) (map[string]int64, error)
	FindPASMethodIDsByNames(ctx context.Context, names []string, scope store.LookupScope) (map[string]int64, error)
	FindAPIContractIDsByNames(ctx context.Context, names []string, scope store.LookupScope) (map[string]int64, error)
	FindReportFormIDsByNames(ctx context.Context, names []string, scope store.LookupScope) (map[string]int64, error)
	FindAPIContractIDsByTableNames(ctx context.Context, tableNames []string) (map[string][]int64, error)
}

// nameResolver возвращает seam lookup'ов стадии: подменный (тесты) или
// боевой *store.DB.
func (idx *Indexer) nameResolver() specMentionNameResolver {
	if idx.specLookups != nil {
		return idx.specLookups
	}
	return idx.db
}
