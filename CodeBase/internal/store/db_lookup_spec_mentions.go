package store

import (
	"context"
	"fmt"
	"strings"

	"github.com/lib/pq"

	"github.com/codebase/internal/model"
)

// specMentionSourceIDsSQL — UPDATE сирот упоминаний (source_id = 0:
// требование/сценарий не нашлись при разборе) по алиасу таблицы сущностей
// и тексту тела: сначала по диапазону строк, затем по вхождению имени.
// buildFilter — предикат ограничения (пусто: вся таблица; иначе файлы прогона).
func specMentionSourceIDsSQL(entity, alias, bodyText, orderBy, buildFilter, sourceType string) string {
	return `
		UPDATE spec_code_mentions m
		SET source_id = COALESCE((
			SELECT ` + alias + `.id FROM ` + entity + ` ` + alias + `
			WHERE ` + alias + `.file_id = m.file_id
			  AND (m.line_number BETWEEN ` + alias + `.line_start AND ` + alias + `.line_end
			       OR POSITION(LOWER(m.mention_name) IN LOWER(` + bodyText + `)) > 0)
			ORDER BY CASE WHEN m.line_number BETWEEN ` + alias + `.line_start AND ` + alias + `.line_end THEN 0 ELSE 1 END, ` + orderBy + `
			LIMIT 1
		), 0)
		WHERE m.source_type = '` + sourceType + `' AND m.source_id = 0` + buildFilter
}

// ResolveSpecMentionSourceIDs резолвит source_id упоминаний требований и
// сценариев, оставшихся 0 при разборе (полный путь — S = ALL).
func (db *DB) ResolveSpecMentionSourceIDs(ctx context.Context) error {
	return db.resolveSpecMentionSourceIDs(ctx, "")
}

// ResolveSpecMentionSourceIDsByFiles — тот же резолв сирот, ограниченный
// файлами (чанками по 1000): инкрементальная пост-обработка чинит сирот
// файлов прогона до фильтрации по источникам (change
// spec-mentions-incremental-resolve, design D1); сироты вне прогона не
// трогаются — их чинит ближайший полный резолв.
func (db *DB) ResolveSpecMentionSourceIDsByFiles(ctx context.Context, fileIDs []int64) error {
	for i := 0; i < len(fileIDs); i += specSourcesChunkSize {
		end := i + specSourcesChunkSize
		if end > len(fileIDs) {
			end = len(fileIDs)
		}
		filter := fmt.Sprintf(" AND m.file_id = ANY('%s')", int64ArrayLiteral(fileIDs[i:end]))
		if err := db.resolveSpecMentionSourceIDs(ctx, filter); err != nil {
			return err
		}
	}
	return nil
}

func (db *DB) resolveSpecMentionSourceIDs(ctx context.Context, buildFilter string) error {
	queries := []string{
		specMentionSourceIDsSQL("spec_requirements", "r", "r.body_text", "r.req_order", buildFilter, "spec_requirement"),
		specMentionSourceIDsSQL("spec_scenarios", "s", "COALESCE(s.given_text, '') || ' ' || COALESCE(s.when_text, '') || ' ' || COALESCE(s.then_text, '')", "s.scn_order", buildFilter, "spec_scenario"),
	}
	for _, query := range queries {
		if _, err := db.ExecContext(ctx, query); err != nil {
			return fmt.Errorf("resolve spec mention source ids: %w", err)
		}
	}
	return nil
}

// int64ArrayLiteral — SQL-литерал массива bigint: '{1,2,3}' (для
// подстановки в конкатенированный SQL, где параметр недоступен).
func int64ArrayLiteral(values []int64) string {
	parts := make([]string, 0, len(values))
	for _, v := range values {
		parts = append(parts, fmt.Sprintf("%d", v))
	}
	return "{" + strings.Join(parts, ",") + "}"
}

// LoadAllSpecCodeMentions загружает все spec_code_mentions для постпроцессинга
// вместе с продуктом и веткой файла спеки (контекст приоритетного резолва).
func (db *DB) LoadAllSpecCodeMentions(ctx context.Context) ([]*model.SpecCodeMention, error) {
	return db.querySpecCodeMentions(ctx, "")
}

// LoadSpecCodeMentionsByFileIDs загружает упоминания заданных файлов
// (чанками по 1000, idx_spec_code_mentions_file_id) — scoped load
// инкрементальной пост-обработки.
func (db *DB) LoadSpecCodeMentionsByFileIDs(ctx context.Context, fileIDs []int64) ([]*model.SpecCodeMention, error) {
	if len(fileIDs) == 0 {
		return nil, nil
	}
	var result []*model.SpecCodeMention
	for i := 0; i < len(fileIDs); i += specSourcesChunkSize {
		end := i + specSourcesChunkSize
		if end > len(fileIDs) {
			end = len(fileIDs)
		}
		part, err := db.querySpecCodeMentions(ctx, " WHERE m.file_id = ANY($1)", pq.Array(fileIDs[i:end]))
		if err != nil {
			return nil, err
		}
		result = append(result, part...)
	}
	return result, nil
}

func (db *DB) querySpecCodeMentions(ctx context.Context, where string, args ...interface{}) ([]*model.SpecCodeMention, error) {
	rows, err := db.QueryContext(ctx, `
		SELECT m.id, m.file_id, m.source_type, m.source_id, m.mention_name, m.mention_kind, m.line_number,
		       COALESCE(f.ds_product_id, 0), COALESCE(f.ds_product_branch_id, 0)
		FROM spec_code_mentions m
		JOIN files f ON f.id = m.file_id
		`+where+`
		ORDER BY m.id
	`, args...)
	if err != nil {
		return nil, fmt.Errorf("load spec_code_mentions: %w", err)
	}
	defer rows.Close()

	var result []*model.SpecCodeMention
	for rows.Next() {
		var r model.SpecCodeMention
		if err := rows.Scan(&r.ID, &r.FileID, &r.SourceType, &r.SourceID, &r.MentionName, &r.MentionKind, &r.LineNumber, &r.ProductID, &r.BranchID); err != nil {
			return nil, err
		}
		result = append(result, &r)
	}
	return result, rows.Err()
}

// specReferenceRelationsPredicate — общий предикат рёбер references_code от
// spec-сущностей. Удаление, подсчёт и потоковая загрузка множества для
// сравнения (change reduce-incremental-update-dead-tuples) обязаны выбирать
// одно и то же множество, поэтому предикат един для всех трёх операций.
const specReferenceRelationsPredicate = "relation_type = 'references_code'" +
	" AND source_type IN ('spec_capability', 'spec_requirement', 'spec_scenario', 'spec_usecase')"

// DeleteSpecReferenceRelations удаляет все relations с type='references_code'
// где source_type начинается с 'spec_' (полный путь — S = ALL).
func (db *DB) DeleteSpecReferenceRelations(ctx context.Context) error {
	_, err := db.ExecContext(ctx, "DELETE FROM relations WHERE "+specReferenceRelationsPredicate)
	if err != nil {
		return fmt.Errorf("delete spec references_code relations: %w", err)
	}
	return nil
}

// CountSpecReferenceRelations возвращает число рёбер references_code от
// spec-сущностей — быстрый path сравнения производного множества с БД перед
// загрузкой самих рёбер. Скорость зависит от visibility map (index-only
// только после VACUUM), поэтому временем не контрактруется.
func (db *DB) CountSpecReferenceRelations(ctx context.Context) (int64, error) {
	var n int64
	if err := db.QueryRowContext(ctx, "SELECT count(*) FROM relations WHERE "+specReferenceRelationsPredicate).Scan(&n); err != nil {
		return 0, fmt.Errorf("count spec references_code relations: %w", err)
	}
	return n, nil
}

// SpecReferenceRelationRow — ребро references_code в канонической форме:
// пять колонок, которые пишет COPY (relation_type и confidence фиксированы).
type SpecReferenceRelationRow struct {
	SourceType string
	SourceID   int64
	TargetType string
	TargetID   int64
	LineNumber int
}

// StreamSpecReferenceRelations потоково передаёт каждое ребро references_code
// от spec-сущностей в fn. Без ORDER BY: потребитель считает не зависящий от
// порядка хеш, а сортировка миллиона строк стоила бы дороже самого чтения.
// Ошибка fn останавливает поток и возвращается.
func (db *DB) StreamSpecReferenceRelations(ctx context.Context, fn func(SpecReferenceRelationRow) error) error {
	return db.streamSpecReferenceRelationsWhere(ctx, specReferenceRelationsPredicate, nil, fn)
}

func (db *DB) streamSpecReferenceRelationsWhere(ctx context.Context, where string, args []interface{}, fn func(SpecReferenceRelationRow) error) error {
	rows, err := db.QueryContext(ctx, `
		SELECT source_type, source_id, target_type, target_id, line_number
		FROM relations WHERE `+where, args...)
	if err != nil {
		return fmt.Errorf("stream spec references_code relations: %w", err)
	}
	defer rows.Close()
	for rows.Next() {
		var r SpecReferenceRelationRow
		if err := rows.Scan(&r.SourceType, &r.SourceID, &r.TargetType, &r.TargetID, &r.LineNumber); err != nil {
			return fmt.Errorf("stream spec references_code relations: %w", err)
		}
		if err := fn(r); err != nil {
			return fmt.Errorf("stream spec references_code relations: %w", err)
		}
	}
	return rows.Err()
}

// CountSpecReferenceRelationsBySources — число рёбер references_code
// заданных источников (по типам, чанками id по 1000; план —
// idx_relations_source_type_relation).
func (db *DB) CountSpecReferenceRelationsBySources(ctx context.Context, sources []SpecSourceRef) (int64, error) {
	set := NewSpecSourceSet()
	set.AddAll(sources)
	var total int64
	for _, sourceType := range set.Types() {
		ids := set.IDs(sourceType)
		for i := 0; i < len(ids); i += specSourcesChunkSize {
			end := i + specSourcesChunkSize
			if end > len(ids) {
				end = len(ids)
			}
			var n int64
			if err := db.QueryRowContext(ctx, `
				SELECT count(*) FROM relations
				WHERE relation_type = 'references_code' AND source_type = $1 AND source_id = ANY($2)
			`, sourceType, pq.Array(ids[i:end])).Scan(&n); err != nil {
				return 0, fmt.Errorf("count spec references_code relations by sources: %w", err)
			}
			total += n
		}
	}
	return total, nil
}

// StreamSpecReferenceRelationsBySources потоково передаёт рёбра
// references_code заданных источников (по типам, чанками).
func (db *DB) StreamSpecReferenceRelationsBySources(ctx context.Context, sources []SpecSourceRef, fn func(SpecReferenceRelationRow) error) error {
	set := NewSpecSourceSet()
	set.AddAll(sources)
	for _, sourceType := range set.Types() {
		ids := set.IDs(sourceType)
		for i := 0; i < len(ids); i += specSourcesChunkSize {
			end := i + specSourcesChunkSize
			if end > len(ids) {
				end = len(ids)
			}
			if err := db.streamSpecReferenceRelationsWhere(ctx,
				"relation_type = 'references_code' AND source_type = $1 AND source_id = ANY($2)",
				[]interface{}{sourceType, pq.Array(ids[i:end])}, fn); err != nil {
				return err
			}
		}
	}
	return nil
}

// deleteSpecReferenceRelationsBySources удаляет рёбра references_code
// заданных источников внутри транзакции txdb (план —
// idx_relations_source_type_relation).
func (db *DB) deleteSpecReferenceRelationsBySources(ctx context.Context, txdb *DB, sources []SpecSourceRef) error {
	set := NewSpecSourceSet()
	set.AddAll(sources)
	for _, sourceType := range set.Types() {
		ids := set.IDs(sourceType)
		for i := 0; i < len(ids); i += specSourcesChunkSize {
			end := i + specSourcesChunkSize
			if end > len(ids) {
				end = len(ids)
			}
			if _, err := txdb.ExecContext(ctx, `
				DELETE FROM relations
				WHERE relation_type = 'references_code' AND source_type = $1 AND source_id = ANY($2)
			`, sourceType, pq.Array(ids[i:end])); err != nil {
				return fmt.Errorf("delete spec references_code relations by sources: %w", err)
			}
		}
	}
	return nil
}

// ReplaceSpecReferenceRelationsBySources — атомарная замена рёбер
// references_code заданных источников (change spec-mentions-incremental-
// resolve, design D3): в одной транзакции удаляются рёбра этих источников и
// COPY-батчами вставляется производное множество; ошибка или отмена —
// rollback, прежние рёбра остаются на месте. Рёбра прочих источников не
// затрагиваются.
func (db *DB) ReplaceSpecReferenceRelationsBySources(ctx context.Context, sources []SpecSourceRef, relations []*model.Relation, batchSize int) error {
	return db.WithBatchTxCtx(ctx, func(txdb *DB) error {
		if err := db.deleteSpecReferenceRelationsBySources(ctx, txdb, sources); err != nil {
			return err
		}
		return txdb.BatchInsertRelations(ctx, relations, batchSize)
	})
}

// ReplaceSpecReferenceRelations — атомарная полная замена (S = ALL): в одной
// транзакции удаляются все рёбра references_code от spec-сущностей и
// вставляется производное множество.
func (db *DB) ReplaceSpecReferenceRelations(ctx context.Context, relations []*model.Relation, batchSize int) error {
	return db.WithBatchTxCtx(ctx, func(txdb *DB) error {
		if _, err := txdb.ExecContext(ctx, "DELETE FROM relations WHERE "+specReferenceRelationsPredicate); err != nil {
			return fmt.Errorf("delete spec references_code relations: %w", err)
		}
		return txdb.BatchInsertRelations(ctx, relations, batchSize)
	})
}

// normalizeLookupNames приводит имена к нижнему регистру, триммит и убирает дубли.
func normalizeLookupNames(names []string) []string {
	normalized := make([]string, 0, len(names))
	seen := make(map[string]struct{}, len(names))
	for _, name := range names {
		key := strings.ToLower(strings.TrimSpace(name))
		if key == "" {
			continue
		}
		if _, exists := seen[key]; exists {
			continue
		}
		seen[key] = struct{}{}
		normalized = append(normalized, key)
	}
	return normalized
}

// lookupEntityIDsByNames — общий пакетный резолв имен сущности в id.
// Приоритет кандидатов: не-генерируемый источник (не UPLOAD/.t01) → ветка
// scope → продукт scope → default-ветка → самый свежий по id. Нулевой scope
// валиден — продуктово-веточные предпочтения не применяются. При ненулевом
// ProductID кандидаты ограничены ярусами scope. Выражения приоритета и
// фильтр ярусов — общий фрагмент buildLookupPriority (единый источник
// истины для lookup'ов и precise-проверки).
// table/column передаются только из фиксированных мест вызова (не из ввода пользователя).
func (db *DB) lookupEntityIDsByNames(ctx context.Context, table, column string, names []string, scope LookupScope) (map[string]int64, error) {
	normalized := normalizeLookupNames(names)
	result := make(map[string]int64, len(normalized))
	if len(normalized) == 0 {
		return result, nil
	}
	priority := buildLookupPriority("f", "br", "$2", "$3")
	query := `
		SELECT DISTINCT ON (name_key) name_key, id
		FROM (
			SELECT LOWER(e.` + column + `) AS name_key, e.id AS id, ` + priority.Cols + `
			FROM ` + table + ` e
			JOIN files f ON f.id = e.file_id
			LEFT JOIN ds_products_branch br ON br.id = f.ds_product_branch_id
			WHERE LOWER(e.` + column + `) = ANY($1)
			  AND ` + priority.Filter + `
		) c
		ORDER BY name_key, ` + priority.Order + `
	`
	rows, err := db.QueryContext(ctx, query, pq.Array(normalized), scope.ProductID, scope.BranchID)
	if err != nil {
		return nil, fmt.Errorf("find %s by names: %w", table, err)
	}
	defer rows.Close()
	for rows.Next() {
		var name string
		var id int64
		if err := rows.Scan(&name, &id); err != nil {
			return nil, err
		}
		result[name] = id
	}
	return result, rows.Err()
}

// FindDFMFormIDsByNames возвращает map[lower(name)]id для пакетного резолва.
func (db *DB) FindDFMFormIDsByNames(ctx context.Context, names []string, scope LookupScope) (map[string]int64, error) {
	return db.lookupEntityIDsByNames(ctx, "dfm_forms", "form_name", names, scope)
}

// FindSMFInstrumentIDsByNames возвращает map[lower(name)]id.
func (db *DB) FindSMFInstrumentIDsByNames(ctx context.Context, names []string, scope LookupScope) (map[string]int64, error) {
	return db.lookupEntityIDsByNames(ctx, "smf_instruments", "instrument_name", names, scope)
}

// FindPASMethodIDsByNames возвращает map[lower(name)]id.
func (db *DB) FindPASMethodIDsByNames(ctx context.Context, names []string, scope LookupScope) (map[string]int64, error) {
	return db.lookupEntityIDsByNames(ctx, "pas_methods", "method_name", names, scope)
}

// FindAPIContractIDsByNames возвращает map[lower(name)]id.
func (db *DB) FindAPIContractIDsByNames(ctx context.Context, names []string, scope LookupScope) (map[string]int64, error) {
	return db.lookupEntityIDsByNames(ctx, "api_contracts", "contract_name", names, scope)
}

// FindReportFormIDsByNames возвращает map[lower(report_name)]id для пакетного резолва.
func (db *DB) FindReportFormIDsByNames(ctx context.Context, names []string, scope LookupScope) (map[string]int64, error) {
	return db.lookupEntityIDsByNames(ctx, "report_forms", "report_name", names, scope)
}

// APIContractTablesOwnersSQL — однопроходная форма lookup'а владельцев
// контрактных таблиц (change spec-mentions-incremental-resolve): признак
// «среди владельцев есть не-копия» считается оконной функцией по тому же
// множеству строк, которое отбирает предикат LOWER(table_name) = ANY($1),
// вместо повторного чтения таблицы вторым подзапросом. Семантика фильтра
// каноничности прежняя: возвращаются только не-копии, если есть хоть одна
// не-копия, иначе все владельцы. Индекс idx_api_contract_tables_lower_table_name
// обслуживает предикат. Экспортирован для план-теста production-формы.
const APIContractTablesOwnersSQL = `
	SELECT name_key, array_agg(DISTINCT contract_id) AS contract_ids
	FROM (
		SELECT x.name_key AS name_key, x.contract_id AS contract_id, x.not_generated AS not_generated,
		       BOOL_OR(x.not_generated) OVER (PARTITION BY x.name_key) AS has_canonical
		FROM (
			SELECT LOWER(t.table_name) AS name_key, t.contract_id AS contract_id,
			       (NOT f.is_generated) AS not_generated
			FROM api_contract_tables t
			JOIN api_contracts c ON c.id = t.contract_id
			JOIN files f ON f.id = c.file_id
			WHERE LOWER(t.table_name) = ANY($1)
		) x
	) y
	WHERE (NOT has_canonical) OR not_generated
	GROUP BY name_key
`

// FindAPIContractIDsByTableNames возвращает мультикарту lower(table_name) →
// id контрактов-владельцев (DISTINCT contract_id) из api_contract_tables.
// Контракты-копии (is_generated) фильтруются, если среди владельцев таблицы
// есть хотя бы один контракт-не-копия; иначе возвращаются все владельцы.
func (db *DB) FindAPIContractIDsByTableNames(ctx context.Context, tableNames []string) (map[string][]int64, error) {
	normalized := normalizeLookupNames(tableNames)
	if len(normalized) == 0 {
		return map[string][]int64{}, nil
	}
	rows, err := db.QueryContext(ctx, APIContractTablesOwnersSQL, pq.Array(normalized))
	if err != nil {
		return nil, fmt.Errorf("find api_contracts by table names: %w", err)
	}
	defer rows.Close()
	result := map[string][]int64{}
	for rows.Next() {
		var name string
		var ids pq.Int64Array
		if err := rows.Scan(&name, &ids); err != nil {
			return nil, err
		}
		result[name] = []int64(ids)
	}
	return result, rows.Err()
}
