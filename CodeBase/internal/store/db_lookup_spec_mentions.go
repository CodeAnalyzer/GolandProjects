package store

import (
	"context"
	"fmt"
	"strings"

	"github.com/lib/pq"

	"github.com/codebase/internal/model"
)

func (db *DB) ResolveSpecMentionSourceIDs(ctx context.Context) error {
	queries := []string{
		`UPDATE spec_code_mentions m
		 SET source_id = COALESCE((
			 SELECT r.id FROM spec_requirements r
			 WHERE r.file_id = m.file_id
			   AND (m.line_number BETWEEN r.line_start AND r.line_end
			        OR POSITION(LOWER(m.mention_name) IN LOWER(r.body_text)) > 0)
			 ORDER BY CASE WHEN m.line_number BETWEEN r.line_start AND r.line_end THEN 0 ELSE 1 END, r.req_order
			 LIMIT 1
		 ), 0)
		 WHERE m.source_type = 'spec_requirement' AND m.source_id = 0`,
		`UPDATE spec_code_mentions m
		 SET source_id = COALESCE((
			 SELECT s.id FROM spec_scenarios s
			 WHERE s.file_id = m.file_id
			   AND (m.line_number BETWEEN s.line_start AND s.line_end
			        OR POSITION(LOWER(m.mention_name) IN LOWER(COALESCE(s.given_text, '') || ' ' || COALESCE(s.when_text, '') || ' ' || COALESCE(s.then_text, ''))) > 0)
			 ORDER BY CASE WHEN m.line_number BETWEEN s.line_start AND s.line_end THEN 0 ELSE 1 END, s.scn_order
			 LIMIT 1
		 ), 0)
		 WHERE m.source_type = 'spec_scenario' AND m.source_id = 0`,
	}
	for _, query := range queries {
		if _, err := db.ExecContext(ctx, query); err != nil {
			return fmt.Errorf("resolve spec mention source ids: %w", err)
		}
	}
	return nil
}

// LoadAllSpecCodeMentions загружает все spec_code_mentions для постпроцессинга
// вместе с продуктом и веткой файла спеки (контекст приоритетного резолва).
func (db *DB) LoadAllSpecCodeMentions(ctx context.Context) ([]*model.SpecCodeMention, error) {
	rows, err := db.QueryContext(ctx, `
		SELECT m.id, m.file_id, m.source_type, m.source_id, m.mention_name, m.mention_kind, m.line_number,
		       COALESCE(f.ds_product_id, 0), COALESCE(f.ds_product_branch_id, 0)
		FROM spec_code_mentions m
		JOIN files f ON f.id = m.file_id
		ORDER BY m.id
	`)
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
// где source_type начинается с 'spec_'.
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
	rows, err := db.QueryContext(ctx, `
		SELECT source_type, source_id, target_type, target_id, line_number
		FROM relations WHERE `+specReferenceRelationsPredicate)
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

// lookupEntityIDsByNames — общий пакетный резолв имён сущности в id.
// Приоритет кандидатов: не-генерируемый источник (не UPLOAD/.t01) → ветка
// scope → продукт scope → default-ветка → самый свежий по id. Нулевой scope
// валиден — продуктово-веточные предпочтения не применяются. При ненулевом
// ProductID кандидаты ограничены ярусами scope (scopeTierFilter).
// table/column передаются только из фиксированных мест вызова (не из ввода пользователя).
func (db *DB) lookupEntityIDsByNames(ctx context.Context, table, column string, names []string, scope LookupScope) (map[string]int64, error) {
	normalized := normalizeLookupNames(names)
	result := make(map[string]int64, len(normalized))
	if len(normalized) == 0 {
		return result, nil
	}
	query := `
		SELECT DISTINCT ON (name_key) name_key, id
		FROM (
			SELECT LOWER(e.` + column + `) AS name_key, e.id AS id,
			       (NOT f.is_generated) AS not_generated,
			       COALESCE(f.ds_product_branch_id = $3, FALSE) AS branch_match,
			       COALESCE(f.ds_product_id = $2, FALSE) AS product_match,
			       COALESCE(br.is_default, FALSE) AS default_branch
			FROM ` + table + ` e
			JOIN files f ON f.id = e.file_id
			LEFT JOIN ds_products_branch br ON br.id = f.ds_product_branch_id
			WHERE LOWER(e.` + column + `) = ANY($1)
			  AND (
				    ($3 <> 0 AND f.ds_product_branch_id = $3)
				 OR (f.ds_product_id = $2 AND (br.id IS NULL OR br.is_default))
				 OR ($2 = 0 OR COALESCE(f.ds_product_id, 0) <> $2)
			  )
		) c
		ORDER BY name_key, not_generated DESC, branch_match DESC, product_match DESC, default_branch DESC, id DESC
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

// FindAPIContractIDsByTableNames возвращает мультикарту lower(table_name) →
// id контрактов-владельцев (DISTINCT contract_id) из api_contract_tables.
// Контракты-копии (is_generated) фильтруются, если среди владельцев таблицы
// есть хотя бы один контракт-не-копия; иначе возвращаются все владельцы.
func (db *DB) FindAPIContractIDsByTableNames(ctx context.Context, tableNames []string) (map[string][]int64, error) {
	normalized := normalizeLookupNames(tableNames)
	if len(normalized) == 0 {
		return map[string][]int64{}, nil
	}
	rows, err := db.QueryContext(ctx, `
		SELECT c.name_key, array_agg(DISTINCT c.contract_id) AS contract_ids
		FROM (
			SELECT LOWER(t.table_name) AS name_key, t.contract_id AS contract_id,
			       (NOT f.is_generated) AS not_generated
			FROM api_contract_tables t
			JOIN api_contracts c ON c.id = t.contract_id
			JOIN files f ON f.id = c.file_id
			WHERE LOWER(t.table_name) = ANY($1)
		) c
		JOIN (
			SELECT name_key, BOOL_OR(not_generated) AS has_canonical
			FROM (
				SELECT LOWER(t.table_name) AS name_key, (NOT f.is_generated) AS not_generated
				FROM api_contract_tables t
				JOIN api_contracts c ON c.id = t.contract_id
				JOIN files f ON f.id = c.file_id
				WHERE LOWER(t.table_name) = ANY($1)
			) cc
			GROUP BY name_key
		) pref ON pref.name_key = c.name_key
		WHERE (NOT pref.has_canonical) OR c.not_generated
		GROUP BY c.name_key
	`, pq.Array(normalized))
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
