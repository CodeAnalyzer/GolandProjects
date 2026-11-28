package review

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"path/filepath"
	"regexp"
	"strings"

	"github.com/codebase/internal/model"
	sqlparser "github.com/codebase/internal/parser/sql"
	"github.com/codebase/internal/store"
	"github.com/lib/pq"
)

var (
	// commentRegexes используются для удаления SQL-комментариев.
	reLookupCommentBlock = regexp.MustCompile(`(?s)/\*.*?\*/`)
	reLookupCommentLine  = regexp.MustCompile(`(?m)--.*$`)

	// indexHintRegexes используются при парсинге from/join частей.
	reLookupIndexHintExtract = regexp.MustCompile(`(?i)\s+(M_\w+_INDEX)\s*\(\s*([^\s,)]+)`)
	reLookupIndexHintRemove  = regexp.MustCompile(`(?i)\s+M_\w+_INDEX\s*\([^)]+\)`)
	reLookupNolock           = regexp.MustCompile(`(?i)\s+NOLOCK`)
	reLookupWithHint         = regexp.MustCompile(`(?i)\s+WITH\s*\([^)]+\)`)

	// conditionParseRegexes используются при извлечении условий WHERE/ON.
	reLookupQualifiedRef = regexp.MustCompile(`(?i)(\w+)\.(\w+)`)
	reLookupCondition    = regexp.MustCompile(`(?i)\b(\w+)\s*(=|<>|!=|<|>|<=|>=|like|in|between)`)
	// reLookupOn           = regexp.MustCompile(`(?i)\s+on\s+`)
)

func (r *Runner) getIndexedFile(ctx context.Context, path string) (*indexedFile, error) {
	variants := []string{path, filepath.ToSlash(path), strings.ReplaceAll(path, "/", `\`)}
	for _, candidate := range variants {
		var item indexedFile
		var dsProduct sql.NullInt64
		var dsBranch sql.NullInt64
		err := r.db.QueryRowContext(ctx, `
			SELECT id, path, rel_path, ds_product_id, ds_product_branch_id
			FROM files
			WHERE LOWER(path) = LOWER($1) OR LOWER(rel_path) = LOWER($1)
			ORDER BY id DESC
			LIMIT 1
		`, candidate).Scan(&item.ID, &item.Path, &item.RelPath, &dsProduct, &dsBranch)
		if err == nil {
			if dsProduct.Valid {
				item.DsProductID = dsProduct.Int64
			}
			if dsBranch.Valid {
				item.DsProductBranchID = dsBranch.Int64
			}
			item.Path = normalizePath(item.Path)
			return &item, nil
		}
		if err != sql.ErrNoRows {
			return nil, err
		}
	}
	return nil, sql.ErrNoRows
}

// cachedLookupProcedureParams возвращает параметры процедуры из prewarm-кэша,
// или делает индивидуальный запрос при cache miss (fallback для unit-тестов без БД).
func (r *Runner) cachedLookupProcedureParams(ctx context.Context, procName string) []model.SQLParam {
	key := strings.ToLower(strings.TrimSpace(procName))
	if r.procParamsCache != nil {
		if params, ok := r.procParamsCache[key]; ok {
			return params
		}
	}
	if r.db == nil {
		return nil
	}
	params, err := r.lookupProcedureParams(ctx, procName)
	if err != nil || len(params) == 0 {
		return nil
	}
	return params
}

// cachedLookupProcedureScopeInfo возвращает identity-инфо процедуры из
// prewarm-кэша (владелец имени — свой продукт раньше чужого; существование
// копии в разрешённой области владельца), или делает одиночный batch-запрос
// при cache miss. ok = false — имя в индексе не найдено.
func (r *Runner) cachedLookupProcedureScopeInfo(ctx context.Context, procName string) (store.ProcedureScopeInfo, bool) {
	key := strings.ToLower(strings.TrimSpace(procName))
	if r.procProductIDCache != nil {
		if info, ok := r.procProductIDCache[key]; ok {
			return info, true
		}
	}
	if r.db == nil {
		return store.ProcedureScopeInfo{}, false
	}
	infos, err := r.db.BatchLookupProcedureProductIDs(ctx, []string{key}, r.scope.LookupScope(), r.scope.Pairs())
	if err != nil {
		return store.ProcedureScopeInfo{}, false
	}
	info, ok := infos[key]
	return info, ok
}

// cachedLookupTableProductIDs возвращает productIDs для таблицы из prewarm-кэша,
// или делает индивидуальный запрос при cache miss.
func (r *Runner) cachedLookupTableProductIDs(ctx context.Context, tableName string) map[int64]struct{} {
	key := strings.ToLower(strings.TrimSpace(tableName))
	if r.tableProductIDCache != nil {
		if ids, ok := r.tableProductIDCache[key]; ok {
			return ids
		}
	}
	if r.db == nil {
		return nil
	}
	ids, err := r.lookupTableProductIDs(ctx, tableName)
	if err != nil {
		return nil
	}
	return ids
}

func (r *Runner) lookupTableProductIDs(ctx context.Context, tableName string) (map[int64]struct{}, error) {
	result := make(map[int64]struct{})
	name := strings.TrimSpace(tableName)

	scanRows := func(query string) error {
		rows, err := r.db.QueryContext(ctx, query, name)
		if err != nil {
			return err
		}
		defer rows.Close()
		for rows.Next() {
			var id int64
			if err := rows.Scan(&id); err != nil {
				return err
			}
			if id > 0 {
				result[id] = struct{}{}
			}
		}
		return rows.Err()
	}

	if err := scanRows(`
		SELECT DISTINCT f.ds_product_id
		FROM sql_tables t
		JOIN files f ON f.id = t.file_id
		WHERE LOWER(t.table_name) = LOWER($1)
		  AND t.context IN ('create', 'select_into')
		  AND f.ds_product_id IS NOT NULL
	`); err != nil {
		return nil, err
	}

	if len(result) > 0 {
		return result, nil
	}

	if err := scanRows(`
		SELECT DISTINCT f.ds_product_id
		FROM sql_column_definitions scd
		JOIN files f ON f.id = scd.file_id
		WHERE LOWER(scd.table_name) = LOWER($1)
		  AND scd.definition_kind IN ('create', 'select_into')
		  AND f.ds_product_id IS NOT NULL
	`); err != nil {
		return nil, err
	}

	if len(result) > 0 {
		return result, nil
	}

	if err := scanRows(`
		SELECT DISTINCT f.ds_product_id
		FROM sql_tables t
		JOIN files f ON f.id = t.file_id
		WHERE LOWER(t.table_name) = LOWER($1)
		  AND t.context = 'dfm_embedded'
		  AND f.ds_product_id IS NOT NULL
	`); err != nil {
		return nil, err
	}

	return result, nil
}

// lookupProcedureCreateFiles возвращает id файлов, создающих процедуру, в
// пределах области СВОЕГО продукта (design D5): продукт файла + разрешённые
// ветки (для EXT — union, для branch_id NULL — любая ветка продукта).
// Исключения upload/.t01 сохраняются. Пустая карта областей — прежнее
// глобальное поведение.
func (r *Runner) lookupProcedureCreateFiles(ctx context.Context, procName string) ([]int64, error) {
	// Тестовый seam: без БД резолв файлов процедуры деградирует в «не найдено»,
	// как и остальные cache-lookup'ы (nil-safe). В проде db всегда задан.
	if r.db == nil {
		return nil, nil
	}
	areaFilter := ""
	args := []interface{}{strings.TrimSpace(procName)}
	if !r.scope.Pairs().IsEmpty() {
		areaFilter = `
		  AND f.ds_product_id = $2
		  AND EXISTS (
		      SELECT 1 FROM unnest($3::bigint[], $4::bigint[]) AS pb(pid, bid)
		      WHERE pb.pid = f.ds_product_id
		        AND (pb.bid = 0 OR pb.bid = f.ds_product_branch_id)
		  )`
		pairs := r.scope.Pairs()
		args = append(args, r.scope.ProductID, pq.Array(pairs.Products), pq.Array(pairs.Branches))
	}
	rows, err := r.db.QueryContext(ctx, `
		SELECT DISTINCT f.id
		FROM sql_procedures p
		JOIN files f ON f.id = p.file_id
		WHERE LOWER(p.proc_name) = LOWER($1)
		  AND LOWER(f.path) NOT LIKE '%/upload/%'
		  AND LOWER(f.path) NOT LIKE '%\upload\%'
		  AND LOWER(f.path) NOT LIKE '%.t01'`+areaFilter+`
		ORDER BY f.id
	`, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var ids []int64
	for rows.Next() {
		var id int64
		if err := rows.Scan(&id); err != nil {
			return nil, err
		}
		ids = append(ids, id)
	}
	return ids, rows.Err()
}

func (r *Runner) lookupIndexExists(ctx context.Context, tableName, indexName string) (bool, error) {
	normalizedTable := strings.ToLower(strings.TrimSpace(tableName))
	normalizedIndex := strings.ToLower(strings.TrimSpace(normalizeIdentifier(indexName)))
	if normalizedTable == "" || normalizedIndex == "" {
		return false, nil
	}

	// Если таблица есть в кэше — вычисляем из кандидатов без DB
	r.indexCandMu.Lock()
	if cands, ok := r.indexCandCache[normalizedTable]; ok {
		r.indexCandMu.Unlock()
		for _, c := range cands {
			if strings.ToLower(normalizeIdentifier(c.Name)) == normalizedIndex {
				return true, nil
			}
		}
		return false, nil
	}
	r.indexCandMu.Unlock()

	// Cache miss: грузим и кэшируем
	if err := r.batchLoadIndexCandidates(ctx, []string{normalizedTable}); err != nil {
		return false, err
	}
	r.indexCandMu.Lock()
	cands := r.indexCandCache[normalizedTable]
	r.indexCandMu.Unlock()
	for _, c := range cands {
		if strings.ToLower(normalizeIdentifier(c.Name)) == normalizedIndex {
			return true, nil
		}
	}
	return false, nil
}

func (r *Runner) lookupIndexFieldsByName(ctx context.Context, indexName string) ([]string, error) {
	normalized := strings.ToLower(strings.TrimSpace(normalizeIdentifier(indexName)))
	if normalized == "" {
		return nil, nil
	}

	r.indexCandMu.Lock()
	if fields, ok := r.indexFieldsCache[normalized]; ok {
		r.indexCandMu.Unlock()
		return fields, nil
	}
	r.indexCandMu.Unlock()

	areaFilter := ""
	var areaArgs []interface{}
	if pairs := r.scope.Pairs(); !pairs.IsEmpty() {
		areaFilter = `
		  AND EXISTS (
		      SELECT 1 FROM unnest($2::bigint[], $3::bigint[]) AS pb(pid, bid)
		      WHERE pb.pid = f.ds_product_id
		        AND (pb.bid = 0 OR pb.bid = f.ds_product_branch_id)
		  )`
		areaArgs = append(areaArgs, pq.Array(pairs.Products), pq.Array(pairs.Branches))
	}

	rows, err := r.db.QueryContext(ctx, `
		SELECT fld.field_name
		FROM sql_index_definitions i
		JOIN files f ON f.id = i.file_id
		LEFT JOIN sql_index_definition_fields fld ON fld.table_index_id = i.id
		WHERE LOWER(i.index_name) = LOWER($1)`+areaFilter+`
		ORDER BY fld.field_order, fld.id
	`, append([]interface{}{normalized}, areaArgs...)...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var fields []string
	for rows.Next() {
		var field sql.NullString
		if err := rows.Scan(&field); err != nil {
			return nil, err
		}
		if field.Valid {
			f := normalizeIdentifier(field.String)
			if f != "" {
				fields = append(fields, f)
			}
		}
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}

	// Также проверяем API-индексы (скоуп — через api_business_object_tables.file_id)
	if len(fields) == 0 {
		rows2, err := r.db.QueryContext(ctx, `
			SELECT fld.field_name
			FROM api_business_object_table_indexes i
			JOIN api_business_object_tables t ON t.id = i.business_table_id
			JOIN files f ON f.id = t.file_id
			LEFT JOIN api_business_object_table_index_fields fld ON fld.table_index_id = i.id
			WHERE LOWER(i.index_name) = LOWER($1)`+areaFilter+`
			ORDER BY fld.field_order, fld.id
		`, append([]interface{}{normalized}, areaArgs...)...)
		if err != nil {
			return nil, err
		}
		defer rows2.Close()

		for rows2.Next() {
			var field sql.NullString
			if err := rows2.Scan(&field); err != nil {
				return nil, err
			}
			if field.Valid {
				f := normalizeIdentifier(field.String)
				if f != "" {
					fields = append(fields, f)
				}
			}
		}
		if err := rows2.Err(); err != nil {
			return nil, err
		}
	}

	r.indexCandMu.Lock()
	r.indexFieldsCache[normalized] = fields
	r.indexCandMu.Unlock()
	return fields, nil
}

// prewarmIndexCache сканирует файл на наличие index-хинтов (WITH (INDEX=...)),
// собирает уникальные имена таблиц и batch-загружает все их индексы в indexCandCache
// и indexFieldsCache до запуска правил.
func (r *Runner) prewarmIndexCache(ctx context.Context, fileLines []string) error {
	tableSet := make(map[string]struct{})
	for _, line := range fileLines {
		ll := strings.ToLower(line)
		if !strings.Contains(ll, "index") && !strings.Contains(ll, "tablock") && !strings.Contains(ll, "with") {
			continue
		}
		// Ищем таблицы с хинтами вида: tablename (WITH (...)) alias
		for _, m := range reFromJoinTable.FindAllStringSubmatch(line, -1) {
			if len(m) == 2 {
				tableSet[strings.ToLower(strings.TrimSpace(m[1]))] = struct{}{}
			}
		}
	}
	if len(tableSet) == 0 {
		return nil
	}
	tableNames := make([]string, 0, len(tableSet))
	for t := range tableSet {
		tableNames = append(tableNames, t)
	}
	return r.batchLoadIndexCandidates(ctx, tableNames)
}

// prewarmProcCaches загружает параметры и productID всех уникальных процедур
// из parsed.Calls одним batch-запросом каждый, чтобы избежать N+1 в правилах.
func (r *Runner) prewarmProcCaches(ctx context.Context, parsed *sqlparser.ParseResult) {
	_ = ctx
	if r == nil || r.db == nil {
		return
	}
	seen := make(map[string]struct{})
	names := make([]string, 0)
	for _, call := range parsed.Calls {
		if call == nil {
			continue
		}
		name := strings.ToLower(strings.TrimSpace(call.CalleeName))
		if name == "" {
			continue
		}
		if _, isKeyword := nonProcedureCallKeywords[name]; isKeyword {
			continue
		}
		if _, exists := seen[name]; exists {
			continue
		}
		seen[name] = struct{}{}
		names = append(names, name)
	}
	if len(names) == 0 {
		return
	}
	if params, err := r.db.BatchLookupProcedureParams(context.Background(), names, r.scope.LookupScope(), r.scope.Pairs()); err == nil {
		r.procParamsCache = params
	}
	if infos, err := r.db.BatchLookupProcedureProductIDs(context.Background(), names, r.scope.LookupScope(), r.scope.Pairs()); err == nil {
		r.procProductIDCache = infos
	}
}

// prewarmTableProductIDs загружает productID всех уникальных таблиц из parsed.Tables
// одним batch-запросом, чтобы избежать N+1 в checkForeignTables/checkForeignPTables.
func (r *Runner) prewarmTableProductIDs(ctx context.Context, parsed *sqlparser.ParseResult) {
	_ = ctx
	if r == nil || r.db == nil {
		return
	}
	seen := make(map[string]struct{})
	names := make([]string, 0)
	for _, table := range parsed.Tables {
		if table == nil {
			continue
		}
		name := strings.ToLower(strings.TrimSpace(table.TableName))
		if name == "" {
			continue
		}
		if _, exists := seen[name]; exists {
			continue
		}
		seen[name] = struct{}{}
		names = append(names, name)
	}
	if len(names) == 0 {
		return
	}
	if result, err := r.db.BatchLookupTableProductIDs(context.Background(), names); err == nil {
		r.tableProductIDCache = result
	}
}

// dmlTableNames возвращает уникальные нормализованные имена таблиц файла из
// DML-контекстов (tableExistsDMLContexts) в порядке первого вхождения — общий
// набор имён для prewarm'а создающих источников и свидетельств существования.
func dmlTableNames(parsed *sqlparser.ParseResult) []string {
	if parsed == nil {
		return nil
	}
	seen := make(map[string]struct{})
	names := make([]string, 0)
	for _, table := range parsed.Tables {
		if table == nil || !tableExistsDMLContexts[table.Context] {
			continue
		}
		key := normalizeIdentifier(table.TableName)
		if key == "" {
			continue
		}
		if _, exists := seen[key]; exists {
			continue
		}
		seen[key] = struct{}{}
		names = append(names, key)
	}
	return names
}

// prewarmTableCreators загружает признак «таблица создана» всех уникальных
// таблиц файла из DML-контекстов одним batch-запросом ДО старта параллельных
// правил. create-контекст правилу не нужен: создатели того же файла
// учитываются в правиле напрямую из parsed. Для запрошенных и не найденных
// имён записывается false — ленивый путь cachedLookupTableCreator в проде
// не срабатывает вовсе.
func (r *Runner) prewarmTableCreators(ctx context.Context, parsed *sqlparser.ParseResult) {
	_ = ctx
	if r == nil || r.db == nil || parsed == nil {
		return
	}
	names := dmlTableNames(parsed)
	if len(names) == 0 {
		r.tableCreatorCache = make(map[string]bool)
		return
	}
	creators, err := r.db.BatchLookupTableCreators(context.Background(), names, r.scope.Pairs())
	if err != nil {
		// Кэш остаётся nil — правила перейдут на ленивый поиск по одному имени.
		return
	}
	cache := make(map[string]bool, len(names))
	for _, name := range names {
		cache[name] = creators[name]
	}
	r.tableCreatorCache = cache
}

// prewarmTableEvidence загружает признак «есть свидетельство изменения
// структуры» (ALTER ADD / M_ADD_FIELD / CREATE INDEX / M_CRT_INDEX) для тех же
// DML-имён файла одним batch-запросом до старта правил (change
// table-existence-evidence, design D3). Негативные записи false закрывают
// ленивый путь; при ошибке кэш остаётся nil.
func (r *Runner) prewarmTableEvidence(ctx context.Context, parsed *sqlparser.ParseResult) {
	_ = ctx
	if r == nil || r.db == nil || parsed == nil {
		return
	}
	names := dmlTableNames(parsed)
	if len(names) == 0 {
		r.tableEvidenceCache = make(map[string]bool)
		return
	}
	evidence, err := r.db.BatchLookupTableExistenceEvidence(context.Background(), names, r.scope.Pairs())
	if err != nil {
		return
	}
	cache := make(map[string]bool, len(names))
	for _, name := range names {
		cache[name] = evidence[name]
	}
	r.tableEvidenceCache = cache
}

// cachedLookupTableEvidence возвращает, есть ли в индексе свидетельство
// изменения структуры таблицы (существование без создающего источника).
// Паттерн cachedLookupTableCreator: чтение prewarm-кэша, при промахе —
// одиночный batch-запрос без записи в общий кэш. При ошибке БД возвращается
// false (fail-closed: finding формируется, а не пропускается дефект).
func (r *Runner) cachedLookupTableEvidence(ctx context.Context, name string) bool {
	key := normalizeIdentifier(name)
	if key == "" {
		return false
	}
	if r.tableEvidenceCache != nil {
		if exists, ok := r.tableEvidenceCache[key]; ok {
			return exists
		}
	}
	if r.db == nil {
		return false
	}
	evidence, err := r.db.BatchLookupTableExistenceEvidence(ctx, []string{key}, r.scope.Pairs())
	if err != nil {
		return false
	}
	return evidence[key]
}

// indexCheckVerifiable — гейт правила indexExistsInDB (change
// table-existence-evidence, design D4): проверка индексов таблицы верифицируема
// только при создающем источнике в индексе (CREATE TABLE, SELECT ... INTO,
// объявление DSArchitect) — без него набор индексов неполон. Свидетельства
// изменения структуры гейт намеренно не учитывает. Порядок разрешения:
// запись в непустом tableCreatorCache (включая false) → она; иначе без БД
// (unit-тесты) → true, гейт инертен; иначе ленивый lookup создателя (имена
// p-таблиц из M_DELETE_PTABLE* в DML-наборе prewarm'а отсутствуют). Ошибка
// БД → false → finding подавлен (fail-open; table-level finding остаётся
// fail-closed в tableExistsInMetadata).
func (r *Runner) indexCheckVerifiable(ctx context.Context, tableName string) bool {
	key := normalizeIdentifier(tableName)
	if key == "" {
		return true
	}
	if r.tableCreatorCache != nil {
		if exists, ok := r.tableCreatorCache[key]; ok {
			return exists
		}
	}
	if r.db == nil {
		return true
	}
	return r.cachedLookupTableCreator(ctx, key)
}

// cachedLookupTableCreator возвращает, существует ли в индексе источник,
// создающий таблицу (DDL, SELECT INTO, объявление DSArchitect). Читает
// prewarm-кэш; при промахе делает одиночный batch-запрос и НЕ записывает
// результат в общий кэш: правила исполняются параллельно, запись из горутины
// правила была бы data race (паттерн cachedLookupTableProductIDs).
// При ошибке БД возвращается false (fail-closed): для severity-1 правила
// ошибка lookup трактуется как «не найдено» — транзиентный сбой даёт ложный
// finding, а не пропуск дефекта; в проде путь не срабатывает благодаря
// негативному prewarm.
func (r *Runner) cachedLookupTableCreator(ctx context.Context, name string) bool {
	key := normalizeIdentifier(name)
	if key == "" {
		return false
	}
	if r.tableCreatorCache != nil {
		if exists, ok := r.tableCreatorCache[key]; ok {
			return exists
		}
	}
	if r.db == nil {
		return false
	}
	creators, err := r.db.BatchLookupTableCreators(ctx, []string{key}, r.scope.Pairs())
	if err != nil {
		return false
	}
	return creators[key]
}

// batchLoadIndexCandidates загружает все индексы (из sql_index_definitions и API)
// для переданного набора таблиц и заполняет indexCandCache и indexFieldsCache.
// При построенной карте областей (режим existence, design D3/D4) кандидаты
// ограничиваются файлами разрешённых областей: SQL-индексы — через
// sql_index_definitions.file_id → files, API-индексы — через
// api_business_object_tables.file_id → files. Кандидаты одной области не
// конфликтуют по именам между ветками, поэтому first-wins дедуп
// indexFieldsCache применяется только внутри области (3.3).
func (r *Runner) batchLoadIndexCandidates(ctx context.Context, tableNames []string) error {
	if len(tableNames) == 0 {
		return nil
	}

	type aggregate struct {
		tableLower string
		name       string
		isUnique   bool
		fieldsByNo map[int]string
	}

	items := make(map[string]*aggregate) // key: tableLower|indexID:normName
	order := make([]string, 0)

	scanRows := func(rows *sql.Rows) error {
		defer rows.Close()
		for rows.Next() {
			var tableLower string
			var indexID int64
			var indexName string
			var isUnique bool
			var fieldName sql.NullString
			var fieldOrder sql.NullInt64
			if err := rows.Scan(&tableLower, &indexID, &indexName, &isUnique, &fieldName, &fieldOrder); err != nil {
				return err
			}
			k := fmt.Sprintf("%s|%d:%s", tableLower, indexID, normalizeIdentifier(indexName))
			agg, exists := items[k]
			if !exists {
				agg = &aggregate{tableLower: tableLower, name: strings.TrimSpace(indexName), isUnique: isUnique, fieldsByNo: map[int]string{}}
				items[k] = agg
				order = append(order, k)
			}
			if fieldName.Valid {
				field := normalizeIdentifier(fieldName.String)
				if field != "" {
					no := len(agg.fieldsByNo) + 1
					if fieldOrder.Valid && fieldOrder.Int64 > 0 {
						no = int(fieldOrder.Int64)
					}
					agg.fieldsByNo[no] = field
				}
			}
		}
		return rows.Err()
	}

	areaFilter := ""
	var areaArgs []interface{}
	if pairs := r.scope.Pairs(); !pairs.IsEmpty() {
		areaFilter = `
		  AND EXISTS (
		      SELECT 1 FROM unnest($2::bigint[], $3::bigint[]) AS pb(pid, bid)
		      WHERE pb.pid = f.ds_product_id
		        AND (pb.bid = 0 OR pb.bid = f.ds_product_branch_id)
		  )`
		areaArgs = append(areaArgs, pq.Array(pairs.Products), pq.Array(pairs.Branches))
	}

	rows, err := r.db.QueryContext(ctx, `
		SELECT LOWER(i.table_name), i.id, i.index_name, i.is_unique, fld.field_name, fld.field_order
		FROM sql_index_definitions i
		JOIN files f ON f.id = i.file_id
		LEFT JOIN sql_index_definition_fields fld ON fld.table_index_id = i.id
		WHERE LOWER(i.table_name) = ANY($1)`+areaFilter+`
		ORDER BY i.table_name, i.id, fld.field_order, fld.id
	`, append([]interface{}{pq.Array(tableNames)}, areaArgs...)...)
	if err != nil {
		return err
	}
	if err := scanRows(rows); err != nil {
		return err
	}

	rows2, err := r.db.QueryContext(ctx, `
		SELECT LOWER(t.table_name), i.id, i.index_name, (i.index_type IN (2, 3)), fld.field_name, fld.field_order
		FROM api_business_object_table_indexes i
		JOIN api_business_object_tables t ON t.id = i.business_table_id
		JOIN files f ON f.id = t.file_id
		LEFT JOIN api_business_object_table_index_fields fld ON fld.table_index_id = i.id
		WHERE LOWER(t.table_name) = ANY($1)`+areaFilter+`
		ORDER BY t.table_name, i.id, fld.field_order, fld.id
	`, append([]interface{}{pq.Array(tableNames)}, areaArgs...)...)
	if err != nil {
		return err
	}
	if err := scanRows(rows2); err != nil {
		return err
	}

	// Строим candidatesByTable и indexFieldsByName
	candidatesByTable := make(map[string][]tableIndexCandidate)
	indexFieldsByName := make(map[string][]string)
	for _, k := range order {
		agg := items[k]
		fields := make([]string, 0, len(agg.fieldsByNo))
		for i := 1; i <= len(agg.fieldsByNo); i++ {
			if f, ok := agg.fieldsByNo[i]; ok {
				fields = append(fields, f)
			}
		}
		candidatesByTable[agg.tableLower] = append(candidatesByTable[agg.tableLower], tableIndexCandidate{Name: agg.name, Fields: fields, IsUnique: agg.isUnique})
		indexLower := strings.ToLower(normalizeIdentifier(agg.name))
		if _, exists := indexFieldsByName[indexLower]; !exists {
			indexFieldsByName[indexLower] = fields
		}
	}

	// Записываем пустые списки для таблиц без индексов (negative cache)
	for _, t := range tableNames {
		if _, ok := candidatesByTable[t]; !ok {
			candidatesByTable[t] = []tableIndexCandidate{}
		}
	}

	r.indexCandMu.Lock()
	for t, cands := range candidatesByTable {
		r.indexCandCache[t] = cands
	}
	for idx, fields := range indexFieldsByName {
		r.indexFieldsCache[idx] = fields
	}
	r.indexCandMu.Unlock()
	return nil
}

// normalizeTableKey приводит ссылку на таблицу к ключу кэша/запроса: нижний
// регистр, снятие схемного префикса (dbo.) и квотирования ([]/"") в любом
// сочетании — в т.ч. смешанном dbo.[tbl]. Порядок обязателен: снятие скобок
// ДО отрезания схемы оставило бы "[tbl" от dbo.[tbl].
func normalizeTableKey(tableName string) string {
	s := strings.ToLower(strings.TrimSpace(tableName))
	if idx := strings.LastIndex(s, "."); idx >= 0 {
		s = s[idx+1:]
	}
	return strings.Trim(s, "[]\"")
}

// isMemoryTable сообщает, объявлена ли таблица «таблицей в памяти» — есть ли
// запись признака с этим именем (сопоставление по имени, без product-scope:
// физическая таблица одна на БД, декларация действительна для любого продукта).
// Множество имён лениво загружается одним SELECT при первом обращении (правила
// выполняются параллельно); флаг загруженности ставится и при пустом результате,
// и при ошибке запроса — правило инертно до конца запуска без шторма запросов.
func (r *Runner) isMemoryTable(ctx context.Context, tableName string) bool {
	name := normalizeTableKey(tableName)
	if name == "" {
		return false
	}
	r.memoryTableMu.Lock()
	defer r.memoryTableMu.Unlock()
	if !r.memoryTablesLoaded {
		cache := make(map[string]struct{})
		if r.db != nil {
			rows, err := r.db.QueryContext(ctx, `SELECT DISTINCT LOWER(table_name) FROM memory_tables`)
			if err == nil {
				for rows.Next() {
					var tn sql.NullString
					if scanErr := rows.Scan(&tn); scanErr == nil && tn.Valid {
						if key := strings.TrimSpace(tn.String); key != "" {
							cache[key] = struct{}{}
						}
					}
				}
				rows.Close()
			}
		}
		r.memoryTableCache = cache
		r.memoryTablesLoaded = true
	}
	_, ok := r.memoryTableCache[name]
	return ok
}

// isViewTable сообщает, определено ли имя как представление (VIEW) — есть ли
// фрагмент `create [or replace] view <имя>` в SQL-скриптах индекса.
// Сопоставление по имени без product-scope: представления — объекты общего
// namespace БД (паттерн memory_tables). Множество имён лениво загружается
// одним SELECT при первом обращении (правила выполняются параллельно);
// флаг загруженности ставится и при пустом результате, и при ошибке
// запроса/итерации — включая ошибку в середине выборки: частичный кэш
// отбрасывается, правило инертно до конца запуска (fail-open: бан-правило
// при неполных данных молчит, а не даёт находки по случайному подмножеству).
// SQL возвращает сырые имена (без срезания схемы и lower): нормализация —
// normalizeTableKey в Go, единая точка (срезает всё до последней точки в
// любом регистре, снимает квотирование); NULL-строки regexp_matches
// (квитированные/скобочные идентификаторы) пропускаются. Флаг 'g' извлекает
// все определения фрагмента (защита от 2+ create view в одном фрагменте);
// комментарии внутри query_text не вырезаются — assumption: `create view`
// в line/block-комментарии перед реальным определением в корпусе не
// встречается (замер: 0 фрагментов).
func (r *Runner) isViewTable(ctx context.Context, tableName string) bool {
	name := normalizeTableKey(tableName)
	if name == "" {
		return false
	}
	r.viewNameMu.Lock()
	defer r.viewNameMu.Unlock()
	if !r.viewNamesLoaded {
		cache := make(map[string]struct{})
		if r.db != nil {
			rows, err := r.db.QueryContext(ctx, `
				SELECT DISTINCT (regexp_matches(query_text, '(?i)create\s+(?:or\s+replace\s+)?view\s+([A-Za-z_#][A-Za-z0-9_#.]*)', 'g'))[1]
				FROM query_fragments
				WHERE component_type = 'sql_script'
				  AND query_text ~* '(?i)create\s+(?:or\s+replace\s+)?view\s+'`)
			if err == nil {
				for rows.Next() {
					var raw sql.NullString
					if scanErr := rows.Scan(&raw); scanErr == nil && raw.Valid {
						if key := normalizeTableKey(raw.String); key != "" {
							cache[key] = struct{}{}
						}
					}
				}
				if rows.Err() != nil {
					// Частичная выборка не является множеством: сбрасываем
					// и остаёмся инертными до конца запуска.
					cache = make(map[string]struct{})
				}
				rows.Close()
			}
		}
		r.viewNameCache = cache
		r.viewNamesLoaded = true
	}
	_, ok := r.viewNameCache[name]
	return ok
}

func (r *Runner) lookupTableIndexCandidates(ctx context.Context, tableName string) ([]tableIndexCandidate, error) {
	normalizedTable := strings.ToLower(strings.TrimSpace(tableName))
	if normalizedTable == "" {
		return nil, nil
	}

	r.indexCandMu.Lock()
	if cands, ok := r.indexCandCache[normalizedTable]; ok {
		r.indexCandMu.Unlock()
		return cands, nil
	}
	r.indexCandMu.Unlock()

	// Cache miss: загружаем для этой таблицы
	if err := r.batchLoadIndexCandidates(ctx, []string{normalizedTable}); err != nil {
		return nil, err
	}
	r.indexCandMu.Lock()
	cands := r.indexCandCache[normalizedTable]
	r.indexCandMu.Unlock()
	return cands, nil
}

func (r *Runner) findAPITableNames(ctx context.Context, names []string) (map[string]struct{}, error) {
	result := make(map[string]struct{})
	normalized := make([]string, 0, len(names))
	seen := map[string]struct{}{}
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
	if len(normalized) == 0 {
		return result, nil
	}
	// Тестовый seam: без БД API-имена таблиц не резолвятся, как и в остальных
	// cache-lookup'ах (nil-safe). В проде db всегда задан.
	if r.db == nil {
		return result, nil
	}

	load := func(query string) error {
		rows, err := r.db.QueryContext(ctx, query, pq.Array(normalized))
		if err != nil {
			return err
		}
		defer rows.Close()
		for rows.Next() {
			var name string
			if err := rows.Scan(&name); err != nil {
				return err
			}
			result[strings.ToLower(strings.TrimSpace(name))] = struct{}{}
		}
		return rows.Err()
	}

	if err := load(`SELECT LOWER(table_name) FROM api_business_object_tables WHERE LOWER(table_name) = ANY($1)`); err != nil {
		return nil, err
	}
	if err := load(`SELECT LOWER(table_name) FROM api_contract_tables WHERE LOWER(table_name) = ANY($1)`); err != nil {
		return nil, err
	}
	return result, nil
}

// removeComments удаляет SQL комментарии (-- ... и /* ... */),
// заменяя их пробелами с сохранением переводов строк: в тексте,
// собранном в одну строку (Join через пробел), однострочный комментарий
// иначе съедает весь хвост оператора до конца текста
func removeComments(text string) string {
	// Многострочные комментарии /* ... */
	text = reLookupCommentBlock.ReplaceAllStringFunc(text, blankPreservingNewlines)

	// Однострочные комментарии -- ...
	text = reLookupCommentLine.ReplaceAllStringFunc(text, blankPreservingNewlines)

	return text
}

// blankPreservingNewlines заменяет все символы на пробелы, кроме \r и \n
func blankPreservingNewlines(s string) string {
	b := []byte(s)
	for i := range b {
		if b[i] != '\n' && b[i] != '\r' {
			b[i] = ' '
		}
	}
	return string(b)
}

func isWordChar(c byte) bool {
	return (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '_'
}

func keywordMatchAt(lower string, pos int, keyword string) bool {
	if pos < 0 || pos+len(keyword) > len(lower) {
		return false
	}
	if lower[pos:pos+len(keyword)] != keyword {
		return false
	}
	if pos > 0 && isWordChar(lower[pos-1]) {
		return false
	}
	after := pos + len(keyword)
	if after < len(lower) && isWordChar(lower[after]) {
		return false
	}
	return true
}

func toLowerASCIIPreservingLen(text string) string {
	b := []byte(text)
	for i := 0; i < len(b); i++ {
		if b[i] >= 'A' && b[i] <= 'Z' {
			b[i] += 'a' - 'A'
		}
	}
	return string(b)
}

// maskAtVarsPreservingLen заменяет байты @-переменных (@x, @@x) на NUL,
// сохраняя длину строки: маскированная копия пригодна для позиционного
// сканирования оригинала (индексы совпадают), а `@Close`/`@@FETCH_STATUS`
// не матчатся как ключевые слова (NUL — не word-символ).
func maskAtVarsPreservingLen(s string) string {
	if !strings.Contains(s, "@") {
		return s
	}
	b := []byte(s)
	for _, loc := range reParserAtVar.FindAllStringIndex(s, -1) {
		for i := loc[0]; i < loc[1]; i++ {
			b[i] = 0x00
		}
	}
	return string(b)
}

func safeSliceByBounds(text string, start, end int) (string, bool) {
	if start < 0 {
		start = 0
	}
	if start > len(text) {
		start = len(text)
	}
	if end < start {
		end = start
	}
	if end > len(text) {
		end = len(text)
	}
	if start >= end {
		return "", false
	}
	return text[start:end], true
}

// splitByCommasRespectingParens разбивает строку по запятым, но только те что вне скобок
// Запятые внутри функций (isnull(arg1, arg2)) не используются как разделители
func splitByCommasRespectingParens(sql string) []string {
	var parts []string
	var current strings.Builder
	depth := 0

	for _, ch := range sql {
		switch ch {
		case '(':
			depth++
		case ')':
			depth--
		case ',':
			if depth == 0 {
				// Запятая на нулевом уровне - разделитель
				parts = append(parts, current.String())
				current.Reset()
				continue
			}
		}
		current.WriteRune(ch)
	}

	// Добавляем последнюю часть
	if current.Len() > 0 {
		parts = append(parts, current.String())
	}

	return parts
}

// splitByOrRespectingParens разбивает строку по OR, но только те что вне скобок
// OR внутри скобок (al.DateLast = '19000101' or al.DateLast > @Date) не используются как разделители верхнего уровня
func splitByOrRespectingParens(sql string) []string {
	var parts []string
	var current strings.Builder
	depth := 0
	lower := strings.ToLower(sql)

	for i := 0; i < len(sql); i++ {
		ch := sql[i]
		switch ch {
		case '(':
			depth++
		case ')':
			depth--
		}

		// Проверяем OR на нулевом уровне
		if depth == 0 && i+2 < len(sql) {
			if lower[i] == ' ' && lower[i+1] == 'o' && lower[i+2] == 'r' {
				// Проверяем, что это полное слово OR (перед пробел, после пробел или конец)
				isOrWord := false
				if i+3 >= len(sql) || lower[i+3] == ' ' {
					isOrWord = true
				}
				if isOrWord {
					parts = append(parts, current.String())
					current.Reset()
					i += 2 // Пропускаем 'or'
					continue
				}
			}
		}
		current.WriteByte(ch)
	}

	// Добавляем последнюю часть
	if current.Len() > 0 {
		parts = append(parts, current.String())
	}

	return parts
}

// findMatchingParen возвращает индекс парной закрывающей скобки для скобки
// на позиции openIdx с учётом строковых литералов ('…' с ”-эскейпом).
// Возвращает -1, если парная скобка не найдена.
func findMatchingParen(text string, openIdx int) int {
	if openIdx < 0 || openIdx >= len(text) || text[openIdx] != '(' {
		return -1
	}
	depth := 0
	inString := false
	for i := openIdx; i < len(text); i++ {
		ch := text[i]
		if ch == '\'' {
			if inString && i+1 < len(text) && text[i+1] == '\'' {
				i++
				continue
			}
			inString = !inString
			continue
		}
		if inString {
			continue
		}
		switch ch {
		case '(':
			depth++
		case ')':
			depth--
			if depth == 0 {
				return i
			}
		}
	}
	return -1
}

func findTopLevelFromClauseBounds(text string) (int, int, bool) {
	lower := toLowerASCIIPreservingLen(text)
	// @-переменные маскируются с сохранением длины: `@Close` не матчится
	// как терминатор close при позиционном сканировании
	scan := maskAtVarsPreservingLen(lower)
	fromIdx := -1
	depth := 0
	inString := false

	for i := 0; i < len(lower); i++ {
		ch := lower[i]
		if ch == '\'' {
			if inString && i+1 < len(lower) && lower[i+1] == '\'' {
				i++
				continue
			}
			inString = !inString
			continue
		}
		if inString {
			continue
		}

		switch ch {
		case '(':
			depth++
		case ')':
			if depth > 0 {
				depth--
			}
		}

		if depth == 0 && keywordMatchAt(scan, i, "from") {
			fromIdx = i
			break
		}
	}

	if fromIdx < 0 {
		return 0, 0, false
	}

	// Ищем конец FROM clause: SQL-клаузы + зеркало словаря границ оператора
	// (open/fetch/close/deallocate, макро-литералы курсоров и прочие операторы
	// T-SQL не могут встретиться внутри FROM; см. fromClauseTerminators)
	endIdx := len(lower)
	for i := fromIdx + 4; i < len(lower); i++ {
		ch := lower[i]
		if ch == '\'' {
			if i+1 < len(lower) && lower[i+1] == '\'' {
				i++
				continue
			}
			inString = !inString
			continue
		}
		if inString {
			continue
		}

		switch ch {
		case '(':
			depth++
		case ')':
			if depth > 0 {
				depth--
			}
		}

		if depth == 0 {
			if keywordMatchAt(scan, i, "where") ||
				keywordMatchAt(scan, i, "group by") ||
				keywordMatchAt(scan, i, "order by") ||
				keywordMatchAt(scan, i, "having") ||
				keywordMatchAt(scan, i, "union") ||
				keywordMatchAt(scan, i, "except") ||
				keywordMatchAt(scan, i, "intersect") ||
				keywordMatchAt(scan, i, "open") ||
				keywordMatchAt(scan, i, "fetch") ||
				keywordMatchAt(scan, i, "close") ||
				keywordMatchAt(scan, i, "deallocate") ||
				keywordMatchAt(scan, i, "while") ||
				keywordMatchAt(scan, i, "begin") ||
				keywordMatchAt(scan, i, "declare") ||
				keywordMatchAt(scan, i, "exec") ||
				keywordMatchAt(scan, i, "execute") ||
				keywordMatchAt(scan, i, "if") ||
				keywordMatchAt(scan, i, "return") ||
				keywordMatchAt(scan, i, "go") ||
				keywordMatchAt(scan, i, "__declare_cursor__") ||
				keywordMatchAt(scan, i, "__fetch_next__") ||
				keywordMatchAt(scan, i, "__deallocate_cursor__") {
				endIdx = i
				break
			}
		}
	}

	return fromIdx, endIdx, true
}

// maxDerivedTableDepth — предельная глубина рекурсии по derived tables;
// при исчерпании уровень пропускается (лучше FN, чем ложный finding).
const maxDerivedTableDepth = 10

// sqlReservedTableNames — ключевые слова, которые не могут быть именем таблицы.
// Guard против артефактов парсинга вида object=select.
var sqlReservedTableNames = map[string]struct{}{
	"select": {}, "from": {}, "where": {}, "on": {}, "as": {}, "and": {}, "or": {},
	"group": {}, "order": {}, "having": {}, "join": {}, "union": {}, "inner": {},
	"left": {}, "right": {}, "full": {}, "cross": {}, "case": {}, "when": {},
	"then": {}, "else": {}, "end": {}, "with": {}, "set": {}, "values": {}, "into": {},
}

func parseTablesInFromClause(fromClause string) []tableFromClause {
	return parseTablesInFromClauseDepth(fromClause, 0, "")
}

// parseTablesInFromClauseDepth парсит FROM-часть; scopeLower — нижний регистр
// полного текста запроса (оператора или подзапроса), из которого берутся
// WHERE/ON-условия фильтрации таблиц этой области; depth — текущая глубина
// вложенности derived tables.
func parseTablesInFromClauseDepth(fromClause string, depth int, scopeLower string) []tableFromClause {
	result := make([]tableFromClause, 0)
	lower := strings.ToLower(fromClause)

	// Убираем слово FROM
	fromIdx := strings.Index(lower, "from")
	if fromIdx >= 0 {
		fromClause = fromClause[fromIdx+4:]
		lower = strings.ToLower(fromClause)
	}

	// Разбиваем по запятым (comma-join) и JOIN
	// Сначала заменяем JOIN-ы на разделители
	normalized := strings.ReplaceAll(lower, " inner join ", ",")
	normalized = strings.ReplaceAll(normalized, " left join ", ",")
	normalized = strings.ReplaceAll(normalized, " right join ", ",")
	normalized = strings.ReplaceAll(normalized, " full join ", ",")
	normalized = strings.ReplaceAll(normalized, " cross join ", ",")
	normalized = strings.ReplaceAll(normalized, " join ", ",")

	// Разбиваем по запятым с учетом вложенных скобок
	// Это предотвращает ложное разделение по запятым внутри isnull(arg1, arg2)
	parts := splitByCommasRespectingParens(normalized)

	locals := make([]tableFromClause, 0)
	for _, part := range parts {
		part = strings.TrimSpace(part)
		if part == "" {
			continue
		}

		// Derived table: (subquery) alias — внутренние таблицы подзапроса
		// разбираются рекурсивно со своей областью фильтрации
		if strings.HasPrefix(part, "(") {
			if closeIdx := findMatchingParen(part, 0); closeIdx > 0 && depth < maxDerivedTableDepth {
				inner := part[1:closeIdx]
				if strings.Contains(strings.ToLower(inner), "select") {
					result = append(result, extractTablesFromQueryLower(inner, depth+1)...)
					continue
				}
			}
			continue
		}

		table := parseTableWithAlias(part)
		if table.TableName != "" {
			locals = append(locals, table)
		}
	}

	for i := range locals {
		locals[i].ScopeText = scopeLower
		locals[i].ScopeLen = len(locals)
	}

	return append(locals, result...)
}

// extractTablesFromQueryLower извлекает таблицы из top-level FROM-части текста
// запроса (оператора или подзапроса); scopeLower-тег таблиц — сам текст запроса.
func extractTablesFromQueryLower(queryText string, depth int) []tableFromClause {
	qLower := strings.ToLower(queryText)

	fromStart, fromEnd, found := findTopLevelFromClauseBounds(qLower)
	if !found {
		return nil
	}

	fromClause, ok := safeSliceByBounds(qLower, fromStart, fromEnd)
	if !ok {
		return nil
	}
	// Проверяем, что fromClause действительно начинается с FROM
	if !strings.HasPrefix(strings.ToLower(fromClause), "from") {
		return nil
	}

	return parseTablesInFromClauseDepth(fromClause, depth, qLower)
}

func parseTableWithAlias(part string) tableFromClause {
	result := tableFromClause{}

	// Извлекаем подсказку индекса типа M_ROWLOCK_INDEX(XPK...)
	matches := reLookupIndexHintExtract.FindStringSubmatch(part)
	if len(matches) > 1 {
		result.Hint = matches[1]
	}
	if len(matches) > 2 {
		result.IndexName = strings.Trim(matches[2], "[]\"'")
	}

	// Убираем подсказки индексов типа M_ROWLOCK_INDEX(...)
	part = reLookupIndexHintRemove.ReplaceAllString(part, "")

	// Убираем подсказки NOLOCK
	part = reLookupNolock.ReplaceAllString(part, "")

	// Убираем подсказки WITH (...)
	part = reLookupWithHint.ReplaceAllString(part, "")

	part = strings.TrimSpace(part)
	if part == "" {
		return result
	}

	// Разбиваем на токены: table alias или table AS alias
	tokens := strings.Fields(part)
	if len(tokens) == 0 {
		return result
	}

	// Очищаем имя таблицы от скобок, которые могли попасть из-за неправильного разделения
	result.TableName = strings.Trim(tokens[0], "()")

	// Guard: @-переменная не является таблицей (артефакт парсинга fetch-списков
	// и строковых литералов лог-макросов); реальных `from @t` в корпусе нет
	if strings.HasPrefix(result.TableName, "@") {
		return tableFromClause{}
	}

	// Guard: SQL-ключевое слово не может быть именем таблицы (артефакт парсинга)
	if _, reserved := sqlReservedTableNames[result.TableName]; reserved {
		return tableFromClause{}
	}

	// Ищем алиас (после AS или просто следующий токен)
	for i := 1; i < len(tokens); i++ {
		token := strings.ToLower(tokens[i])
		if token == "as" && i+1 < len(tokens) {
			result.Alias = tokens[i+1]
			break
		}
		if token != "" && !strings.HasPrefix(token, "(") {
			// Проверяем, что это не подсказка индекса
			if !strings.Contains(token, "(") {
				result.Alias = tokens[i]
				break
			}
		}
	}

	return result
}

func extractTablesFromFromClause(fullText string) []tableFromClause {
	result := make([]tableFromClause, 0)

	// Удаляем комментарии перед парсингом
	fullText = removeComments(fullText)
	lower := toLowerASCIIPreservingLen(fullText)
	// @-переменные маскируются с сохранением длины (позиции совпадают с fullText)
	scan := maskAtVarsPreservingLen(lower)

	// Для UPDATE ... FROM синтаксиса: ищем FROM после SET,
	// пропуская FROM внутри скобок (подзапросы в SET)
	if strings.HasPrefix(lower, "update") {
		setIdx := strings.Index(lower, " set ")
		if setIdx > 0 {
			fromIdx := -1
			depth := 0
			for i := setIdx; i < len(lower)-5; i++ {
				switch lower[i] {
				case '(':
					depth++
				case ')':
					if depth > 0 {
						depth--
					}
				}
				if depth == 0 && scan[i] == ' ' && scan[i+1:i+5] == "from" && (i+5 >= len(scan) || scan[i+5] == ' ') {
					fromIdx = i
					break
				}
			}
			if fromIdx >= 0 {
				fromStart := fromIdx
				// Ищем конец FROM clause: SQL-клаузы + зеркало словаря границ
				// оператора (см. fromClauseTerminators)
				fromEnd := len(lower)
				for i := fromStart + 5; i < len(lower); i++ {
					if keywordMatchAt(scan, i, "where") ||
						keywordMatchAt(scan, i, "group by") ||
						keywordMatchAt(scan, i, "order by") ||
						keywordMatchAt(scan, i, "having") ||
						keywordMatchAt(scan, i, "union") ||
						keywordMatchAt(scan, i, "except") ||
						keywordMatchAt(scan, i, "intersect") ||
						keywordMatchAt(scan, i, "open") ||
						keywordMatchAt(scan, i, "fetch") ||
						keywordMatchAt(scan, i, "close") ||
						keywordMatchAt(scan, i, "deallocate") ||
						keywordMatchAt(scan, i, "while") ||
						keywordMatchAt(scan, i, "begin") ||
						keywordMatchAt(scan, i, "declare") ||
						keywordMatchAt(scan, i, "exec") ||
						keywordMatchAt(scan, i, "execute") ||
						keywordMatchAt(scan, i, "if") ||
						keywordMatchAt(scan, i, "return") ||
						keywordMatchAt(scan, i, "go") ||
						keywordMatchAt(scan, i, "__declare_cursor__") ||
						keywordMatchAt(scan, i, "__fetch_next__") ||
						keywordMatchAt(scan, i, "__deallocate_cursor__") {
						fromEnd = i
						break
					}
				}
				fromClause, ok := safeSliceByBounds(fullText, fromStart, fromEnd)
				if !ok {
					return result
				}
				return parseTablesInFromClauseDepth(fromClause, 0, strings.ToLower(fullText))
			}
		}
	}

	// Для обычных SELECT/DELETE/INSERT: ищем FROM на верхнем уровне
	if _, _, found := findTopLevelFromClauseBounds(fullText); !found {
		return result
	}

	return extractTablesFromQueryLower(fullText, 0)
}

func extractColumnRefsFromWhere(lower string) whereAnalysisResult {
	result := whereAnalysisResult{
		Aliases:                  []string{},
		HasUnqualifiedConditions: false,
	}

	// Находим WHERE clause верхнего уровня (вне скобок и строковых литералов),
	// чтобы WHERE derived tables не подменял фильтрацию внешних таблиц
	whereIdx := -1
	depth := 0
	inString := false
	for i := 0; i < len(lower); i++ {
		ch := lower[i]
		if ch == '\'' {
			if inString && i+1 < len(lower) && lower[i+1] == '\'' {
				i++
				continue
			}
			inString = !inString
			continue
		}
		if inString {
			continue
		}
		switch ch {
		case '(':
			depth++
		case ')':
			if depth > 0 {
				depth--
			}
		}
		if depth == 0 && keywordMatchAt(lower, i, "where") {
			whereIdx = i
			break
		}
	}
	if whereIdx == -1 {
		return result
	}

	wherePart := lower[whereIdx+5:]

	// Обрезаем до следующего ключевого слова верхнего уровня
	endIdx := len(wherePart)
	depth = 0
	inString = false
	for i := 0; i < len(wherePart); i++ {
		ch := wherePart[i]
		if ch == '\'' {
			if inString && i+1 < len(wherePart) && wherePart[i+1] == '\'' {
				i++
				continue
			}
			inString = !inString
			continue
		}
		if inString {
			continue
		}
		switch ch {
		case '(':
			depth++
		case ')':
			if depth > 0 {
				depth--
			}
		}
		if depth == 0 &&
			(keywordMatchAt(wherePart, i, "order by") ||
				keywordMatchAt(wherePart, i, "group by") ||
				keywordMatchAt(wherePart, i, "having") ||
				keywordMatchAt(wherePart, i, "union") ||
				keywordMatchAt(wherePart, i, "except") ||
				keywordMatchAt(wherePart, i, "intersect")) {
			endIdx = i
			break
		}
	}
	wherePart = wherePart[:endIdx]

	// Извлекаем alias.column ссылки
	matches := reLookupQualifiedRef.FindAllStringSubmatch(wherePart, -1)
	for _, m := range matches {
		if len(m) >= 2 {
			result.Aliases = append(result.Aliases, strings.ToLower(m[1]))
		}
	}

	// Проверяем наличие неквалифицированных условий (column = value без alias)
	// Удаляем все квалифицированные ссылки и проверяем оставшиеся условия
	cleaned := reLookupQualifiedRef.ReplaceAllString(wherePart, "")
	if reLookupCondition.MatchString(cleaned) {
		result.HasUnqualifiedConditions = true
	}

	return result
}

func extractColumnRefsFromOn(lower string) []string {
	result := make([]string, 0)

	// Находим все ON условия верхнего уровня (вне скобок и строковых литералов),
	// чтобы ON derived tables не подменял соединения внешних таблиц.
	// Каждое ON-условие длится до следующего ключевого слова верхнего уровня.
	depth := 0
	inString := false
	current := strings.Builder{}
	inOn := false
	flush := func() {
		if inOn && current.Len() > 0 {
			matches := reLookupQualifiedRef.FindAllStringSubmatch(current.String(), -1)
			for _, m := range matches {
				if len(m) >= 2 {
					result = append(result, strings.ToLower(m[1]))
				}
			}
		}
		current.Reset()
		inOn = false
	}
	for i := 0; i < len(lower); i++ {
		ch := lower[i]
		if ch == '\'' {
			if inString && i+1 < len(lower) && lower[i+1] == '\'' {
				i++
				continue
			}
			inString = !inString
			continue
		}
		if inString {
			continue
		}
		switch ch {
		case '(':
			depth++
		case ')':
			if depth > 0 {
				depth--
			}
		}
		if depth == 0 {
			if keywordMatchAt(lower, i, "on") {
				flush()
				inOn = true
				i++
				continue
			}
			if keywordMatchAt(lower, i, "join") ||
				keywordMatchAt(lower, i, "where") ||
				keywordMatchAt(lower, i, "order by") ||
				keywordMatchAt(lower, i, "group by") ||
				keywordMatchAt(lower, i, "union") ||
				keywordMatchAt(lower, i, "having") {
				flush()
				continue
			}
		}
		// Содержимое скобок пишем тоже: ссылки вида isnull(a.x, b.y) внутри ON
		if inOn {
			current.WriteByte(lower[i])
		}
	}
	flush()

	return result
}

func extractColumnRefsFromExpression(expression string) []columnRef {
	matches := reTableColumnRef.FindAllStringSubmatch(expression, -1)
	result := make([]columnRef, 0, len(matches))
	seen := make(map[string]struct{})
	for _, m := range matches {
		if len(m) < 3 {
			continue
		}
		table := strings.TrimSpace(m[1])
		column := strings.TrimSpace(m[2])
		key := strings.ToLower(table + "." + column)
		if table == "" || column == "" {
			continue
		}
		if _, exists := seen[key]; exists {
			continue
		}
		seen[key] = struct{}{}
		result = append(result, columnRef{Table: table, Column: column})
	}
	return result
}

func findKeywordPosition(text, keyword string) int {
	lower := strings.ToLower(text)
	keyword = strings.ToLower(keyword)
	for i := 0; i <= len(lower)-len(keyword); i++ {
		if lower[i:i+len(keyword)] == keyword {
			// Проверяем границы слова
			if i > 0 && isWordChar(lower[i-1]) {
				continue
			}
			if i+len(keyword) < len(lower) && isWordChar(lower[i+len(keyword)]) {
				continue
			}
			return i
		}
	}
	return -1
}

func extractFirstTableFromFromClause(text string) string {
	trimmed := strings.TrimSpace(text)
	if trimmed == "" {
		return ""
	}

	lower := strings.ToLower(trimmed)

	// Пропускаем открывающую скобку подзапроса
	if strings.HasPrefix(trimmed, "(") {
		return ""
	}

	// Ищем конец имени таблицы (пробел, запятая, JOIN, WHERE, etc.)
	endMarkers := []string{" ", "\t", ",", "\n", "\r", "inner", "left", "right", "full", "cross", "join", "where", "group", "having", "order", "union", "except", "intersect", ";"}
	endIdx := len(trimmed)
	for _, marker := range endMarkers {
		if idx := strings.Index(lower, marker); idx >= 0 && idx < endIdx {
			endIdx = idx
		}
	}

	if endIdx > 0 {
		table := strings.TrimSpace(trimmed[:endIdx])
		// Убираем возможные хинты вида "table M_INDEX(...)" или "table WITH (...)"
		if spaceIdx := strings.Index(table, " "); spaceIdx > 0 {
			table = table[:spaceIdx]
		}
		return table
	}

	return trimmed
}

func extractTableNameFromStatement(fullText, stmtType string) string {
	switch stmtType {
	case "select":
		return extractTableAfterFrom(fullText)
	case "delete":
		return extractTableAfterDelete(fullText)
	case "update":
		return extractTableAfterUpdate(fullText)
	case "merge":
		return extractTableAfterMerge(fullText)
	}

	return ""
}

func extractTableAfterFrom(fullText string) string {
	lower := strings.ToLower(fullText)
	idx := strings.Index(lower, " from ")
	if idx == -1 {
		return ""
	}
	return extractNextIdentifier(fullText, idx+6)
}

func extractTableAfterDelete(fullText string) string {
	lower := strings.ToLower(fullText)
	idx := strings.Index(lower, "delete")
	if idx == -1 {
		return ""
	}
	pos := idx + 6

	for pos < len(fullText) && (fullText[pos] == ' ' || fullText[pos] == '\t') {
		pos++
	}

	if pos+4 <= len(lower) && lower[pos:pos+4] == "from" {
		pos += 4
		for pos < len(fullText) && (fullText[pos] == ' ' || fullText[pos] == '\t') {
			pos++
		}
	}

	return extractNextIdentifier(fullText, pos)
}

func extractTableAfterUpdate(fullText string) string {
	lower := strings.ToLower(fullText)
	idx := strings.Index(lower, "update")
	if idx == -1 {
		return ""
	}
	pos := idx + 6

	for pos < len(fullText) && (fullText[pos] == ' ' || fullText[pos] == '\t') {
		pos++
	}

	return extractNextIdentifier(fullText, pos)
}

func extractTableAfterMerge(fullText string) string {
	lower := strings.ToLower(fullText)
	idx := strings.Index(lower, "merge")
	if idx == -1 {
		return ""
	}
	pos := idx + 5

	for pos < len(fullText) && (fullText[pos] == ' ' || fullText[pos] == '\t') {
		pos++
	}

	if pos+4 <= len(lower) && lower[pos:pos+4] == "into" {
		pos += 4
		for pos < len(fullText) && (fullText[pos] == ' ' || fullText[pos] == '\t') {
			pos++
		}
	}

	return extractNextIdentifier(fullText, pos)
}

func extractNextIdentifier(fullText string, startPos int) string {
	if startPos >= len(fullText) {
		return ""
	}

	for startPos < len(fullText) && (fullText[startPos] == ' ' || fullText[startPos] == '\t' || fullText[startPos] == '\n' || fullText[startPos] == '\r') {
		startPos++
	}

	if startPos >= len(fullText) {
		return ""
	}

	endPos := startPos
	for endPos < len(fullText) {
		ch := fullText[endPos]
		if ch == ' ' || ch == '\t' || ch == '\n' || ch == '\r' || ch == '(' || ch == ')' || ch == ';' || ch == ',' {
			break
		}
		endPos++
	}

	if startPos < endPos {
		return strings.TrimSpace(fullText[startPos:endPos])
	}

	return ""
}

func extractDeleteTargetTable(fullText string) string {
	lower := strings.ToLower(fullText)

	// DELETE FROM table ...
	if strings.HasPrefix(lower, "delete from") {
		lower = strings.TrimPrefix(lower, "delete from")
		lower = strings.TrimLeft(lower, " \t")
		endIdx := strings.Index(lower, " ")
		if endIdx < 0 {
			endIdx = len(lower)
		}
		if endIdx > 0 {
			startPos := len("delete from")
			return strings.TrimSpace(fullText[startPos : startPos+endIdx])
		}
		return ""
	}

	// DELETE table FROM table, ...
	if strings.HasPrefix(lower, "delete ") {
		lower = strings.TrimPrefix(lower, "delete ")
		lower = strings.TrimLeft(lower, " \t")
		endIdx := strings.Index(lower, " ")
		fromIdx := strings.Index(lower, "from")
		if fromIdx >= 0 && (endIdx == -1 || fromIdx < endIdx) {
			endIdx = fromIdx
		}
		if endIdx > 0 {
			startPos := len("delete ")
			return strings.TrimSpace(fullText[startPos : startPos+endIdx])
		}
	}

	return ""
}

func extractUpdateTargetTable(fullText string) string {
	fullText = strings.TrimSpace(fullText)
	lower := strings.ToLower(fullText)
	if !strings.HasPrefix(lower, "update") {
		return ""
	}

	remainder := strings.TrimSpace(fullText[len("update"):])
	if remainder == "" {
		return ""
	}

	parts := strings.Fields(remainder)
	if len(parts) == 0 {
		return ""
	}

	if strings.EqualFold(parts[0], "top") {
		if len(parts) < 2 {
			return ""
		}
		i := 1
		if strings.HasPrefix(parts[i], "(") {
			for i < len(parts) && !strings.Contains(parts[i], ")") {
				i++
			}
			if i+1 < len(parts) {
				return strings.TrimSpace(parts[i+1])
			}
			return ""
		}
		if len(parts) >= 3 {
			return strings.TrimSpace(parts[2])
		}
		return ""
	}

	return strings.TrimSpace(parts[0])
}

func parseInsertTableName(line string) string {
	lower := strings.ToLower(line)

	// Находим INSERT
	insertIdx := strings.Index(lower, "insert")
	if insertIdx == -1 {
		return ""
	}

	// Пропускаем INSERT
	pos := insertIdx + 6

	// Пропускаем пробелы
	for pos < len(line) && (line[pos] == ' ' || line[pos] == '\t') {
		pos++
	}

	// Пропускаем INTO если есть
	if pos+4 <= len(lower) && lower[pos:pos+4] == "into" {
		pos += 4
		// Пропускаем пробелы
		for pos < len(line) && (line[pos] == ' ' || line[pos] == '\t') {
			pos++
		}
	}

	// Извлекаем имя таблицы
	if pos >= len(line) {
		return ""
	}

	start := pos
	for pos < len(line) && (line[pos] != ' ' && line[pos] != '\t' && line[pos] != '(' && line[pos] != ';') {
		pos++
	}

	if start < pos {
		return strings.TrimSpace(line[start:pos])
	}

	return ""
}

func findStatementStart(lower string) (string, int) {
	types := []string{"select", "delete", "update", "merge"}
	for _, stmtType := range types {
		idx := findKeywordPosition(lower, stmtType)
		if idx >= 0 {
			return stmtType, idx
		}
	}
	return "", -1
}

func findStatementStartForTableHintExists(lower string) (string, int) {
	types := []string{"select", "delete", "update", "merge", "insert"}
	bestIdx := -1
	bestType := ""
	for _, stmtType := range types {
		idx := findKeywordPosition(lower, stmtType)
		if idx >= 0 && (bestIdx == -1 || idx < bestIdx) {
			bestIdx = idx
			bestType = stmtType
		}
	}

	return bestType, bestIdx
}

func findStatementStartHint(lower string) (string, int) {
	keywords := []string{"select", "update", "delete", "insert"}
	for _, kw := range keywords {
		if idx := findKeywordPosition(lower, kw); idx >= 0 {
			return kw, idx
		}
	}
	return "", -1
}

// lookupProcedureParams разрешает сигнатуру процедуры в value-режиме
// (design D3): не-генерируемый источник → разрешённая область (unnest-пары)
// → свой продукт → default-ветка → самый свежий. Пустая карта областей —
// прежнее поведение (not_generated → id DESC).
func (r *Runner) lookupProcedureParams(ctx context.Context, procName string) ([]model.SQLParam, error) {
	var paramsJSON []byte
	err := r.db.QueryRowContext(ctx, `
		SELECT p.parameters
		FROM sql_procedures p
		JOIN files f ON f.id = p.file_id
		LEFT JOIN ds_products_branch br ON br.id = f.ds_product_branch_id
		WHERE LOWER(p.proc_name) = LOWER($1)
		ORDER BY (NOT f.is_generated) DESC,
		         EXISTS (
		             SELECT 1 FROM unnest($2::bigint[], $3::bigint[]) AS pb(pid, bid)
		             WHERE pb.pid = f.ds_product_id
		               AND (pb.bid = 0 OR pb.bid = f.ds_product_branch_id)
		         ) DESC,
		         (COALESCE(f.ds_product_id = $4, FALSE)) DESC,
		         (COALESCE(br.is_default, FALSE)) DESC,
		         p.id DESC
		LIMIT 1
	`, strings.TrimSpace(procName),
		pq.Array(r.scope.Pairs().Products), pq.Array(r.scope.Pairs().Branches),
		r.scope.ProductID).Scan(&paramsJSON)
	if err != nil && err != sql.ErrNoRows {
		return nil, err
	}
	if err == nil && len(paramsJSON) > 0 {
		var params []model.SQLParam
		if err := json.Unmarshal(paramsJSON, &params); err != nil {
			return nil, err
		}
		if len(params) > 0 {
			return params, nil
		}
	}
	// fallback: API-контракты, где параметры живут в api_contract_params
	return r.lookupAPIContractParams(ctx, procName)
}

// lookupAPIContractParams разрешает параметры API-контракта в value-режиме:
// разрешённая область (api_contracts.file_id → files) → свой продукт →
// default-ветка → самый свежий.
func (r *Runner) lookupAPIContractParams(ctx context.Context, procName string) ([]model.SQLParam, error) {
	var contractID int64
	err := r.db.QueryRowContext(ctx, `
		SELECT c.id
		FROM api_contracts c
		JOIN files f ON f.id = c.file_id
		LEFT JOIN ds_products_branch br ON br.id = f.ds_product_branch_id
		WHERE LOWER(c.contract_name) = LOWER($1)
		ORDER BY EXISTS (
		           SELECT 1 FROM unnest($2::bigint[], $3::bigint[]) AS pb(pid, bid)
		           WHERE pb.pid = f.ds_product_id
		             AND (pb.bid = 0 OR pb.bid = f.ds_product_branch_id)
		       ) DESC,
		       (COALESCE(f.ds_product_id = $4, FALSE)) DESC,
		       (COALESCE(br.is_default, FALSE)) DESC,
		       c.id DESC
		LIMIT 1
	`, strings.TrimSpace(procName),
		pq.Array(r.scope.Pairs().Products), pq.Array(r.scope.Pairs().Branches),
		r.scope.ProductID).Scan(&contractID)
	if err == sql.ErrNoRows {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}

	rows, err := r.db.QueryContext(ctx, `
		SELECT param_name, COALESCE(type_name,''), direction
		FROM api_contract_params
		WHERE contract_id = $1
		ORDER BY param_order, id
	`, contractID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var params []model.SQLParam
	for rows.Next() {
		var paramName, typeName, direction string
		if err := rows.Scan(&paramName, &typeName, &direction); err != nil {
			return nil, err
		}
		paramName = strings.TrimPrefix(strings.TrimSpace(paramName), "@")
		dir := "in"
		switch strings.ToLower(direction) {
		case "output":
			dir = "out"
		case "input", "context":
			dir = "in"
		}
		params = append(params, model.SQLParam{
			Name:      paramName,
			Type:      typeName,
			Direction: dir,
		})
	}
	return params, rows.Err()
}

// filterKnownNames фильтрует список имён, удаляя известные Diasoft макросы (M_*)
// и константы из H-файлов (h_files_defines).
func (r *Runner) filterKnownNames(ctx context.Context, names []string) []string {
	_ = ctx
	if len(names) == 0 {
		return names
	}
	result := make([]string, 0, len(names))
	for _, name := range names {
		lower := strings.ToLower(name)
		if sqlMacrosMap[lower] {
			continue
		}
		// Проверяем в h_files_defines только если есть подключение к БД
		if r.db != nil {
			exists, err := r.db.FindHDefineExistsByName(context.Background(), name)
			if err == nil && exists {
				continue
			}
		}
		result = append(result, name)
	}
	return result
}

// lookupMacroSignature разрешает сигнатуру макроса в value-режиме (design D3):
// существование #define глобально (исключение), но ЗНАЧЕНИЕ сигнатуры — с
// приоритетом области: разрешённая область (h_files_defines.file_id → files)
// → свой продукт → default-ветка → самый свежий.
func (r *Runner) lookupMacroSignature(ctx context.Context, macroName string) (string, error) {
	normalized := strings.ToLower(strings.TrimSpace(macroName))
	if normalized == "" {
		return "", nil
	}
	var signature string
	err := r.db.QueryRowContext(ctx, `
		SELECT d.define_value
		FROM h_files_defines d
		JOIN files f ON f.id = d.file_id
		LEFT JOIN ds_products_branch br ON br.id = f.ds_product_branch_id
		WHERE LOWER(d.define_name) = $1
		  AND d.define_type = 'macro'
		ORDER BY EXISTS (
		           SELECT 1 FROM unnest($2::bigint[], $3::bigint[]) AS pb(pid, bid)
		           WHERE pb.pid = f.ds_product_id
		             AND (pb.bid = 0 OR pb.bid = f.ds_product_branch_id)
		       ) DESC,
		       (COALESCE(f.ds_product_id = $4, FALSE)) DESC,
		       (COALESCE(br.is_default, FALSE)) DESC,
		       d.id DESC
		LIMIT 1
	`, normalized,
		pq.Array(r.scope.Pairs().Products), pq.Array(r.scope.Pairs().Branches),
		r.scope.ProductID).Scan(&signature)
	if err == sql.ErrNoRows {
		return "", nil
	}
	return signature, err
}

func (r *Runner) cachedLookupMacroType(ctx context.Context, macroName string) string {
	key := strings.ToLower(strings.TrimSpace(macroName))
	r.macroTypeMu.Lock()
	if v, ok := r.macroTypeCache[key]; ok {
		r.macroTypeMu.Unlock()
		return v
	}
	r.macroTypeMu.Unlock()

	sig, err := r.lookupMacroSignature(ctx, macroName)
	if err != nil || sig == "" {
		r.macroTypeMu.Lock()
		r.macroTypeCache[key] = ""
		r.macroTypeMu.Unlock()
		return ""
	}

	result := inferTypeFromMacroSignature(sig)
	r.macroTypeMu.Lock()
	r.macroTypeCache[key] = result
	r.macroTypeMu.Unlock()
	return result
}
