package store

import (
	"context"
	"fmt"
	"sort"
	"strings"

	"github.com/lib/pq"
)

// SpecSourceRef — источник spec-сущности в терминах relations
// (source_type, source_id): capability | requirement | scenario | usecase.
// Единица пересчёта инкрементальной пост-обработки spec_code_mentions
// (change spec-mentions-incremental-resolve, design D1).
type SpecSourceRef struct {
	Type string
	ID   int64
}

// Key — канонический ключ источника для множеств и дедупликации.
func (s SpecSourceRef) Key() string {
	return s.Type + "|" + fmt.Sprint(s.ID)
}

// SpecSourceSet — множество источников с устойчивым порядком перечисления.
type SpecSourceSet struct {
	byType map[string]map[int64]struct{}
	size   int
}

// NewSpecSourceSet возвращает пустое множество источников.
func NewSpecSourceSet() *SpecSourceSet {
	return &SpecSourceSet{byType: make(map[string]map[int64]struct{})}
}

// Add добавляет источник; возвращает true, если он был новым.
func (set *SpecSourceSet) Add(ref SpecSourceRef) bool {
	if set.byType == nil {
		set.byType = make(map[string]map[int64]struct{})
	}
	ids := set.byType[ref.Type]
	if ids == nil {
		ids = make(map[int64]struct{})
		set.byType[ref.Type] = ids
	}
	if _, exists := ids[ref.ID]; exists {
		return false
	}
	ids[ref.ID] = struct{}{}
	set.size++
	return true
}

// AddAll добавляет источники, возвращая число новых.
func (set *SpecSourceSet) AddAll(refs []SpecSourceRef) int {
	n := 0
	for _, ref := range refs {
		if set.Add(ref) {
			n++
		}
	}
	return n
}

// Has проверяет принадлежность источника множеству.
func (set *SpecSourceSet) Has(ref SpecSourceRef) bool {
	ids := set.byType[ref.Type]
	if ids == nil {
		return false
	}
	_, ok := ids[ref.ID]
	return ok
}

// Len — число источников.
func (set *SpecSourceSet) Len() int { return set.size }

// Types — типы источников с хотя бы одним id (отсортированы).
func (set *SpecSourceSet) Types() []string {
	types := make([]string, 0, len(set.byType))
	for t := range set.byType {
		types = append(types, t)
	}
	sort.Strings(types)
	return types
}

// IDs — отсортированные id источников заданного типа.
func (set *SpecSourceSet) IDs(sourceType string) []int64 {
	ids := set.byType[sourceType]
	out := make([]int64, 0, len(ids))
	for id := range ids {
		out = append(out, id)
	}
	sort.Slice(out, func(i, j int) bool { return out[i] < out[j] })
	return out
}

// Refs — все источники (по типам в порядке Types, id по возрастанию).
func (set *SpecSourceSet) Refs() []SpecSourceRef {
	out := make([]SpecSourceRef, 0, set.size)
	for _, t := range set.Types() {
		for _, id := range set.IDs(t) {
			out = append(out, SpecSourceRef{Type: t, ID: id})
		}
	}
	return out
}

const specSourcesChunkSize = 1000

// SpecSourceIDsByFileIDs возвращает источники-сущности спек, принадлежащие
// файлам: capability, requirement, scenario, usecase — каждая таблица по
// собственному file_id (чанками по 1000, индексы *_file_id). Файл, чей
// spec.md переиндексирован без упоминаний, обязан дать источники — иначе
// рёбра его capability (стабильный id) останутся в relations.
func (db *DB) SpecSourceIDsByFileIDs(ctx context.Context, fileIDs []int64) ([]SpecSourceRef, error) {
	set := NewSpecSourceSet()
	if len(fileIDs) == 0 {
		return nil, nil
	}
	bindings := []struct{ sourceType, table string }{
		{"spec_capability", "spec_capabilities"},
		{"spec_requirement", "spec_requirements"},
		{"spec_scenario", "spec_scenarios"},
		{"spec_usecase", "spec_usecases"},
	}
	for i := 0; i < len(fileIDs); i += specSourcesChunkSize {
		end := i + specSourcesChunkSize
		if end > len(fileIDs) {
			end = len(fileIDs)
		}
		chunk := pq.Array(fileIDs[i:end])
		for _, b := range bindings {
			rows, err := db.QueryContext(ctx, `SELECT id FROM `+b.table+` WHERE file_id = ANY($1)`, chunk)
			if err != nil {
				return nil, fmt.Errorf("spec sources by file ids (%s): %w", b.table, err)
			}
			for rows.Next() {
				var id int64
				if err := rows.Scan(&id); err != nil {
					rows.Close()
					return nil, fmt.Errorf("spec sources by file ids (%s): %w", b.table, err)
				}
				set.Add(SpecSourceRef{Type: b.sourceType, ID: id})
			}
			if err := rows.Err(); err != nil {
				rows.Close()
				return nil, fmt.Errorf("spec sources by file ids (%s): %w", b.table, err)
			}
			rows.Close()
		}
	}
	return set.Refs(), nil
}

// specEntitiesExistPredicate — условие «файл имеет строки в таблицах
// сущностей спек» (capability / requirement / scenario / usecase): файл
// считается spec-файлом для нужд инкрементальной пост-обработки упоминаний.
const specEntitiesExistPredicate = `
	       EXISTS (SELECT 1 FROM spec_capabilities s WHERE s.file_id = f.id)
	    OR EXISTS (SELECT 1 FROM spec_requirements s WHERE s.file_id = f.id)
	    OR EXISTS (SELECT 1 FROM spec_scenarios s WHERE s.file_id = f.id)
	    OR EXISTS (SELECT 1 FROM spec_usecases s WHERE s.file_id = f.id)`

// SpecFileIDsByScanRunsSQL — SQL SpecFileIDsByScanRuns (экспортирован для
// план-теста: драйв по idx_files_scan_run_id, EXISTS по *_file_id).
const SpecFileIDsByScanRunsSQL = `
	SELECT f.id
	FROM files f
	WHERE f.scan_run_id = ANY($1)
	  AND (` + specEntitiesExistPredicate + `
	  )
`

// SpecFileIDsByScanRuns возвращает id spec-файлов (файлов, имеющих строки в
// таблицах сущностей спек) с заданными scan_run_id — файлы прогона S₁
// инкрементальной пост-обработки. Драйв — files по idx_files_scan_run_id,
// проверка принадлежности — EXISTS по индексам *_file_id.
func (db *DB) SpecFileIDsByScanRuns(ctx context.Context, runIDs []int64) ([]int64, error) {
	if len(runIDs) == 0 {
		return nil, nil
	}
	rows, err := db.QueryContext(ctx, SpecFileIDsByScanRunsSQL, pq.Array(runIDs))
	if err != nil {
		return nil, fmt.Errorf("spec file ids by scan runs: %w", err)
	}
	defer rows.Close()
	var ids []int64
	for rows.Next() {
		var id int64
		if err := rows.Scan(&id); err != nil {
			return nil, fmt.Errorf("spec file ids by scan runs: %w", err)
		}
		ids = append(ids, id)
	}
	return ids, rows.Err()
}

// SpecFileIDsAmong возвращает id spec-файлов среди заданных (файлы, имеющие
// строки в таблицах сущностей спек) — разделение реатрибутированных файлов
// discovery на spec-файлы (источники → S₁) и кода-файлы (имена → N).
// Чанками по 1000, EXISTS по индексам *_file_id.
func (db *DB) SpecFileIDsAmong(ctx context.Context, fileIDs []int64) ([]int64, error) {
	if len(fileIDs) == 0 {
		return nil, nil
	}
	var out []int64
	for i := 0; i < len(fileIDs); i += specSourcesChunkSize {
		end := i + specSourcesChunkSize
		if end > len(fileIDs) {
			end = len(fileIDs)
		}
		rows, err := db.QueryContext(ctx, `SELECT f.id FROM files f WHERE f.id = ANY($1) AND (`+specEntitiesExistPredicate+`)`, pq.Array(fileIDs[i:end]))
		if err != nil {
			return nil, fmt.Errorf("spec file ids among: %w", err)
		}
		for rows.Next() {
			var id int64
			if err := rows.Scan(&id); err != nil {
				rows.Close()
				return nil, fmt.Errorf("spec file ids among: %w", err)
			}
			out = append(out, id)
		}
		if err := rows.Err(); err != nil {
			rows.Close()
			return nil, fmt.Errorf("spec file ids among: %w", err)
		}
		rows.Close()
	}
	return out, nil
}

// FileIDsByScanRun возвращает id всех файлов прогона (files.scan_run_id,
// idx_files_scan_run_id): файлы S₁ — spec-файлы через SpecFileIDsByScanRuns,
// остальные — кода-файлы (их сущности — затронутые имена и кандидаты
// precise-слоя).
func (db *DB) FileIDsByScanRun(ctx context.Context, runID int64) ([]int64, error) {
	rows, err := db.QueryContext(ctx, `SELECT id FROM files WHERE scan_run_id = $1 ORDER BY id`, runID)
	if err != nil {
		return nil, fmt.Errorf("file ids by scan run: %w", err)
	}
	defer rows.Close()
	var ids []int64
	for rows.Next() {
		var id int64
		if err := rows.Scan(&id); err != nil {
			return nil, fmt.Errorf("file ids by scan run: %w", err)
		}
		ids = append(ids, id)
	}
	return ids, rows.Err()
}

// CountSpecSources возвращает общее число источников spec-сущностей
// (capability + requirement + scenario + usecase) — знаменатель заметки
// под-стадии «affected sources=N/M».
func (db *DB) CountSpecSources(ctx context.Context) (int64, error) {
	var total int64
	for _, table := range []string{"spec_capabilities", "spec_requirements", "spec_scenarios", "spec_usecases"} {
		var n int64
		if err := db.QueryRowContext(ctx, `SELECT count(*) FROM `+table).Scan(&n); err != nil {
			return 0, fmt.Errorf("count spec sources (%s): %w", table, err)
		}
		total += n
	}
	return total, nil
}

// SpecMentionSourcesByNames возвращает источники упоминаний заданных видов
// с именами из списка (simple-правило S₃: все источники с затронутым именем;
// idx_spec_code_mentions_name_lower). Имена — нижний регистр, чанками по
// 5000.
func (db *DB) SpecMentionSourcesByNames(ctx context.Context, names []string, kinds []string) ([]SpecSourceRef, error) {
	if len(names) == 0 || len(kinds) == 0 {
		return nil, nil
	}
	normalized := normalizeLookupNames(names)
	set := NewSpecSourceSet()
	const chunkSize = 5000
	for i := 0; i < len(normalized); i += chunkSize {
		end := i + chunkSize
		if end > len(normalized) {
			end = len(normalized)
		}
		rows, err := db.QueryContext(ctx, `
			SELECT DISTINCT source_type, source_id FROM spec_code_mentions
			WHERE mention_kind = ANY($1) AND LOWER(mention_name) = ANY($2)
		`, pq.Array(kinds), pq.Array(normalized[i:end]))
		if err != nil {
			return nil, fmt.Errorf("spec mention sources by names: %w", err)
		}
		for rows.Next() {
			var ref SpecSourceRef
			if err := rows.Scan(&ref.Type, &ref.ID); err != nil {
				rows.Close()
				return nil, fmt.Errorf("spec mention sources by names: %w", err)
			}
			set.Add(ref)
		}
		if err := rows.Err(); err != nil {
			rows.Close()
			return nil, fmt.Errorf("spec mention sources by names: %w", err)
		}
		rows.Close()
	}
	return set.Refs(), nil
}

// specMentionPreciseBinding — вид упоминаний с единственным победителем для
// precise-проверки: таблица сущностей, колонка имени, target_type ребра.
type specMentionPreciseBinding struct {
	mentionKinds []string
	targetType   string
	table        string
	nameColumn   string
}

// specMentionPreciseBindings — procedure, table, form, smf, api/event,
// report. Fallback-kind'ы (api_table, method-фолбэк, unknown second-chance)
// идут по simple-правилу и сюда не входят (design D5).
var specMentionPreciseBindings = []specMentionPreciseBinding{
	{mentionKinds: []string{"procedure"}, targetType: "sql_procedure", table: "sql_procedures", nameColumn: "proc_name"},
	{mentionKinds: []string{"table"}, targetType: "sql_table", table: "sql_tables", nameColumn: "table_name"},
	{mentionKinds: []string{"form"}, targetType: "dfm_form", table: "dfm_forms", nameColumn: "form_name"},
	{mentionKinds: []string{"smf"}, targetType: "smf_instrument", table: "smf_instruments", nameColumn: "instrument_name"},
	{mentionKinds: []string{"api", "event"}, targetType: "api_contract", table: "api_contracts", nameColumn: "contract_name"},
	{mentionKinds: []string{"report"}, targetType: "report_form", table: "report_forms", nameColumn: "report_name"},
}

// specSourcesAffectedSQL строит precise-запрос для binding (design D5,
// правила 1–3). Драйв — от сущностей затронутых файлов (cand, по file_id) →
// упоминания их имён с видом binding (m, idx_spec_code_mentions_name_lower)
// со scope файла спеки → текущее ребро-победитель источника к сущности этого
// типа с этим именем (winner). Источник отбирается, если:
//   - у него нет такого ребра и кандидат допущен ярусами scope (правило 1);
//   - победитель лежит в затронутом файле — ранг мог упасть (правило 2);
//   - есть допущенный кандидат с рангом выше победителя (правило 3,
//     lexicographic comparison кортежей ранга — общий фрагмент приоритета).
//
// $1 — id затронутых файлов, $2 — виды упоминаний, $3 — target_type.
func specSourcesAffectedSQL(b specMentionPreciseBinding) string {
	cand := buildLookupPriority("nf", "nbr", "m.product_id", "m.branch_id")
	win := buildLookupPriority("wf", "wbr", "m.product_id", "m.branch_id")
	return `
		WITH cand AS (
			SELECT DISTINCT LOWER(e.` + b.nameColumn + `) AS name_key, e.file_id, e.id AS entity_id
			FROM ` + b.table + ` e
			WHERE e.file_id = ANY($1)
		),
		m AS (
			SELECT m.source_type, m.source_id, LOWER(m.mention_name) AS name_key,
			       COALESCE(f.ds_product_id, 0) AS product_id, COALESCE(f.ds_product_branch_id, 0) AS branch_id
			FROM spec_code_mentions m
			JOIN files f ON f.id = m.file_id
			WHERE m.mention_kind = ANY($2)
			  AND LOWER(m.mention_name) IN (SELECT name_key FROM cand)
		),
		winner AS (
			SELECT m.source_type, m.source_id, m.name_key, r.target_id
			FROM m
			JOIN relations r
			  ON r.relation_type = 'references_code' AND r.source_type = m.source_type AND r.source_id = m.source_id
			 AND r.target_type = $3
			 AND r.target_id IN (SELECT e.id FROM ` + b.table + ` e WHERE LOWER(e.` + b.nameColumn + `) = m.name_key)
		)
		SELECT DISTINCT m.source_type, m.source_id
		FROM m
		JOIN cand ON cand.name_key = m.name_key
		LEFT JOIN winner w ON w.source_type = m.source_type AND w.source_id = m.source_id AND w.name_key = m.name_key
		LEFT JOIN ` + b.table + ` we ON we.id = w.target_id
		LEFT JOIN files wf ON wf.id = we.file_id
		LEFT JOIN ds_products_branch wbr ON wbr.id = wf.ds_product_branch_id
		JOIN files nf ON nf.id = cand.file_id
		LEFT JOIN ds_products_branch nbr ON nbr.id = nf.ds_product_branch_id
		WHERE (w.target_id IS NULL AND ` + cand.Filter + `)
		   OR (w.target_id IS NOT NULL AND (
		        we.file_id = ANY($1)
		        OR (` + cand.Filter + ` AND ` + cand.tuple("nf", "nbr", "m.product_id", "m.branch_id", "cand.entity_id") + `
		            > ` + win.tuple("wf", "wbr", "m.product_id", "m.branch_id", "we.id") + `)
		      ))
	`
}

// SpecSourcesAffectedSQLFor возвращает precise-запрос для target_type
// (sql_procedure, sql_table, dfm_form, smf_instrument, api_contract,
// report_form) — для план-тестов production-формы; параметры: $1 — id
// затронутых файлов, $2 — виды упоминаний, $3 — target_type.
func SpecSourcesAffectedSQLFor(targetType string) (string, bool) {
	for _, b := range specMentionPreciseBindings {
		if b.targetType == targetType {
			return specSourcesAffectedSQL(b), true
		}
	}
	return "", false
}

// SpecSourcesAffectedByTouchedEntities — precise-проверка (правила 1–3):
// источники упоминаний single-winner видов, у которых результат резолва мог
// измениться из-за сущностей затронутых файлов (новые поколения прогона и
// реатрибутированные кода-файлы). Стоимость ограничена числом упоминаний
// имён затронутых файлов, а не копиями имён. Список файлов чанкуется по
// 1000 (init-масштаб — сотни тысяч id; полный путь init'а сюда не доходит,
// чанкование — защита от некомкованного `= ANY($1)`, ревью S1).
func (db *DB) SpecSourcesAffectedByTouchedEntities(ctx context.Context, touchedFileIDs []int64) ([]SpecSourceRef, error) {
	if len(touchedFileIDs) == 0 {
		return nil, nil
	}
	set := NewSpecSourceSet()
	for i := 0; i < len(touchedFileIDs); i += specSourcesChunkSize {
		end := i + specSourcesChunkSize
		if end > len(touchedFileIDs) {
			end = len(touchedFileIDs)
		}
		chunk := pq.Array(touchedFileIDs[i:end])
		for _, b := range specMentionPreciseBindings {
			rows, err := db.QueryContext(ctx, specSourcesAffectedSQL(b), chunk, pq.Array(b.mentionKinds), b.targetType)
			if err != nil {
				return nil, fmt.Errorf("spec sources affected by touched entities (%s): %w", b.targetType, err)
			}
			for rows.Next() {
				var ref SpecSourceRef
				if err := rows.Scan(&ref.Type, &ref.ID); err != nil {
					rows.Close()
					return nil, fmt.Errorf("spec sources affected by touched entities (%s): %w", b.targetType, err)
				}
				set.Add(ref)
			}
			if err := rows.Err(); err != nil {
				rows.Close()
				return nil, fmt.Errorf("spec sources affected by touched entities (%s): %w", b.targetType, err)
			}
			rows.Close()
		}
	}
	return set.Refs(), nil
}

// SpecMentionFileIDsBySources возвращает id файлов упоминаний, относящихся
// к источникам S (idx_spec_code_mentions_source): файлы для scoped load
// упоминаний S₃-источников (файлы S₁ известны и так).
func (db *DB) SpecMentionFileIDsBySources(ctx context.Context, sources []SpecSourceRef) ([]int64, error) {
	if len(sources) == 0 {
		return nil, nil
	}
	set := NewSpecSourceSet()
	set.AddAll(sources)
	seen := make(map[int64]struct{})
	var out []int64
	for _, sourceType := range set.Types() {
		ids := set.IDs(sourceType)
		for i := 0; i < len(ids); i += specSourcesChunkSize {
			end := i + specSourcesChunkSize
			if end > len(ids) {
				end = len(ids)
			}
			rows, err := db.QueryContext(ctx, `
				SELECT DISTINCT file_id FROM spec_code_mentions
				WHERE source_type = $1 AND source_id = ANY($2)
			`, sourceType, pq.Array(ids[i:end]))
			if err != nil {
				return nil, fmt.Errorf("spec mention file ids by sources (%s): %w", sourceType, err)
			}
			for rows.Next() {
				var id int64
				if err := rows.Scan(&id); err != nil {
					rows.Close()
					return nil, fmt.Errorf("spec mention file ids by sources (%s): %w", sourceType, err)
				}
				if _, ok := seen[id]; !ok {
					seen[id] = struct{}{}
					out = append(out, id)
				}
			}
			if err := rows.Err(); err != nil {
				rows.Close()
				return nil, fmt.Errorf("spec mention file ids by sources (%s): %w", sourceType, err)
			}
			rows.Close()
		}
	}
	return out, nil
}

// EntityNames — нижние имена сущностей кода по видам упоминаний
// (mention_kind), собранные по файлам: затронутые имена N для S₃.
type EntityNames struct {
	Procedures map[string]struct{} // sql_procedures.proc_name — kind procedure и unknown second-chance
	Tables     map[string]struct{} // sql_tables.table_name — kind table
	Forms      map[string]struct{} // dfm_forms.form_name — kind form и фолбэк method→form
	SMF        map[string]struct{} // smf_instruments.instrument_name — kind smf
	Methods    map[string]struct{} // pas_methods.method_name — kind method
	API        map[string]struct{} // api_contracts.contract_name — kind api и event
	Reports    map[string]struct{} // report_forms.report_name — kind report
	APITables  map[string]struct{} // api_contract_tables.table_name (join через api_contracts.file_id) — kind api_table
}

func newEntityNames() *EntityNames {
	return &EntityNames{
		Procedures: make(map[string]struct{}),
		Tables:     make(map[string]struct{}),
		Forms:      make(map[string]struct{}),
		SMF:        make(map[string]struct{}),
		Methods:    make(map[string]struct{}),
		API:        make(map[string]struct{}),
		Reports:    make(map[string]struct{}),
		APITables:  make(map[string]struct{}),
	}
}

// IsEmpty — ни одного имени ни по одному виду.
func (n *EntityNames) IsEmpty() bool {
	for _, m := range []map[string]struct{}{n.Procedures, n.Tables, n.Forms, n.SMF, n.Methods, n.API, n.Reports, n.APITables} {
		if len(m) > 0 {
			return false
		}
	}
	return true
}

// Merge добавляет имена другого набора.
func (n *EntityNames) Merge(other *EntityNames) {
	if other == nil {
		return
	}
	for _, pair := range []struct{ dst, src map[string]struct{} }{
		{n.Procedures, other.Procedures}, {n.Tables, other.Tables}, {n.Forms, other.Forms}, {n.SMF, other.SMF},
		{n.Methods, other.Methods}, {n.API, other.API}, {n.Reports, other.Reports}, {n.APITables, other.APITables},
	} {
		for name := range pair.src {
			pair.dst[name] = struct{}{}
		}
	}
}

// Summary — «kind=n, ...» по возрастанию вида (для лога reconcile).
func (n *EntityNames) Summary() string {
	parts := []string{
		fmt.Sprintf("procedure=%d", len(n.Procedures)),
		fmt.Sprintf("table=%d", len(n.Tables)),
		fmt.Sprintf("form=%d", len(n.Forms)),
		fmt.Sprintf("smf=%d", len(n.SMF)),
		fmt.Sprintf("method=%d", len(n.Methods)),
		fmt.Sprintf("api=%d", len(n.API)),
		fmt.Sprintf("report=%d", len(n.Reports)),
		fmt.Sprintf("api_table=%d", len(n.APITables)),
	}
	return strings.Join(parts, ", ")
}

func namesOf(m map[string]struct{}) []string {
	out := make([]string, 0, len(m))
	for name := range m {
		out = append(out, name)
	}
	sort.Strings(out)
	return out
}

// ProcedureNames — отсортированные имена процедур.
func (n *EntityNames) ProcedureNames() []string { return namesOf(n.Procedures) }

// FormNames — отсортированные имена форм.
func (n *EntityNames) FormNames() []string { return namesOf(n.Forms) }

// MethodNames — отсортированные имена методов.
func (n *EntityNames) MethodNames() []string { return namesOf(n.Methods) }

// APITableNames — отсортированные имена контрактных таблиц.
func (n *EntityNames) APITableNames() []string { return namesOf(n.APITables) }

// EntityNamesByFileIDs собирает нижние имена сущностей кода по файлам
// (чанками по 1000, по индексам file_id): новые поколения файлов прогона и
// старые поколения oldIDs reconcile — до удаления старых rows files.
func (db *DB) EntityNamesByFileIDs(ctx context.Context, fileIDs []int64) (*EntityNames, error) {
	names := newEntityNames()
	if len(fileIDs) == 0 {
		return names, nil
	}
	type binding struct {
		target *map[string]struct{}
		query  string
	}
	bindings := []binding{
		{&names.Procedures, `SELECT DISTINCT LOWER(proc_name) FROM sql_procedures WHERE file_id = ANY($1)`},
		{&names.Tables, `SELECT DISTINCT LOWER(table_name) FROM sql_tables WHERE file_id = ANY($1)`},
		{&names.Forms, `SELECT DISTINCT LOWER(form_name) FROM dfm_forms WHERE file_id = ANY($1)`},
		{&names.SMF, `SELECT DISTINCT LOWER(instrument_name) FROM smf_instruments WHERE file_id = ANY($1)`},
		{&names.Methods, `SELECT DISTINCT LOWER(method_name) FROM pas_methods WHERE file_id = ANY($1)`},
		{&names.API, `SELECT DISTINCT LOWER(contract_name) FROM api_contracts WHERE file_id = ANY($1)`},
		{&names.Reports, `SELECT DISTINCT LOWER(report_name) FROM report_forms WHERE file_id = ANY($1)`},
		{&names.APITables, `SELECT DISTINCT LOWER(t.table_name) FROM api_contract_tables t JOIN api_contracts c ON c.id = t.contract_id WHERE c.file_id = ANY($1)`},
	}
	for i := 0; i < len(fileIDs); i += specSourcesChunkSize {
		end := i + specSourcesChunkSize
		if end > len(fileIDs) {
			end = len(fileIDs)
		}
		chunk := pq.Array(fileIDs[i:end])
		for _, b := range bindings {
			rows, err := db.QueryContext(ctx, b.query, chunk)
			if err != nil {
				return nil, fmt.Errorf("entity names by file ids: %w", err)
			}
			for rows.Next() {
				var name string
				if err := rows.Scan(&name); err != nil {
					rows.Close()
					return nil, fmt.Errorf("entity names by file ids: %w", err)
				}
				(*b.target)[name] = struct{}{}
			}
			if err := rows.Err(); err != nil {
				rows.Close()
				return nil, fmt.Errorf("entity names by file ids: %w", err)
			}
			rows.Close()
		}
	}
	return names, nil
}
