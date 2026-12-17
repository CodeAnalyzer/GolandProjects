package indexer

import (
	"context"
	"fmt"
	"strconv"
	"strings"

	"github.com/codebase/internal/model"
	"github.com/codebase/internal/store"
)

// postProcessSpecCodeMentions резолвит spec_code_mentions в relations
// (references_code) и связывает их с реальными сущностями кода.
// Также строит depends_on_capability и change_modifies отношения.
func (idx *Indexer) postProcessSpecCodeMentions(ctx context.Context, collector *statsCollector) {
	if err := idx.db.ResolveSpecMentionSourceIDs(ctx); err != nil {
		idx.logError("<post-processing>", "Error resolving spec mention source IDs: %v", err)
		collector.Add(func(stats *model.ScanStats) { stats.Errors++ })
		return
	}
	mentions, err := idx.db.LoadAllSpecCodeMentions(ctx)
	if err != nil {
		idx.logError("<post-processing>", "Error loading spec_code_mentions: %v", err)
		collector.Add(func(stats *model.ScanStats) { stats.Errors++ })
		return
	}
	// Ранний выход при пустых mentions убран (change reduce-incremental-
	// update-dead-tuples): без спек производное множество пусто, и оставшиеся
	// в БД рёбра references_code должны быть удалены — иначе после удаления
	// всех spec-файлов они оставались бы навсегда.

	// 1. Группируем упоминания по scope файла спеки (продукт, ветка; 0 = не
	// определён): одно имя может резолвиться по-разному для спек разных
	// веток и продуктов.
	groups := make(map[specMentionScope][]*model.SpecCodeMention)
	for _, m := range mentions {
		if m == nil {
			continue
		}
		key := specMentionScope{ProductID: m.ProductID, BranchID: m.BranchID}
		groups[key] = append(groups[key], m)
	}

	// 2. Для каждой группы — batch-resolve имён в ID сущностей
	// с приоритетом: не-генерируемый источник → своя ветка → свой продукт →
	// default-ветка → свежий по id.
	lookups := make(map[specMentionScope]*specMentionLookup, len(groups))
	for key, group := range groups {
		lookups[key] = idx.resolveSpecMentionGroup(ctx, store.LookupScope{ProductID: key.ProductID, BranchID: key.BranchID}, group)
	}

	// 3. Строим relations
	relations := buildSpecMentionRelations(mentions, lookups)

	// Идемпотентность по содержимому (change reduce-incremental-update-dead-tuples):
	// при совпадении производного множества с находящимся в БД DELETE и COPY
	// не выполняются — прогон без изменений спек не оставляет мёртвых кортежей
	// (на FA-масштабе перевставка стоила ~1.06 млн dead и 1.25 ГБ WAL за прогон).
	unchanged, err := idx.specReferencesUnchanged(ctx, relations)
	if err != nil {
		idx.logError("<post-processing>", "Error comparing spec references_code relations: %v", err)
		collector.Add(func(stats *model.ScanStats) { stats.Errors++ })
		return
	}
	if unchanged {
		collector.SubstageNote("spec-mentions", fmt.Sprintf("references_code unchanged (%d rows)", len(relations)))
		return
	}

	// 4. Удаляем старые references_code relations от spec-сущностей
	if err := idx.db.DeleteSpecReferenceRelations(ctx); err != nil {
		idx.logError("<post-processing>", "Error deleting old spec references_code relations: %v", err)
		collector.Add(func(stats *model.ScanStats) { stats.Errors++ })
		return
	}
	// Производное множество пусто (спек не осталось) — только удаление.
	if len(relations) == 0 {
		return
	}

	localStats := &model.ScanStats{}
	if err := idx.saveRelations(ctx, relations, "<spec-post-processing>", localStats); err != nil {
		collector.Add(func(stats *model.ScanStats) { mergeScanStats(stats, localStats) })
		return
	}
	collector.Add(func(stats *model.ScanStats) { mergeScanStats(stats, localStats) })
}

// specReferencesUnchanged сравнивает производное множество рёбер
// references_code с фактически находящимся в БД: быстрый path по счётчику,
// при равенстве — не зависящий от порядка хеш обоих множеств. Опирается на
// состояние БД, а не на сохранённый признак, поэтому после прерванного
// прогона (удалили — не вставили) или полной пересборки первый же прогон
// приводит множество к производному.
func (idx *Indexer) specReferencesUnchanged(ctx context.Context, relations []*model.Relation) (bool, error) {
	nDB, err := idx.db.CountSpecReferenceRelations(ctx)
	if err != nil {
		return false, err
	}
	if nDB != int64(len(relations)) {
		return false, nil
	}
	var dbHash, derivedHash specRelationSetHasher
	if err := idx.db.StreamSpecReferenceRelations(ctx, func(r store.SpecReferenceRelationRow) error {
		dbHash.Add(r.SourceType, r.SourceID, r.TargetType, r.TargetID, r.LineNumber)
		return nil
	}); err != nil {
		return false, err
	}
	for _, r := range relations {
		derivedHash.Add(r.SourceType, r.SourceID, r.TargetType, r.TargetID, r.LineNumber)
	}
	return dbHash == derivedHash, nil
}

// specRelationSetHasher — не зависящий от порядка хеш множества рёбер: XOR
// 64-битных FNV-1a по канонической строке ребра (пять колонок COPY:
// source_type|source_id|target_type|target_id|line_number; relation_type и
// confidence фиксированы). Обе стороны — производное множество и множество
// из БД — считаются в Go из одинаковых строк, поэтому SQL-стороне не нужен
// ORDER BY; коллизия при различающихся множествах ~2⁻⁶⁴ на элемент поверх
// сравнения счётчика.
type specRelationSetHasher struct {
	sum uint64
}

// Add считает FNV-1a по частям канонической строки — без промежуточной
// строки и аллокаций (на FA-масштабе ~2 млн рёбер за сравнение).
func (h *specRelationSetHasher) Add(sourceType string, sourceID int64, targetType string, targetID int64, line int) {
	f := fnv64OffsetBasis
	f = fnv1a64String(f, sourceType)
	f = fnv1a64Byte(f, '|')
	f = fnv1a64Int(f, sourceID)
	f = fnv1a64Byte(f, '|')
	f = fnv1a64String(f, targetType)
	f = fnv1a64Byte(f, '|')
	f = fnv1a64Int(f, targetID)
	f = fnv1a64Byte(f, '|')
	f = fnv1a64Int(f, int64(line))
	h.sum ^= f
}

// specRelationKey — каноническая строка ребра: эталон формы для Add
// (эквивалентность закреплена unit-тестом) и документация контракта.
func specRelationKey(sourceType string, sourceID int64, targetType string, targetID int64, line int) string {
	var b []byte
	b = append(b, sourceType...)
	b = append(b, '|')
	b = strconv.AppendInt(b, sourceID, 10)
	b = append(b, '|')
	b = append(b, targetType...)
	b = append(b, '|')
	b = strconv.AppendInt(b, targetID, 10)
	b = append(b, '|')
	b = strconv.AppendInt(b, int64(line), 10)
	return string(b)
}

// FNV-1a 64.
const (
	fnv64OffsetBasis = uint64(14695981039346656037)
	fnv64Prime       = uint64(1099511628211)
)

func fnv1a64Byte(h uint64, b byte) uint64 {
	h ^= uint64(b)
	return h * fnv64Prime
}

func fnv1a64String(h uint64, s string) uint64 {
	for i := 0; i < len(s); i++ {
		h = fnv1a64Byte(h, s[i])
	}
	return h
}

// fnv1a64Int — десятичное представление strconv.AppendInt (знак «-» для
// отрицательных), цифры в стековом буфере.
func fnv1a64Int(h uint64, v int64) uint64 {
	var buf [20]byte
	i := len(buf)
	u := uint64(v)
	neg := v < 0
	if neg {
		u = -u
	}
	if u == 0 {
		return fnv1a64Byte(h, '0')
	}
	for u > 0 {
		i--
		buf[i] = byte('0' + u%10)
		u /= 10
	}
	if neg {
		i--
		buf[i] = '-'
	}
	for _, b := range buf[i:] {
		h = fnv1a64Byte(h, b)
	}
	return h
}

// fnv1a64 — эталонная реализация по целой строке (для тестов эквивалентности).
func fnv1a64(s string) uint64 {
	return fnv1a64String(fnv64OffsetBasis, s)
}

// specMentionScope — ключ группы упоминаний: (продукт, ветка) файла спеки.
type specMentionScope struct {
	ProductID int64
	BranchID  int64
}

// resolveSpecMentionGroup выполняет batch-lookup всех kind одной группы
// упоминаний. scope — (продукт, ветка) файлов спек группы (нули — без
// продуктово-веточных предпочтений).
func (idx *Indexer) resolveSpecMentionGroup(ctx context.Context, scope store.LookupScope, mentions []*model.SpecCodeMention) *specMentionLookup {
	lookup := &specMentionLookup{}

	procNames := collectMentionNamesByKind(mentions, "procedure")
	tableNames := collectMentionNamesByKind(mentions, "table")
	formNames := collectMentionNamesByKind(mentions, "form")
	smfNames := collectMentionNamesByKind(mentions, "smf")
	methodNames := collectMentionNamesByKind(mentions, "method")
	apiNames := collectMentionNamesByKind(mentions, "api")
	reportNames := collectMentionNamesByKind(mentions, "report")
	eventNames := collectMentionNamesByKind(mentions, "event")
	apiTableNames := collectMentionNamesByKind(mentions, "api_table")
	unknownNames := collectMentionNamesByKind(mentions, "unknown")

	if len(procNames) > 0 {
		ids, err := idx.db.FindLatestSQLProcedureIDsByNames(ctx, procNames, scope)
		if err != nil {
			idx.logError("<post-processing>", "Error resolving procedure names for spec mentions: %v", err)
		}
		lookup.Procedures = ids
	}
	if len(tableNames) > 0 {
		ids, err := idx.db.FindLatestSQLTableIDsByNames(ctx, tableNames, scope)
		if err != nil {
			idx.logError("<post-processing>", "Error resolving table names for spec mentions: %v", err)
		}
		lookup.Tables = ids
	}
	if len(formNames) > 0 {
		ids, err := idx.db.FindDFMFormIDsByNames(ctx, formNames, scope)
		if err != nil {
			idx.logError("<post-processing>", "Error resolving form names for spec mentions: %v", err)
		}
		lookup.Forms = ids
	}
	if len(smfNames) > 0 {
		ids, err := idx.db.FindSMFInstrumentIDsByNames(ctx, smfNames, scope)
		if err != nil {
			idx.logError("<post-processing>", "Error resolving SMF names for spec mentions: %v", err)
		}
		lookup.SMF = ids
	}
	if len(methodNames) > 0 {
		ids, err := idx.db.FindPASMethodIDsByNames(ctx, methodNames, scope)
		if err != nil {
			idx.logError("<post-processing>", "Error resolving method names for spec mentions: %v", err)
		}
		lookup.Methods = ids
		// Фолбэк .pas-упоминаний: имена-промахи (юниты форм, не методы) ищем в dfm_forms
		missedMethods := make([]string, 0)
		for _, name := range methodNames {
			if lookup.Methods[strings.ToLower(name)] == 0 {
				missedMethods = append(missedMethods, name)
			}
		}
		if len(missedMethods) > 0 {
			formIDs, err := idx.db.FindDFMFormIDsByNames(ctx, missedMethods, scope)
			if err != nil {
				idx.logError("<post-processing>", "Error resolving method fallback form names for spec mentions: %v", err)
			} else {
				lookup.MethodForms = formIDs
			}
		}
	}
	if len(apiNames) > 0 || len(eventNames) > 0 {
		apiEventNames := append(append([]string{}, apiNames...), eventNames...)
		ids, err := idx.db.FindAPIContractIDsByNames(ctx, apiEventNames, scope)
		if err != nil {
			idx.logError("<post-processing>", "Error resolving API names for spec mentions: %v", err)
		}
		lookup.APIs = ids
	}
	if len(reportNames) > 0 {
		ids, err := idx.db.FindReportFormIDsByNames(ctx, reportNames, scope)
		if err != nil {
			idx.logError("<post-processing>", "Error resolving report names for spec mentions: %v", err)
		}
		lookup.Reports = ids
	}
	if len(apiTableNames) > 0 {
		ids, err := idx.db.FindAPIContractIDsByTableNames(ctx, apiTableNames)
		if err != nil {
			idx.logError("<post-processing>", "Error resolving API table names for spec mentions: %v", err)
		}
		lookup.APITables = ids
	}
	if len(unknownNames) > 0 {
		// Second-chance: unknown-имена, совпавшие с процедурами (строчные rpt_*_proc)
		ids, err := idx.db.FindLatestSQLProcedureIDsByNames(ctx, unknownNames, scope)
		if err != nil {
			idx.logError("<post-processing>", "Error second-chance resolving unknown names for spec mentions: %v", err)
		}
		lookup.UnknownProcs = ids
	}

	return lookup
}

// specMentionLookup — batch-resolved ID для каждого kind.
type specMentionLookup struct {
	Procedures map[string]int64 // lower(name) → id
	Tables     map[string]int64
	Forms      map[string]int64
	SMF        map[string]int64
	Methods    map[string]int64
	APIs       map[string]int64
	// Reports — report_forms по lower(report_name) (kind report).
	Reports map[string]int64
	// APITables — контрактные таблицы: lower(table_name) → id контрактов-владельцев.
	APITables map[string][]int64
	// MethodForms — фолбэк .pas-упоминаний: lower(name) → dfm_forms.id.
	MethodForms map[string]int64
	// UnknownProcs — second-chance: unknown-имена → sql_procedures.id.
	UnknownProcs map[string]int64
}

// collectMentionNamesByKind собирает уникальные имена упоминаний заданного kind.
func collectMentionNamesByKind(mentions []*model.SpecCodeMention, kind string) []string {
	seen := map[string]struct{}{}
	result := make([]string, 0)
	for _, m := range mentions {
		if m == nil || m.MentionKind != kind {
			continue
		}
		key := strings.ToLower(strings.TrimSpace(m.MentionName))
		if key == "" {
			continue
		}
		if _, exists := seen[key]; exists {
			continue
		}
		seen[key] = struct{}{}
		result = append(result, m.MentionName)
	}
	return result
}

// buildSpecMentionRelations строит relations (references_code) из mentions.
// Резолв выполняется в lookup-карте своей группы scope.
func buildSpecMentionRelations(mentions []*model.SpecCodeMention, lookups map[specMentionScope]*specMentionLookup) []*model.Relation {
	var relations []*model.Relation
	seen := map[string]struct{}{}

	appendRelation := func(m *model.SpecCodeMention, targetType string, targetID int64) {
		if m == nil || targetID == 0 {
			return // нерезолвнутое упоминание остаётся в staging
		}
		dedupKey := fmt.Sprintf("%s|%d|%s|%d|references_code|%d",
			m.SourceType, m.SourceID, targetType, targetID, m.LineNumber)
		if _, exists := seen[dedupKey]; exists {
			return
		}
		seen[dedupKey] = struct{}{}

		relations = append(relations, &model.Relation{
			SourceType:   m.SourceType,
			SourceID:     m.SourceID,
			TargetType:   targetType,
			TargetID:     targetID,
			RelationType: "references_code",
			Confidence:   "spec_mention",
			LineNumber:   m.LineNumber,
		})
	}

	for _, m := range mentions {
		if m == nil {
			continue
		}
		lookup := lookups[specMentionScope{ProductID: m.ProductID, BranchID: m.BranchID}]
		if lookup == nil {
			continue
		}
		nameKey := strings.ToLower(m.MentionName)
		switch m.MentionKind {
		case "procedure":
			appendRelation(m, "sql_procedure", lookup.Procedures[nameKey])
		case "table":
			appendRelation(m, "sql_table", lookup.Tables[nameKey])
		case "form":
			appendRelation(m, "dfm_form", lookup.Forms[nameKey])
		case "smf":
			appendRelation(m, "smf_instrument", lookup.SMF[nameKey])
		case "method":
			if id := lookup.Methods[nameKey]; id != 0 {
				appendRelation(m, "pas_method", id)
				continue
			}
			// Фолбэк: упоминание формы через .pas-путь (имя юнита, не метода)
			appendRelation(m, "dfm_form", lookup.MethodForms[nameKey])
		case "api", "event":
			appendRelation(m, "api_contract", lookup.APIs[nameKey])
		case "report":
			appendRelation(m, "report_form", lookup.Reports[nameKey])
		case "api_table":
			// Контрактная таблица → все DISTINCT контракты-владельцы
			for _, contractID := range lookup.APITables[nameKey] {
				appendRelation(m, "api_contract", contractID)
			}
		case "unknown":
			// Second-chance: имя совпало с процедурой (строчные rpt_*_proc и т.п.)
			appendRelation(m, "sql_procedure", lookup.UnknownProcs[nameKey])
		}
	}
	return relations
}
