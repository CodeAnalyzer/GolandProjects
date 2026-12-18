package indexer

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"

	"github.com/codebase/internal/model"
	"github.com/codebase/internal/store"
)

// specMentionSourceTypes — семейство источников рёбер references_code
// (совпадает с предикатом полного пути specReferenceRelationsPredicate в
// store): упоминания с другим source_type (например, spec_change) или с
// source_id = 0 (сирота без сущности) ребра не дают в обоих путях — иначе
// полный путь вставил бы ребро, которое его предикат не считает и не
// удаляет, а `unchanged` стал бы недостижимым (ревью M1/N2).
var specMentionSourceTypes = map[string]bool{
	"spec_capability": true, "spec_requirement": true, "spec_scenario": true, "spec_usecase": true,
}

func isSpecMentionSource(refType string, id int64) bool {
	return id != 0 && specMentionSourceTypes[refType]
}

// postProcessSpecCodeMentions резолвит spec_code_mentions в relations
// (references_code) и связывает их с реальными сущностями кода —
// инкрементально, по затронутым источникам (change
// spec-mentions-incremental-resolve): источники spec-файлов прогона и
// реатрибутированных spec-файлов (S₁), источники с упоминаниями имён
// сущностей, которых коснулся прогон (S₃: simple для fallback-kind'ов,
// precise для single-winner, правило 4 — рёбра, удалённые reconcile).
// Полный резолв — вне пайплайна, при смене default-ветки, при
// «застрявшем» предыдущем прогоне (запись scan_runs с pending = TRUE) и в
// первом прогоне после апгрейда. Стадия all-or-nothing: любая ошибка —
// без записи, признак прогона остаётся; успешное завершение (включая
// пустое множество и `unchanged`) снимает признак у всех записей.
func (idx *Indexer) postProcessSpecCodeMentions(ctx context.Context, collector *statsCollector) {
	if err := idx.runSpecMentionsResolve(ctx, collector); err != nil {
		idx.logError("<post-processing>", "spec-mentions aborted, no changes written: %v", err)
		collector.Add(func(stats *model.ScanStats) { stats.Errors++ })
		collector.SubstageNote("spec-mentions", "failed (pending kept)")
	}
}

// runSpecMentionsResolve — тело стадии: множество пересчёта → загрузка →
// lookup'ы → сравнение → замена → снятие признака.
func (idx *Indexer) runSpecMentionsResolve(ctx context.Context, collector *statsCollector) error {
	// 1. Множество пересчёта (design D1/D2).
	plan, s1Files, s3Files, err := idx.resolveSpecMentionScope(ctx)
	if err != nil {
		return err
	}
	full := plan.Full
	sources := plan.Sources
	// Счётчики множества — в indexer_errors_*.log; пустое инкрементальное
	// множество (спек в корпусе нет / прогон их не менял) не логируется.
	if full || sources.Len() > 0 {
		idx.errorLogger.Printf("Spec mentions affected: mode=%s reason=%s %s", ternary(full, "full", "incremental"), plan.FullReason, plan.Counters)
	}

	// Затронутых источников нет — ни резолва, ни записи (no-op).
	if !full && sources.Len() == 0 {
		n, err := idx.db.CountSpecReferenceRelations(ctx)
		if err != nil {
			return err
		}
		if _, err := idx.db.ClearSpecMentionsPending(ctx); err != nil {
			return fmt.Errorf("clear spec mentions pending: %w", err)
		}
		collector.SubstageNote("spec-mentions", fmt.Sprintf("affected sources=0, untouched (%d rows)", n))
		return nil
	}

	// 2. Сироты source_id = 0 чинятся до фильтрации по источникам: в файлах
	//    прогона (S₁) — иначе они не попадут в S; при полном резолве — вся
	//    таблица, как прежде.
	if full {
		if err := idx.db.ResolveSpecMentionSourceIDs(ctx); err != nil {
			return fmt.Errorf("resolving spec mention source ids: %w", err)
		}
	} else if err := idx.db.ResolveSpecMentionSourceIDsByFiles(ctx, s1Files); err != nil {
		return fmt.Errorf("resolving spec mention source ids: %w", err)
	}

	var mentions []*model.SpecCodeMention
	if full {
		loaded, err := idx.db.LoadAllSpecCodeMentions(ctx)
		if err != nil {
			return fmt.Errorf("loading spec_code_mentions: %w", err)
		}
		mentions = loaded
	} else {
		loaded, err := idx.db.LoadSpecCodeMentionsByFileIDs(ctx, unionInt64s(s1Files, s3Files))
		if err != nil {
			return fmt.Errorf("loading spec_code_mentions: %w", err)
		}
		for _, m := range loaded {
			if sources.Has(store.SpecSourceRef{Type: m.SourceType, ID: m.SourceID}) {
				mentions = append(mentions, m)
			}
		}
	}

	// 3. Группировка по scope файла спеки (продукт, ветка; 0 = не
	//    определён): одно имя может резолвиться по-разному для спек разных
	//    веток и продуктов. Ошибка любого lookup'а — стадия прервана (D4).
	groups := make(map[specMentionScope][]*model.SpecCodeMention)
	for _, m := range mentions {
		if m == nil {
			continue
		}
		key := specMentionScope{ProductID: m.ProductID, BranchID: m.BranchID}
		groups[key] = append(groups[key], m)
	}
	lookups := make(map[specMentionScope]*specMentionLookup, len(groups))
	for key, group := range groups {
		lookup, err := idx.resolveSpecMentionGroup(ctx, store.LookupScope{ProductID: key.ProductID, BranchID: key.BranchID}, group)
		if err != nil {
			return err
		}
		lookups[key] = lookup
	}

	// 4. Производное множество и сравнение с БД по содержимому.
	relations := buildSpecMentionRelations(mentions, lookups)
	var unchanged bool
	if full {
		unchanged, err = idx.specReferencesUnchanged(ctx, relations)
	} else {
		unchanged, err = idx.specReferencesUnchangedBySources(ctx, sources.Refs(), relations)
	}
	if err != nil {
		return err
	}
	if unchanged {
		if _, err := idx.db.ClearSpecMentionsPending(ctx); err != nil {
			return fmt.Errorf("clear spec mentions pending: %w", err)
		}
		collector.SubstageNote("spec-mentions", fmt.Sprintf("affected sources=%s, unchanged (%d rows)", idx.affectedLabel(ctx, full, plan, sources), len(relations)))
		return nil
	}

	// 5. Замена в одной транзакции (D3): сбой — rollback, прежние рёбра на
	//    месте, признак остаётся.
	if full {
		if err := idx.db.ReplaceSpecReferenceRelations(ctx, relations, idx.config.Indexer.BatchSize); err != nil {
			return fmt.Errorf("replacing references_code relations: %w", err)
		}
	} else if err := idx.db.ReplaceSpecReferenceRelationsBySources(ctx, sources.Refs(), relations, idx.config.Indexer.BatchSize); err != nil {
		return fmt.Errorf("replacing references_code relations by sources: %w", err)
	}
	if _, err := idx.db.ClearSpecMentionsPending(ctx); err != nil {
		return fmt.Errorf("clear spec mentions pending: %w", err)
	}
	localStats := &model.ScanStats{Relations: len(relations)}
	collector.Add(func(stats *model.ScanStats) { mergeScanStats(stats, localStats) })
	collector.SubstageNote("spec-mentions", fmt.Sprintf("affected sources=%s, replaced (%d rows)", idx.affectedLabel(ctx, full, plan, sources), len(relations)))
	return nil
}

// affectedLabel — «ALL[, full: <причина>]» для полного резолва (причина
// опускается вне пайплайна — там полный резолв штатный) либо «N/M» для
// инкрементального (M — общее число источников).
func (idx *Indexer) affectedLabel(ctx context.Context, full bool, plan specMentionAffectedPlan, sources *store.SpecSourceSet) string {
	if !full {
		return fmt.Sprintf("%d/%d", sources.Len(), idx.totalSpecSources(ctx))
	}
	if plan.FullReason != "" && plan.FullReason != "no run state" {
		return "ALL, full: " + plan.FullReason
	}
	return "ALL"
}

// resolveSpecMentionScope собирает пересчитываемое множество: полный резолв
// (с причиной) либо S₁ ∪ S₃ и файлы для загрузки упоминаний (файлы S₁ ∪
// файлы источников S₃).
func (idx *Indexer) resolveSpecMentionScope(ctx context.Context) (plan specMentionAffectedPlan, s1Files, s3Files []int64, err error) {
	st := idx.specMentions
	in := specMentionAffectedInput{HasRunState: st != nil}
	if st == nil {
		return assembleSpecMentionAffected(in), nil, nil, nil
	}
	in.ForceFull, in.ForceFullReason = st.ForceFull, st.ForceFullReason
	if st.ForceFull {
		return assembleSpecMentionAffected(in), nil, nil, nil
	}
	in.DefaultBranchChanged = st.DefaultBranchChanged
	pending, err := idx.db.PendingSpecMentionsRuns(ctx, st.RunID)
	if err != nil {
		return plan, nil, nil, fmt.Errorf("pending spec mentions runs: %w", err)
	}
	if len(pending) > 0 {
		in.StuckPendingRunID = pending[0]
		return assembleSpecMentionAffected(in), nil, nil, nil
	}

	// S₁: spec-файлы прогона и реатрибутированные spec-файлы.
	runFiles, err := idx.db.FileIDsByScanRun(ctx, st.RunID)
	if err != nil {
		return plan, nil, nil, err
	}
	runSpecFiles, err := idx.db.SpecFileIDsByScanRuns(ctx, []int64{st.RunID})
	if err != nil {
		return plan, nil, nil, err
	}
	s1Files = unionInt64s(runSpecFiles, st.ReattributedSpecFiles)
	in.S1Files = len(s1Files)
	s1Sources, err := idx.db.SpecSourceIDsByFileIDs(ctx, s1Files)
	if err != nil {
		return plan, nil, nil, err
	}
	in.S1Sources = s1Sources

	// Затронутые кода-файлы: файлы прогона без spec-файлов + реатрибутированные.
	specSet := make(map[int64]struct{}, len(s1Files))
	for _, id := range s1Files {
		specSet[id] = struct{}{}
	}
	touchedCode := make([]int64, 0, len(runFiles)+len(st.ReattributedCodeFiles))
	for _, id := range runFiles {
		if _, ok := specSet[id]; !ok {
			touchedCode = append(touchedCode, id)
		}
	}
	touchedCode = append(touchedCode, st.ReattributedCodeFiles...)

	// Затронутые имена: новые поколения и старые поколения (reconcile).
	names, err := idx.db.EntityNamesByFileIDs(ctx, touchedCode)
	if err != nil {
		return plan, nil, nil, err
	}
	names.Merge(st.OldGenerationNames)
	in.TouchedNames = len(names.Procedures) + len(names.Tables) + len(names.Forms) + len(names.SMF) +
		len(names.Methods) + len(names.API) + len(names.Reports) + len(names.APITables)

	// S₃: simple — fallback-kind'ы по именам, каждый вид по своему списку
	// (api_table → контрактные таблицы, method → методы и формы-фолбэк,
	// unknown → процедуры; общий список давал безвредное, но завышающее
	// лог надмножество — ревью N3); precise — single-winner kind'ы по
	// сущностям затронутых файлов; правило 4 — источники удалённых
	// reconcile рёбер.
	simple := store.NewSpecSourceSet()
	for kind, names := range map[string][]string{
		"api_table": names.APITableNames(),
		"method":    append(append([]string{}, names.MethodNames()...), names.FormNames()...),
		"unknown":   names.ProcedureNames(),
	} {
		refs, err := idx.db.SpecMentionSourcesByNames(ctx, names, []string{kind})
		if err != nil {
			return plan, nil, nil, err
		}
		simple.AddAll(refs)
	}
	in.SimpleSources = simple.Refs()
	in.PreciseSources, err = idx.db.SpecSourcesAffectedByTouchedEntities(ctx, touchedCode)
	if err != nil {
		return plan, nil, nil, err
	}
	in.DeletedEdgeSources = st.DeletedEdgeSources

	plan = assembleSpecMentionAffected(in)
	s3Files, err = idx.db.SpecMentionFileIDsBySources(ctx, unionSpecSourceRefs(in.SimpleSources, in.PreciseSources, in.DeletedEdgeSources))
	if err != nil {
		return plan, nil, nil, err
	}
	return plan, s1Files, s3Files, nil
}

// specReferencesUnchangedBySources — сравнение производного множества с
// рёбрами references_code заданных источников: быстрый path по счётчику, при
// равенстве — не зависящий от порядка хеш обоих множеств.
func (idx *Indexer) specReferencesUnchangedBySources(ctx context.Context, sources []store.SpecSourceRef, relations []*model.Relation) (bool, error) {
	nDB, err := idx.db.CountSpecReferenceRelationsBySources(ctx, sources)
	if err != nil {
		return false, err
	}
	if nDB != int64(len(relations)) {
		return false, nil
	}
	var dbHash, derivedHash specRelationSetHasher
	if err := idx.db.StreamSpecReferenceRelationsBySources(ctx, sources, func(r store.SpecReferenceRelationRow) error {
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

// totalSpecSources — знаменатель заметки «affected sources=N/M»; при
// ошибке — 0 (заметка не является критерием корректности).
func (idx *Indexer) totalSpecSources(ctx context.Context) int64 {
	n, err := idx.db.CountSpecSources(ctx)
	if err != nil {
		idx.logError("<post-processing>", "count spec sources: %v", err)
		return 0
	}
	return n
}

func ternary(cond bool, a, b string) string {
	if cond {
		return a
	}
	return b
}

func unionInt64s(a, b []int64) []int64 {
	if len(b) == 0 {
		return a
	}
	seen := make(map[int64]struct{}, len(a)+len(b))
	out := make([]int64, 0, len(a)+len(b))
	for _, list := range [][]int64{a, b} {
		for _, v := range list {
			if _, ok := seen[v]; ok {
				continue
			}
			seen[v] = struct{}{}
			out = append(out, v)
		}
	}
	return out
}

func unionSpecSourceRefs(lists ...[]store.SpecSourceRef) []store.SpecSourceRef {
	set := store.NewSpecSourceSet()
	for _, list := range lists {
		set.AddAll(list)
	}
	return set.Refs()
}

// specReferencesUnchanged сравнивает производное множество рёбер
// references_code с фактически находящимся в БД (полный путь): быстрый path
// по счётчику, при равенстве — не зависящий от порядка хеш обоих множеств.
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

// Add считает FNV-1a по частям канонической строки ребра — без промежуточной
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

// errSpecMentionLookup — обёртка ошибки lookup'а стадии (all-or-nothing).
var errSpecMentionLookup = errors.New("spec mention lookup")

// resolveSpecMentionGroup выполняет batch-lookup всех kind одной группы
// упоминаний через seam idx.nameResolver() (design D8). Любая ошибка
// lookup'а возвращается — стадия прерывается без записи (D4).
// scope — (продукт, ветка) файлов спек группы (нули — без
// продуктово-веточных предпочтений).
func (idx *Indexer) resolveSpecMentionGroup(ctx context.Context, scope store.LookupScope, mentions []*model.SpecCodeMention) (*specMentionLookup, error) {
	lookup := &specMentionLookup{}
	r := idx.nameResolver()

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
		ids, err := r.FindLatestSQLProcedureIDsByNames(ctx, procNames, scope)
		if err != nil {
			return nil, fmt.Errorf("%w (procedures): %w", errSpecMentionLookup, err)
		}
		lookup.Procedures = ids
	}
	if len(tableNames) > 0 {
		ids, err := r.FindLatestSQLTableIDsByNames(ctx, tableNames, scope)
		if err != nil {
			return nil, fmt.Errorf("%w (tables): %w", errSpecMentionLookup, err)
		}
		lookup.Tables = ids
	}
	if len(formNames) > 0 {
		ids, err := r.FindDFMFormIDsByNames(ctx, formNames, scope)
		if err != nil {
			return nil, fmt.Errorf("%w (forms): %w", errSpecMentionLookup, err)
		}
		lookup.Forms = ids
	}
	if len(smfNames) > 0 {
		ids, err := r.FindSMFInstrumentIDsByNames(ctx, smfNames, scope)
		if err != nil {
			return nil, fmt.Errorf("%w (smf): %w", errSpecMentionLookup, err)
		}
		lookup.SMF = ids
	}
	if len(methodNames) > 0 {
		ids, err := r.FindPASMethodIDsByNames(ctx, methodNames, scope)
		if err != nil {
			return nil, fmt.Errorf("%w (methods): %w", errSpecMentionLookup, err)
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
			formIDs, err := r.FindDFMFormIDsByNames(ctx, missedMethods, scope)
			if err != nil {
				return nil, fmt.Errorf("%w (method fallback forms): %w", errSpecMentionLookup, err)
			}
			lookup.MethodForms = formIDs
		}
	}
	if len(apiNames) > 0 || len(eventNames) > 0 {
		apiEventNames := append(append([]string{}, apiNames...), eventNames...)
		ids, err := r.FindAPIContractIDsByNames(ctx, apiEventNames, scope)
		if err != nil {
			return nil, fmt.Errorf("%w (api/event): %w", errSpecMentionLookup, err)
		}
		lookup.APIs = ids
	}
	if len(reportNames) > 0 {
		ids, err := r.FindReportFormIDsByNames(ctx, reportNames, scope)
		if err != nil {
			return nil, fmt.Errorf("%w (reports): %w", errSpecMentionLookup, err)
		}
		lookup.Reports = ids
	}
	if len(apiTableNames) > 0 {
		ids, err := r.FindAPIContractIDsByTableNames(ctx, apiTableNames)
		if err != nil {
			return nil, fmt.Errorf("%w (api tables): %w", errSpecMentionLookup, err)
		}
		lookup.APITables = ids
	}
	if len(unknownNames) > 0 {
		// Second-chance: unknown-имена, совпавшие с процедурами (строчные rpt_*_proc)
		ids, err := r.FindLatestSQLProcedureIDsByNames(ctx, unknownNames, scope)
		if err != nil {
			return nil, fmt.Errorf("%w (unknown second-chance): %w", errSpecMentionLookup, err)
		}
		lookup.UnknownProcs = ids
	}

	return lookup, nil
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
		if m == nil || !isSpecMentionSource(m.SourceType, m.SourceID) {
			continue // сирота (source_id = 0) или источник вне семейства — без ребра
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
