package trcsvc

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"time"

	"github.com/codebase/internal/query"
	"github.com/codebase/internal/querysvc"
	"github.com/codebase/internal/store"
	"github.com/codebase/internal/trc"
	"github.com/codebase/internal/util"
)

// queryWithProfile создаёт query с контекстом профиля dsinfo для
// обогащения агрегаций процедур.
func queryWithProfile(ctx context.Context, db *store.DB, dsinfoID int64) (*query.Query, error) {
	pc, err := querysvc.ResolveQueryProfile(ctx, db, dsinfoID)
	if err != nil {
		return nil, err
	}
	if pc == nil {
		return query.New(db), nil
	}
	return query.New(db, query.WithProfile(pc)), nil
}

// resolveSession загружает данные из БД (session_id > 0) или парсит файл.
// Возвращает events, parseResult (для file-mode).
func resolveSession(ctx context.Context, db *store.DB, src SessionSource) (
	events []trc.TRCEvent,
	parseResult *trc.TRCParseResult,
	err error,
) {
	if src.SessionID > 0 && db != nil {
		events, err = trc.LoadEvents(ctx, db, src.SessionID)
		if err != nil {
			return nil, nil, err
		}
		return events, nil, nil
	}
	if src.FilePath == "" {
		return nil, nil, fmt.Errorf("either session_id or file_path is required")
	}
	parseResult, err = trc.ParseFile(src.FilePath)
	if err != nil {
		return nil, nil, err
	}
	return parseResult.Events, parseResult, nil
}

// normalizeLimit нормализует лимит: default=100, max=1000.
func normalizeLimit(limit int) int {
	if limit <= 0 {
		return 100
	}
	if limit > 1000 {
		return 1000
	}
	return limit
}

// ExecuteParse парсит TRC-файл и сохраняет в БД (если db доступен).
// При повторном парсинге файла с тем же содержимым (SHA-256) той же версией
// парсера возвращается существующая сессия без повторного разбора.
func ExecuteParse(ctx context.Context, db *store.DB, filePath string, opts ParseOptions) (*ParseResult, error) {
	if filePath == "" {
		return nil, fmt.Errorf("file_path is required")
	}
	if db != nil {
		return executeParseDB(ctx, db, filePath, opts.Name, opts.Progress)
	}
	result, err := trc.ParseFileProgress(filePath, opts.Progress)
	if err != nil {
		return nil, fmt.Errorf("failed to parse trc file: %w", err)
	}
	return &ParseResult{
		SessionID:   0,
		TotalEvents: len(result.Events),
		Warning:     "database unavailable, session not saved",
	}, nil
}

// executeParseDB разбирает файл с сохранением в БД и reuse существующей
// сессии по ключу (file_hash, parser_version).
func executeParseDB(ctx context.Context, db *store.DB, filePath, explicitName string, sink *trc.ProgressSink) (*ParseResult, error) {
	fileSize := int64(0)
	if fi, serr := os.Stat(filePath); serr == nil {
		fileSize = fi.Size()
	}
	sink.Update(func(p *trc.LoadProgress) {
		p.Phase = "hash"
		if fileSize > 0 {
			p.FileSize = fileSize
		}
	})
	var onHashRead func(int64)
	if sink != nil {
		onHashRead = func(read int64) {
			sink.Update(func(p *trc.LoadProgress) {
				p.Phase = "hash"
				p.BytesRead = read
			})
		}
	}
	fileHash, err := util.FileHashProgress(filePath, onHashRead)
	if err != nil {
		return nil, fmt.Errorf("failed to parse trc file: %w", err)
	}

	// Reuse: файл с тем же содержимым уже разобран этой версией парсера.
	// acquire атомарно инкрементирует use_count.
	if reusedID, useCount, err := trc.AcquireSessionByHash(ctx, db, fileHash, trc.ParserVersion); err != nil {
		return nil, err
	} else if reusedID > 0 {
		if err := renameOnReuse(ctx, db, reusedID, explicitName); err != nil {
			return nil, err
		}
		result, err := parseResultFromSession(ctx, db, reusedID)
		if err != nil {
			return nil, err
		}
		result.UseCount = useCount
		return result, nil
	}

	sessionName := explicitName
	if sessionName == "" {
		sessionName = filepath.Base(filePath)
	}
	sessionID, totalEvents, err := trc.ParseFileToDBProgress(ctx, filePath, sessionName, db, sink)
	if err != nil {
		return nil, fmt.Errorf("failed to parse trc file: %w", err)
	}

	// Хеш и use_count = 1 проставляются последним шагом: сессия вставляется до
	// парсинга (события ссылаются на её id; FK на trc_sessions снят в схеме v15 —
	// порядок держит приложение), при ошибке разбора file_hash остаётся NULL —
	// сессия не попадает в кэш reuse.
	if err := trc.SetSessionHash(ctx, db, sessionID, fileHash, trc.ParserVersion); err != nil {
		if !store.IsUniqueViolation(err) {
			return nil, err
		}
		// Гонка параллельных разборов одного файла: победитель уже записал
		// тот же ключ. Acquire инкрементирует use_count победителя (оба
		// вызова — держатели), проигравшую сессию удаляем явно (prune хранит
		// N свежих — проигравшая самая свежая).
		winnerID, winnerUse, findErr := trc.AcquireSessionByHash(ctx, db, fileHash, trc.ParserVersion)
		if findErr != nil {
			return nil, findErr
		}
		if winnerID > 0 {
			if delErr := trc.DeleteSession(ctx, db, sessionID); delErr != nil {
				return nil, fmt.Errorf("failed to delete duplicate trc session %d: %w", sessionID, delErr)
			}
			if err := renameOnReuse(ctx, db, winnerID, explicitName); err != nil {
				return nil, err
			}
			winnerResult, err := parseResultFromSession(ctx, db, winnerID)
			if err != nil {
				return nil, err
			}
			winnerResult.UseCount = winnerUse
			return winnerResult, nil
		}
		// Победитель удалён конкурентно между violation и повторным поиском:
		// один повтор записи хеша, затем ошибка.
		if retryErr := trc.SetSessionHash(ctx, db, sessionID, fileHash, trc.ParserVersion); retryErr != nil {
			return nil, retryErr
		}
	}

	return &ParseResult{
		SessionID:   sessionID,
		TotalEvents: totalEvents,
		UseCount:    1,
	}, nil
}

// renameOnReuse переименовывает найденную сессию, если имя передано явно.
func renameOnReuse(ctx context.Context, db *store.DB, sessionID int64, explicitName string) error {
	if explicitName == "" {
		return nil
	}
	session, err := trc.GetSession(ctx, db, sessionID)
	if err != nil {
		return err
	}
	if session.SessionName == explicitName {
		return nil
	}
	return trc.SetSessionName(ctx, db, sessionID, explicitName)
}

// parseResultFromSession собирает ParseResult по существующей сессии из БД
// (путь reuse: total_events эквивалентен первому парсингу).
func parseResultFromSession(ctx context.Context, db *store.DB, sessionID int64) (*ParseResult, error) {
	session, err := trc.GetSession(ctx, db, sessionID)
	if err != nil {
		return nil, fmt.Errorf("session %d not found: %w", sessionID, err)
	}
	return &ParseResult{
		SessionID:   sessionID,
		TotalEvents: session.TotalEvents,
	}, nil
}

// ExecuteList возвращает список сессий из БД.
func ExecuteList(ctx context.Context, db *store.DB, limit int) (*ListResult, error) {
	if db == nil {
		return nil, fmt.Errorf("database not available")
	}
	sessions, err := trc.ListSessions(ctx, db, limit)
	if err != nil {
		return nil, err
	}
	return &ListResult{Sessions: sessions}, nil
}

// ExecuteSummary возвращает статистику по сессии. Для здоровой сессии с
// хешем total_events берётся из метаданных строки (O(1), без count(*));
// для сессии без хеша (legacy/обрывок прерванного разбора) — фактический
// подсчёт с пробросом ошибки; для помеченной как удаляемой — статус без
// выдачи total_events как фактического.
func ExecuteSummary(ctx context.Context, db *store.DB, src SessionSource) (*SummaryResult, error) {
	if src.SessionID > 0 && db != nil {
		session, err := trc.GetSession(ctx, db, src.SessionID)
		if err != nil {
			return nil, fmt.Errorf("session %d not found: %w", src.SessionID, err)
		}
		result := &SummaryResult{
			Session:       session,
			Deleting:      session.Deleting,
			DeletingSince: session.DeletingSince,
		}
		if session.Deleting {
			// Помеченная сессия: устаревший total_events не выдаётся.
			return result, nil
		}
		if session.FileHash != "" {
			// Успешно завершённый разбор: метаданные согласованы с событиями.
			total := session.TotalEvents
			result.TotalEvents = &total
			return result, nil
		}
		// Сессия без хеша (legacy или обрывок): считаем фактически.
		totalEvents, err := trc.LoadEventCount(ctx, db, src.SessionID)
		if err != nil {
			return nil, fmt.Errorf("failed to count events for session %d: %w", src.SessionID, err)
		}
		result.TotalEvents = &totalEvents
		return result, nil
	}
	_, parseResult, err := resolveSession(ctx, db, src)
	if err != nil {
		return nil, err
	}
	total := len(parseResult.Events)
	return &SummaryResult{
		TotalEvents: &total,
		Header:      parseResult.Header,
	}, nil
}

// eventStartTime возвращает start_time события из декодированной колонки 14.
func eventStartTime(ev trc.TRCEvent) (time.Time, bool) {
	st, ok := ev.Columns[14].(trc.SystemTime)
	if !ok {
		return time.Time{}, false
	}
	return st.ToTime()
}

// eventEndTime возвращает end_time события из декодированной колонки 15.
func eventEndTime(ev trc.TRCEvent) (time.Time, bool) {
	st, ok := ev.Columns[15].(trc.SystemTime)
	if !ok {
		return time.Time{}, false
	}
	return st.ToTime()
}

func containsInt(values []int, v int) bool {
	for _, x := range values {
		if x == v {
			return true
		}
	}
	return false
}

func containsString(values []string, v string) bool {
	for _, x := range values {
		if x == v {
			return true
		}
	}
	return false
}

// eventMatchesFilter применяет правила единой модели фильтров в памяти
// (file-mode): множественные SPID (колонка 12) и имена событий, точная
// процедура, полуинтервал [TimeFrom; TimeTo) по start_time (события без
// start_time не попадают в диапазон) и минимальная длительность.
func eventMatchesFilter(ev trc.TRCEvent, f trc.TRCEventFilter) bool {
	if len(f.SPIDs) > 0 {
		spid, ok := trc.EventSPID(ev)
		if !ok || !containsInt(f.SPIDs, spid) {
			return false
		}
	}
	if f.Procedure != "" && ev.Procedure != f.Procedure {
		return false
	}
	if len(f.EventNames) > 0 && !containsString(f.EventNames, ev.EventName) {
		return false
	}
	if f.TimeFrom != nil || f.TimeTo != nil {
		st, ok := eventStartTime(ev)
		if !ok {
			return false
		}
		if f.TimeFrom != nil && st.Before(*f.TimeFrom) {
			return false
		}
		if f.TimeTo != nil && !st.Before(*f.TimeTo) {
			return false
		}
	}
	if f.MinDurationMs != nil && ev.DurationMs < *f.MinDurationMs {
		return false
	}
	return true
}

// eventView строит короткое представление события file-mode; id — логический
// идентификатор (позиция в потоке + 1).
func eventView(ev trc.TRCEvent, id int64) TRCEventView {
	v := TRCEventView{
		ID:         id,
		EventClass: ev.EventClass,
		EventName:  ev.EventName,
		Procedure:  ev.Procedure,
		DurationMs: ev.DurationMs,
	}
	if spid, ok := trc.EventSPID(ev); ok {
		v.SPID = spid
	}
	if t, ok := eventStartTime(ev); ok {
		v.StartTime = &t
	}
	if t, ok := eventEndTime(ev); ok {
		v.EndTime = &t
	}
	return v
}

// trcEventViewsFromRows преобразует short-строки saved-session в представления.
func trcEventViewsFromRows(rows []trc.TRCEventRow) []TRCEventView {
	views := make([]TRCEventView, 0, len(rows))
	for _, r := range rows {
		views = append(views, TRCEventView{
			ID:         r.ID,
			EventClass: r.EventClass,
			EventName:  r.EventName,
			SPID:       r.SPID,
			Procedure:  r.Procedure,
			StartTime:  r.StartTime,
			EndTime:    r.EndTime,
			DurationMs: r.DurationMs,
		})
	}
	return views
}

// ExecuteEvents возвращает страницу событий с фильтрацией по правилам единой
// модели фильтров: saved-session — серверно (включая keyset-пагинацию и
// short-проекцию без params/columns), file-mode — эквивалентно в памяти с курсором
// EventIndex+1. filtered_count возвращается на каждой странице; total_count —
// только на первой (AfterID nil).
func ExecuteEvents(ctx context.Context, db *store.DB, p EventsParams) (*EventsResult, error) {
	limit := normalizeLimit(p.Limit)

	spids, err := normalizeSPIDs(p.SPIDs)
	if err != nil {
		return nil, err
	}
	eventNames, err := normalizeEventNames(p.EventNames)
	if err != nil {
		return nil, err
	}
	if err := validateTimeRange(p.TimeFrom, p.TimeTo); err != nil {
		return nil, err
	}
	if err := validateMinDuration(p.MinDurationMs); err != nil {
		return nil, err
	}
	if err := validateAfterID(p.AfterID); err != nil {
		return nil, err
	}
	short, err := normalizeEventsFormat(p.Format)
	if err != nil {
		return nil, err
	}

	f := trc.TRCEventFilter{
		SPIDs:         spids,
		Procedure:     p.Procedure,
		EventNames:    eventNames,
		TimeFrom:      p.TimeFrom,
		TimeTo:        p.TimeTo,
		MinDurationMs: p.MinDurationMs,
		AfterID:       p.AfterID,
	}
	result := &EventsResult{Short: short, Limit: limit}

	if p.Source.SessionID > 0 && db != nil {
		filteredCount, err := trc.LoadEventCountFiltered(ctx, db, p.Source.SessionID, f)
		if err != nil {
			return nil, err
		}
		result.FilteredCount = filteredCount
		if p.AfterID == nil {
			totalCount, err := trc.LoadEventCount(ctx, db, p.Source.SessionID)
			if err != nil {
				return nil, fmt.Errorf("failed to count events: %w", err)
			}
			result.TotalCount = &totalCount
		}
		if short {
			page, err := trc.LoadEventRowsFiltered(ctx, db, p.Source.SessionID, f, limit)
			if err != nil {
				return nil, err
			}
			result.Views = trcEventViewsFromRows(page.Rows)
			result.ReturnedCount = len(page.Rows)
			result.HasMore = page.HasMore
			result.NextAfterID = page.NextAfterID
			return result, nil
		}
		page, err := trc.LoadEventsFiltered(ctx, db, p.Source.SessionID, f, limit)
		if err != nil {
			return nil, err
		}
		result.Events = page.Events
		result.ReturnedCount = len(page.Events)
		result.HasMore = page.HasMore
		result.NextAfterID = page.NextAfterID
		return result, nil
	}

	// file-mode: логический ID события — позиция в потоке + 1.
	events, _, err := resolveSession(ctx, db, p.Source)
	if err != nil {
		return nil, err
	}
	matched := make([]int, 0)
	for i := range events {
		if eventMatchesFilter(events[i], f) {
			matched = append(matched, i)
		}
	}
	result.FilteredCount = len(matched)
	if p.AfterID == nil {
		total := len(events)
		result.TotalCount = &total
	}

	var after int64
	if p.AfterID != nil {
		after = *p.AfterID
	}
	pageIdx := make([]int, 0, limit+1)
	for _, i := range matched {
		if int64(i+1) <= after {
			continue
		}
		if len(pageIdx) > limit {
			break
		}
		pageIdx = append(pageIdx, i)
	}
	result.HasMore = len(pageIdx) > limit
	if result.HasMore {
		pageIdx = pageIdx[:limit]
		result.NextAfterID = int64(pageIdx[len(pageIdx)-1] + 1)
	}
	if short {
		for _, i := range pageIdx {
			result.Views = append(result.Views, eventView(events[i], int64(i+1)))
		}
	} else {
		for _, i := range pageIdx {
			ev := events[i]
			ev.StoreID = int64(i + 1)
			result.Events = append(result.Events, ev)
		}
	}
	result.ReturnedCount = len(pageIdx)
	return result, nil
}

func enrichProcedureAggregates(ctx context.Context, q trc.ProcedureLookup, aggs []trc.TRCProcAgg) {
	names := make([]string, 0, len(aggs))
	for _, agg := range aggs {
		names = append(names, agg.Procedure)
	}
	enrichMap := trc.EnrichProcedureNames(ctx, q, names)
	trc.EnrichAggregates(aggs, enrichMap)
}

// ExecuteProcedures агрегирует статистику по процедурам: saved-session —
// серверно (LoadProceduresAggregated), file-mode — в памяти с эквивалентными
// правилами (AggregateByProcedure).
func ExecuteProcedures(ctx context.Context, db *store.DB, p ProceduresParams) (*ProceduresResult, error) {
	spids, err := normalizeSPIDs(p.SPIDs)
	if err != nil {
		return nil, err
	}
	eventNames, err := normalizeEventNames(p.EventNames)
	if err != nil {
		return nil, err
	}
	top, err := normalizeTop(p.Top)
	if err != nil {
		return nil, err
	}
	sortBy, err := normalizeSortBy(p.SortBy)
	if err != nil {
		return nil, err
	}
	opts := trc.AggregateOptions{
		EventNames:  eventNames,
		SPIDs:       spids,
		GroupBySPID: p.GroupBySPID,
		SortBy:      sortBy,
		Top:         top,
	}

	if p.Source.SessionID > 0 && db != nil {
		aggs, err := trc.LoadProceduresAggregated(ctx, db, p.Source.SessionID, opts)
		if err != nil {
			return nil, err
		}
		if len(aggs) > 0 {
			q, err := queryWithProfile(ctx, db, p.DsinfoID)
			if err != nil {
				return nil, err
			}
			enrichProcedureAggregates(ctx, q, aggs)
		}
		result := &ProceduresResult{
			Procedures: aggs,
			Count:      len(aggs),
		}
		result.Warnings = query.CollectBranchWarnings(result)
		return result, nil
	}

	events, _, err := resolveSession(ctx, db, p.Source)
	if err != nil {
		return nil, err
	}
	aggs := trc.AggregateByProcedure(events, opts)
	if db != nil && len(aggs) > 0 {
		q, err := queryWithProfile(ctx, db, p.DsinfoID)
		if err != nil {
			return nil, err
		}
		enrichProcedureAggregates(ctx, q, aggs)
	}
	result := &ProceduresResult{
		Procedures: aggs,
		Count:      len(aggs),
	}
	result.Warnings = query.CollectBranchWarnings(result)
	return result, nil
}

// ExecuteTree строит деревья вызовов по SPID.
func ExecuteTree(ctx context.Context, db *store.DB, p TreeParams) (*TreeResult, error) {
	if p.Source.SessionID > 0 && db != nil {
		treeEvents, err := trc.LoadEventsForTree(ctx, db, p.Source.SessionID, p.SPID, p.MaxDepth, p.Limit, p.Procedure)
		if err != nil {
			return nil, err
		}
		trees := trc.BuildTrees(treeEvents)
		return &TreeResult{
			Trees:      trees,
			EventCount: len(treeEvents),
			SPID:       p.SPID,
		}, nil
	}

	events, _, err := resolveSession(ctx, db, p.Source)
	if err != nil {
		return nil, err
	}
	trees := trc.BuildTreesWithDepth(events, p.MaxDepth)
	if p.SPID > 0 {
		if t, ok := trees[p.SPID]; ok {
			trees = map[int][]*trc.TRCTreeNode{p.SPID: t}
		} else {
			trees = map[int][]*trc.TRCTreeNode{}
		}
	}
	trees = trc.FilterTreesByProcedure(trees, p.Procedure)
	trc.LimitTrees(trees, p.Limit)
	return &TreeResult{Trees: trees}, nil
}

// ExecuteErrors находит события с ошибками.
func ExecuteErrors(ctx context.Context, db *store.DB, p ErrorsParams) (*ErrorsResult, error) {
	limit := normalizeLimit(p.Limit)

	if p.Source.SessionID > 0 && db != nil {
		events, err := trc.LoadErrorEvents(ctx, db, p.Source.SessionID, limit)
		if err != nil {
			return nil, err
		}
		return &ErrorsResult{
			Events: events,
			Count:  len(events),
			Limit:  limit,
		}, nil
	}

	events, _, err := resolveSession(ctx, db, p.Source)
	if err != nil {
		return nil, err
	}
	var errs []trc.TRCEvent
	for _, ev := range events {
		if code, ok := ev.Columns[31].(int32); ok && code != 0 {
			errs = append(errs, ev)
		}
		if len(errs) >= limit {
			break
		}
	}
	return &ErrorsResult{
		Events: errs,
		Count:  len(errs),
		Limit:  limit,
	}, nil
}

// ExecuteSlow находит медленные события.
func ExecuteSlow(ctx context.Context, db *store.DB, p SlowParams) (*SlowResult, error) {
	threshold := p.ThresholdMs
	if threshold <= 0 {
		threshold = trc.GetSlowThresholdMs()
	}
	limit := normalizeLimit(p.Limit)

	if p.Source.SessionID > 0 && db != nil {
		events, err := trc.LoadSlowEvents(ctx, db, p.Source.SessionID, threshold, limit)
		if err != nil {
			return nil, err
		}
		return &SlowResult{
			Events:    events,
			Count:     len(events),
			Threshold: threshold,
			Limit:     limit,
		}, nil
	}

	events, _, err := resolveSession(ctx, db, p.Source)
	if err != nil {
		return nil, err
	}
	var slow []trc.TRCEvent
	for _, ev := range events {
		if ev.DurationMs >= int64(threshold) {
			slow = append(slow, ev)
		}
	}
	sort.Slice(slow, func(i, j int) bool { return slow[i].DurationMs > slow[j].DurationMs })
	if len(slow) > limit {
		slow = slow[:limit]
	}
	return &SlowResult{
		Events:    slow,
		Count:     len(slow),
		Threshold: threshold,
		Limit:     limit,
	}, nil
}

// ExecuteDelete удаляет сессию по ID либо все сессии с указанным именем.
func ExecuteDelete(ctx context.Context, db *store.DB, p DeleteParams) (*DeleteResult, error) {
	if p.SessionID > 0 && p.Name != "" {
		return nil, fmt.Errorf("session_id and name are mutually exclusive")
	}
	if p.SessionID <= 0 && p.Name == "" {
		return nil, fmt.Errorf("either session_id or name is required")
	}
	if db == nil {
		return nil, fmt.Errorf("database not available")
	}

	if p.SessionID > 0 {
		session, err := trc.GetSession(ctx, db, p.SessionID)
		if err != nil {
			return nil, fmt.Errorf("session %d not found: %w", p.SessionID, err)
		}
		if !p.Hard {
			// Общая сессия (use_count > 1): декремент, данные остаются.
			if remaining, ok, err := trc.ReleaseSession(ctx, db, p.SessionID); err != nil {
				return nil, err
			} else if ok {
				return &DeleteResult{
					Deleted:        false,
					Decremented:    true,
					SessionID:      p.SessionID,
					FilePath:       session.FilePath,
					DecrementedIDs: []int64{p.SessionID},
					UseCount:       remaining,
				}, nil
			}
		}
		updateDeleteProgress(p.Progress, 1, 1, p.SessionID)
		if err := trc.DeleteSession(ctx, db, p.SessionID); err != nil {
			return nil, err
		}
		return &DeleteResult{
			Deleted:      true,
			SessionID:    p.SessionID,
			FilePath:     session.FilePath,
			DeletedCount: 1,
			SessionIDs:   []int64{p.SessionID},
		}, nil
	}

	ids, err := trc.FindSessionIDsByName(ctx, db, p.Name)
	if err != nil {
		return nil, err
	}
	if len(ids) == 0 {
		return nil, fmt.Errorf("session with name %q not found", p.Name)
	}
	var singleFilePath string
	if len(ids) == 1 {
		if session, err := trc.GetSession(ctx, db, ids[0]); err == nil {
			singleFilePath = session.FilePath
		}
	}
	var deletedIDs, decrementedIDs []int64
	for i, id := range ids {
		// Sink обновляется перед итерацией: исход «декремент или удаление»
		// заранее неизвестен; при декременте операция мгновенная и завершается
		// до первого кадра тикера.
		updateDeleteProgress(p.Progress, i+1, len(ids), id)
		deleted, err := deleteOrRelease(ctx, db, id, p.Hard)
		if err != nil {
			return nil, err
		}
		if deleted {
			deletedIDs = append(deletedIDs, id)
		} else {
			decrementedIDs = append(decrementedIDs, id)
		}
	}
	result := &DeleteResult{
		Deleted:        len(deletedIDs) > 0,
		Decremented:    len(decrementedIDs) > 0,
		DeletedCount:   len(deletedIDs),
		SessionIDs:     deletedIDs,
		DecrementedIDs: decrementedIDs,
	}
	if len(ids) == 1 {
		result.SessionID = ids[0]
		result.FilePath = singleFilePath
		if len(decrementedIDs) == 1 {
			if session, err := trc.GetSession(ctx, db, ids[0]); err == nil {
				result.UseCount = session.UseCount
			}
		}
	}
	return result, nil
}

// deleteOrRelease обрабатывает одну сессию по правилам счётчика: без hard —
// декремент при use_count > 1 (deleted=false), иначе окончательное удаление
// (deleted=true). Помеченная как удаляемая сессия (deleting_since) всегда
// направляется в окончательное удаление: ReleaseSession не декрементирует
// помеченные (guard в store), прерванное удаление продолжается.
func deleteOrRelease(ctx context.Context, db *store.DB, sessionID int64, hard bool) (bool, error) {
	if !hard {
		if _, ok, err := trc.ReleaseSession(ctx, db, sessionID); err != nil {
			return false, err
		} else if ok {
			return false, nil
		}
	}
	return true, trc.DeleteSession(ctx, db, sessionID)
}

// updateDeleteProgress обновляет sink удаления/очистки (nil-sink — no-op).
func updateDeleteProgress(sink *trc.ProgressSink, idx, total int, id int64) {
	sink.Update(func(p *trc.LoadProgress) {
		p.Phase = "delete"
		p.SessionID = id
		p.SessionIndex = idx
		p.SessionTotal = total
	})
}

// ExecutePrune удаляет старые сессии: последние KeepLast либо старше KeepHours.
func ExecutePrune(ctx context.Context, db *store.DB, p PruneParams) (*PruneResult, error) {
	if p.KeepLast != nil && p.KeepHours != nil {
		return nil, fmt.Errorf("keep_last and keep_hours are mutually exclusive")
	}
	if p.KeepHours != nil && *p.KeepHours <= 0 {
		return nil, fmt.Errorf("keep_hours must be > 0")
	}
	if p.KeepLast != nil && *p.KeepLast < 0 {
		return nil, fmt.Errorf("keep_last must be >= 0")
	}
	if db == nil {
		return nil, fmt.Errorf("database not available")
	}

	if p.KeepHours != nil {
		cutoff := time.Now().Add(-time.Duration(*p.KeepHours) * time.Hour)
		deleted, err := trc.PruneSessionsOlderThanProgress(ctx, db, cutoff, func(idx, total int, id int64) {
			updateDeleteProgress(p.Progress, idx, total, id)
		})
		if err != nil {
			return nil, err
		}
		return &PruneResult{
			DeletedCount: int(deleted),
			KeptHours:    p.KeepHours,
			Cutoff:       &cutoff,
		}, nil
	}

	keepLast := 0
	if p.KeepLast != nil {
		keepLast = *p.KeepLast
	}
	if keepLast < 0 {
		return nil, fmt.Errorf("keep_last must be >= 0")
	}
	deleted, err := trc.PruneSessionsProgress(ctx, db, keepLast, func(idx, total int, id int64) {
		updateDeleteProgress(p.Progress, idx, total, id)
	})
	if err != nil {
		return nil, err
	}
	return &PruneResult{
		DeletedCount: int(deleted),
		KeptLast:     keepLast,
	}, nil
}

// FileExists проверяет существование файла.
func FileExists(path string) bool {
	_, err := os.Stat(path)
	return err == nil
}

// SessionWriteTargetCount оценивает число сессий, которые вызов удаления
// окончательно удалит, — для расчёта MCP-бюджета parse_timeout_sec × N.
// Оценка используется только для бюджета: решение «декремент или удаление»
// принимается атомарно при исполнении (ReleaseSession с guard
// deleting_since IS NULL / DeleteSession по актуальному состоянию строки),
// поэтому результат может измениться при гонке — это допустимо.
func SessionWriteTargetCount(ctx context.Context, db *store.DB, p DeleteParams) (int, error) {
	if p.SessionID > 0 && p.Name != "" {
		return 0, fmt.Errorf("session_id and name are mutually exclusive")
	}
	if p.SessionID <= 0 && p.Name == "" {
		return 0, fmt.Errorf("either session_id or name is required")
	}
	if db == nil {
		return 0, fmt.Errorf("database not available")
	}
	if p.SessionID > 0 {
		// Одна цель: либо быстрый декремент, либо окончательное удаление.
		return 1, nil
	}
	ids, err := trc.FindSessionIDsByName(ctx, db, p.Name)
	if err != nil {
		return 0, err
	}
	n := 0
	for _, id := range ids {
		session, err := trc.GetSession(ctx, db, id)
		if errors.Is(err, sql.ErrNoRows) {
			// Гонка «строка исчезла между поиском и чтением»: цель
			// отсутствует, планирование продолжается (CLI-путь такую
			// гонку переносит штатно — 0 строк не ошибка).
			continue
		}
		if err != nil {
			return 0, err
		}
		if p.Hard || session.Deleting || session.UseCount <= 1 {
			n++
		}
	}
	return n, nil
}

// PruneTargetCount возвращает число целей prune для MCP-бюджета:
// keep_hours — сессии старше cutoff плюс помеченные как удаляемые;
// keep_last > 0 — сессии вне «последних N непомеченных» плюс помеченные;
// keep_last = 0 — все сессии (TRUNCATE, мгновенно).
func PruneTargetCount(ctx context.Context, db *store.DB, p PruneParams) (int, error) {
	if p.KeepLast != nil && p.KeepHours != nil {
		return 0, fmt.Errorf("keep_last and keep_hours are mutually exclusive")
	}
	if p.KeepHours != nil && *p.KeepHours <= 0 {
		return 0, fmt.Errorf("keep_hours must be > 0")
	}
	if p.KeepLast != nil && *p.KeepLast < 0 {
		return 0, fmt.Errorf("keep_last must be >= 0")
	}
	if db == nil {
		return 0, fmt.Errorf("database not available")
	}

	if p.KeepHours != nil {
		cutoff := time.Now().Add(-time.Duration(*p.KeepHours) * time.Hour)
		ids, err := trc.FindPruneSessionIDsOlderThan(ctx, db, cutoff)
		if err != nil {
			return 0, err
		}
		return len(ids), nil
	}
	keepLast := 0
	if p.KeepLast != nil {
		keepLast = *p.KeepLast
	}
	if keepLast == 0 {
		var count int
		if err := db.QueryRowContext(ctx, `SELECT count(*) FROM trc_sessions`).Scan(&count); err != nil {
			return 0, fmt.Errorf("count trc_sessions: %w", err)
		}
		return count, nil
	}
	ids, err := trc.FindPruneSessionIDs(ctx, db, keepLast)
	if err != nil {
		return 0, err
	}
	return len(ids), nil
}

// ExecuteCompareProcedures сравнивает Top-N процедур focus SPID с теми же
// процедурами в peer SPID: saved-session — серверные агрегаты, file-mode —
// в памяти; результат собирается общей функцией CompareProceduresRows.
func ExecuteCompareProcedures(ctx context.Context, db *store.DB, p CompareParams) (*CompareResult, error) {
	if p.FocusSPID <= 0 {
		return nil, fmt.Errorf("focus_spid must be positive, got %d", p.FocusSPID)
	}
	peers, err := normalizeCompareSPIDs(p.FocusSPID, p.CompareSPIDs)
	if err != nil {
		return nil, err
	}
	eventNames, err := normalizeEventNames(p.EventNames)
	if err != nil {
		return nil, err
	}
	top, err := normalizeCompareTop(p.Top)
	if err != nil {
		return nil, err
	}
	sortBy, err := normalizeSortBy(p.SortBy)
	if err != nil {
		return nil, err
	}
	opts := trc.CompareOptions{
		FocusSPID:    p.FocusSPID,
		CompareSPIDs: peers,
		EventNames:   eventNames,
		Top:          top,
		SortBy:       sortBy,
	}

	var result trc.CompareResult
	var maxDuration int64
	if p.Source.SessionID > 0 && db != nil {
		all := append([]int{opts.FocusSPID}, opts.CompareSPIDs...)
		rows, err := trc.LoadProceduresAggregated(ctx, db, p.Source.SessionID, trc.AggregateOptions{
			EventNames:  opts.EventNames,
			SPIDs:       all,
			GroupBySPID: true,
		})
		if err != nil {
			return nil, err
		}
		result = trc.CompareProceduresRows(rows, opts)
		maxDuration, err = trc.LoadMaxDurationMs(ctx, db, p.Source.SessionID)
		if err != nil {
			return nil, err
		}
	} else {
		events, _, err := resolveSession(ctx, db, p.Source)
		if err != nil {
			return nil, err
		}
		result = trc.CompareProcedures(events, opts)
		maxDuration = trc.MaxDurationMsOfEvents(events)
	}

	warnings := []string{warningCompletedOnly, warningElapsedNested}
	if maxDuration == 0 {
		warnings = append(warnings, warningNoDurations)
	}
	return &CompareResult{CompareResult: result, Warnings: warnings}, nil
}

// ExecuteSpids возвращает сводку активности SPID без выгрузки сырых событий:
// saved-session — серверно, file-mode — в памяти.
func ExecuteSpids(ctx context.Context, db *store.DB, p SpidsParams) (*SpidsResult, error) {
	spids, err := normalizeSPIDs(p.SPIDs)
	if err != nil {
		return nil, err
	}
	if err := validateTimeRange(p.TimeFrom, p.TimeTo); err != nil {
		return nil, err
	}
	sortBy, err := normalizeSpidsSortBy(p.SortBy)
	if err != nil {
		return nil, err
	}
	limit := normalizeLimit(p.Limit)
	opts := trc.SpidsOptions{
		SPIDs:    spids,
		TimeFrom: p.TimeFrom,
		TimeTo:   p.TimeTo,
		SortBy:   sortBy,
		Limit:    limit,
	}

	var summaries []trc.SPIDSummary
	var maxDuration int64
	if p.Source.SessionID > 0 && db != nil {
		summaries, err = trc.LoadSPIDSummaries(ctx, db, p.Source.SessionID, opts)
		if err != nil {
			return nil, err
		}
		maxDuration, err = trc.LoadMaxDurationMs(ctx, db, p.Source.SessionID)
		if err != nil {
			return nil, err
		}
	} else {
		events, _, err := resolveSession(ctx, db, p.Source)
		if err != nil {
			return nil, err
		}
		summaries = trc.SummarizeSPIDs(events, opts)
		maxDuration = trc.MaxDurationMsOfEvents(events)
	}

	warnings := []string{warningUnfinishedHint}
	if maxDuration == 0 {
		warnings = append(warnings, warningNoDurations)
	}
	return &SpidsResult{Spids: summaries, Warnings: warnings}, nil
}
