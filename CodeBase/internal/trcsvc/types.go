package trcsvc

import (
	"encoding/json"
	"time"

	"github.com/codebase/internal/trc"
)

// SessionSource — источник данных: saved session или file parse.
type SessionSource struct {
	SessionID int64
	FilePath  string
}

// ParseOptions — параметры парсинга; Name — явно заданное имя сессии.
// Progress — необязательный sink прогресса (nil — без учёта, например MCP).
type ParseOptions struct {
	Name     string
	Progress *trc.ProgressSink
}

// DeleteParams — параметры удаления: ровно один из SessionID/Name.
type DeleteParams struct {
	SessionID int64
	Name      string
	// Hard — окончательное удаление мимо счётчика использования.
	Hard bool
	// Progress — необязательный sink прогресса (nil — MCP/без прогресса).
	Progress *trc.ProgressSink
}

// PruneParams — параметры очистки: KeepLast и KeepHours взаимоисключающие.
// nil означает, что аргумент не передан.
type PruneParams struct {
	KeepLast  *int
	KeepHours *int
	// Progress — необязательный sink прогресса (nil — MCP/без прогресса).
	Progress *trc.ProgressSink
}

// ParseResult — результат парсинга TRC-файла.
// ParseResult — результат парсинга с сохранением в БД.
type ParseResult struct {
	SessionID   int64  `json:"session_id"`
	TotalEvents int    `json:"total_events"`
	Warning     string `json:"warning,omitempty"`
	// UseCount — актуальное значение счётчика использования сессии
	// (fresh-парсинг = 1, reuse — после инкремента; 0 при недоступной БД).
	UseCount int `json:"use_count"`
}

// SummaryResult — статистика по сессии.
type SummaryResult struct {
	// TotalEvents — число событий. Для сессии с непустым file_hash —
	// значение из строки сессии (без пересчёта count(*)); для сессии без
	// хеша (legacy/обрывок) — фактический подсчёт. nil — число недостоверно
	// и не выдаётся (сессия помечена как удаляемая, удаление могло быть
	// прервано на середине).
	TotalEvents *int             `json:"total_events,omitempty"`
	Header      *trc.TraceHeader `json:"header"`
	Session     *trc.TRCSession  `json:"session,omitempty"`
	// Deleting/DeletingSince — статус возобновляемого удаления сессии
	// (deleting_since в строке сессии). Для помеченной сессии total_events
	// недостоверен и не выдаётся как фактический.
	Deleting      bool       `json:"deleting"`
	DeletingSince *time.Time `json:"deleting_since,omitempty"`
}

// TRCEventView — компактное представление события в ответе (format=short):
// без params и columns. ID совпадает с id события в format=full.
type TRCEventView struct {
	ID         int64      `json:"id"`
	EventClass int        `json:"event_class"`
	EventName  string     `json:"event_name"`
	SPID       int        `json:"spid,omitempty"`
	Procedure  string     `json:"procedure,omitempty"`
	StartTime  *time.Time `json:"start_time,omitempty"`
	EndTime    *time.Time `json:"end_time,omitempty"`
	DurationMs int64      `json:"duration_ms"`
}

// EventsResult — результат ExecuteEvents. Full-формат возвращает доменные
// trc.TRCEvent (включая params/columns) в Events; short-формат — TRCEventView
// в Views. TotalCount устанавливается только на первой странице (AfterID nil);
// на страницах продолжения поле отсутствует в JSON.
type EventsResult struct {
	Events        []trc.TRCEvent
	Views         []TRCEventView
	Short         bool
	TotalCount    *int
	FilteredCount int
	ReturnedCount int
	Limit         int
	HasMore       bool
	NextAfterID   int64
}

// MarshalJSON сериализует результат: ключ events содержит доменные события
// (full) или компактные представления (short); next_after_id отсутствует при
// HasMore=false или пустой странице; total_count — только на первой странице.
func (r EventsResult) MarshalJSON() ([]byte, error) {
	out := struct {
		Events        interface{} `json:"events"`
		TotalCount    *int        `json:"total_count,omitempty"`
		FilteredCount int         `json:"filtered_count"`
		ReturnedCount int         `json:"returned_count"`
		Limit         int         `json:"limit"`
		HasMore       bool        `json:"has_more"`
		NextAfterID   int64       `json:"next_after_id,omitempty"`
	}{
		TotalCount:    r.TotalCount,
		FilteredCount: r.FilteredCount,
		ReturnedCount: r.ReturnedCount,
		Limit:         r.Limit,
		HasMore:       r.HasMore,
		NextAfterID:   r.NextAfterID,
	}
	if r.Short {
		if r.Views == nil {
			out.Events = []TRCEventView{}
		} else {
			out.Events = r.Views
		}
	} else {
		if r.Events == nil {
			out.Events = []trc.TRCEvent{}
		} else {
			out.Events = r.Events
		}
	}
	return json.Marshal(out)
}

// ProceduresResult — агрегация по процедурам.
type ProceduresResult struct {
	Procedures []trc.TRCProcAgg `json:"procedures"`
	Count      int              `json:"count"`
	Warnings   []string         `json:"warnings,omitempty"`
}

// TreeResult — деревья вызовов по SPID.
type TreeResult struct {
	Trees      map[int][]*trc.TRCTreeNode `json:"trees"`
	EventCount int                        `json:"event_count,omitempty"`
	SPID       int                        `json:"spid,omitempty"`
}

// ErrorsResult — события с ошибками.
type ErrorsResult struct {
	Events []trc.TRCEvent `json:"events"`
	Count  int            `json:"count"`
	Limit  int            `json:"limit"`
}

// SlowResult — медленные события.
type SlowResult struct {
	Events    []trc.TRCEvent `json:"events"`
	Count     int            `json:"count"`
	Threshold int            `json:"threshold"`
	Limit     int            `json:"limit"`
}

// ListResult — список сессий.
type ListResult struct {
	Sessions []trc.TRCSession `json:"sessions"`
}

// DeleteResult — результат удаления. Deleted/SessionIDs — окончательно
// удалённые; Decremented/DecrementedIDs — декрементированные (use_count > 1,
// сессия сохранена и остаётся переиспользуемой); UseCount — остаток после
// декремента (одиночный случай).
type DeleteResult struct {
	Deleted        bool    `json:"deleted"`
	Decremented    bool    `json:"decremented"`
	SessionID      int64   `json:"session_id"`
	FilePath       string  `json:"file_path,omitempty"`
	DeletedCount   int     `json:"deleted_count"`
	SessionIDs     []int64 `json:"session_ids,omitempty"`
	DecrementedIDs []int64 `json:"decremented_ids,omitempty"`
	UseCount       int     `json:"use_count,omitempty"`
}

// PruneResult — результат очистки.
type PruneResult struct {
	DeletedCount int        `json:"deleted_count"`
	KeptLast     int        `json:"kept_last"`
	KeptHours    *int       `json:"kept_hours"`
	Cutoff       *time.Time `json:"cutoff"`
}

// --- Параметры функций ---

// EventsParams — параметры для ExecuteEvents. SPIDs/EventNames — канонические
// массивы (legacy scalar-алиасы нормализуются на границе CLI/MCP); Format —
// "" или "full" (default) / "short"; AfterID — keyset-курсор предыдущей
// страницы (nil = первая страница).
type EventsParams struct {
	Source        SessionSource
	SPIDs         []int
	Procedure     string
	EventNames    []string
	TimeFrom      *time.Time
	TimeTo        *time.Time
	MinDurationMs *int64
	AfterID       *int64
	Format        string
	Limit         int
}

// ProceduresParams — параметры для ExecuteProcedures. Отсутствие EventNames
// означает агрегацию только SP:Completed (текущее поведение); Top 0 = все
// процедуры; SortBy: total_ms (default), avg_ms, max_ms, count.
type ProceduresParams struct {
	Source      SessionSource
	SPIDs       []int
	EventNames  []string
	Top         int
	SortBy      string
	GroupBySPID bool
	DsinfoID    int64
}

// TreeParams — параметры для ExecuteTree.
type TreeParams struct {
	Source    SessionSource
	SPID      int
	MaxDepth  int
	Limit     int
	Procedure string
}

// SlowParams — параметры для ExecuteSlow.
type SlowParams struct {
	Source      SessionSource
	ThresholdMs int
	Limit       int
}

// ErrorsParams — параметры для ExecuteErrors.
type ErrorsParams struct {
	Source SessionSource
	Limit  int
}

// CompareParams — параметры ExecuteCompareProcedures: focus_spid определяет
// Top-N, compare_spids — peer-список (focus удаляется при нормализации),
// event_names при nil — SP:Completed, top default 20 max 100.
type CompareParams struct {
	Source       SessionSource
	FocusSPID    int
	CompareSPIDs []int
	EventNames   []string
	Top          int
	SortBy       string
}

// CompareResult — сравнение focus/peer с предупреждениями контракта.
type CompareResult struct {
	trc.CompareResult
	Warnings []string `json:"warnings"`
}

// SpidsParams — параметры ExecuteSpids: опциональный фильтр подмножества,
// временной полуинтервал, сортировка (default event_count), limit default 100.
type SpidsParams struct {
	Source   SessionSource
	SPIDs    []int
	TimeFrom *time.Time
	TimeTo   *time.Time
	SortBy   string
	Limit    int
}

// SpidsResult — сводка активности SPID с предупреждениями.
type SpidsResult struct {
	Spids    []trc.SPIDSummary `json:"spids"`
	Warnings []string          `json:"warnings"`
}

// Предупреждения контрактов compare/spids.
const (
	warningCompletedOnly  = "Only completed events are included; unfinished calls are absent"
	warningElapsedNested  = "Elapsed totals include child execution time and are not wall-clock totals"
	warningNoDurations    = "Trace has no duration data (captured without Duration column); duration metrics are unavailable — use count-based metrics instead"
	warningUnfinishedHint = "Absence of SQL:BatchCompleted does not prove that a SPID is unfinished"
)
