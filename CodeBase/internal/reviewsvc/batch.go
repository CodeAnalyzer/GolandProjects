package reviewsvc

import (
	"github.com/codebase/internal/filelist"
	"github.com/codebase/internal/review"
)

// ResponseMeta — блок meta JSON-конверта review (одиночный и пакетный).
type ResponseMeta struct {
	Rules       []string `json:"rules,omitempty"`
	MinSeverity int      `json:"min_severity,omitempty"`
}

// BatchFiles — блок files пакетного JSON-конверта.
type BatchFiles struct {
	Total     int                      `json:"total"`
	Succeeded int                      `json:"succeeded"`
	Failed    int                      `json:"failed"`
	Results   []review.BatchFileResult `json:"results"`
}

// BatchSuccessResponse — пакетный JSON-конверт, единый для CLI
// (review --files --json) и MCP (codebase_review_sql_batch output-файл).
type BatchSuccessResponse struct {
	Success       bool             `json:"success"`
	FormatVersion string           `json:"format_version"`
	Command       string           `json:"command"`
	Mode          string           `json:"mode"`
	Count         int              `json:"count"`
	Items         []review.Finding `json:"items"`
	Summary       review.Summary   `json:"summary"`
	Files         BatchFiles       `json:"files"`
	Meta          ResponseMeta     `json:"meta"`
}

// NewReviewBatchResponse строит пакетный JSON-конверт из BatchResult.
// Нил-сlices нормализуются в пустые массивы (не null).
func NewReviewBatchResponse(result *review.BatchResult, rawRules []string, minSeverity int) BatchSuccessResponse {
	items := result.Findings
	if items == nil {
		items = []review.Finding{}
	}
	results := result.Files
	if results == nil {
		results = []review.BatchFileResult{}
	}
	return BatchSuccessResponse{
		Success:       result.Failed == 0,
		FormatVersion: "1.0",
		Command:       "review",
		Mode:          "batch",
		Count:         len(items),
		Items:         items,
		Summary:       result.Summary,
		Files: BatchFiles{
			Total:     result.Total,
			Succeeded: result.Succeeded,
			Failed:    result.Failed,
			Results:   results,
		},
		Meta: ResponseMeta{
			Rules:       rawRules,
			MinSeverity: minSeverity,
		},
	}
}

// BuildOptions строит review.Options из сырых аргументов CLI/MCP: валидация
// rules и нормализация min_severity <= 0 → SeverityFineCode. Возвращает
// нормализованные опции и исходный список rules для блока meta.
func BuildOptions(rawRules []string, minSeverity int, dsinfoID int64) (review.Options, []string, error) {
	rules, err := review.ValidateRuleIDs(rawRules)
	if err != nil {
		return review.Options{}, nil, err
	}
	if len(rules) == 0 {
		rules = nil
	}
	if minSeverity <= 0 {
		minSeverity = review.SeverityFineCode
	}
	return review.Options{Rules: rules, MinSeverity: minSeverity, DsinfoID: dsinfoID}, rawRules, nil
}

// ReadReviewFileList читает список путей для пакетного review: делегирует
// общему ридеру internal/filelist (формат един с update --files).
// Поведение сигнатуры не менялось: пустые строки и #-комментарии
// игнорируются, парные кавычки снимаются, дубликаты схлопываются
// с сохранением порядка первого вхождения.
func ReadReviewFileList(path string) ([]string, error) {
	return filelist.ReadFileList(path)
}
