package reviewsvc

import (
	"bufio"
	"fmt"
	"os"
	"path/filepath"
	"strings"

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

// ReadReviewFileList читает список путей (UTF-8, один путь на строку).
// Пустые строки и #-комментарии игнорируются, парные кавычки снимаются,
// дубликаты схлопываются с сохранением порядка первого вхождения.
func ReadReviewFileList(path string) ([]string, error) {
	file, err := os.Open(path)
	if err != nil {
		return nil, fmt.Errorf("read file list %s: %w", path, err)
	}
	defer file.Close()

	scanner := bufio.NewScanner(file)
	scanner.Buffer(make([]byte, 0, 64*1024), 1024*1024)
	seen := make(map[string]struct{})
	paths := make([]string, 0)
	first := true
	for scanner.Scan() {
		line := scanner.Text()
		if first {
			line = strings.TrimPrefix(line, "\ufeff")
			first = false
		}
		line = strings.TrimSpace(line)
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		line = trimPairedQuotes(line)
		if line == "" {
			continue
		}
		// Дедуп согласован с индексным lookup'ом (LOWER(path)): регистр и
		// сепараторы Windows/Linux не должны давать две проверки одного файла.
		key := strings.ToLower(filepath.ToSlash(line))
		if _, ok := seen[key]; ok {
			continue
		}
		seen[key] = struct{}{}
		paths = append(paths, line)
	}
	if err := scanner.Err(); err != nil {
		return nil, fmt.Errorf("read file list %s: %w", path, err)
	}
	return paths, nil
}

func trimPairedQuotes(value string) string {
	if len(value) < 2 {
		return value
	}
	if value[0] == value[len(value)-1] && (value[0] == '"' || value[0] == '\'') {
		return strings.TrimSpace(value[1 : len(value)-1])
	}
	return value
}
