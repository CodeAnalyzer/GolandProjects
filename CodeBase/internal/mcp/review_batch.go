package mcp

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"

	"github.com/codebase/internal/review"
	"github.com/codebase/internal/reviewsvc"
)

// minSeverityParamDescription — описание параметра min_severity в input-схемах
// MCP-инструментов review. Параметр является верхним порогом severity
// (finding.Severity <= N), а не нижним: чем меньше значение, тем строже фильтр.
const minSeverityParamDescription = "Top severity threshold to output: findings with severity <= N are returned (<=0 or omitted = 3, fine code; 1 = deploy stoppers only)"

// buildReviewSQLOptions извлекает и нормализует опции codebase_review_sql через
// общий reviewsvc.BuildOptions (как CLI и batch). Второе возвращаемое значение
// BuildOptions (rawRules для meta) одиночному ответу не нужно и игнорируется.
func buildReviewSQLOptions(args map[string]interface{}) (review.Options, error) {
	rulesRaw, err := optionalStringSlice(args, "rules")
	if err != nil {
		return review.Options{}, err
	}
	minSeverity, err := optionalInt(args, "min_severity")
	if err != nil {
		return review.Options{}, err
	}
	dsinfoID, err := optionalInt(args, "dsinfo_id")
	if err != nil {
		return review.Options{}, err
	}
	opts, _, err := reviewsvc.BuildOptions(rulesRaw, minSeverity, int64(dsinfoID))
	if err != nil {
		return review.Options{}, err
	}
	return opts, nil
}

// reviewBatchSchema — input-схема codebase_review_sql_batch.
func reviewBatchSchema() map[string]interface{} {
	s := objectSchema(map[string]interface{}{
		"files":        stringProp("Full path to the file list: UTF-8, one SQL file path (.sql or .h) per line; empty lines and # comments ignored; paired quotes trimmed; duplicates collapsed"),
		"output_path":  stringProp("Full path of the output JSON file (batch envelope); existing file is overwritten; parent directory must exist"),
		"rules":        stringSliceProp("Optional rule ids: " + review.RuleListString()),
		"min_severity": intProp(minSeverityParamDescription),
		"dsinfo_id":    intProp("Optional dsinfo profile id for foreign product branch resolution (0 = env/active chain)"),
	})
	s["required"] = []string{"files", "output_path"}
	return s
}

// reviewBatchInline — малый инлайн-ответ codebase_review_sql_batch: только
// счётчики и агрегаты; findings остаются в output-файле, пагинация не участвует.
type reviewBatchInline struct {
	Total      int                   `json:"total"`
	Succeeded  int                   `json:"succeeded"`
	Failed     int                   `json:"failed"`
	Findings   int                   `json:"findings"`
	ByRule     map[review.RuleID]int `json:"by_rule"`
	BySeverity map[int]int           `json:"by_severity"`
	OutputFile string                `json:"output_file"`
}

// buildReviewBatchInline собирает инлайн-ответ из BatchResult; nil-агрегаты
// нормализуются в пустые map (поля присутствуют в ответе всегда).
func buildReviewBatchInline(result *review.BatchResult, outputPath string) reviewBatchInline {
	byRule := result.Summary.ByRule
	if byRule == nil {
		byRule = map[review.RuleID]int{}
	}
	bySeverity := result.Summary.BySeverity
	if bySeverity == nil {
		bySeverity = map[int]int{}
	}
	return reviewBatchInline{
		Total:      result.Total,
		Succeeded:  result.Succeeded,
		Failed:     result.Failed,
		Findings:   len(result.Findings),
		ByRule:     byRule,
		BySeverity: bySeverity,
		OutputFile: outputPath,
	}
}

// ensureReviewBatchOutputDir проверяет существование родительского каталога
// output-файла до запуска проверки (операционная ошибка вызова).
func ensureReviewBatchOutputDir(outputPath string) error {
	parent := filepath.Dir(outputPath)
	info, err := os.Stat(parent)
	if err != nil {
		return fmt.Errorf("output directory does not exist: %s", parent)
	}
	if !info.IsDir() {
		return fmt.Errorf("output path parent is not a directory: %s", parent)
	}
	return nil
}

// writeReviewBatchOutput записывает batch-конверт в output-файл: UTF-8,
// MarshalIndent + завершающий перевод строки (как CLI writeJSON),
// существующий файл перезаписывается целиком.
func writeReviewBatchOutput(path string, envelope reviewsvc.BatchSuccessResponse) error {
	data, err := json.MarshalIndent(envelope, "", "  ")
	if err != nil {
		return err
	}
	data = append(data, '\n')
	return os.WriteFile(path, data, 0o644)
}
