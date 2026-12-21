package mcp

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"reflect"
	"strconv"
	"time"

	"github.com/codebase/internal/config"
	"github.com/codebase/internal/dsinfosvc"
	"github.com/codebase/internal/query"
	"github.com/codebase/internal/querysvc"
	"github.com/codebase/internal/review"
	"github.com/codebase/internal/reviewsvc"
	"github.com/codebase/internal/rtisvc"
	"github.com/codebase/internal/specsvc"
	"github.com/codebase/internal/store"
	"github.com/codebase/internal/systemsvc"
	"github.com/codebase/internal/trcsvc"
)

type toolHandler func(ctx context.Context, args map[string]interface{}) (interface{}, error)

type registeredTool struct {
	Definition toolDefinition
	Handler    toolHandler
}

// optionalStringSlice извлекает обязательный строгий string-массив: элементы
// не-строки и пустые строки — ошибки с индексом элемента.
func optionalStringSlice(args map[string]interface{}, key string) ([]string, error) {
	value, ok := args[key]
	if !ok || value == nil {
		return nil, nil
	}
	items, ok := value.([]interface{})
	if !ok {
		return nil, fmt.Errorf("argument %s must be string array", key)
	}
	result := make([]string, 0, len(items))
	for i, item := range items {
		text, ok := item.(string)
		if !ok {
			return nil, fmt.Errorf("argument %s[%d] must be string", key, i)
		}
		if text == "" {
			return nil, fmt.Errorf("argument %s[%d] must be non-empty string", key, i)
		}
		result = append(result, text)
	}
	return result, nil
}

// optionalIntSlice извлекает строгий integer-массив: каждый элемент проходит
// integer-валидацию (без дробных и переполнения), ошибка содержит индекс.
func optionalIntSlice(args map[string]interface{}, key string) ([]int, error) {
	value, ok := args[key]
	if !ok || value == nil {
		return nil, nil
	}
	items, ok := value.([]interface{})
	if !ok {
		return nil, fmt.Errorf("argument %s must be integer array", key)
	}
	result := make([]int, 0, len(items))
	for i, item := range items {
		n, err := integerValue(item, fmt.Sprintf("%s[%d]", key, i), strconv.IntSize)
		if err != nil {
			return nil, err
		}
		result = append(result, int(n))
	}
	return result, nil
}

// optionalInt64Ptr извлекает optional int64 как указатель: nil, когда аргумент
// отсутствует (отличие отсутствия от явного нуля).
func optionalInt64Ptr(args map[string]interface{}, key string) (*int64, error) {
	value, ok := args[key]
	if !ok || value == nil {
		return nil, nil
	}
	n, err := integerValue(value, key, 64)
	if err != nil {
		return nil, err
	}
	return &n, nil
}

// optionalRFC3339 парсит optional timestamp строго в RFC3339.
func optionalRFC3339(args map[string]interface{}, key string) (*time.Time, error) {
	v, err := optionalString(args, key)
	if err != nil {
		return nil, err
	}
	if v == "" {
		return nil, nil
	}
	t, perr := time.Parse(time.RFC3339, v)
	if perr != nil {
		return nil, fmt.Errorf("invalid %s (expected RFC3339): %w", key, perr)
	}
	return &t, nil
}

// rejectScalarArrayConflict запрещает одновременную передачу legacy scalar
// и канонического array-параметра.
func rejectScalarArrayConflict(args map[string]interface{}, scalarKey, arrayKey string) error {
	sv, sok := args[scalarKey]
	sok = sok && sv != nil
	av, aok := args[arrayKey]
	aok = aok && av != nil
	if sok && aok {
		return fmt.Errorf("arguments %s and %s are mutually exclusive: use %s", scalarKey, arrayKey, arrayKey)
	}
	return nil
}

func integerValue(value interface{}, key string, bitSize int) (int64, error) {
	min := -float64(uint64(1) << (bitSize - 1))
	max := float64(uint64(1) << (bitSize - 1))
	var n int64
	switch v := value.(type) {
	case int:
		n = int64(v)
	case int64:
		n = v
	case float64:
		if math.IsNaN(v) || math.IsInf(v, 0) || math.Trunc(v) != v {
			return 0, fmt.Errorf("argument %s must be integer", key)
		}
		if v < min || v >= max {
			return 0, fmt.Errorf("argument %s is out of range", key)
		}
		return int64(v), nil
	default:
		return 0, fmt.Errorf("argument %s must be integer", key)
	}
	if bitSize < 64 && (float64(n) < min || float64(n) >= max) {
		return 0, fmt.Errorf("argument %s is out of range", key)
	}
	return n, nil
}

func optionalInt(args map[string]interface{}, key string) (int, error) {
	value, ok := args[key]
	if !ok || value == nil {
		return 0, nil
	}
	n, err := integerValue(value, key, strconv.IntSize)
	return int(n), err
}

func requiredInt(args map[string]interface{}, key string) (int, error) {
	value, ok := args[key]
	if !ok || value == nil {
		return 0, fmt.Errorf("missing required argument: %s", key)
	}
	n, err := integerValue(value, key, strconv.IntSize)
	return int(n), err
}

var toolRegistry = buildToolRegistry(nil)

// baseTools — инструменты, доступные во всех профилях.
var baseTools = map[string]bool{
	"codebase_ping":      true,
	"codebase_health":    true,
	"codebase_stats":     true,
	"codebase_read_more": true,
	"dsinfo_parse":       true,
	"dsinfo_list":        true,
	"dsinfo_show":        true,
	"dsinfo_delete":      true,
	"dsinfo_use":         true,
}

// queryTools — codebase_query_* инструменты.
var queryTools = map[string]bool{
	"codebase_query_symbol":          true,
	"codebase_query_table":           true,
	"codebase_query_table_schema":    true,
	"codebase_query_table_index":     true,
	"codebase_query_procedure":       true,
	"codebase_query_callers":         true,
	"codebase_query_methods":         true,
	"codebase_query_method":          true,
	"codebase_query_form":            true,
	"codebase_query_form_component":  true,
	"codebase_query_sql_fragment":    true,
	"codebase_query_relations":       true,
	"codebase_query_inspect":         true,
	"codebase_query_js_function":     true,
	"codebase_query_smf_instrument":  true,
	"codebase_query_smf_type":        true,
	"codebase_query_report_form":     true,
	"codebase_query_report_field":    true,
	"codebase_query_report_param":    true,
	"codebase_query_vb_function":     true,
	"codebase_query_api_contract":    true,
	"codebase_query_api_table":       true,
	"codebase_query_api_table_index": true,
	"codebase_query_api_param":       true,
	"codebase_query_api_impl":        true,
	"codebase_query_api_publishers":  true,
	"codebase_query_api_consumers":   true,
	"codebase_query_desc_search":     true,
	"codebase_query_retcode":         true,
}

// rtiTools — codebase_rti_* инструменты.
var rtiTools = map[string]bool{
	"codebase_rti_parse":       true,
	"codebase_rti_list":        true,
	"codebase_rti_summary":     true,
	"codebase_rti_tree":        true,
	"codebase_rti_errors":      true,
	"codebase_rti_slow":        true,
	"codebase_rti_details":     true,
	"codebase_rti_delete":      true,
	"codebase_rti_prune":       true,
	"codebase_rti_blog":        true,
	"codebase_rti_client_tree": true,
	"codebase_rti_timeline":    true,
}

// trcTools — codebase_trc_* инструменты.
var trcTools = map[string]bool{
	"codebase_trc_parse":              true,
	"codebase_trc_list":               true,
	"codebase_trc_summary":            true,
	"codebase_trc_events":             true,
	"codebase_trc_procedures":         true,
	"codebase_trc_compare_procedures": true,
	"codebase_trc_spids":              true,
	"codebase_trc_tree":               true,
	"codebase_trc_errors":             true,
	"codebase_trc_slow":               true,
	"codebase_trc_delete":             true,
	"codebase_trc_prune":              true,
}

// reviewTools — codebase_review_sql и codebase_review_sql_batch инструменты.
var reviewTools = map[string]bool{
	"codebase_review_sql":       true,
	"codebase_review_sql_batch": true,
}

// specTools — codebase_query_spec_* инструменты.
var specTools = map[string]bool{
	"codebase_query_spec_search":   true,
	"codebase_query_spec_by_code":  true,
	"codebase_query_spec_deps":     true,
	"codebase_query_spec_usecase":  true,
	"codebase_query_spec_coverage": true,
	"codebase_query_spec_history":  true,
	"codebase_query_spec_config":   true,
}

// profileToolSets — маппинг профиль → whitelist имён инструментов.
var profileToolSets = map[string]map[string]bool{
	"query":  mergeMaps(baseTools, mergeMaps(queryTools, specTools)),
	"rti":    mergeMaps(baseTools, rtiTools),
	"trc":    mergeMaps(baseTools, trcTools),
	"review": mergeMaps(baseTools, reviewTools),
}

// ValidProfiles возвращает список имён валидных профилей.
func ValidProfiles() []string {
	profiles := make([]string, 0, len(profileToolSets))
	for name := range profileToolSets {
		profiles = append(profiles, name)
	}
	return profiles
}

// mergeMaps объединяет две map[string]bool в новую.
func mergeMaps(a, b map[string]bool) map[string]bool {
	result := make(map[string]bool, len(a)+len(b))
	for k, v := range a {
		result[k] = v
	}
	for k, v := range b {
		result[k] = v
	}
	return result
}

// buildToolRegistryForProfile возвращает registry, отфильтрованный по профилю.
// При пустом profile — все инструменты (buildToolRegistry).
// При известном profile — только инструменты из whitelist.
// При неизвестном profile — ошибка.
func buildToolRegistryForProfile(db *store.DB, profile string) (map[string]registeredTool, error) {
	full := buildToolRegistry(db)
	if profile == "" {
		return full, nil
	}
	whitelist, ok := profileToolSets[profile]
	if !ok {
		return nil, fmt.Errorf("unknown profile %q, valid profiles: %v", profile, ValidProfiles())
	}
	filtered := make(map[string]registeredTool, len(whitelist))
	for name, rt := range full {
		if whitelist[name] {
			filtered[name] = rt
		}
	}
	return filtered, nil
}

func buildToolRegistry(db *store.DB) map[string]registeredTool {
	registry := map[string]registeredTool{
		"codebase_read_more": {
			Definition: toolDefinition{
				Name: "codebase_read_more",
				Description: "Read the next chunk of a paginated MCP response. " +
					"Use this when a previous tool response starts with '⚠️ PAGINATED RESPONSE'. " +
					"Copy the continuation_id and chunk number from the '👉 Call' hint. " +
					"Repeat until you see '✅ FINAL CHUNK'.",
				InputSchema: func() map[string]interface{} {
					s := objectSchema(map[string]interface{}{
						"continuation_id": stringProp("Continuation ID from the paginated response header"),
						"chunk":           intProp("Chunk number to read (as shown in the 👉 hint)"),
					})
					s["required"] = []string{"continuation_id", "chunk"}
					return s
				}(),
			},
			Handler: func(ctx context.Context, args map[string]interface{}) (interface{}, error) {
				id, err := requiredString(args, "continuation_id")
				if err != nil {
					return nil, err
				}
				chunk, err := requiredInt(args, "chunk")
				if err != nil {
					return nil, err
				}
				return globalPages.readChunk(id, chunk)
			},
		},
		"codebase_ping": {
			Definition: toolDefinition{
				Name:        "codebase_ping",
				Description: "Verify that the MCP transport and codebase server process are alive. Use this as a first step to confirm the server is reachable before calling any other tool.",
				InputSchema: objectSchema(map[string]interface{}{}),
			},
			Handler: func(ctx context.Context, args map[string]interface{}) (interface{}, error) {
				return map[string]interface{}{"ok": true, "service": "codebase-mcp"}, nil
			},
		},
		"codebase_health": {
			Definition: toolDefinition{
				Name:        "codebase_health",
				Description: "Check whether the CodeBase index database is connected and ready to serve queries. Returns status, DB connection info, and two informational sections: storage (dead tuples and autovacuum threshold fill for churn tables such as relations) and stats_epoch (server start time, last stats reset, unclean restart flag). Use before running queries if you are unsure whether the index is available.",
				InputSchema: objectSchema(map[string]interface{}{}),
			},
			Handler: func(ctx context.Context, args map[string]interface{}) (interface{}, error) {
				return systemsvc.ExecuteHealth(db)
			},
		},
		"codebase_stats": {
			Definition: toolDefinition{
				Name:        "codebase_stats",
				Description: "Return index statistics: total counts of indexed files, SQL procedures, tables, PAS methods, JS/VB functions, DFM forms, SMF instruments, API contracts, report forms, and relations. Use to understand the scope of the indexed codebase.",
				InputSchema: objectSchema(map[string]interface{}{}),
			},
			Handler: func(ctx context.Context, args map[string]interface{}) (interface{}, error) {
				return systemsvc.ExecuteStats(db)
			},
		},
		"codebase_review_sql": {
			Definition: toolDefinition{Name: "codebase_review_sql", Description: "Run static analysis (lint) checks on a single SQL file (.sql or .h) and return a list of findings with rule ID, severity, line number and message. Requires absolute file path. Available rule IDs: " + review.RuleListString() + ". Omit rules to run all enabled rules.", InputSchema: objectSchema(map[string]interface{}{"file_path": stringProp("Full path to SQL file (.sql or .h)"), "rules": map[string]interface{}{"type": "array", "description": "Optional rule ids", "items": map[string]interface{}{"type": "string"}}, "min_severity": intProp("Minimum severity"), "dsinfo_id": intProp("Optional dsinfo profile id for foreign product branch resolution (0 = env/active chain)")})},
			Handler: func(ctx context.Context, args map[string]interface{}) (interface{}, error) {
				filePath, err := requiredString(args, "file_path")
				if err != nil {
					return nil, err
				}
				rulesRaw, err := optionalStringSlice(args, "rules")
				if err != nil {
					return nil, err
				}
				minSeverity, err := optionalInt(args, "min_severity")
				if err != nil {
					return nil, err
				}
				dsinfoID, err := optionalInt(args, "dsinfo_id")
				if err != nil {
					return nil, err
				}
				rules, err := review.ValidateRuleIDs(rulesRaw)
				if err != nil {
					return nil, err
				}
				opts := review.Options{Rules: rules, MinSeverity: minSeverity, DsinfoID: int64(dsinfoID)}
				if db != nil {
					return reviewsvc.ExecuteWithCtx(ctx, db, filePath, opts, nil)
				}
				return reviewsvc.Execute(filePath, opts, nil)
			},
		},
		"codebase_review_sql_batch": {
			Definition: toolDefinition{
				Name: "codebase_review_sql_batch",
				Description: "Run static analysis (lint) checks on a batch of SQL files (.sql or .h) listed in a file. " +
					"'files' is a path to the file list: UTF-8, one SQL file path per line; empty lines and # comments ignored; paired quotes trimmed; duplicates collapsed. " +
					"The full batch JSON envelope (success, format_version, command, mode=\"batch\", count, items, summary, files, meta — CLI review --files compatible) is written to 'output_path' as UTF-8 pretty-printed JSON; an existing file is overwritten; the parent directory must exist. " +
					"Per-file errors are reported as data (failed counter, status=\"error\" in files.results), not as tool errors. " +
					"The tool response is small: total, succeeded, failed, findings (count), by_rule, by_severity, output_file — findings are NOT returned inline, read the output file for them. " +
					"Call timeout scales as review_timeout_sec × number of files in the list; for corpora of thousands of files prefer CLI 'review --files'. " +
					"Available rule IDs: " + review.RuleListString() + ". Omit rules to run all enabled rules.",
				InputSchema: reviewBatchSchema(),
			},
			Handler: func(ctx context.Context, args map[string]interface{}) (interface{}, error) {
				filesPath, err := requiredString(args, "files")
				if err != nil {
					return nil, err
				}
				outputPath, err := requiredString(args, "output_path")
				if err != nil {
					return nil, err
				}
				rulesRaw, err := optionalStringSlice(args, "rules")
				if err != nil {
					return nil, err
				}
				minSeverity, err := optionalInt(args, "min_severity")
				if err != nil {
					return nil, err
				}
				dsinfoID, err := optionalInt(args, "dsinfo_id")
				if err != nil {
					return nil, err
				}

				paths, err := reviewsvc.ReadReviewFileList(filesPath)
				if err != nil {
					return nil, fmt.Errorf("read file list: %v", err)
				}
				if len(paths) == 0 {
					return nil, fmt.Errorf("file list is empty: %s", filesPath)
				}
				if err := ensureReviewBatchOutputDir(outputPath); err != nil {
					return nil, err
				}

				// Динамический таймаут: review_timeout_sec × N (N — файлов
				// после разбора списка); 0 — без ограничения. Статическая
				// обёртка timeoutForTool для этого инструмента отключена.
				if timeout := reviewBatchTimeout(config.Get(), len(paths)); timeout > 0 {
					var cancel context.CancelFunc
					ctx, cancel = context.WithTimeout(ctx, timeout)
					defer cancel()
				}

				opts, rawRules, err := reviewsvc.BuildOptions(rulesRaw, minSeverity, int64(dsinfoID))
				if err != nil {
					return nil, err
				}

				var result *review.BatchResult
				if db != nil {
					result, err = reviewsvc.ExecuteBatchWithCtx(ctx, db, paths, opts, review.BatchHooks{})
				} else {
					result, err = reviewsvc.ExecuteBatchCtx(ctx, paths, opts, review.BatchHooks{})
				}
				if err != nil {
					return nil, err
				}

				envelope := reviewsvc.NewReviewBatchResponse(result, rawRules, opts.MinSeverity)
				if err := writeReviewBatchOutput(outputPath, envelope); err != nil {
					return nil, fmt.Errorf("write output %s: %v", outputPath, err)
				}
				return buildReviewBatchInline(result, outputPath), nil
			},
		},
		"codebase_query_symbol": {
			Definition: toolDefinition{Name: "codebase_query_symbol", Description: "Search the unified symbols index by name across all indexed entity types (SQL, PAS, DFM, JS, SMF, reports, DSArchitect XML, OpenSpec). Use 'type' to narrow to a specific entity type. Canonical types: procedure, table, index, column_definition, define, unit, class, method, function, constant, form, component, report_form, report_param, vb_function, smf_instrument, api_business_object, api_table, api_table_index, api_param, spec_capability, spec_change, spec_requirement, spec_usecase, service, event, callback_event, used_service, xml. Relations-style aliases are also accepted: sql_procedure→procedure, sql_table→table, pas_method→method, js_function→function, dfm_form→form, dfm_component→component; alias api_contract expands to all four API contract kinds (service, event, callback_event, used_service). Type matching is case-insensitive and ignores surrounding whitespace; an unknown type returns an error listing valid values. Set like=true for partial name match. Prefer this tool for initial discovery when you do not know the exact entity type.", InputSchema: querySchema("name", stringProp("Symbol name"), map[string]interface{}{"type": stringProp("Symbol type: canonical (procedure, method, form, ...) or alias (sql_procedure, api_contract, ...)"), "like": boolProp("Use partial match"), "limit": intProp("Max results")})},
			Handler: func(ctx context.Context, args map[string]interface{}) (interface{}, error) {
				name, err := requiredString(args, "name")
				if err != nil {
					return nil, err
				}
				typeName, _ := optionalString(args, "type")
				like, _ := optionalBool(args, "like")
				limit := optionalLimit(args)
				return runQueryOpt(ctx, db, args, func(q *query.Query) (interface{}, error) {
					return q.SearchSymbol(ctx, name, typeName, like, limit)
				})
			},
		},
		"codebase_query_table": {
			Definition: toolDefinition{Name: "codebase_query_table", Description: "Search SQL tables by table name. Returns table name, file path, line number and definition metadata. Use when you need to find a specific DB table definition or check if a table exists in the index.", InputSchema: querySchema("name", stringProp("Table name"), map[string]interface{}{"like": boolProp("Use partial match"), "limit": intProp("Max results")})},
			Handler: func(ctx context.Context, args map[string]interface{}) (interface{}, error) {
				name, err := requiredString(args, "name")
				if err != nil {
					return nil, err
				}
				like, _ := optionalBool(args, "like")
				limit := optionalLimit(args)
				return runQueryOpt(ctx, db, args, func(q *query.Query) (interface{}, error) {
					return q.SearchTable(ctx, name, like, limit)
				})
			},
		},
		"codebase_query_table_schema": {
			Definition: toolDefinition{Name: "codebase_query_table_schema", Description: "Return the column definitions (schema) for a SQL table: column name, data type, nullability, default value, line number. Use when you need to inspect table structure or check column data types for impact analysis or type compatibility review.", InputSchema: querySchema("name", stringProp("Table name"), map[string]interface{}{"limit": intProp("Max results")})},
			Handler: func(ctx context.Context, args map[string]interface{}) (interface{}, error) {
				name, err := requiredString(args, "name")
				if err != nil {
					return nil, err
				}
				limit := optionalLimit(args)
				return runQueryOpt(ctx, db, args, func(q *query.Query) (interface{}, error) {
					return q.SearchTableSchema(ctx, name, limit)
				})
			},
		},
		"codebase_query_table_index": {
			Definition: toolDefinition{Name: "codebase_query_table_index", Description: "Search SQL index definitions by index name or table name. Returns index name, table name, index fields, index type (clustered/nonclustered), uniqueness flag and file location. Use when analysing query performance hints or verifying that expected indexes exist.", InputSchema: querySchema("name", stringProp("Table/index name"), map[string]interface{}{"like": boolProp("Use partial match"), "limit": intProp("Max results")})},
			Handler: func(ctx context.Context, args map[string]interface{}) (interface{}, error) {
				name, err := requiredString(args, "name")
				if err != nil {
					return nil, err
				}
				like, _ := optionalBool(args, "like")
				limit := optionalLimit(args)
				return runQueryOpt(ctx, db, args, func(q *query.Query) (interface{}, error) {
					return q.SearchSQLTableIndex(ctx, name, like, limit)
				})
			},
		},
		"codebase_query_procedure": {
			Definition: toolDefinition{Name: "codebase_query_procedure", Description: "Get detailed information about a SQL stored procedure by exact name: file path, line range, parameter list with data types and default values, and the full body text. Use when you need to inspect a specific procedure's signature or source code. For fuzzy search use codebase_query_symbol with type='sql_procedure'.", InputSchema: querySchema("name", stringProp("Procedure name"), map[string]interface{}{})},
			Handler: func(ctx context.Context, args map[string]interface{}) (interface{}, error) {
				name, err := requiredString(args, "name")
				if err != nil {
					return nil, err
				}
				return runQueryOpt(ctx, db, args, func(q *query.Query) (interface{}, error) {
					return querysvc.ProcedureResultItems(q.GetProcedureResult(ctx, name))
				})
			},
		},
		"codebase_query_callers": {
			Definition: toolDefinition{Name: "codebase_query_callers", Description: "Find all callers of a SQL stored procedure. Returns direct callers (sql_procedure, pas_method, js_function, report_form, vb_function, query_fragment) and indirect callers up to 2 hops via calls_procedure/dispatches_to/dispatches_to_subscriber chains. Use for impact analysis: who calls this procedure and what code will be affected by its change.", InputSchema: querySchema("procedure", stringProp("Procedure name"), map[string]interface{}{"limit": intProp("Max results")})},
			Handler: func(ctx context.Context, args map[string]interface{}) (interface{}, error) {
				name, err := requiredString(args, "procedure")
				if err != nil {
					return nil, err
				}
				limit := optionalLimit(args)
				return runQueryOptPlain(db, func(q *query.Query) (interface{}, error) {
					return q.FindCallers(ctx, name, limit)
				})
			},
		},
		"codebase_query_methods": {
			Definition: toolDefinition{Name: "codebase_query_methods", Description: "Find all PAS (Delphi/Pascal) methods that reference a specific SQL table through their query fragments. Returns method name, class name, unit name, file path and line number. Use for DB impact analysis: which Object Pascal code reads/writes this table.", InputSchema: querySchema("table", stringProp("Table name"), map[string]interface{}{"limit": intProp("Max results")})},
			Handler: func(ctx context.Context, args map[string]interface{}) (interface{}, error) {
				table, err := requiredString(args, "table")
				if err != nil {
					return nil, err
				}
				limit := optionalLimit(args)
				return runQueryOpt(ctx, db, args, func(q *query.Query) (interface{}, error) {
					return q.FindMethodsByTable(ctx, table, limit)
				})
			},
		},
		"codebase_query_method": {
			Definition: toolDefinition{Name: "codebase_query_method", Description: "Search PAS (Delphi/Pascal) methods by method name. Returns method name, class name, unit name, file path and line number. Set like=true for partial match. Use when navigating Object Pascal source code or finding all implementations of a method name pattern.", InputSchema: querySchema("name", stringProp("Method name"), map[string]interface{}{"like": boolProp("Use partial match"), "limit": intProp("Max results")})},
			Handler: func(ctx context.Context, args map[string]interface{}) (interface{}, error) {
				name, err := requiredString(args, "name")
				if err != nil {
					return nil, err
				}
				like, _ := optionalBool(args, "like")
				limit := optionalLimit(args)
				return runQueryOpt(ctx, db, args, func(q *query.Query) (interface{}, error) {
					return q.FindPASMethodsByName(ctx, name, like, limit)
				})
			},
		},
		"codebase_query_form": {
			Definition: toolDefinition{Name: "codebase_query_form", Description: "Search DFM (Delphi Form) definitions by form name. Returns form name, class name, caption, file path and line range. Use when looking for a UI form definition in a Delphi codebase.", InputSchema: querySchema("name", stringProp("Form name"), map[string]interface{}{"like": boolProp("Use partial match"), "limit": intProp("Max results")})},
			Handler: func(ctx context.Context, args map[string]interface{}) (interface{}, error) {
				name, err := requiredString(args, "name")
				if err != nil {
					return nil, err
				}
				like, _ := optionalBool(args, "like")
				limit := optionalLimit(args)
				return runQueryOpt(ctx, db, args, func(q *query.Query) (interface{}, error) {
					return q.SearchDFMForm(ctx, name, like, limit)
				})
			},
		},
		"codebase_query_form_component": {
			Definition: toolDefinition{Name: "codebase_query_form_component", Description: "Search DFM form components (buttons, grids, datasources, etc.) by component name. Returns component name, component type, parent form name, file path and line number. Use when locating a specific UI control within Delphi forms.", InputSchema: querySchema("name", stringProp("Component name"), map[string]interface{}{"like": boolProp("Use partial match"), "limit": intProp("Max results")})},
			Handler: func(ctx context.Context, args map[string]interface{}) (interface{}, error) {
				name, err := requiredString(args, "name")
				if err != nil {
					return nil, err
				}
				like, _ := optionalBool(args, "like")
				limit := optionalLimit(args)
				return runQueryOpt(ctx, db, args, func(q *query.Query) (interface{}, error) {
					return q.SearchDFMComponent(ctx, name, like, limit)
				})
			},
		},
		"codebase_query_sql_fragment": {
			Definition: toolDefinition{Name: "codebase_query_sql_fragment", Description: "Search indexed SQL query fragments (inline SQL embedded in PAS/JS/VB/SMF/DFM source files) by text content. Returns an object {items, truncated, hint}: items are fragments (fragment text, parent entity, file path, line number); truncated=true means the candidate set hit the sql_fragment_match_cap limit — refine the pattern to see all matches. Use when looking for ad-hoc queries that reference a table or procedure name but are not standalone SQL procedures.", InputSchema: querySchema("text", stringProp("Text fragment"), map[string]interface{}{"limit": intProp("Max results")})},
			Handler: func(ctx context.Context, args map[string]interface{}) (interface{}, error) {
				text, err := requiredString(args, "text")
				if err != nil {
					return nil, err
				}
				limit := optionalLimit(args)
				return runQueryOpt(ctx, db, args, func(q *query.Query) (interface{}, error) {
					fragments, truncated, err := q.SearchQueryFragment(ctx, text, limit)
					if err != nil {
						return nil, err
					}
					if fragments == nil {
						fragments = []query.QueryFragmentResult{}
					}
					output := &query.QueryFragmentSearchOutput{Items: fragments, Truncated: truncated}
					if truncated {
						output.Hint = query.QueryFragmentTruncatedHint
					}
					return output, nil
				})
			},
		},
		"codebase_query_relations": {
			Definition: toolDefinition{Name: "codebase_query_relations", Description: "Search the dependency/relation graph by source entity, target entity, and/or relation type. All parameters are optional but at least one must be provided. Entity types: sql_procedure, sql_table, query_fragment, pas_method, dfm_form, js_function, smf_instrument, api_contract, report_form, report_field, report_param, vb_function, spec_capability, spec_change, spec_requirement, spec_scenario, spec_usecase. API-contract kind types (service, event, callback_event, used_service) are accepted as aliases of api_contract. Relation types: builds_query, calls_procedure, change_modifies, deletes_from, depends_on_capability, dispatches_to, dispatches_to_subscriber, executes_contract, executes_query, has_field, has_param, implements_contract, inserts_into, publishes_event, references_code, references_table, selects_from, subscribes_to_event, updates, usecase_involves, uses_param. Unknown type values are rejected with the list of valid values. Use for arbitrary graph traversal when the dedicated tools (callers, methods, api_*) do not cover the needed relation type.", InputSchema: objectSchema(map[string]interface{}{"source_type": stringProp("Source entity type"), "source_name": stringProp("Source entity name"), "target_type": stringProp("Target entity type"), "target_name": stringProp("Target entity name"), "relation_type": stringProp("Relation type"), "limit": intProp("Max results")})},
			Handler: func(ctx context.Context, args map[string]interface{}) (interface{}, error) {
				sourceType, _ := optionalString(args, "source_type")
				sourceName, _ := optionalString(args, "source_name")
				targetType, _ := optionalString(args, "target_type")
				targetName, _ := optionalString(args, "target_name")
				relationType, _ := optionalString(args, "relation_type")
				limit := optionalLimit(args)
				return runQueryOptPlain(db, func(q *query.Query) (interface{}, error) {
					return q.SearchRelations(ctx, sourceType, sourceName, targetType, targetName, relationType, limit)
				})
			},
		},
		"codebase_query_inspect": {
			Definition: toolDefinition{Name: "codebase_query_inspect", Description: "Deep-inspect a symbol by name: find the symbol, then fetch all incoming and outgoing relations in the dependency graph, and collect neighboring symbols. Returns symbol metadata plus full relation context (incoming, outgoing, neighbors). The 'type' parameter follows the same vocabulary as codebase_query_symbol: canonical symbol types (procedure, table, method, function, form, component, service, ...) plus relations-style aliases (sql_procedure, pas_method, js_function, dfm_form, dfm_component, api_contract); an unknown type returns an error listing valid values. Use this as an all-in-one exploration starting point when you need to understand both what a symbol does and how it is connected. Differs from codebase_query_symbol (returns only symbol metadata) and codebase_query_relations (requires explicit entity IDs/types).", InputSchema: querySchema("name", stringProp("Symbol name"), map[string]interface{}{"type": stringProp("Symbol type: canonical (procedure, method, form, ...) or alias (sql_procedure, api_contract, ...)"), "limit": intProp("Max results")})},
			Handler: func(ctx context.Context, args map[string]interface{}) (interface{}, error) {
				name, err := requiredString(args, "name")
				if err != nil {
					return nil, err
				}
				typeName, _ := optionalString(args, "type")
				limit := optionalLimit(args)
				return runQueryOptPlain(db, func(q *query.Query) (interface{}, error) {
					return querysvc.RunInspectQuery(ctx, q, name, typeName, limit)
				})
			},
		},
		"codebase_query_js_function": {
			Definition: toolDefinition{Name: "codebase_query_js_function", Description: "Search JavaScript functions indexed from JS/SMF source files by function name. Returns function name, file path and line number. Set like=true for partial match. Use when tracing client-side or scenario (SMF) logic.", InputSchema: querySchema("name", stringProp("Function name"), map[string]interface{}{"like": boolProp("Use partial match"), "limit": intProp("Max results")})},
			Handler: func(ctx context.Context, args map[string]interface{}) (interface{}, error) {
				name, err := requiredString(args, "name")
				if err != nil {
					return nil, err
				}
				like, _ := optionalBool(args, "like")
				limit := optionalLimit(args)
				return runQueryOpt(ctx, db, args, func(q *query.Query) (interface{}, error) {
					return q.SearchJSFunction(ctx, name, like, limit)
				})
			},
		},
		"codebase_query_smf_instrument": {
			Definition: toolDefinition{Name: "codebase_query_smf_instrument", Description: "Search SMF (Scenario/Workflow) instruments by instrument name. Returns instrument name, scenario type, file path and line number. Set like=true for partial match. Use when exploring business process automation scenarios in Diasoft 5NT.", InputSchema: querySchema("name", stringProp("Instrument name"), map[string]interface{}{"like": boolProp("Use partial match"), "limit": intProp("Max results")})},
			Handler: func(ctx context.Context, args map[string]interface{}) (interface{}, error) {
				name, err := requiredString(args, "name")
				if err != nil {
					return nil, err
				}
				like, _ := optionalBool(args, "like")
				limit := optionalLimit(args)
				return runQueryOpt(ctx, db, args, func(q *query.Query) (interface{}, error) {
					return q.SearchSMFInstrument(ctx, name, like, limit)
				})
			},
		},
		"codebase_query_smf_type": {
			Definition: toolDefinition{Name: "codebase_query_smf_type", Description: "Search SMF (Scenario/Workflow) instruments filtered by scenario type string. Returns all instruments matching the given type. Use when you need to enumerate all scenarios of a given process category rather than searching by name.", InputSchema: querySchema("type", stringProp("Scenario type"), map[string]interface{}{"limit": intProp("Max results")})},
			Handler: func(ctx context.Context, args map[string]interface{}) (interface{}, error) {
				smfType, err := requiredString(args, "type")
				if err != nil {
					return nil, err
				}
				limit := optionalLimit(args)
				return runQueryOpt(ctx, db, args, func(q *query.Query) (interface{}, error) {
					return q.SearchSMFByType(ctx, smfType, limit)
				})
			},
		},
		"codebase_query_report_form": {
			Definition: toolDefinition{Name: "codebase_query_report_form", Description: "Search report definitions (TPR/RPT report forms) by report name. Returns report name, report type, file path and line range. Set like=true for partial match. Use when locating a report template or analysing report dependencies.", InputSchema: querySchema("name", stringProp("Report form name"), map[string]interface{}{"like": boolProp("Use partial match"), "limit": intProp("Max results")})},
			Handler: func(ctx context.Context, args map[string]interface{}) (interface{}, error) {
				name, err := requiredString(args, "name")
				if err != nil {
					return nil, err
				}
				like, _ := optionalBool(args, "like")
				limit := optionalLimit(args)
				return runQueryOpt(ctx, db, args, func(q *query.Query) (interface{}, error) {
					return q.SearchReportForm(ctx, name, like, limit)
				})
			},
		},
		"codebase_query_report_field": {
			Definition: toolDefinition{Name: "codebase_query_report_field", Description: "Search report field definitions by field name across all indexed report forms. Returns field name, data type, parent report name, file path and line number. Use when checking what fields a report exposes or when tracing a column name across reports.", InputSchema: querySchema("name", stringProp("Report field name"), map[string]interface{}{"like": boolProp("Use partial match"), "limit": intProp("Max results")})},
			Handler: func(ctx context.Context, args map[string]interface{}) (interface{}, error) {
				name, err := requiredString(args, "name")
				if err != nil {
					return nil, err
				}
				like, _ := optionalBool(args, "like")
				limit := optionalLimit(args)
				return runQueryOpt(ctx, db, args, func(q *query.Query) (interface{}, error) {
					return q.SearchReportField(ctx, name, like, limit)
				})
			},
		},
		"codebase_query_report_param": {
			Definition: toolDefinition{Name: "codebase_query_report_param", Description: "Search report parameter definitions by parameter name across all indexed report forms. Returns parameter name, data type, parent report name, file path and line number. Use when verifying which parameters a report accepts or finding reports that use a specific parameter.", InputSchema: querySchema("name", stringProp("Report param name"), map[string]interface{}{"like": boolProp("Use partial match"), "limit": intProp("Max results")})},
			Handler: func(ctx context.Context, args map[string]interface{}) (interface{}, error) {
				name, err := requiredString(args, "name")
				if err != nil {
					return nil, err
				}
				like, _ := optionalBool(args, "like")
				limit := optionalLimit(args)
				return runQueryOpt(ctx, db, args, func(q *query.Query) (interface{}, error) {
					return q.SearchReportParam(ctx, name, like, limit)
				})
			},
		},
		"codebase_query_vb_function": {
			Definition: toolDefinition{Name: "codebase_query_vb_function", Description: "Search VBA/VBScript functions indexed from report source files by function name. Returns function name, parent report form, file path and line number. Set like=true for partial match. Use when tracing report calculation logic written in Visual Basic.", InputSchema: querySchema("name", stringProp("Function name"), map[string]interface{}{"like": boolProp("Use partial match"), "limit": intProp("Max results")})},
			Handler: func(ctx context.Context, args map[string]interface{}) (interface{}, error) {
				name, err := requiredString(args, "name")
				if err != nil {
					return nil, err
				}
				like, _ := optionalBool(args, "like")
				limit := optionalLimit(args)
				return runQueryOpt(ctx, db, args, func(q *query.Query) (interface{}, error) {
					return q.SearchVBFunction(ctx, name, like, limit)
				})
			},
		},
		"codebase_query_api_contract": {
			Definition: toolDefinition{Name: "codebase_query_api_contract", Description: "Search Diasoft API contracts by contract name. Returns contract name, contract kind (service, event, callback_event, used_service), file path and line number. Set like=true for partial match. Use as the entry point when exploring inter-module API surface.", InputSchema: querySchema("name", stringProp("Contract name"), map[string]interface{}{"like": boolProp("Use partial match"), "limit": intProp("Max results")})},
			Handler: func(ctx context.Context, args map[string]interface{}) (interface{}, error) {
				name, err := requiredString(args, "name")
				if err != nil {
					return nil, err
				}
				like, _ := optionalBool(args, "like")
				limit := optionalLimit(args)
				return runQueryOpt(ctx, db, args, func(q *query.Query) (interface{}, error) {
					return q.SearchAPIContract(ctx, name, like, limit)
				})
			},
		},
		"codebase_query_api_table": {
			Definition: toolDefinition{Name: "codebase_query_api_table", Description: "Search tables declared inside Diasoft API contracts by table name. Returns table name, column list, parent contract name, file path and line number. Use when you need to inspect the data structure that an API contract operates on.", InputSchema: querySchema("name", stringProp("Table name"), map[string]interface{}{"like": boolProp("Use partial match"), "limit": intProp("Max results")})},
			Handler: func(ctx context.Context, args map[string]interface{}) (interface{}, error) {
				name, err := requiredString(args, "name")
				if err != nil {
					return nil, err
				}
				like, _ := optionalBool(args, "like")
				limit := optionalLimit(args)
				return runQueryOpt(ctx, db, args, func(q *query.Query) (interface{}, error) {
					return q.SearchAPITable(ctx, name, like, limit)
				})
			},
		},
		"codebase_query_api_table_index": {
			Definition: toolDefinition{Name: "codebase_query_api_table_index", Description: "Search index definitions declared inside Diasoft API contracts by index or table name. Returns index name, table name, fields and parent contract. Use when verifying API-level index expectations versus actual DB indexes.", InputSchema: querySchema("name", stringProp("Table/index name"), map[string]interface{}{"like": boolProp("Use partial match"), "limit": intProp("Max results")})},
			Handler: func(ctx context.Context, args map[string]interface{}) (interface{}, error) {
				name, err := requiredString(args, "name")
				if err != nil {
					return nil, err
				}
				like, _ := optionalBool(args, "like")
				limit := optionalLimit(args)
				return runQueryOpt(ctx, db, args, func(q *query.Query) (interface{}, error) {
					return q.SearchAPITableIndex(ctx, name, like, limit)
				})
			},
		},
		"codebase_query_api_param": {
			Definition: toolDefinition{Name: "codebase_query_api_param", Description: "Search parameters declared in Diasoft API contracts by parameter name. Returns parameter name, data type, direction, parent contract name, file path and line number. Use when checking the API signature or finding contracts that expose a specific parameter.", InputSchema: querySchema("name", stringProp("Param name"), map[string]interface{}{"like": boolProp("Use partial match"), "limit": intProp("Max results")})},
			Handler: func(ctx context.Context, args map[string]interface{}) (interface{}, error) {
				name, err := requiredString(args, "name")
				if err != nil {
					return nil, err
				}
				like, _ := optionalBool(args, "like")
				limit := optionalLimit(args)
				return runQueryOpt(ctx, db, args, func(q *query.Query) (interface{}, error) {
					return q.SearchAPIParam(ctx, name, like, limit)
				})
			},
		},
		"codebase_query_api_impl": {
			Definition: toolDefinition{Name: "codebase_query_api_impl", Description: "Find SQL stored procedures that implement a given API contract (relation type implements_contract). Returns direct and indirect (via calls_procedure/dispatches_to) implementing procedures with file paths. Use when you need to find the server-side SQL implementation behind an API contract name.", InputSchema: querySchema("name", stringProp("Contract name"), map[string]interface{}{"limit": intProp("Max results")})},
			Handler: func(ctx context.Context, args map[string]interface{}) (interface{}, error) {
				name, err := requiredString(args, "name")
				if err != nil {
					return nil, err
				}
				limit := optionalLimit(args)
				return runQueryOpt(ctx, db, args, func(q *query.Query) (interface{}, error) {
					return q.SearchAPIImplementations(ctx, name, limit)
				})
			},
		},
		"codebase_query_api_publishers": {
			Definition: toolDefinition{Name: "codebase_query_api_publishers", Description: "Find SQL stored procedures that publish (raise) a given API event contract (relation type publishes_event) and callback contracts that subscribe to it. Returns direct and indirect publishers with file paths. Use when tracing the origin of an event in the Diasoft API event bus.", InputSchema: querySchema("event", stringProp("Event name"), map[string]interface{}{"limit": intProp("Max results")})},
			Handler: func(ctx context.Context, args map[string]interface{}) (interface{}, error) {
				eventName, err := requiredString(args, "event")
				if err != nil {
					return nil, err
				}
				limit := optionalLimit(args)
				return runQueryOpt(ctx, db, args, func(q *query.Query) (interface{}, error) {
					return q.SearchAPIPublishers(ctx, eventName, limit)
				})
			},
		},
		"codebase_query_api_consumers": {
			Definition: toolDefinition{Name: "codebase_query_api_consumers", Description: "Find SQL stored procedures that consume (call via exec_contract) a given API service contract (relation type executes_contract). Returns direct and indirect consumers with file paths. Use when analysing which modules depend on a given API service and would be affected by its change.", InputSchema: querySchema("name", stringProp("Contract name"), map[string]interface{}{"limit": intProp("Max results")})},
			Handler: func(ctx context.Context, args map[string]interface{}) (interface{}, error) {
				name, err := requiredString(args, "name")
				if err != nil {
					return nil, err
				}
				limit := optionalLimit(args)
				return runQueryOpt(ctx, db, args, func(q *query.Query) (interface{}, error) {
					return q.SearchAPIConsumers(ctx, name, limit)
				})
			},
		},
		"codebase_query_desc_search": {
			Definition: toolDefinition{Name: "codebase_query_desc_search", Description: "Full-text search over human-readable descriptions: SQL procedure header comments and API contract ShortDescription/FullDescription. Name matches rank above description matches (weights A/B, russian config). A procedure implementing a contract with a non-empty description is represented by the contract row (kind=service). Use as the entry point for domain questions in natural language ('how is X implemented', 'where is the entry point').", InputSchema: querySchema("text", stringProp("Search text (natural language, Russian)"), map[string]interface{}{"kind": stringSliceProp("Filter by kind: procedure, service, event, callback_event, used_service (repeatable)"), "limit": intProp("Max results")})},
			Handler: func(ctx context.Context, args map[string]interface{}) (interface{}, error) {
				text, err := requiredString(args, "text")
				if err != nil {
					return nil, err
				}
				kinds, err := optionalStringSlice(args, "kind")
				if err != nil {
					return nil, err
				}
				limit := optionalLimit(args)
				return runQueryOpt(ctx, db, args, func(q *query.Query) (interface{}, error) {
					return q.SearchDescriptions(ctx, text, kinds, limit)
				})
			},
		},
		"codebase_query_retcode": {
			Definition: toolDefinition{Name: "codebase_query_retcode", Description: "Look up return code descriptions from ds_return_codes. Supports two modes: (1) search by ret_code (integer) — returns a single match with message, proc_name, module_id; (2) search by message text fragment (string, case-insensitive ILIKE) — returns all matching codes. Use when you need to decode a numeric return value from a stored procedure or find which error code corresponds to an error message.", InputSchema: objectSchema(map[string]interface{}{"ret_code": intProp("Return code to look up (exact match)"), "message": stringProp("Message text fragment to search (case-insensitive partial match)"), "limit": intProp("Max results for message search (default 50)")})},
			Handler: func(ctx context.Context, args map[string]interface{}) (interface{}, error) {
				return runQueryOpt(ctx, db, args, func(q *query.Query) (interface{}, error) {
					retCode, err := optionalInt64(args, "ret_code")
					if err != nil {
						return nil, err
					}
					if retCode != 0 {
						r, err := q.LookupRetCode(ctx, retCode)
						if err != nil {
							return nil, err
						}
						if r == nil {
							return []interface{}{}, nil
						}
						return r, nil
					}
					msgPattern, err := optionalString(args, "message")
					if err != nil {
						return nil, err
					}
					if msgPattern == "" {
						return nil, fmt.Errorf("either ret_code or message is required")
					}
					limit := optionalLimit(args)
					return q.LookupRetCodeByMessage(ctx, msgPattern, limit)
				})
			},
		},
		"codebase_rti_parse": {
			Definition: toolDefinition{Name: "codebase_rti_parse", Description: "Parse an RTI trace log file and save the session to the database. Returns summary statistics (total calls, errors, max nest level, top slowest calls) and the saved session ID. Optional name sets the session name; by default the parsed file name is used. Use this as the first step before querying RTI data via other rti tools.", InputSchema: objectSchema(map[string]interface{}{"file_path": stringProp("Absolute path to .rti file"), "name": stringProp("Optional session name (default: file name)")})},
			Handler: func(ctx context.Context, args map[string]interface{}) (interface{}, error) {
				filePath, err := requiredString(args, "file_path")
				if err != nil {
					return nil, err
				}
				name, err := optionalString(args, "name")
				if err != nil {
					return nil, err
				}
				return rtisvc.ExecuteParse(ctx, db, filePath, rtisvc.ParseOptions{Name: name})
			},
		},
		"codebase_rti_list": {
			Definition: toolDefinition{Name: "codebase_rti_list", Description: "List saved RTI parsing sessions from the database, ordered by most recent first. Returns session ID, session name, file path, call counts, error counts, file size, and parse timestamp. Sessions with an interrupted deletion are shown with deleting=true and deleting_since.", InputSchema: objectSchema(map[string]interface{}{"limit": intProp("Max sessions to return (default 20)")})},
			Handler: func(ctx context.Context, args map[string]interface{}) (interface{}, error) {
				limit := optionalLimit(args)
				return rtisvc.ExecuteList(ctx, db, limit)
			},
		},
		"codebase_rti_summary": {
			Definition: toolDefinition{Name: "codebase_rti_summary", Description: "Get summary statistics for an RTI session: total calls, errors, max nest level, unparsed lines, top 10 slowest calls. Requires either a saved session ID or a file path to parse on the fly. For a session marked as deleting, the response includes deleting=true and deleting_since, and aggregates may be incomplete.", InputSchema: objectSchema(map[string]interface{}{"session_id": intProp("Saved session ID"), "file_path": stringProp("Or: path to .rti file to parse on the fly")})},
			Handler: func(ctx context.Context, args map[string]interface{}) (interface{}, error) {
				sessionID, _ := optionalInt64(args, "session_id")
				filePath, _ := optionalString(args, "file_path")
				return rtisvc.ExecuteSummary(ctx, db, rtisvc.SessionSource{SessionID: sessionID, FilePath: filePath})
			},
		},
		"codebase_rti_tree": {
			Definition: toolDefinition{Name: "codebase_rti_tree", Description: "Build and return a call tree from an RTI session. The tree shows nested procedure calls with elapsed time, return values, module info, and source file locations (enriched from CodeBase index). If procedure is omitted, auto-selects the root call with the most descendants.", InputSchema: objectSchema(map[string]interface{}{"session_id": intProp("Saved session ID"), "file_path": stringProp("Or: path to .rti file"), "procedure": stringProp("Root procedure name (default: auto-select)"), "max_depth": intProp("Max tree depth (0 = unlimited)"), "dsinfo_id": intProp("Deployment profile id for enrichment (falls back to env/active profile)")})},
			Handler: func(ctx context.Context, args map[string]interface{}) (interface{}, error) {
				procName, _ := optionalString(args, "procedure")
				maxDepth, _ := optionalInt(args, "max_depth")
				sessionID, _ := optionalInt64(args, "session_id")
				filePath, _ := optionalString(args, "file_path")
				dsinfoID, dsinfoErr := optionalInt(args, "dsinfo_id")
				if dsinfoErr != nil {
					return nil, dsinfoErr
				}
				result, err := rtisvc.ExecuteTree(ctx, db, rtisvc.TreeParams{
					Source:    rtisvc.SessionSource{SessionID: sessionID, FilePath: filePath},
					Procedure: procName,
					MaxDepth:  maxDepth,
					DsinfoID:  int64(dsinfoID),
				})
				if err != nil {
					return nil, err
				}
				if result.Tree == nil {
					return nil, fmt.Errorf("procedure %q not found in RTI log", procName)
				}
				return result, nil
			},
		},
		"codebase_rti_errors": {
			Definition: toolDefinition{Name: "codebase_rti_errors", Description: "Find all calls with non-zero RetVal in an RTI session. Returns server errors (procedure name, line number, return value, error context, elapsed time, nest level, module info, error code description, source file) and client errors (ClassName.MethodName, error text, source file from CodeBase enrichment).", InputSchema: objectSchema(map[string]interface{}{"session_id": intProp("Saved session ID"), "file_path": stringProp("Or: path to .rti file"), "limit": intProp("Maximum number of errors to return (default 100, max 1000)"), "dsinfo_id": intProp("Deployment profile id for enrichment (falls back to env/active profile)")})},
			Handler: func(ctx context.Context, args map[string]interface{}) (interface{}, error) {
				limit, _ := optionalInt(args, "limit")
				sessionID, _ := optionalInt64(args, "session_id")
				filePath, _ := optionalString(args, "file_path")
				dsinfoID, dsinfoErr := optionalInt(args, "dsinfo_id")
				if dsinfoErr != nil {
					return nil, dsinfoErr
				}
				return rtisvc.ExecuteErrors(ctx, db, rtisvc.ErrorsParams{
					Source:   rtisvc.SessionSource{SessionID: sessionID, FilePath: filePath},
					Limit:    limit,
					DsinfoID: int64(dsinfoID),
				})
			},
		},
		"codebase_rti_slow": {
			Definition: toolDefinition{Name: "codebase_rti_slow", Description: "Find the slowest calls in an RTI session above a threshold. Returns server calls sorted by elapsed time descending, and client SQL blocks sorted by duration. Includes enrichment data (source files, SQL origin) from CodeBase index.", InputSchema: objectSchema(map[string]interface{}{"session_id": intProp("Saved session ID"), "file_path": stringProp("Or: path to .rti file"), "threshold_ms": intProp("Minimum elapsed milliseconds (default 100)"), "limit": intProp("Maximum number of calls to return (default 100, max 1000)"), "dsinfo_id": intProp("Deployment profile id for enrichment (falls back to env/active profile)")})},
			Handler: func(ctx context.Context, args map[string]interface{}) (interface{}, error) {
				threshold, _ := optionalInt(args, "threshold_ms")
				limit, _ := optionalInt(args, "limit")
				sessionID, _ := optionalInt64(args, "session_id")
				filePath, _ := optionalString(args, "file_path")
				dsinfoID, dsinfoErr := optionalInt(args, "dsinfo_id")
				if dsinfoErr != nil {
					return nil, dsinfoErr
				}
				return rtisvc.ExecuteSlow(ctx, db, rtisvc.SlowParams{
					Source:      rtisvc.SessionSource{SessionID: sessionID, FilePath: filePath},
					ThresholdMs: threshold,
					Limit:       limit,
					DsinfoID:    int64(dsinfoID),
				})
			},
		},
		"codebase_rti_details": {
			Definition: toolDefinition{Name: "codebase_rti_details", Description: "Get enriched details for a specific procedure in an RTI session: source file path, line range, parameter definitions (name, type, direction) from CodeBase index, all call instances with timing, return values, error descriptions, and context.", InputSchema: objectSchema(map[string]interface{}{"procedure": stringProp("Procedure name"), "session_id": intProp("Saved session ID"), "file_path": stringProp("Or: path to .rti file"), "limit": intProp("Maximum number of call instances to return (default 100, max 1000)"), "dsinfo_id": intProp("Deployment profile id for enrichment (falls back to env/active profile)")})},
			Handler: func(ctx context.Context, args map[string]interface{}) (interface{}, error) {
				procName, err := requiredString(args, "procedure")
				if err != nil {
					return nil, err
				}
				limit, _ := optionalInt(args, "limit")
				sessionID, _ := optionalInt64(args, "session_id")
				filePath, _ := optionalString(args, "file_path")
				dsinfoID, dsinfoErr := optionalInt(args, "dsinfo_id")
				if dsinfoErr != nil {
					return nil, dsinfoErr
				}
				result, err := rtisvc.ExecuteDetails(ctx, db, rtisvc.DetailsParams{
					Source:    rtisvc.SessionSource{SessionID: sessionID, FilePath: filePath},
					Procedure: procName,
					Limit:     limit,
					DsinfoID:  int64(dsinfoID),
				})
				if err != nil {
					return nil, err
				}
				if result.Count == 0 {
					return nil, fmt.Errorf("procedure %q not found in RTI log", procName)
				}
				return result, nil
			},
		},
		"codebase_rti_delete": {
			Definition: toolDefinition{Name: "codebase_rti_delete", Description: "Delete saved RTI sessions by session_id or by exact session name (mutually exclusive). Respects the session use counter: when use_count > 1 the session is shared — delete only decrements use_count (response: deleted=false, decremented=true, use_count = remaining) and the session stays reusable; the session is permanently deleted only when use_count <= 1. Pass hard=true to delete permanently regardless of use_count (force re-parse: hard delete + parse). Deleting by name processes each matching session independently and returns deleted_count, session_ids (permanently deleted) and decremented_ids. Cascades to delete all associated calls, parameters, checkpoints, blog data, and client events on permanent deletion. An interrupted deletion leaves the session marked as deleting (deleting_since set, file_hash released) with deleting=true in list/summary; retry delete or prune to finish it, and a marked session is always permanently deleted regardless of use_count or hard.", InputSchema: objectSchema(map[string]interface{}{"session_id": intProp("Session ID to delete"), "name": stringProp("Or: exact session name to delete (all matches)"), "hard": boolProp("Delete permanently regardless of use_count (default: decrement when shared)")})},
			Handler: func(ctx context.Context, args map[string]interface{}) (interface{}, error) {
				sessionID, err := optionalInt64(args, "session_id")
				if err != nil {
					return nil, err
				}
				name, err := optionalString(args, "name")
				if err != nil {
					return nil, err
				}
				hard, err := optionalBool(args, "hard")
				if err != nil {
					return nil, err
				}
				params := rtisvc.DeleteParams{SessionID: sessionID, Name: name, Hard: hard}
				// Фаза планирования: лёгкий расчёт N по метаданным, вне
				// write-бюджета. Решение «декремент или удаление» принимается
				// атомарно при исполнении.
				n, err := rtisvc.SessionWriteTargetCount(ctx, db, params)
				if err != nil {
					return nil, err
				}
				ctx, cancel := withSessionWriteBudget(ctx, rtiSessionWriteTimeout(config.Get(), n))
				defer cancel()
				return rtisvc.ExecuteDelete(ctx, db, params)
			},
		},
		"codebase_rti_prune": {
			Definition: toolDefinition{Name: "codebase_rti_prune", Description: "Delete old RTI sessions by keeping only the most recent N (keep_last) or only sessions from the last N hours (keep_hours). The arguments are mutually exclusive; keep_hours must be > 0. Use keep_last=0 to delete all sessions (uses TRUNCATE for instant cleanup). Returns deleted_count, kept_last, kept_hours and cutoff. Sessions marked as deleting (interrupted deletion) are always included in prune targets regardless of the keep window and do not occupy keep_last slots.", InputSchema: objectSchema(map[string]interface{}{"keep_last": intProp("Number of most recent sessions to keep"), "keep_hours": intProp("Or: keep sessions from the last N hours (> 0)")})},
			Handler: func(ctx context.Context, args map[string]interface{}) (interface{}, error) {
				var params rtisvc.PruneParams
				if _, ok := args["keep_last"]; ok {
					value, err := optionalInt(args, "keep_last")
					if err != nil {
						return nil, err
					}
					params.KeepLast = &value
				}
				if _, ok := args["keep_hours"]; ok {
					value, err := optionalInt(args, "keep_hours")
					if err != nil {
						return nil, err
					}
					params.KeepHours = &value
				}
				// Фаза планирования: число целей prune (включая помеченные), вне
				// write-бюджета.
				n, err := rtisvc.PruneTargetCount(ctx, db, params)
				if err != nil {
					return nil, err
				}
				ctx, cancel := withSessionWriteBudget(ctx, rtiSessionWriteTimeout(config.Get(), n))
				defer cancel()
				return rtisvc.ExecutePrune(ctx, db, params)
			},
		},
		"codebase_rti_blog": {
			Definition: toolDefinition{Name: "codebase_rti_blog", Description: "Get business log data for a specific procedure in an RTI session: business log blocks (BLOCK_BEGIN/END with names and timing), checkpoints with timestamps, and table dumps (M_LOG_TABLE/M_LOG_TABLE_LISTID). Requires either a saved session ID or a file path.", InputSchema: objectSchema(map[string]interface{}{"session_id": intProp("Saved session ID"), "file_path": stringProp("Or: path to .rti file"), "procedure": stringProp("Procedure name"), "limit": intProp("Maximum number of call instances to return (default 100, max 1000)")})},
			Handler: func(ctx context.Context, args map[string]interface{}) (interface{}, error) {
				procName, err := requiredString(args, "procedure")
				if err != nil {
					return nil, err
				}
				limit, _ := optionalInt(args, "limit")
				sessionID, _ := optionalInt64(args, "session_id")
				filePath, _ := optionalString(args, "file_path")
				result, err := rtisvc.ExecuteBlog(ctx, db, rtisvc.BlogParams{
					Source:    rtisvc.SessionSource{SessionID: sessionID, FilePath: filePath},
					Procedure: procName,
					Limit:     limit,
				})
				if err != nil {
					return nil, err
				}
				if result.Count == 0 {
					return nil, fmt.Errorf("procedure %q not found in RTI log", procName)
				}
				return result, nil
			},
		},
		"codebase_rti_client_tree": {
			Definition: toolDefinition{Name: "codebase_rti_client_tree", Description: "Build and return a tree of client-side (thick client d5nt) events from an RTI session, grouped by PID. Each event includes kind (sql_block, recordset_open, connection, bpl_list, error, memory, generic), timestamp, class/method, and enrichment data (PAS source file, DFM form, SQL query fragment origin) from CodeBase index. Supports optional filters: time_from/time_to (RFC3339), pid, class_name, method_name (case-insensitive), and format=short to omit heavy fields (BPL, Connection, SQL, Memory, ErrorText, RawBody).", InputSchema: objectSchema(map[string]interface{}{
				"session_id":  intProp("Saved session ID"),
				"file_path":   stringProp("Or: path to .rti file"),
				"pid":         intProp("Filter by client PID (0 = all)"),
				"time_from":   stringProp("Optional RFC3339 lower bound (e.g. 2026-02-20T12:40:00+03:00)"),
				"time_to":     stringProp("Optional RFC3339 upper bound"),
				"class_name":  stringProp("Optional client event class name filter (case-insensitive)"),
				"method_name": stringProp("Optional client event method name filter (case-insensitive)"),
				"format":      stringProp("Output format: full (default) or short. Short omits BPL, Connection, SQL, Memory, ErrorText, RawBody."),
				"limit":       intProp("Maximum number of events to return (default 100, max 1000)"),
			})},
			Handler: func(ctx context.Context, args map[string]interface{}) (interface{}, error) {
				limit, _ := optionalInt(args, "limit")
				filter, err := buildTimelineFilter(args)
				if err != nil {
					return nil, err
				}
				sessionID, _ := optionalInt64(args, "session_id")
				filePath, _ := optionalString(args, "file_path")
				return rtisvc.ExecuteClientTree(ctx, db, rtisvc.ClientTreeParams{
					Source: rtisvc.SessionSource{SessionID: sessionID, FilePath: filePath},
					Filter: filter,
					Limit:  limit,
				})
			},
		},
		"codebase_rti_timeline": {
			Definition: toolDefinition{Name: "codebase_rti_timeline", Description: "Get a unified chronological timeline of server calls and client events from an RTI session. Entries are sorted by timestamp and tagged [server] or [client]. Client events include enrichment data (source file locations) from CodeBase index. Useful for correlating client-side SQL execution with server-side procedure calls. Supports optional filters: time_from/time_to (RFC3339), pid, procedure (case-insensitive exact match), class_name, method_name, and format=short to omit heavy fields (params, checkpoints, blog_*, SQL text).", InputSchema: objectSchema(map[string]interface{}{
				"session_id":  intProp("Saved session ID"),
				"file_path":   stringProp("Or: path to .rti file"),
				"time_from":   stringProp("Optional RFC3339 lower bound (e.g. 2026-02-20T12:40:00+03:00)"),
				"time_to":     stringProp("Optional RFC3339 upper bound"),
				"pid":         intProp("Optional client PID filter"),
				"procedure":   stringProp("Optional server procedure name filter (case-insensitive exact match)"),
				"class_name":  stringProp("Optional client event class name filter (case-insensitive)"),
				"method_name": stringProp("Optional client event method name filter (case-insensitive)"),
				"format":      stringProp("Output format: full (default) or short. Short omits params, checkpoints, blog_*, SQL text."),
				"limit":       intProp("Maximum number of items to return per type (default 100, max 1000)"),
			})},
			Handler: func(ctx context.Context, args map[string]interface{}) (interface{}, error) {
				limit, _ := optionalInt(args, "limit")
				filter, err := buildTimelineFilter(args)
				if err != nil {
					return nil, err
				}
				procName, _ := optionalString(args, "procedure")
				filter.Procedure = procName
				sessionID, _ := optionalInt64(args, "session_id")
				filePath, _ := optionalString(args, "file_path")
				return rtisvc.ExecuteTimeline(ctx, db, rtisvc.TimelineParams{
					Source: rtisvc.SessionSource{SessionID: sessionID, FilePath: filePath},
					Filter: filter,
					Limit:  limit,
				})
			},
		},
		"codebase_trc_parse": {
			Definition: toolDefinition{Name: "codebase_trc_parse", Description: "Parse a SQL Server trace file (.trc binary, .trc XML export, or .xel Extended Events) and save the session to the database. Returns total event count and the saved session ID. Optional name sets the session name; by default the parsed file name is used. Use this as the first step before querying trc data via other trc tools.", InputSchema: objectSchema(map[string]interface{}{"file_path": stringProp("Absolute path to .trc or .xel file"), "name": stringProp("Optional session name (default: file name)")})},
			Handler: func(ctx context.Context, args map[string]interface{}) (interface{}, error) {
				filePath, err := requiredString(args, "file_path")
				if err != nil {
					return nil, err
				}
				name, err := optionalString(args, "name")
				if err != nil {
					return nil, err
				}
				return trcsvc.ExecuteParse(ctx, db, filePath, trcsvc.ParseOptions{Name: name})
			},
		},
		"codebase_trc_list": {
			Definition: toolDefinition{Name: "codebase_trc_list", Description: "List saved trc parsing sessions from the database, ordered by most recent first. Returns session ID, session name, file path, total events, file size, and parse timestamp. Sessions with an interrupted deletion are shown with deleting=true and deleting_since.", InputSchema: objectSchema(map[string]interface{}{"limit": intProp("Max sessions to return (default 20)")})},
			Handler: func(ctx context.Context, args map[string]interface{}) (interface{}, error) {
				limit, err := optionalInt(args, "limit")
				if err != nil {
					return nil, err
				}
				return trcsvc.ExecuteList(ctx, db, limit)
			},
		},
		"codebase_trc_summary": {
			Definition: toolDefinition{Name: "codebase_trc_summary", Description: "Get summary info for a trc session: total events and session metadata (provider/server/version). Requires either a saved session ID or a file path to parse on the fly. For a healthy hashed session total_events comes from session metadata; for a session marked as deleting, total_events is omitted and the response includes deleting=true and deleting_since.", InputSchema: objectSchema(map[string]interface{}{"session_id": intProp("Saved session ID"), "file_path": stringProp("Or: path to .trc file to parse on the fly")})},
			Handler: func(ctx context.Context, args map[string]interface{}) (interface{}, error) {
				sessionID, err := optionalInt64(args, "session_id")
				if err != nil {
					return nil, err
				}
				filePath, err := optionalString(args, "file_path")
				if err != nil {
					return nil, err
				}
				return trcsvc.ExecuteSummary(ctx, db, trcsvc.SessionSource{SessionID: sessionID, FilePath: filePath})
			},
		},
		"codebase_trc_events": {
			Definition: toolDefinition{Name: "codebase_trc_events", Description: "List decoded events from a trc session with server-side filters and keyset pagination. Filters: spids (integer array), event_names (string array, e.g. [\"SP:Completed\",\"RPC:Completed\"]), procedure (exact match), time_from/time_to (RFC3339, half-open interval [from;to) by start_time), min_duration_ms. Use after_id=next_after_id of the previous page to fetch the next page: response has_more=true means more matching events exist. filtered_count is the full filtered set size on every page; total_count is returned only on the first page (absent when after_id is passed). format=short omits params/columns for lightweight analytical exports. Legacy scalar spid/event_name are accepted as aliases and normalized to arrays; passing both scalar and array is an error.", InputSchema: objectSchema(map[string]interface{}{"session_id": intProp("Saved session ID"), "file_path": stringProp("Or: path to .trc file"), "spids": intSliceProp("Optional SPID filter (positive integers)"), "event_names": stringSliceProp("Optional event name filter (exact match, e.g. SP:Completed)"), "procedure": stringProp("Optional procedure name filter (exact match)"), "time_from": stringProp("Optional RFC3339 lower bound of start_time (inclusive)"), "time_to": stringProp("Optional RFC3339 upper bound of start_time (exclusive)"), "min_duration_ms": intProp("Optional minimum duration_ms (>= 0)"), "after_id": intProp("Keyset cursor: next_after_id of the previous page (omit for the first page)"), "format": stringProp("Response format: full (default, includes params/columns) or short (no params/columns)"), "spid": intProp("Legacy alias for spids=[N] (0 = all)"), "event_name": stringProp("Legacy alias for event_names=[\"N\"]"), "limit": intProp("Max events to return (default 100, max 1000)")})},
			Handler: func(ctx context.Context, args map[string]interface{}) (interface{}, error) {
				limit, err := optionalInt(args, "limit")
				if err != nil {
					return nil, err
				}
				if err := rejectScalarArrayConflict(args, "spid", "spids"); err != nil {
					return nil, err
				}
				if err := rejectScalarArrayConflict(args, "event_name", "event_names"); err != nil {
					return nil, err
				}
				spids, err := optionalIntSlice(args, "spids")
				if err != nil {
					return nil, err
				}
				spidFilter, err := optionalInt(args, "spid")
				if err != nil {
					return nil, err
				}
				if spidFilter != 0 {
					spids = append([]int{spidFilter}, spids...)
				}
				eventNames, err := optionalStringSlice(args, "event_names")
				if err != nil {
					return nil, err
				}
				eventNameFilter, err := optionalString(args, "event_name")
				if err != nil {
					return nil, err
				}
				if eventNameFilter != "" {
					eventNames = append([]string{eventNameFilter}, eventNames...)
				}
				procFilter, err := optionalString(args, "procedure")
				if err != nil {
					return nil, err
				}
				timeFrom, err := optionalRFC3339(args, "time_from")
				if err != nil {
					return nil, err
				}
				timeTo, err := optionalRFC3339(args, "time_to")
				if err != nil {
					return nil, err
				}
				minDuration, err := optionalInt64Ptr(args, "min_duration_ms")
				if err != nil {
					return nil, err
				}
				afterID, err := optionalInt64Ptr(args, "after_id")
				if err != nil {
					return nil, err
				}
				format, err := optionalString(args, "format")
				if err != nil {
					return nil, err
				}
				sessionID, err := optionalInt64(args, "session_id")
				if err != nil {
					return nil, err
				}
				filePath, err := optionalString(args, "file_path")
				if err != nil {
					return nil, err
				}
				return trcsvc.ExecuteEvents(ctx, db, trcsvc.EventsParams{
					Source:        trcsvc.SessionSource{SessionID: sessionID, FilePath: filePath},
					SPIDs:         spids,
					Procedure:     procFilter,
					EventNames:    eventNames,
					TimeFrom:      timeFrom,
					TimeTo:        timeTo,
					MinDurationMs: minDuration,
					AfterID:       afterID,
					Format:        format,
					Limit:         limit,
				})
			},
		},
		"codebase_trc_procedures": {
			Definition: toolDefinition{Name: "codebase_trc_procedures", Description: "Aggregate completed procedure calls from a trc session: call count, min/max/avg/total duration, enriched with source file location. By default aggregates only SP:Completed events with a non-empty procedure name; pass event_names (e.g. [\"RPC:Completed\"] or [\"SP:Completed\",\"RPC:Completed\",\"SQL:BatchCompleted\"]) to aggregate an explicit set of event classes — durations of different levels overlap, so totals are not wall-clock time. spids restricts aggregation to specific SPIDs. group_by_spid=true returns (spid, procedure) groups, excluding events without SPID. top limits the result after aggregation (0 or omitted = all, max 1000); sort_by: total_ms (default), avg_ms, max_ms, count with deterministic procedure/spid tie-breakers. Uses server-side SQL aggregation when session_id is provided.", InputSchema: objectSchema(map[string]interface{}{"session_id": intProp("Saved session ID"), "file_path": stringProp("Or: path to .trc file"), "spids": intSliceProp("Optional SPID filter (positive integers)"), "event_names": stringSliceProp("Optional explicit set of event names to aggregate (default: SP:Completed only)"), "top": intProp("Max procedures to return after aggregation (0 = all, max 1000)"), "sort_by": stringProp("Sort metric: total_ms (default), avg_ms, max_ms, count"), "group_by_spid": boolProp("Group aggregates by (spid, procedure) instead of procedure only"), "dsinfo_id": intProp("Deployment profile id for enrichment (falls back to env/active profile)")})},
			Handler: func(ctx context.Context, args map[string]interface{}) (interface{}, error) {
				spids, err := optionalIntSlice(args, "spids")
				if err != nil {
					return nil, err
				}
				eventNames, err := optionalStringSlice(args, "event_names")
				if err != nil {
					return nil, err
				}
				top, err := optionalInt(args, "top")
				if err != nil {
					return nil, err
				}
				sortBy, err := optionalString(args, "sort_by")
				if err != nil {
					return nil, err
				}
				groupBySPID, err := optionalBool(args, "group_by_spid")
				if err != nil {
					return nil, err
				}
				sessionID, err := optionalInt64(args, "session_id")
				if err != nil {
					return nil, err
				}
				filePath, err := optionalString(args, "file_path")
				if err != nil {
					return nil, err
				}
				dsinfoID, err := optionalInt(args, "dsinfo_id")
				if err != nil {
					return nil, err
				}
				return trcsvc.ExecuteProcedures(ctx, db, trcsvc.ProceduresParams{
					Source:      trcsvc.SessionSource{SessionID: sessionID, FilePath: filePath},
					SPIDs:       spids,
					EventNames:  eventNames,
					Top:         top,
					SortBy:      sortBy,
					GroupBySPID: groupBySPID,
					DsinfoID:    int64(dsinfoID),
				})
			},
		},
		"codebase_trc_compare_procedures": {
			Definition: toolDefinition{Name: "codebase_trc_compare_procedures", Description: "Answer in one call: which Top-N procedures are the most expensive in a focus SPID and how the same procedures ran in peer SPIDs. Top-N is determined by focus SPID statistics only (sort_by: total_ms default, avg_ms, max_ms, count). For each procedure returns focus metrics, per-peer metrics (missing (spid, procedure) pairs get count=0/total_ms=0 and null min/max/avg — distinguishable from a valid zero duration), peer_combined (weighted avg across all peer calls, not average of averages) and ratios avg_vs_peers/max_vs_peers/count_vs_peers (null on zero denominator). Only completed events are aggregated (default SP:Completed; pass event_names for an explicit set — durations of different levels overlap). Warnings include a notice when the trace has no duration data (count-based metrics remain usable). Uses server-side SQL aggregation when session_id is provided.", InputSchema: objectSchema(map[string]interface{}{"session_id": intProp("Saved session ID"), "file_path": stringProp("Or: path to .trc file"), "focus_spid": intProp("SPID whose statistics define the Top-N (positive)"), "compare_spids": intSliceProp("Non-empty list of peer SPIDs (duplicates removed, focus excluded)"), "event_names": stringSliceProp("Optional explicit set of event names to aggregate (default: SP:Completed only)"), "top": intProp("Max procedures in the ranking (default 20, max 100)"), "sort_by": stringProp("Sort metric for focus Top-N: total_ms (default), avg_ms, max_ms, count")})},
			Handler: func(ctx context.Context, args map[string]interface{}) (interface{}, error) {
				focusSPID, err := optionalInt(args, "focus_spid")
				if err != nil {
					return nil, err
				}
				compareSPIDs, err := optionalIntSlice(args, "compare_spids")
				if err != nil {
					return nil, err
				}
				eventNames, err := optionalStringSlice(args, "event_names")
				if err != nil {
					return nil, err
				}
				top, err := optionalInt(args, "top")
				if err != nil {
					return nil, err
				}
				sortBy, err := optionalString(args, "sort_by")
				if err != nil {
					return nil, err
				}
				sessionID, err := optionalInt64(args, "session_id")
				if err != nil {
					return nil, err
				}
				filePath, err := optionalString(args, "file_path")
				if err != nil {
					return nil, err
				}
				return trcsvc.ExecuteCompareProcedures(ctx, db, trcsvc.CompareParams{
					Source:       trcsvc.SessionSource{SessionID: sessionID, FilePath: filePath},
					FocusSPID:    focusSPID,
					CompareSPIDs: compareSPIDs,
					EventNames:   eventNames,
					Top:          top,
					SortBy:       sortBy,
				})
			},
		},
		"codebase_trc_spids": {
			Definition: toolDefinition{Name: "codebase_trc_spids", Description: "Summarize SPID activity of a trc session without dumping raw events: for each SPID returns event_count, first_time/last_time (null when no event has start_time), completed counters (sp_completed_count, rpc_completed_count, batch_completed_count), error_count, max_duration_ms, and the most frequent non-empty application_name/login_name/host_name (ties resolved by the earliest event). Use this as the first overview tool after parse to decide which SPID to drill into. Optional filters: spids (subset), time_from/time_to (RFC3339 half-open interval by start_time; events without start_time fall out of a filtered summary). sort_by: event_count (default), first_time, last_time, max_duration_ms, error_count. Returns observed facts only — no unfinished flag; a warning is included when the trace has no duration data.", InputSchema: objectSchema(map[string]interface{}{"session_id": intProp("Saved session ID"), "file_path": stringProp("Or: path to .trc file"), "spids": intSliceProp("Optional subset of SPIDs to include"), "time_from": stringProp("Optional RFC3339 lower bound of start_time (inclusive)"), "time_to": stringProp("Optional RFC3339 upper bound of start_time (exclusive)"), "sort_by": stringProp("Sort: event_count (default), first_time, last_time, max_duration_ms, error_count"), "limit": intProp("Max SPIDs to return (default 100, max 1000)")})},
			Handler: func(ctx context.Context, args map[string]interface{}) (interface{}, error) {
				spids, err := optionalIntSlice(args, "spids")
				if err != nil {
					return nil, err
				}
				timeFrom, err := optionalRFC3339(args, "time_from")
				if err != nil {
					return nil, err
				}
				timeTo, err := optionalRFC3339(args, "time_to")
				if err != nil {
					return nil, err
				}
				sortBy, err := optionalString(args, "sort_by")
				if err != nil {
					return nil, err
				}
				limit, err := optionalInt(args, "limit")
				if err != nil {
					return nil, err
				}
				sessionID, err := optionalInt64(args, "session_id")
				if err != nil {
					return nil, err
				}
				filePath, err := optionalString(args, "file_path")
				if err != nil {
					return nil, err
				}
				return trcsvc.ExecuteSpids(ctx, db, trcsvc.SpidsParams{
					Source:   trcsvc.SessionSource{SessionID: sessionID, FilePath: filePath},
					SPIDs:    spids,
					TimeFrom: timeFrom,
					TimeTo:   timeTo,
					SortBy:   sortBy,
					Limit:    limit,
				})
			},
		},
		"codebase_trc_tree": {
			Definition: toolDefinition{Name: "codebase_trc_tree", Description: "Build call trees from a trc session, grouped by SPID, restoring nesting via Starting/Completed event pairs (RPC, SQL:Batch, SQL:Stmt, SP, SP:Stmt). Uses server-side recursive CTE when session_id is provided. If spid is given, returns only that SPID's tree. max_depth limits tree depth (0 = unlimited). limit caps the number of root nodes and children per node (0 = unlimited). procedure filters the tree to show only subtrees rooted at events with the matching procedure name.", InputSchema: objectSchema(map[string]interface{}{"session_id": intProp("Saved session ID"), "file_path": stringProp("Or: path to .trc file"), "spid": intProp("Optional SPID filter (0 = auto-select busiest SPID)"), "max_depth": intProp("Maximum tree depth (0 = unlimited)"), "limit": intProp("Maximum root nodes and children per node (0 = unlimited)"), "procedure": stringProp("Optional procedure name filter — show only subtrees rooted at events with this procedure")})},
			Handler: func(ctx context.Context, args map[string]interface{}) (interface{}, error) {
				maxDepth, err := optionalInt(args, "max_depth")
				if err != nil {
					return nil, err
				}
				limit, err := optionalInt(args, "limit")
				if err != nil {
					return nil, err
				}
				spidFilter, err := optionalInt(args, "spid")
				if err != nil {
					return nil, err
				}
				sessionID, err := optionalInt64(args, "session_id")
				if err != nil {
					return nil, err
				}
				filePath, err := optionalString(args, "file_path")
				if err != nil {
					return nil, err
				}
				procedure, err := optionalString(args, "procedure")
				if err != nil {
					return nil, err
				}
				return trcsvc.ExecuteTree(ctx, db, trcsvc.TreeParams{
					Source:    trcsvc.SessionSource{SessionID: sessionID, FilePath: filePath},
					SPID:      spidFilter,
					MaxDepth:  maxDepth,
					Limit:     limit,
					Procedure: procedure,
				})
			},
		},
		"codebase_trc_slow": {
			Definition: toolDefinition{Name: "codebase_trc_slow", Description: "Find the slowest events in a trc session above a duration threshold (DurationMs). Sorted by duration descending. Uses server-side SQL when session_id is provided.", InputSchema: objectSchema(map[string]interface{}{"session_id": intProp("Saved session ID"), "file_path": stringProp("Or: path to .trc file"), "threshold_ms": intProp("Minimum duration in milliseconds (default 100)"), "limit": intProp("Max events to return (default 100, max 1000)")})},
			Handler: func(ctx context.Context, args map[string]interface{}) (interface{}, error) {
				threshold, err := optionalInt(args, "threshold_ms")
				if err != nil {
					return nil, err
				}
				limit, err := optionalInt(args, "limit")
				if err != nil {
					return nil, err
				}
				sessionID, err := optionalInt64(args, "session_id")
				if err != nil {
					return nil, err
				}
				filePath, err := optionalString(args, "file_path")
				if err != nil {
					return nil, err
				}
				return trcsvc.ExecuteSlow(ctx, db, trcsvc.SlowParams{
					Source:      trcsvc.SessionSource{SessionID: sessionID, FilePath: filePath},
					ThresholdMs: threshold,
					Limit:       limit,
				})
			},
		},
		"codebase_trc_errors": {
			Definition: toolDefinition{Name: "codebase_trc_errors", Description: "Find events with a non-zero Error(31) column in a trc session. Uses server-side SQL when session_id is provided.", InputSchema: objectSchema(map[string]interface{}{"session_id": intProp("Saved session ID"), "file_path": stringProp("Or: path to .trc file"), "limit": intProp("Max events to return (default 100, max 1000)")})},
			Handler: func(ctx context.Context, args map[string]interface{}) (interface{}, error) {
				limit, err := optionalInt(args, "limit")
				if err != nil {
					return nil, err
				}
				sessionID, err := optionalInt64(args, "session_id")
				if err != nil {
					return nil, err
				}
				filePath, err := optionalString(args, "file_path")
				if err != nil {
					return nil, err
				}
				return trcsvc.ExecuteErrors(ctx, db, trcsvc.ErrorsParams{
					Source: trcsvc.SessionSource{SessionID: sessionID, FilePath: filePath},
					Limit:  limit,
				})
			},
		},
		"codebase_trc_delete": {
			Definition: toolDefinition{Name: "codebase_trc_delete", Description: "Delete saved trc sessions by session_id or by exact session name (mutually exclusive). Respects the session use counter: when use_count > 1 the session is shared — delete only decrements use_count (response: deleted=false, decremented=true, use_count = remaining) and the session stays reusable; the session is permanently deleted only when use_count <= 1. Pass hard=true to delete permanently regardless of use_count (force re-parse: hard delete + parse). Deleting by name processes each matching session independently and returns deleted_count, session_ids (permanently deleted) and decremented_ids. Batch-deletes all associated events first, then removes the sessions. An interrupted deletion leaves the session marked as deleting (deleting_since set, file_hash released) with deleting=true in list/summary; retry delete or prune to finish it, and a marked session is always permanently deleted regardless of use_count or hard.", InputSchema: objectSchema(map[string]interface{}{"session_id": intProp("Session ID to delete"), "name": stringProp("Or: exact session name to delete (all matches)"), "hard": boolProp("Delete permanently regardless of use_count (default: decrement when shared)")})},
			Handler: func(ctx context.Context, args map[string]interface{}) (interface{}, error) {
				sessionID, err := optionalInt64(args, "session_id")
				if err != nil {
					return nil, err
				}
				name, err := optionalString(args, "name")
				if err != nil {
					return nil, err
				}
				hard, err := optionalBool(args, "hard")
				if err != nil {
					return nil, err
				}
				params := trcsvc.DeleteParams{SessionID: sessionID, Name: name, Hard: hard}
				// Фаза планирования: лёгкий расчёт N по метаданным, вне
				// write-бюджета. Решение «декремент или удаление» принимается
				// атомарно при исполнении.
				n, err := trcsvc.SessionWriteTargetCount(ctx, db, params)
				if err != nil {
					return nil, err
				}
				ctx, cancel := withSessionWriteBudget(ctx, trcSessionWriteTimeout(config.Get(), n))
				defer cancel()
				return trcsvc.ExecuteDelete(ctx, db, params)
			},
		},
		"codebase_trc_prune": {
			Definition: toolDefinition{Name: "codebase_trc_prune", Description: "Delete old trc sessions by keeping only the most recent N (keep_last) or only sessions from the last N hours (keep_hours). The arguments are mutually exclusive; keep_hours must be > 0. Use keep_last=0 to delete all sessions (uses TRUNCATE for instant cleanup). Returns deleted_count, kept_last, kept_hours and cutoff. Sessions marked as deleting (interrupted deletion) are always included in prune targets regardless of the keep window and do not occupy keep_last slots.", InputSchema: objectSchema(map[string]interface{}{"keep_last": intProp("Number of most recent sessions to keep"), "keep_hours": intProp("Or: keep sessions from the last N hours (> 0)")})},
			Handler: func(ctx context.Context, args map[string]interface{}) (interface{}, error) {
				var params trcsvc.PruneParams
				if _, ok := args["keep_last"]; ok {
					value, err := optionalInt(args, "keep_last")
					if err != nil {
						return nil, err
					}
					params.KeepLast = &value
				}
				if _, ok := args["keep_hours"]; ok {
					value, err := optionalInt(args, "keep_hours")
					if err != nil {
						return nil, err
					}
					params.KeepHours = &value
				}
				// Фаза планирования: число целей prune (включая помеченные), вне
				// write-бюджета.
				n, err := trcsvc.PruneTargetCount(ctx, db, params)
				if err != nil {
					return nil, err
				}
				ctx, cancel := withSessionWriteBudget(ctx, trcSessionWriteTimeout(config.Get(), n))
				defer cancel()
				return trcsvc.ExecutePrune(ctx, db, params)
			},
		},
		"codebase_query_spec_search": {
			Definition: toolDefinition{Name: "codebase_query_spec_search", Description: "Two-layer search across OpenSpec capabilities. Layer exact is lexical: full-text tsvector plus trigram by tech names (related_code) and code mentions; layer semantic is LSA. Returns separate sections for exact and semantic matches. Use filters product (DS product name) and level (capability, requirement, scenario, usecase) to narrow results.", InputSchema: querySchema("query", stringProp("Search text"), map[string]interface{}{"product": stringProp("Filter by DS product name"), "level": stringProp("Filter by spec level: capability, requirement, scenario, usecase"), "layer": stringProp("Search layer: exact (lexical: tsvector + tech-name trigram), semantic (LSA), or both"), "limit": intProp("Max results per section")})},
			Handler: func(ctx context.Context, args map[string]interface{}) (interface{}, error) {
				q, err := requiredString(args, "query")
				if err != nil {
					return nil, err
				}
				product, _ := optionalString(args, "product")
				level, _ := optionalString(args, "level")
				layer, _ := optionalString(args, "layer")
				limit := optionalLimit(args)
				return specsvc.ExecuteSpecSearch(ctx, db, q, product, level, layer, limit)
			},
		},
		"codebase_query_spec_by_code": {
			Definition: toolDefinition{Name: "codebase_query_spec_by_code", Description: "Find OpenSpec specifications that reference a code entity (procedure, table, method, etc.) by name. Returns capability name, title, file path and the matching context. Use when you need to find which specs describe a particular code symbol.", InputSchema: querySchema("name", stringProp("Code entity name"), map[string]interface{}{"limit": intProp("Max results")})},
			Handler: func(ctx context.Context, args map[string]interface{}) (interface{}, error) {
				name, err := requiredString(args, "name")
				if err != nil {
					return nil, err
				}
				limit := optionalLimit(args)
				return specsvc.ExecuteSpecByCode(ctx, db, name, limit)
			},
		},
		"codebase_query_spec_deps": {
			Definition: toolDefinition{Name: "codebase_query_spec_deps", Description: "Build a dependency tree for an OpenSpec capability (depends_on_capability relations). Supports depends_on and depended_by directions with configurable max depth. Cycle-safe traversal. Use for impact analysis of capability changes.", InputSchema: querySchema("name", stringProp("Capability name (slug)"), map[string]interface{}{"product": stringProp("Filter by DS product name"), "direction": stringProp("depends_on or depended_by (default: depends_on)"), "max_depth": intProp("Max traversal depth (default: 2)")})},
			Handler: func(ctx context.Context, args map[string]interface{}) (interface{}, error) {
				name, err := requiredString(args, "name")
				if err != nil {
					return nil, err
				}
				product, _ := optionalString(args, "product")
				direction, _ := optionalString(args, "direction")
				maxDepth, _ := optionalInt(args, "max_depth")
				if maxDepth <= 0 {
					maxDepth = 2
				}
				return specsvc.ExecuteSpecDeps(ctx, db, name, direction, maxDepth, product)
			},
		},
		"codebase_query_spec_usecase": {
			Definition: toolDefinition{Name: "codebase_query_spec_usecase", Description: "Return a usecase with its steps and involved entities (capabilities, requirements, code mentions). If 'name' is provided, returns a single usecase (ErrSpecNotFound if not found). If only 'product' is provided, returns a list of usecases for that product. Use when you need to understand a user scenario workflow.", InputSchema: objectSchema(map[string]interface{}{
				"name":    stringProp("Usecase name (filename without .md, REQ-NNN-SC-NNN, or pageId as number)"),
				"product": stringProp("DS product name — when provided without 'name', returns list of usecases"),
			})},
			Handler: func(ctx context.Context, args map[string]interface{}) (interface{}, error) {
				name, _ := optionalString(args, "name")
				product, _ := optionalString(args, "product")
				if name == "" && product == "" {
					return nil, fmt.Errorf("at least one of 'name' or 'product' must be provided")
				}
				return specsvc.ExecuteSpecUsecase(ctx, db, name, product)
			},
		},
		"codebase_query_spec_config": {
			Definition: toolDefinition{Name: "codebase_query_spec_config", Description: "Return the OpenSpec product profile (layout, language, cross-ref style, traceability, changes/audit/ADR flags, context), entity statistics, and optional capability hierarchy tree (parent_id). Use to understand a product's spec setup and capability structure before drilling into specific capabilities.", InputSchema: querySchema("product", stringProp("DS product name"), map[string]interface{}{"include_hierarchy": boolProp("Include capability hierarchy tree (default: true)"), "depth": intProp("Max hierarchy depth (default: 2)")})},
			Handler: func(ctx context.Context, args map[string]interface{}) (interface{}, error) {
				product, err := requiredString(args, "product")
				if err != nil {
					return nil, err
				}
				includeHierarchy := true
				if v, ok := args["include_hierarchy"]; ok && v != nil {
					includeHierarchy, err = optionalBool(args, "include_hierarchy")
					if err != nil {
						return nil, err
					}
				}
				depth, _ := optionalInt(args, "depth")
				return specsvc.ExecuteSpecConfig(ctx, db, product, includeHierarchy, depth)
			},
		},
		"codebase_query_spec_coverage": {
			Definition: toolDefinition{Name: "codebase_query_spec_coverage", Description: "Return covered code entities grouped by capability for a DS product. If name is given, returns a single capability node; otherwise returns all capabilities of the product. Optional kind filters by entity type (api_contract, sql_procedure, sql_table, dfm_form, smf_instrument, pas_method, js_function, report_form).", InputSchema: querySchema("product", stringProp("DS product name"), map[string]interface{}{"name": stringProp("Capability name (slug)"), "kind": stringProp("Filter by entity type: api_contract, sql_procedure, sql_table, dfm_form, smf_instrument, pas_method, js_function, report_form")})},
			Handler: func(ctx context.Context, args map[string]interface{}) (interface{}, error) {
				product, err := requiredString(args, "product")
				if err != nil {
					return nil, err
				}
				name, _ := optionalString(args, "name")
				kind, _ := optionalString(args, "kind")
				return specsvc.ExecuteSpecCoverage(ctx, db, product, name, kind)
			},
		},
		"codebase_query_spec_history": {
			Definition: toolDefinition{Name: "codebase_query_spec_history", Description: "Return changes that modified an OpenSpec capability, or capabilities modified by a change. Exactly one selector, name or change, is required. Includes active and archived changes, delta details, and proposal-derived changes without deltas.", InputSchema: func() map[string]interface{} {
				s := objectSchema(map[string]interface{}{"name": stringProp("Capability name (slug)"), "change": stringProp("Change name"), "product": stringProp("Filter by DS product name")})
				s["oneOf"] = []interface{}{map[string]interface{}{"required": []string{"name"}}, map[string]interface{}{"required": []string{"change"}}}
				return s
			}()},
			Handler: func(ctx context.Context, args map[string]interface{}) (interface{}, error) {
				name, err := optionalString(args, "name")
				if err != nil {
					return nil, err
				}
				change, err := optionalString(args, "change")
				if err != nil {
					return nil, err
				}
				product, err := optionalString(args, "product")
				if err != nil {
					return nil, err
				}
				return specsvc.ExecuteSpecHistory(ctx, db, name, change, product)
			},
		},
		"dsinfo_parse": {
			Definition: toolDefinition{Name: "dsinfo_parse", Description: "Parse a DiasoftSystemInfo CSV export (Diasoft 5NT system info) into a stored dsinfo profile. The file is detected by content (Windows-1251 CSV containing the «Продукты Digital Q» manifest and a «Модули» section with a FileName header), not by file name. Stores the product manifest (raw name, packet ref, normalized product_name/branch_key/hotfix_name), the module list (BPL/EXE with packet and hotfix names) and the full procedure table (object → module/packet/state, tens of thousands of rows). Idempotent: re-parsing identical file content returns the existing profile with reused=true. Returns profile metadata (db_server/db_name/client_alias) and row counts.", InputSchema: func() map[string]interface{} {
				s := objectSchema(map[string]interface{}{"file_path": stringProp("Absolute path to the DiasoftSystemInfo CSV file (any name; content is sniffed)"), "name": stringProp("Optional profile name (default: file base name)")})
				s["required"] = []string{"file_path"}
				return s
			}()},
			Handler: func(ctx context.Context, args map[string]interface{}) (interface{}, error) {
				filePath, err := requiredString(args, "file_path")
				if err != nil {
					return nil, err
				}
				name, err := optionalString(args, "name")
				if err != nil {
					return nil, err
				}
				return dsinfosvc.ExecuteParse(ctx, db, dsinfosvc.ParseParams{FilePath: filePath, Name: name})
			},
		},
		"dsinfo_list": {
			Definition: toolDefinition{Name: "dsinfo_list", Description: "List stored dsinfo profiles, ordered by parsed_at descending. Each entry shows id, profile name, file path, metadata (db_server/db_name/client_alias), products/modules/procedures row counts and the active flag. Use it to pick a profile id for dsinfo_show/dsinfo_use/dsinfo_delete.", InputSchema: objectSchema(map[string]interface{}{"limit": intProp("Max profiles to return (default 100, max 1000)")})},
			Handler: func(ctx context.Context, args map[string]interface{}) (interface{}, error) {
				limit := optionalLimit(args)
				return dsinfosvc.ExecuteList(ctx, db, limit)
			},
		},
		"dsinfo_show": {
			Definition: toolDefinition{Name: "dsinfo_show", Description: "Show a stored dsinfo profile by id: profile metadata, product manifest and module list (each capped by limit, with truncated flags). The full procedure table is NOT dumped by default — only procedures_count is returned; pass at least one filter (module, packet or search) to get matching procedure rows (capped by limit). Filters: module — exact module name; packet — case-insensitive partial packet name; search — case-insensitive partial object_name. Unknown profile id returns an error.", InputSchema: func() map[string]interface{} {
				s := objectSchema(map[string]interface{}{
					"profile_id": intProp("Profile id (from dsinfo_list)"),
					"module":     stringProp("Optional filter: exact module name of procedures"),
					"packet":     stringProp("Optional filter: case-insensitive partial packet name"),
					"search":     stringProp("Optional filter: case-insensitive partial procedure object name"),
					"limit":      intProp("Max rows per section (default 100, max 1000)"),
				})
				s["required"] = []string{"profile_id"}
				return s
			}()},
			Handler: func(ctx context.Context, args map[string]interface{}) (interface{}, error) {
				profileID, err := requiredInt(args, "profile_id")
				if err != nil {
					return nil, err
				}
				module, err := optionalString(args, "module")
				if err != nil {
					return nil, err
				}
				packet, err := optionalString(args, "packet")
				if err != nil {
					return nil, err
				}
				search, err := optionalString(args, "search")
				if err != nil {
					return nil, err
				}
				limit := optionalLimit(args)
				return dsinfosvc.ExecuteShow(ctx, db, dsinfosvc.ShowParams{
					ProfileID: int64(profileID),
					Module:    module,
					Packet:    packet,
					Search:    search,
					Limit:     limit,
				})
			},
		},
		"dsinfo_delete": {
			Definition: toolDefinition{Name: "dsinfo_delete", Description: "Permanently delete a stored dsinfo profile by id (no use counter — deletion is final). Cascades to the profile's products, modules and procedures. If the deleted profile was the active one, the active reference is reset (response reports was_active/active_reset). Deleting a non-existent id returns deleted=false.", InputSchema: func() map[string]interface{} {
				s := objectSchema(map[string]interface{}{"profile_id": intProp("Profile id to delete")})
				s["required"] = []string{"profile_id"}
				return s
			}()},
			Handler: func(ctx context.Context, args map[string]interface{}) (interface{}, error) {
				profileID, err := requiredInt(args, "profile_id")
				if err != nil {
					return nil, err
				}
				return dsinfosvc.ExecuteDelete(ctx, db, dsinfosvc.DeleteParams{ProfileID: int64(profileID)})
			},
		},
		"dsinfo_use": {
			Definition: toolDefinition{Name: "dsinfo_use", Description: "Get or set the active dsinfo profile (a singleton pointer stored in the database, visible to both CLI and MCP). With profile_id > 0, sets that profile as active; an unknown id is an error and changes nothing. Without profile_id, returns the currently active profile (active=null when none is set).", InputSchema: objectSchema(map[string]interface{}{"profile_id": intProp("Profile id to set as active (omit to show the current active profile)")})},
			Handler: func(ctx context.Context, args map[string]interface{}) (interface{}, error) {
				profileID, err := optionalInt64(args, "profile_id")
				if err != nil {
					return nil, err
				}
				return dsinfosvc.ExecuteUse(ctx, db, dsinfosvc.UseParams{ProfileID: profileID})
			},
		},
	}
	addProfileSchema(registry)
	return registry
}

// profileAwareQueryTools — query-инструменты, выполняющие выбор копии
// сущности: только они принимают dsinfo_id. Инструменты вне границ
// (callers/relations/inspect, spec) параметр не получают — границы
// зафиксированы в dsinfo-analysis/dsinfo-resolution.
var profileAwareQueryTools = map[string]bool{
	"codebase_query_symbol":          true,
	"codebase_query_table":           true,
	"codebase_query_table_schema":    true,
	"codebase_query_table_index":     true,
	"codebase_query_procedure":       true,
	"codebase_query_methods":         true,
	"codebase_query_method":          true,
	"codebase_query_form":            true,
	"codebase_query_form_component":  true,
	"codebase_query_sql_fragment":    true,
	"codebase_query_js_function":     true,
	"codebase_query_smf_instrument":  true,
	"codebase_query_smf_type":        true,
	"codebase_query_report_form":     true,
	"codebase_query_report_field":    true,
	"codebase_query_report_param":    true,
	"codebase_query_vb_function":     true,
	"codebase_query_api_contract":    true,
	"codebase_query_api_table":       true,
	"codebase_query_api_table_index": true,
	"codebase_query_api_param":       true,
	"codebase_query_api_impl":        true,
	"codebase_query_api_publishers":  true,
	"codebase_query_api_consumers":   true,
	"codebase_query_desc_search":     true,
	"codebase_query_retcode":         true,
}

// addProfileSchema добавляет необязательный dsinfo_id в схемы инструментов,
// учитывающих профиль развёртывания.
func addProfileSchema(registry map[string]registeredTool) {
	for name := range profileAwareQueryTools {
		rt, ok := registry[name]
		if !ok {
			continue
		}
		props, ok := rt.Definition.InputSchema["properties"].(map[string]interface{})
		if !ok {
			continue
		}
		props["dsinfo_id"] = intProp("Deployment profile id (dsinfo). Falls back to CODEBASE_DSINFO_ID or the active profile.")
	}
}

// runQueryOpt выполняет query-инструмент с контекстом профиля dsinfo
// (параметр dsinfo_id; границы применения — dsinfo-analysis/dsinfo-resolution)
// и добавляет warnings верхнего уровня.
func runQueryOpt(ctx context.Context, db *store.DB, args map[string]interface{}, run func(q *query.Query) (interface{}, error)) (interface{}, error) {
	dsinfoID, err := optionalInt(args, "dsinfo_id")
	if err != nil {
		return nil, err
	}
	resolver := func(ctx context.Context, db *store.DB) (*query.ProfileContext, error) {
		return querysvc.ResolveQueryProfile(ctx, db, int64(dsinfoID))
	}
	var items interface{}
	if db != nil {
		items, err = querysvc.ExecuteWithDB(ctx, db, resolver, run)
	} else {
		items, err = querysvc.ExecuteWithProfile(ctx, resolver, run)
	}
	if err != nil {
		return nil, err
	}
	out := map[string]interface{}{
		"count": resultCount(items),
		"items": normalizeNilResults(items),
	}
	if warnings := query.CollectBranchWarnings(items); len(warnings) > 0 {
		out["warnings"] = warnings
	}
	return out, nil
}

// runQueryOptPlain выполняет query-инструмент без контекста профиля:
// callers/relations/inspect не выбирают копию сущности.
func runQueryOptPlain(db *store.DB, run func(q *query.Query) (interface{}, error)) (interface{}, error) {
	var items interface{}
	var err error
	if db != nil {
		items, err = querysvc.ExecuteWith(db, run)
	} else {
		items, err = querysvc.Execute(run)
	}
	if err != nil {
		return nil, err
	}
	return map[string]interface{}{
		"count": resultCount(items),
		"items": normalizeNilResults(items),
	}, nil
}

func normalizeNilResults(results interface{}) interface{} {
	if results == nil {
		return []interface{}{}
	}
	value := reflect.ValueOf(results)
	if !value.IsValid() {
		return []interface{}{}
	}
	if value.Kind() == reflect.Slice && value.IsNil() {
		return reflect.MakeSlice(value.Type(), 0, 0).Interface()
	}
	return results
}

func resultCount(results interface{}) int {
	value := reflect.ValueOf(results)
	if !value.IsValid() {
		return 0
	}
	if value.Kind() == reflect.Slice || value.Kind() == reflect.Array {
		return value.Len()
	}
	return 1
}

func objectSchema(properties map[string]interface{}) map[string]interface{} {
	return map[string]interface{}{
		"type":       "object",
		"properties": properties,
	}
}

func querySchema(requiredField string, requiredProp map[string]interface{}, optional map[string]interface{}) map[string]interface{} {
	props := map[string]interface{}{
		requiredField: requiredProp,
	}
	for k, v := range optional {
		props[k] = v
	}
	schema := objectSchema(props)
	schema["required"] = []string{requiredField}
	return schema
}

func stringProp(description string) map[string]interface{} {
	return map[string]interface{}{"type": "string", "description": description}
}

func boolProp(description string) map[string]interface{} {
	return map[string]interface{}{"type": "boolean", "description": description}
}

func intProp(description string) map[string]interface{} {
	return map[string]interface{}{"type": "integer", "description": description}
}

func intSliceProp(description string) map[string]interface{} {
	return map[string]interface{}{
		"type":        "array",
		"description": description,
		"items":       map[string]interface{}{"type": "integer"},
	}
}

func stringSliceProp(description string) map[string]interface{} {
	return map[string]interface{}{
		"type":        "array",
		"description": description,
		"items":       map[string]interface{}{"type": "string"},
	}
}

func requiredString(args map[string]interface{}, key string) (string, error) {
	value, ok := args[key]
	if !ok {
		return "", fmt.Errorf("missing required argument: %s", key)
	}
	str, ok := value.(string)
	if !ok || str == "" {
		return "", fmt.Errorf("argument %s must be non-empty string", key)
	}
	return str, nil
}

func optionalString(args map[string]interface{}, key string) (string, error) {
	value, ok := args[key]
	if !ok || value == nil {
		return "", nil
	}
	str, ok := value.(string)
	if !ok {
		return "", fmt.Errorf("argument %s must be string", key)
	}
	return str, nil
}

func optionalBool(args map[string]interface{}, key string) (bool, error) {
	value, ok := args[key]
	if !ok || value == nil {
		return false, nil
	}
	boolean, ok := value.(bool)
	if !ok {
		return false, fmt.Errorf("argument %s must be boolean", key)
	}
	return boolean, nil
}

var (
	queryDefaultLimit = 100
	queryMaxLimit     = 1000
)

// SetQueryLimits устанавливает лимиты для query-вызовов из конфига.
func SetQueryLimits(defaultLimit, maxLimit int) {
	if defaultLimit > 0 {
		queryDefaultLimit = defaultLimit
	}
	if maxLimit > 0 {
		queryMaxLimit = maxLimit
	}
}

func optionalLimit(args map[string]interface{}) int {
	value, ok := args["limit"]
	if !ok || value == nil {
		return queryDefaultLimit
	}
	var result int
	switch v := value.(type) {
	case float64:
		result = int(v)
	case int:
		result = v
	default:
		return queryDefaultLimit
	}
	if result <= 0 {
		return queryDefaultLimit
	}
	if result > queryMaxLimit {
		return queryMaxLimit
	}
	return result
}

func optionalInt64(args map[string]interface{}, key string) (int64, error) {
	value, ok := args[key]
	if !ok || value == nil {
		return 0, nil
	}
	return integerValue(value, key, 64)
}

// buildTimelineFilter constructs a TimelineFilter from common MCP args.
func buildTimelineFilter(args map[string]interface{}) (rtisvc.TimelineFilter, error) {
	var filter rtisvc.TimelineFilter

	className, err := optionalString(args, "class_name")
	if err != nil {
		return filter, err
	}
	filter.ClassName = className

	methodName, err := optionalString(args, "method_name")
	if err != nil {
		return filter, err
	}
	filter.MethodName = methodName

	formatVal, err := optionalString(args, "format")
	if err != nil {
		return filter, err
	}
	filter.Format = formatVal

	if v, err := optionalString(args, "time_from"); err != nil {
		return filter, err
	} else if v != "" {
		t, perr := time.Parse(time.RFC3339, v)
		if perr != nil {
			return filter, fmt.Errorf("invalid time_from (expected RFC3339): %w", perr)
		}
		filter.TimeFrom = &t
	}

	if v, err := optionalString(args, "time_to"); err != nil {
		return filter, err
	} else if v != "" {
		t, perr := time.Parse(time.RFC3339, v)
		if perr != nil {
			return filter, fmt.Errorf("invalid time_to (expected RFC3339): %w", perr)
		}
		filter.TimeTo = &t
	}

	pidVal, err := optionalInt(args, "pid")
	if err != nil {
		return filter, err
	}
	if pidVal > 0 {
		filter.PID = &pidVal
	}

	return filter, nil
}

func toJSONText(value interface{}) (string, error) {
	data, err := json.Marshal(value)
	if err != nil {
		return "", err
	}
	return string(data), nil
}
