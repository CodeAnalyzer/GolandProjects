package review

import (
	"context"
	"database/sql"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"strings"

	"github.com/codebase/internal/model"
	sqlparser "github.com/codebase/internal/parser/sql"
)

// Precompiled regexes for hot-path functions (resolveArgType, resolveCaseType, extractFuncColumnRefs)
var (
	reCaseStart      = regexp.MustCompile(`(?i)^case\b`)
	reNumericLiteral = regexp.MustCompile(`^\d+(\.\d+)?$`)
	reFuncCall       = regexp.MustCompile(`(?i)^([a-z_][a-z0-9_]*)\s*\(`)
	reColumnNameOnly = regexp.MustCompile(`(?i)^[a-z_][a-z0-9_]*$`)
	reThenExpr       = regexp.MustCompile(`(?is)\bthen\b\s+(.*?)(?:\bwhen\b|\belse\b|\bend\b)`)
	reElseExpr       = regexp.MustCompile(`(?is)\belse\b\s+(.*?)(?:\bend\b)`)
	reStringLiteral  = regexp.MustCompile(`'[^']*'`)
	reFuncName       = regexp.MustCompile(`(?i)\b([a-z_][a-z0-9_]*)\s*\(`)
	reDigitStart     = regexp.MustCompile(`^\d`)
	reColumnRef      = regexp.MustCompile(`(?i)(` + sqlparser.IdentSegmentPattern + `)(?:\.(` + sqlparser.IdentSegmentPattern + `))?`)
	reTableColumnRef = regexp.MustCompile(`(?i)(` + sqlparser.IdentSegmentPattern + `)\s*\.\s*(` + sqlparser.IdentSegmentPattern + `)`)
	reNumericSigned  = regexp.MustCompile(`^-?\d+(\.\d+)?$`)
	reArithOp        = regexp.MustCompile(`(?i)\s[+\-*/]\s`)

	// Precompiled regexes for slow-path rules (dateIntoString, emptyStringDate, floatToStringConvert, etc.)
	reInsertValues       = regexp.MustCompile(`(?is)insert\s+(?:into\s+)?([a-z_#][a-z0-9_#]*)[^\(]*\((.*?)\)\s*values\s*\((.*?)\)`)
	reConvertTypedCall   = regexp.MustCompile(`(?is)\bconvert\s*\(\s*([a-z_][a-z0-9_]*(?:\s*\([^)]*\))?)\s*,\s*(.+?)\s*\)`)
	reCastTypedCall      = regexp.MustCompile(`(?is)\bcast\s*\(\s*(.+?)\s+as\s+([a-z_][a-z0-9_]*(?:\s*\([^)]*\))?)\s*\)`)
	reConvertStart       = regexp.MustCompile(`(?i)\bconvert\s*\(`)
	reCastStart          = regexp.MustCompile(`(?i)\bcast\s*\(`)
	reSetRowcount        = regexp.MustCompile(`(?is)\bset\s+rowcount\s+(\d+)`)
	reDeclareCursor      = regexp.MustCompile(`(?i)\bDECLARE\s+(#?\w+)\s+(?:INSENSITIVE\s+)?CURSOR\s+FOR\b`)
	reDeclareCursorMacro = regexp.MustCompile(`(?i)\b__DECLARE_CURSOR__\s*\(\s*(#?\w+)\s*\)`)
	reOpenCursor         = regexp.MustCompile(`(?i)\bOPEN\s+(#?\w+)`)
	reFetchCursorFrom    = regexp.MustCompile(`(?i)\bFETCH\s+(?:\w+\s+)*?FROM\s+(#?\w+)`)
	reFetchCursorDirect  = regexp.MustCompile(`(?i)\b(?:FETCH|__FETCH_NEXT__)\s+(?:NEXT\s+|PRIOR\s+|FIRST\s+|LAST\s+)?(#?\w+)\s+INTO\b`)
	reCloseCursor        = regexp.MustCompile(`(?i)\bCLOSE\s+(#?\w+)`)
	reDeallocCursor      = regexp.MustCompile(`(?i)\bDEALLOCATE\s+(?:CURSOR\s+)?(#?\w+)`)
	reDeallocCursorMacro = regexp.MustCompile(`(?i)\b__DEALLOCATE_CURSOR__\s*\(\s*(#?\w+)\s*\)`)
	reSystemCursor       = regexp.MustCompile(`^@@`)
	reVarAssignInSelect  = regexp.MustCompile(`(?is)^\s*(@[A-Za-z_][A-Za-z0-9_]*)\s*=\s*(.+)$`)
	reEqOperands         = regexp.MustCompile(`(?i)(@?\w+(?:\.\w+)?)\s*=\s*(@?\w+(?:\.\w+)?)`)
	reWhitespace         = regexp.MustCompile(`\s+`)
)

func (r *Runner) checkForeignTables(ctx context.Context, parsed *sqlparser.ParseResult, file *indexedFile, prefix string) ([]Finding, error) {
	tables := dedupeTableRefs(parsed.Tables, prefix)
	findings := make([]Finding, 0)
	for _, table := range tables {
		if strings.EqualFold(prefix, "t") && isSharedTTable(table.Name) {
			continue
		}
		targetProductIDs := r.cachedLookupTableProductIDs(ctx, table.Name)
		if len(targetProductIDs) == 0 {
			continue
		}
		if _, ok := targetProductIDs[file.DsProductID]; ok {
			continue
		}
		rule := RuleForeignTablesUsing
		if strings.EqualFold(prefix, "p") {
			rule = RuleForeignPTablesUsing
		}
		var targetProductID int64
		for id := range targetProductIDs {
			targetProductID = id
			break
		}
		findings = append(findings, Finding{
			Rule:             rule,
			Severity:         SeverityFineCode,
			Message:          "Использование таблицы чужого продукта",
			File:             file.Path,
			Line:             table.Line,
			Object:           table.Name,
			CurrentProductID: file.DsProductID,
			TargetProductID:  targetProductID,
		})
	}
	return findings, nil
}

func (r *Runner) checkDatatypeFetchInto(ctx context.Context, parsed *sqlparser.ParseResult, file *indexedFile) ([]Finding, error) {
	findings := make([]Finding, 0)
	seen := make(map[string]struct{})

	content, err := r.fileContent(ctx, file.Path)
	if err != nil {
		return nil, err
	}

	contentStr := string(content)
	variableTypes := collectVariableTypes(parsed, contentStr)
	r.enrichVariableTypesFromAPI(ctx, variableTypes, parsed, contentStr)
	cursorDeclarations := parseCursorDeclarations(contentStr)
	if len(cursorDeclarations) == 0 {
		return findings, nil
	}

	for _, fragment := range parsed.Fragments {
		if fragment == nil {
			continue
		}

		stmt, ok := parseFetchIntoStatement(fragment.QueryText)
		if !ok {
			continue
		}

		// Строка FETCH вычисляется по смещению префикса внутри фрагмента:
		// fragment.LineNumber может указывать на склеенный оператор (open).
		fetchLine := fetchIntoStatementLine(fragment.QueryText, fragment.LineNumber)

		// Спаривание — с ближайшей декларацией выше по файлу: при
		// переобъявлении курсора выражения чужих жизней не участвуют.
		cursorDecl, exists := nearestCursorDeclaration(cursorDeclarations, stmt.CursorName, fetchLine)
		if !exists {
			continue
		}

		aliasMap := parseAliasMap(cursorDecl.FromClause)
		aliasMap = applyCTETablesToAliasMap(aliasMap, cursorDecl.CTETables)
		defaultTable := parseFirstFromTable(cursorDecl.FromClause)

		count := len(stmt.Variables)
		if len(cursorDecl.SelectExpressions) < count {
			count = len(cursorDecl.SelectExpressions)
		}

		for i := 0; i < count; i++ {
			targetVariable := strings.TrimSpace(stmt.Variables[i])
			if targetVariable == "" {
				continue
			}
			targetType := variableTypes[normalizeVariableName(targetVariable)]
			if targetType == "" {
				continue
			}

			sourceExpr := strings.TrimSpace(cursorDecl.SelectExpressions[i])
			if sourceExpr == "" {
				continue
			}

			if hasExplicitConversion(sourceExpr, targetType) {
				continue
			}

			sourceTypes := r.resolveCursorSourceTypes(ctx, sourceExpr, aliasMap, defaultTable)
			for _, sourceType := range sourceTypes {
				if !isPotentialPrecisionLoss(sourceType, targetType) {
					continue
				}
				key := fmt.Sprintf("%d|%s|%s", fetchLine, normalizeVariableName(targetVariable), normalizeDataType(sourceType))
				if _, exists := seen[key]; exists {
					continue
				}
				seen[key] = struct{}{}
				findings = append(findings, Finding{
					Rule:             RuleDatatype,
					Severity:         SeverityFineCode,
					Message:          fmt.Sprintf("Потеря точности типов данных: %s -> %s", sourceType, targetType),
					File:             file.Path,
					Line:             fetchLine,
					Object:           targetVariable,
					CurrentProductID: file.DsProductID,
				})
			}
		}
	}

	return findings, nil
}

func (r *Runner) checkDatatypeSelectAssign(ctx context.Context, parsed *sqlparser.ParseResult, file *indexedFile) ([]Finding, error) {
	findings := make([]Finding, 0)
	seen := make(map[string]struct{})

	content, err := r.fileContent(ctx, file.Path)
	if err != nil {
		return nil, err
	}
	variableTypes := collectVariableTypes(parsed, string(content))
	r.enrichVariableTypesFromAPI(ctx, variableTypes, parsed, string(content))

	for _, fragment := range parsed.Fragments {
		if fragment == nil {
			continue
		}
		stmt, ok := parseSelectAssignStatement(fragment.QueryText)
		if !ok {
			continue
		}

		aliasMap := parseAliasMap(stmt.FromClause)
		aliasMap = applyCTEToAliasMap(aliasMap, fragment.QueryText)
		for _, assignment := range stmt.Assignments {
			targetVariable := normalizeVariableName(assignment.TargetVariable)
			targetType, exists := variableTypes[targetVariable]
			if !exists || targetType == "" {
				continue
			}

			if hasExplicitConversion(assignment.Expression, targetType) {
				continue
			}

			sourceTypes := r.resolveExpressionTypes(ctx, assignment.Expression, aliasMap)
			// Fallback: если resolveExpressionTypes не нашёл table.column ссылок,
			// пробуем resolveArgType (он умеет разбирать переменные и арифметику)
			if len(sourceTypes) == 0 {
				if argType := r.resolveArgType(ctx, assignment.Expression, variableTypes, aliasMap); argType != "" {
					sourceTypes = []string{argType}
				}
			}
			exprTrimmed := strings.TrimSpace(assignment.Expression)
			for _, sourceType := range sourceTypes {
				if reNumericLiteral.MatchString(exprTrimmed) && literalFitsType(exprTrimmed, targetType) {
					continue
				}
				if !isPotentialPrecisionLoss(sourceType, targetType) {
					continue
				}
				key := fmt.Sprintf("%d|%s|%s", fragment.LineNumber, targetVariable, normalizeDataType(sourceType))
				if _, exists := seen[key]; exists {
					continue
				}
				seen[key] = struct{}{}
				findings = append(findings, Finding{
					Rule:             RuleDatatype,
					Severity:         SeverityFineCode,
					Message:          fmt.Sprintf("Потеря точности типов данных: %s -> %s", sourceType, targetType),
					File:             file.Path,
					Line:             fragment.LineNumber,
					Object:           assignment.TargetVariable,
					CurrentProductID: file.DsProductID,
				})
			}
		}
	}

	return findings, nil
}

func (r *Runner) checkIndexWrong(ctx context.Context, file *indexedFile) ([]Finding, error) {
	findings := make([]Finding, 0)

	content, err := r.fileContent(ctx, file.Path)
	if err != nil {
		return nil, err
	}
	lines := strings.Split(string(content), "\n")

	inStatement := false
	stmtStartLine := 0
	stmtBuffer := make([]string, 0)
	parenDepth := 0
	inBlockComment := false

	for i, line := range lines {
		lineNum := i + 1

		if inBlockComment {
			if idx := strings.Index(line, "*/"); idx >= 0 {
				inBlockComment = false
				line = line[idx+2:]
			} else {
				continue
			}
		}

		trimmed := strings.TrimSpace(line)
		if strings.HasPrefix(trimmed, "--") {
			continue
		}

		for {
			if idx := strings.Index(line, "/*"); idx >= 0 {
				endIdx := strings.Index(line[idx:], "*/")
				if endIdx > 0 {
					line = line[:idx] + " " + line[idx+endIdx+2:]
				} else {
					inBlockComment = true
					line = line[:idx]
					break
				}
			} else {
				break
			}
		}

		if inBlockComment {
			continue
		}

		lower := strings.ToLower(line)

		if !inStatement {
			_, startIdx := findStatementStartHint(lower)
			if startIdx >= 0 && !isInComment(line, startIdx) {
				depthBefore := 0
				for j := 0; j < startIdx; j++ {
					switch line[j] {
					case '(':
						depthBefore++
					case ')':
						depthBefore--
					}
				}
				if depthBefore == 0 {
					inStatement = true
					stmtStartLine = lineNum
					stmtBuffer = []string{line}
					parenDepth = countParensRespectingStrings(line)
				}
			}
			continue
		}

		stmtBuffer = append(stmtBuffer, line)
		parenDepth += countParensRespectingStrings(line)

		if hasStatementEnded(lower, stmtBuffer) {
			items, err := r.analyzeStatementForIndexWrong(ctx, stmtBuffer, stmtStartLine, file)
			if err != nil {
				return nil, err
			}
			findings = append(findings, items...)
			inStatement = false
			stmtBuffer = nil
			parenDepth = 0
		}
	}

	if inStatement && len(stmtBuffer) > 0 {
		items, err := r.analyzeStatementForIndexWrong(ctx, stmtBuffer, stmtStartLine, file)
		if err != nil {
			return nil, err
		}
		findings = append(findings, items...)
	}

	return findings, nil
}

func (r *Runner) analyzeStatementForIndexWrong(ctx context.Context, lines []string, startLine int, file *indexedFile) ([]Finding, error) {
	findings := make([]Finding, 0)
	if len(lines) == 0 {
		return findings, nil
	}

	fullText := strings.Join(lines, " ")
	trimmedText := normalizeHintStatementText(strings.TrimSpace(fullText))
	tables := extractTablesFromFromClause(trimmedText)
	if len(tables) == 0 {
		return findings, nil
	}

	conditionColumns := extractConditionColumnsForIndexWrong(trimmedText, tables)
	joinColumns := extractJoinColumnsForIndexWrong(trimmedText, tables)
	hasForceOrder := containsForceOrderMacro(strings.ToLower(trimmedText))
	whereOnlyColumns := extractWhereOnlyColumnsForIndexWrong(trimmedText, tables)
	seen := make(map[string]struct{})

	for i, table := range tables {
		if shouldSkipTableCheck(table.TableName) {
			continue
		}
		if table.Hint == "" || table.IndexName == "" {
			continue
		}

		tableName := normalizeIdentifier(table.TableName)
		indexName := normalizeIdentifier(table.IndexName)
		if tableName == "" || indexName == "" {
			continue
		}

		key := tableName + "|" + indexName
		if _, exists := seen[key]; exists {
			continue
		}
		seen[key] = struct{}{}

		var cols map[string]struct{}
		if hasForceOrder && i == 0 {
			cols = whereOnlyColumns[tableConditionKey(table)]
		} else {
			cols = conditionColumns[tableConditionKey(table)]
		}
		if len(cols) == 0 {
			continue
		}
		joinCols := joinColumns[tableConditionKey(table)]

		candidates, err := r.lookupTableIndexCandidates(ctx, tableName)
		if err != nil {
			return nil, err
		}
		if len(candidates) == 0 {
			continue
		}

		chosenFound := false
		chosenScore := 0
		chosenFields := make([]string, 0)
		bestScore := 0
		bestNames := make([]string, 0)

		for _, candidate := range candidates {
			score := calculateIndexPrefixMatch(candidate.Fields, cols)
			if score > bestScore {
				bestScore = score
				bestNames = []string{candidate.Name}
			} else if score == bestScore && score > 0 {
				bestNames = append(bestNames, candidate.Name)
			}

			if strings.EqualFold(normalizeIdentifier(candidate.Name), indexName) {
				chosenFound = true
				// Шаг 1: chosenScore как максимум по всем кандидатам с тем же именем
				if score > chosenScore {
					chosenScore = score
					chosenFields = candidate.Fields
				}
			}
		}

		if !chosenFound || bestScore <= chosenScore {
			continue
		}

		if shouldKeepChosenIndexForPKJoin(indexName, chosenFields, joinCols) {
			continue
		}

		bestNames = normalizeIndexNameList(bestNames)

		// Шаг 2: проверяем, что среди bestNames есть индекс, отличный от выбранного
		// (не просто другая версия/регистр того же индекса)
		hasDifferentIndex := false
		for _, name := range bestNames {
			if !strings.EqualFold(normalizeIdentifier(name), indexName) {
				hasDifferentIndex = true
				break
			}
		}
		if !hasDifferentIndex {
			continue
		}
		findings = append(findings, Finding{
			Rule:             RuleIndexWrong,
			Severity:         SeverityDeployStopper,
			Message:          fmt.Sprintf("Для таблицы %s указан индекс %s, но по условиям лучше подходит %s", tableName, indexName, strings.Join(bestNames, ", ")),
			File:             file.Path,
			Line:             startLine,
			Object:           fmt.Sprintf("%s.%s", tableName, indexName),
			CurrentProductID: file.DsProductID,
		})
	}

	return findings, nil
}

func (r *Runner) checkUpdateOnlyVar(ctx context.Context, file *indexedFile) ([]Finding, error) {
	findings := make([]Finding, 0)

	content, err := r.fileContent(ctx, file.Path)
	if err != nil {
		return nil, err
	}
	lines := strings.Split(string(content), "\n")

	inStatement := false
	stmtStartLine := 0
	stmtBuffer := make([]string, 0)
	parenDepth := 0
	inBlockComment := false

	for i, line := range lines {
		lineNum := i + 1

		if inBlockComment {
			if idx := strings.Index(line, "*/"); idx >= 0 {
				inBlockComment = false
				line = line[idx+2:]
			} else {
				continue
			}
		}

		trimmed := strings.TrimSpace(line)
		if strings.HasPrefix(trimmed, "--") {
			continue
		}

		for {
			if idx := strings.Index(line, "/*"); idx >= 0 {
				endIdx := strings.Index(line[idx:], "*/")
				if endIdx > 0 {
					line = line[:idx] + " " + line[idx+endIdx+2:]
				} else {
					inBlockComment = true
					line = line[:idx]
					break
				}
			} else {
				break
			}
		}

		if inBlockComment {
			continue
		}

		lower := strings.ToLower(line)

		if !inStatement {
			if idx := findKeywordPosition(lower, "update"); idx >= 0 && !isInComment(line, idx) {
				depthBefore := 0
				for j := 0; j < idx; j++ {
					switch line[j] {
					case '(':
						depthBefore++
					case ')':
						depthBefore--
					}
				}
				if depthBefore == 0 {
					inStatement = true
					stmtStartLine = lineNum
					stmtBuffer = []string{line}
					parenDepth = countParensRespectingStrings(line)
				}
			}
			continue
		}

		stmtBuffer = append(stmtBuffer, line)
		parenDepth += countParensRespectingStrings(line)

		if hasStatementEnded(lower, stmtBuffer) {
			finding := analyzeStatementForUpdateOnlyVar(stmtBuffer, stmtStartLine, file)
			if finding != nil {
				findings = append(findings, *finding)
			}
			inStatement = false
			stmtBuffer = nil
			parenDepth = 0
		}
	}

	if inStatement && len(stmtBuffer) > 0 {
		finding := analyzeStatementForUpdateOnlyVar(stmtBuffer, stmtStartLine, file)
		if finding != nil {
			findings = append(findings, *finding)
		}
	}

	return findings, nil
}

func analyzeStatementForUpdateOnlyVar(lines []string, startLine int, file *indexedFile) *Finding {
	if len(lines) == 0 {
		return nil
	}

	fullText := strings.Join(lines, " ")
	lower := strings.ToLower(fullText)

	// Проверяем, что это UPDATE
	if findKeywordPosition(lower, "update") == -1 {
		return nil
	}

	// Находим SET clause
	setIdx := findKeywordPosition(lower, "set")
	if setIdx == -1 {
		return nil
	}

	// Извлекаем SET-часть
	setPart := fullText[setIdx+3:]
	lowerSetPart := strings.ToLower(setPart)

	// Обрезаем до WHERE, FROM или другого ключевого слова
	endMarkers := []string{" where ", " from ", ";", " output ", " option "}
	endIdx := len(setPart)
	for _, marker := range endMarkers {
		if idx := findKeywordPosition(lowerSetPart, strings.TrimSpace(marker)); idx >= 0 {
			if idx < endIdx {
				endIdx = idx
			}
		}
	}
	setPart = setPart[:endIdx]

	// Разбиваем на присваивания с учетом вложенности
	assignments := splitTopLevelSetAssignments(setPart)
	if len(assignments) == 0 {
		return nil
	}

	hasFieldUpdate := false
	hasVariableUpdate := false

	for _, assignment := range assignments {
		assignment = strings.TrimSpace(assignment)
		if assignment == "" {
			continue
		}

		// Находим левую часть присваивания
		eqIdx := strings.Index(assignment, "=")
		if eqIdx == -1 {
			continue
		}

		leftPart := strings.TrimSpace(assignment[:eqIdx])
		leftPart = normalizeIdentifier(leftPart)

		if leftPart == "" {
			continue
		}

		// Проверяем, является ли левая часть переменной
		if strings.HasPrefix(leftPart, "@") {
			hasVariableUpdate = true
		} else {
			// Это поле таблицы (с алиасом или без)
			hasFieldUpdate = true
		}
	}

	// Если есть обновление полей - всё ок
	if hasFieldUpdate {
		return nil
	}

	// Если есть только обновления переменных - это ошибка
	if hasVariableUpdate {
		return &Finding{
			Rule:             RuleUpdateOnlyVar,
			Severity:         SeverityDeployStopper,
			Message:          "UPDATE содержит только присваивания переменным, без обновления полей таблицы",
			File:             file.Path,
			Line:             startLine,
			Object:           "",
			CurrentProductID: file.DsProductID,
		}
	}

	return nil
}

func (r *Runner) checkPTableSpid(ctx context.Context, file *indexedFile) ([]Finding, error) {
	findings := make([]Finding, 0)

	macroResult, err := r.fileProcessedContent(ctx, file.Path)
	if err != nil {
		return nil, err
	}
	contentStr := macroResult.Content
	lines := strings.Split(contentStr, "\n")

	inStatement := false
	stmtStartLine := 0
	stmtBuffer := make([]string, 0)
	parenDepth := 0
	inBlockComment := false

	for i, line := range lines {
		lineNum := i + 1

		if inBlockComment {
			if idx := strings.Index(line, "*/"); idx >= 0 {
				inBlockComment = false
				line = line[idx+2:]
			} else {
				continue
			}
		}

		trimmed := strings.TrimSpace(line)
		if strings.HasPrefix(trimmed, "--") {
			continue
		}

		for {
			if idx := strings.Index(line, "/*"); idx >= 0 {
				endIdx := strings.Index(line[idx:], "*/")
				if endIdx > 0 {
					line = line[:idx] + " " + line[idx+endIdx+2:]
				} else {
					inBlockComment = true
					line = line[:idx]
					break
				}
			} else {
				break
			}
		}

		if inBlockComment {
			continue
		}

		lower := strings.ToLower(line)

		if !inStatement {
			stmtType, startIdx := findStatementStart(lower)
			if startIdx >= 0 && (stmtType == "select" || stmtType == "update" || stmtType == "delete" || stmtType == "merge") && !isInComment(line, startIdx) {
				depthBefore := 0
				for j := 0; j < startIdx; j++ {
					switch line[j] {
					case '(':
						depthBefore++
					case ')':
						depthBefore--
					}
				}
				if depthBefore == 0 {
					inStatement = true
					stmtStartLine = lineNum
					stmtBuffer = []string{line}
					parenDepth = countParensRespectingStrings(line)
				}
			}
			continue
		}

		stmtBuffer = append(stmtBuffer, line)
		parenDepth += countParensRespectingStrings(line)

		if hasStatementEnded(lower, stmtBuffer) {
			items, err := r.analyzeStatementForPTableSpid(ctx, stmtBuffer, stmtStartLine, file)
			if err != nil {
				return nil, err
			}
			findings = append(findings, items...)
			inStatement = false
			stmtBuffer = nil
			parenDepth = 0
		}
	}

	if inStatement && len(stmtBuffer) > 0 {
		items, err := r.analyzeStatementForPTableSpid(ctx, stmtBuffer, stmtStartLine, file)
		if err != nil {
			return nil, err
		}
		findings = append(findings, items...)
	}

	return findings, nil
}

func (r *Runner) analyzeStatementForPTableSpid(ctx context.Context, lines []string, startLine int, file *indexedFile) ([]Finding, error) {
	_ = ctx
	findings := make([]Finding, 0)
	if len(lines) == 0 {
		return findings, nil
	}

	fullText := strings.Join(lines, " ")
	trimmedText := normalizeHintStatementText(strings.TrimSpace(fullText))

	tables := extractTablesFromFromClause(trimmedText)
	if len(tables) == 0 {
		return findings, nil
	}

	// Фильтруем только p-таблицы
	pTables := make([]tableFromClause, 0)
	for _, table := range tables {
		tableName := normalizeIdentifier(table.TableName)
		if tableName == "" || !strings.HasPrefix(tableName, "p") {
			continue
		}
		pTables = append(pTables, table)
	}

	if len(pTables) == 0 {
		return findings, nil
	}

	// Проверяем условия по SPID для каждой p-таблицы
	spidConditions := extractSpidConditions(trimmedText)
	for _, table := range pTables {
		tableName := normalizeIdentifier(table.TableName)
		tableKey := tableConditionKey(table)
		if _, hasSpidCondition := spidConditions[tableKey]; !hasSpidCondition {
			findings = append(findings, Finding{
				Rule:             RulePTableSpid,
				Severity:         SeverityDeployStopper,
				Message:          fmt.Sprintf("Для p-таблицы %s отсутствует условие по полю SPID", tableName),
				File:             file.Path,
				Line:             startLine,
				Object:           tableName,
				CurrentProductID: file.DsProductID,
			})
		}
	}

	return findings, nil
}

func (r *Runner) checkForceOrder2Tbl(ctx context.Context, file *indexedFile) ([]Finding, error) {
	findings := make([]Finding, 0)

	macroResult, err := r.fileProcessedContent(ctx, file.Path)
	if err != nil {
		return nil, err
	}
	contentStr := macroResult.Content
	lines := strings.Split(contentStr, "\n")

	inStatement := false
	stmtStartLine := 0
	stmtBuffer := make([]string, 0)
	parenDepth := 0
	inBlockComment := false

	for i, line := range lines {
		lineNum := i + 1

		if inBlockComment {
			if idx := strings.Index(line, "*/"); idx >= 0 {
				inBlockComment = false
				line = line[idx+2:]
			} else {
				continue
			}
		}

		trimmed := strings.TrimSpace(line)
		if strings.HasPrefix(trimmed, "--") {
			continue
		}

		for {
			if idx := strings.Index(line, "/*"); idx >= 0 {
				endIdx := strings.Index(line[idx:], "*/")
				if endIdx > 0 {
					line = line[:idx] + " " + line[idx+endIdx+2:]
				} else {
					inBlockComment = true
					line = line[:idx]
					break
				}
			} else {
				break
			}
		}

		if inBlockComment {
			continue
		}

		lower := strings.ToLower(line)

		if !inStatement {
			stmtType, startIdx := findStatementStart(lower)
			if startIdx >= 0 && (stmtType == "select" || stmtType == "update" || stmtType == "delete" || stmtType == "merge") && !isInComment(line, startIdx) {
				depthBefore := 0
				for j := 0; j < startIdx; j++ {
					switch line[j] {
					case '(':
						depthBefore++
					case ')':
						depthBefore--
					}
				}
				if depthBefore == 0 {
					inStatement = true
					stmtStartLine = lineNum
					stmtBuffer = []string{line}
					parenDepth = countParensRespectingStrings(line)
				}
			}
			continue
		}

		stmtBuffer = append(stmtBuffer, line)
		parenDepth += countParensRespectingStrings(line)

		if hasStatementEnded(lower, stmtBuffer) {
			finding := analyzeStatementForForceOrder2Tbl(stmtBuffer, stmtStartLine, file)
			if finding != nil {
				findings = append(findings, *finding)
			}
			inStatement = false
			stmtBuffer = nil
			parenDepth = 0
		}
	}

	if inStatement && len(stmtBuffer) > 0 {
		finding := analyzeStatementForForceOrder2Tbl(stmtBuffer, stmtStartLine, file)
		if finding != nil {
			findings = append(findings, *finding)
		}
	}

	return findings, nil
}

func analyzeStatementForForceOrder2Tbl(lines []string, startLine int, file *indexedFile) *Finding {
	if len(lines) == 0 {
		return nil
	}

	fullText := strings.Join(lines, " ")
	trimmedText := normalizeHintStatementText(strings.TrimSpace(fullText))

	// Извлекаем таблицы из FROM clause
	tables := extractTablesFromFromClause(trimmedText)
	if len(tables) < 2 {
		return nil
	}

	// Проверяем наличие макроса M_FORCEORDER* во всем тексте оператора (включая UNION)
	if containsForceOrderMacro(strings.ToLower(fullText)) {
		return nil
	}

	// Нет макроса при ≥2 таблицах - это ошибка
	tableNames := make([]string, 0, len(tables))
	for _, t := range tables {
		tableNames = append(tableNames, normalizeIdentifier(t.TableName))
	}

	// Остальные допустимые force-order макросы для текста сообщения собираются
	// из единого списка forceOrderMacros; M_FORCEORDER исключается по имени,
	// а не по позиции в списке (перестановка элементов не меняет текст).
	otherForceOrder := make([]string, 0, len(forceOrderMacros))
	for _, macro := range forceOrderMacros {
		if macro != "M_FORCEORDER" {
			otherForceOrder = append(otherForceOrder, macro)
		}
	}

	return &Finding{
		Rule:             RuleForceOrder2Tbl,
		Severity:         SeverityDeployStopper,
		Message:          fmt.Sprintf("Запрос с %d таблицами (%s) требует макроса M_FORCEORDER (или %s)", len(tables), strings.Join(tableNames, ", "), strings.Join(otherForceOrder, ", ")),
		File:             file.Path,
		Line:             startLine,
		Object:           strings.Join(tableNames, ", "),
		CurrentProductID: file.DsProductID,
	}
}

func (r *Runner) checkSaveTran(ctx context.Context, file *indexedFile) ([]Finding, error) {
	findings := make([]Finding, 0)

	content, err := r.fileContent(ctx, file.Path)
	if err != nil {
		return nil, err
	}
	lines := strings.Split(string(content), "\n")

	inBlockComment := false

	for i, line := range lines {
		lineNum := i + 1

		if inBlockComment {
			if idx := strings.Index(line, "*/"); idx >= 0 {
				inBlockComment = false
				line = line[idx+2:]
			} else {
				continue
			}
		}

		trimmed := strings.TrimSpace(line)
		if strings.HasPrefix(trimmed, "--") {
			continue
		}

		for {
			if idx := strings.Index(line, "/*"); idx >= 0 {
				endIdx := strings.Index(line[idx:], "*/")
				if endIdx > 0 {
					line = line[:idx] + " " + line[idx+endIdx+2:]
				} else {
					inBlockComment = true
					line = line[:idx]
					break
				}
			} else {
				break
			}
		}

		if inBlockComment {
			continue
		}

		lower := strings.ToLower(stripQuotedSegments(line))

		// Ищем SAVE TRAN или SAVE TRANSACTION
		if hasSaveTran(lower) {
			findings = append(findings, Finding{
				Rule:             RuleSaveTran,
				Severity:         SeverityDeployStopper,
				Message:          "Обнаружена конструкция SAVE TRAN - использование точек сохранения запрещено",
				File:             file.Path,
				Line:             lineNum,
				Object:           "",
				CurrentProductID: file.DsProductID,
			})
		}
	}

	return findings, nil
}

func (r *Runner) checkUseDrop(ctx context.Context, file *indexedFile) ([]Finding, error) {
	findings := make([]Finding, 0)

	content, err := r.fileContent(ctx, file.Path)
	if err != nil {
		return nil, err
	}
	lines := strings.Split(string(content), "\n")

	inProcBody := false
	inBlockComment := false
	parenDepth := 0

	for i, line := range lines {
		lineNum := i + 1

		if inBlockComment {
			if idx := strings.Index(line, "*/"); idx >= 0 {
				inBlockComment = false
				line = line[idx+2:]
			} else {
				continue
			}
		}

		trimmed := strings.TrimSpace(line)
		if strings.HasPrefix(trimmed, "--") {
			continue
		}

		for {
			if idx := strings.Index(line, "/*"); idx >= 0 {
				endIdx := strings.Index(line[idx:], "*/")
				if endIdx > 0 {
					line = line[:idx] + " " + line[idx+endIdx+2:]
				} else {
					inBlockComment = true
					line = line[:idx]
					break
				}
			} else {
				break
			}
		}

		if inBlockComment {
			continue
		}

		lower := strings.ToLower(line)

		// Ищем начало тела процедуры
		if !inProcBody {
			if isCreateProcStart(lower) {
				inProcBody = true
				parenDepth = countParensRespectingStrings(line)
			}
			continue
		}

		// Мы внутри тела процедуры
		parenDepth += countParensRespectingStrings(line)

		// Проверяем на DROP или DROP_CREATE
		if hasDropInLine(lower) {
			findings = append(findings, Finding{
				Rule:             RuleUseDrop,
				Severity:         SeverityDeployStopper,
				Message:          "Обнаружена конструкция DROP в теле процедуры — использование DROP внутри процедур запрещено",
				File:             file.Path,
				Line:             lineNum,
				Object:           "",
				CurrentProductID: file.DsProductID,
			})
		}

		// Проверяем конец тела процедуры (по GO или началу нового CREATE)
		if isProcBodyEnd(lower) {
			inProcBody = false
			parenDepth = 0
		}
	}

	return findings, nil
}

func (r *Runner) checkMathOperations(ctx context.Context, file *indexedFile) ([]Finding, error) {
	findings := make([]Finding, 0)

	content, err := r.fileContent(ctx, file.Path)
	if err != nil {
		return nil, err
	}
	lines := strings.Split(string(content), "\n")

	inBlockComment := false

	for i, line := range lines {
		lineNum := i + 1

		if inBlockComment {
			if idx := strings.Index(line, "*/"); idx >= 0 {
				inBlockComment = false
				line = line[idx+2:]
			} else {
				continue
			}
		}

		trimmed := strings.TrimSpace(line)
		if strings.HasPrefix(trimmed, "--") {
			continue
		}

		for {
			if idx := strings.Index(line, "/*"); idx >= 0 {
				endIdx := strings.Index(line[idx:], "*/")
				if endIdx > 0 {
					line = line[:idx] + " " + line[idx+endIdx+2:]
				} else {
					inBlockComment = true
					line = line[:idx]
					break
				}
			} else {
				break
			}
		}

		if inBlockComment {
			continue
		}

		lower := strings.ToLower(line)

		// Проверяем BETWEEN ... AND
		if betweenExpr := extractBetweenWithMathOp(lower); betweenExpr != "" {
			findings = append(findings, Finding{
				Rule:             RuleMathOperations,
				Severity:         SeverityDeployStopper,
				Message:          "Обнаружена математическая операция в условии BETWEEN — риск переполнения типа при расширении результата",
				File:             file.Path,
				Line:             lineNum,
				Object:           betweenExpr,
				CurrentProductID: file.DsProductID,
			})
			continue
		}

		// Проверяем сравнения с математическими операциями
		if expr := extractComparisonWithMathOp(lower); expr != "" {
			findings = append(findings, Finding{
				Rule:             RuleMathOperations,
				Severity:         SeverityDeployStopper,
				Message:          "Обнаружена математическая операция в условии сравнения — риск переполнения типа при расширении результата",
				File:             file.Path,
				Line:             lineNum,
				Object:           expr,
				CurrentProductID: file.DsProductID,
			})
		}
	}

	return findings, nil
}

func (r *Runner) checkExistsWithAndInIf(ctx context.Context, file *indexedFile) ([]Finding, error) {
	findings := make([]Finding, 0)

	content, err := r.fileContent(ctx, file.Path)
	if err != nil {
		return nil, err
	}
	lines := strings.Split(string(content), "\n")

	inBlockComment := false

	for i := 0; i < len(lines); i++ {
		lineNum := i + 1

		if inBlockComment {
			if idx := strings.Index(lines[i], "*/"); idx >= 0 {
				inBlockComment = false
				lines[i] = lines[i][idx+2:]
			} else {
				continue
			}
		}

		trimmed := strings.TrimSpace(lines[i])
		if strings.HasPrefix(trimmed, "--") {
			continue
		}

		for {
			if idx := strings.Index(lines[i], "/*"); idx >= 0 {
				endIdx := strings.Index(lines[i][idx:], "*/")
				if endIdx > 0 {
					lines[i] = lines[i][:idx] + " " + lines[i][idx+endIdx+2:]
				} else {
					inBlockComment = true
					lines[i] = lines[i][:idx]
					break
				}
			} else {
				break
			}
		}

		if inBlockComment {
			continue
		}

		lower := strings.ToLower(lines[i])

		// Ищем IF с условием, содержащим AND
		if !strings.Contains(lower, "if ") {
			continue
		}
		ifIdx := strings.Index(lower, "if ")
		if ifIdx > 0 && isOperandChar(lower[ifIdx-1]) {
			continue
		}

		// Накапливаем многострочное условие IF ... BEGIN
		conditionLines := []string{lines[i]}
		conditionLower := strings.ToLower(lines[i])
		// Если на одной строке с IF нет BEGIN — собираем последующие строки
		if !strings.Contains(conditionLower, "begin") {
			for j := i + 1; j < len(lines) && j < i+20; j++ {
				jLower := strings.ToLower(strings.TrimSpace(lines[j]))
				// Останавливаемся, если встретили начало тела IF (без BEGIN)
				// — SQL-оператор или новый IF указывают на начало тела, а не продолжение условия
				if isIfBodyStart(jLower) {
					break
				}
				conditionLines = append(conditionLines, lines[j])
				if strings.Contains(jLower, "begin") {
					break
				}
				// Если встретили конец условия без begin (например, then или else)
				if strings.HasPrefix(jLower, "then") || strings.HasPrefix(jLower, "else") {
					break
				}
			}
		}

		fullCondition := strings.Join(conditionLines, " ")
		fullLower := strings.ToLower(fullCondition)

		if hasIfWithAndAndQueryMulti(fullLower) {
			// Извлекаем условие IF (от "if" до "begin") для object
			objText := fullCondition
			if loc := beginKeywordRe.FindStringIndex(objText); loc != nil {
				objText = objText[:loc[0]]
			}
			// Нормализуем пробелы и переносы строк
			objText = reWhitespace.ReplaceAllString(strings.TrimSpace(objText), " ")
			// Ограничиваем длину
			if len(objText) > 80 {
				objText = objText[:80] + "..."
			}
			findings = append(findings, Finding{
				Rule:             RuleExistsWithAndInIf,
				Severity:         SeverityDeployStopper,
				Message:          "Обнаружено условие IF с запросом к таблицам и AND — запрос может выполняться даже при ложном условии. Используйте вложенный IF",
				File:             file.Path,
				Line:             lineNum,
				Object:           objText,
				CurrentProductID: file.DsProductID,
			})
		}
	}

	return findings, nil
}

func (r *Runner) checkIndexExistsInDB(ctx context.Context, file *indexedFile) ([]Finding, error) {
	findings := make([]Finding, 0)

	macroResult, err := r.fileProcessedContent(ctx, file.Path)
	if err != nil {
		return nil, err
	}
	contentStr := macroResult.Content
	lines := strings.Split(contentStr, "\n")

	inStatement := false
	stmtStartLine := 0
	stmtBuffer := make([]string, 0)
	parenDepth := 0
	inBlockComment := false

	for i, line := range lines {
		lineNum := i + 1

		if inBlockComment {
			if idx := strings.Index(line, "*/"); idx >= 0 {
				inBlockComment = false
				line = line[idx+2:]
			} else {
				continue
			}
		}

		trimmed := strings.TrimSpace(line)
		if strings.HasPrefix(trimmed, "--") {
			continue
		}

		for {
			if idx := strings.Index(line, "/*"); idx >= 0 {
				endIdx := strings.Index(line[idx:], "*/")
				if endIdx > 0 {
					line = line[:idx] + " " + line[idx+endIdx+2:]
				} else {
					inBlockComment = true
					line = line[:idx]
					break
				}
			} else {
				break
			}
		}

		if inBlockComment {
			continue
		}

		lower := strings.ToLower(line)

		if !inStatement {
			_, startIdx := findStatementStartHint(lower)
			if startIdx >= 0 && !isInComment(line, startIdx) {
				depthBefore := 0
				for j := 0; j < startIdx; j++ {
					switch line[j] {
					case '(':
						depthBefore++
					case ')':
						depthBefore--
					}
				}
				if depthBefore == 0 {
					inStatement = true
					stmtStartLine = lineNum
					stmtBuffer = []string{line}
					parenDepth = countParensRespectingStrings(line)
				}
			}
			continue
		}

		stmtBuffer = append(stmtBuffer, line)
		parenDepth += countParensRespectingStrings(line)

		if hasStatementEnded(lower, stmtBuffer) {
			items, err := r.analyzeStatementForIndexExists(ctx, stmtBuffer, stmtStartLine, file)
			if err != nil {
				return nil, err
			}
			findings = append(findings, items...)
			inStatement = false
			stmtBuffer = nil
			parenDepth = 0
		}
	}

	if inStatement && len(stmtBuffer) > 0 {
		items, err := r.analyzeStatementForIndexExists(ctx, stmtBuffer, stmtStartLine, file)
		if err != nil {
			return nil, err
		}
		findings = append(findings, items...)
	}

	// Проверка индексов для макросов M_DELETE_PTABLE*
	ptableFindings, err := r.checkDeletePtableMacros(ctx, lines, macroResult.SourceMap, file)
	if err != nil {
		return nil, err
	}
	findings = append(findings, ptableFindings...)

	return findings, nil
}

func (r *Runner) analyzeStatementForIndexExists(ctx context.Context, lines []string, startLine int, file *indexedFile) ([]Finding, error) {
	findings := make([]Finding, 0)
	if len(lines) == 0 {
		return findings, nil
	}

	fullText := strings.Join(lines, " ")
	trimmedText := normalizeHintStatementText(strings.TrimSpace(fullText))
	tables := extractTablesFromFromClause(trimmedText)

	seen := make(map[string]struct{})
	for _, table := range tables {
		if shouldSkipTableCheck(table.TableName) {
			continue
		}
		if table.Hint == "" || table.IndexName == "" {
			continue
		}

		tableName := normalizeIdentifier(table.TableName)
		indexName := normalizeIdentifier(table.IndexName)
		if tableName == "" || indexName == "" {
			continue
		}

		// Числовые значения индекса (например 0 = clustered) — это ID индекса, не имя;
		// проверку существования для них не выполняем
		if isNumericIndex(indexName) {
			continue
		}

		key := tableName + "|" + indexName
		if _, exists := seen[key]; exists {
			continue
		}
		seen[key] = struct{}{}

		// Таблица без создающего источника: набор индексов в индексе неполон,
		// проверка неверифицируема (design D4 change table-existence-evidence).
		if !r.indexCheckVerifiable(ctx, tableName) {
			continue
		}

		exists, err := r.lookupIndexExists(ctx, tableName, indexName)
		if err != nil {
			return nil, err
		}
		if exists {
			continue
		}

		// Ищем реальную строку с хинтом внутри буфера оператора
		hintLine := findHintLineInBuffer(lines, tableName, table.Hint, table.IndexName)
		findingLine := startLine + hintLine

		findings = append(findings, Finding{
			Rule:             RuleIndexExistsInDB,
			Severity:         SeverityDeployStopper,
			Message:          fmt.Sprintf("Для таблицы %s не найден индекс %s, указанный в %s", tableName, indexName, table.Hint),
			File:             file.Path,
			Line:             findingLine,
			Object:           fmt.Sprintf("%s.%s", tableName, indexName),
			CurrentProductID: file.DsProductID,
		})
	}

	return findings, nil
}

// checkDeletePtableMacros проверяет существование индексов, используемых
// макросами M_DELETE_PTABLE*, в БД.
func (r *Runner) checkDeletePtableMacros(ctx context.Context, lines []string, sourceMap []int, file *indexedFile) ([]Finding, error) {
	findings := make([]Finding, 0)
	calls := extractDeletePtableCalls(lines)
	if len(calls) == 0 {
		return findings, nil
	}

	seen := make(map[string]struct{})
	for _, call := range calls {
		tableName := normalizeIdentifier(call.TableName)
		indexName := normalizeIdentifier(call.IndexName)
		if tableName == "" || indexName == "" {
			continue
		}
		if isNumericIndex(indexName) {
			continue
		}

		key := tableName + "|" + indexName
		if _, exists := seen[key]; exists {
			continue
		}
		seen[key] = struct{}{}

		if !r.indexCheckVerifiable(ctx, tableName) {
			continue
		}

		exists, err := r.lookupIndexExists(ctx, tableName, indexName)
		if err != nil {
			return nil, err
		}
		if exists {
			continue
		}

		origLine := mapExpandedLineToOriginal(call.Line, sourceMap)

		findings = append(findings, Finding{
			Rule:             RuleIndexExistsInDB,
			Severity:         SeverityDeployStopper,
			Message:          fmt.Sprintf("Для таблицы %s не найден индекс %s, используемый макросом %s", tableName, indexName, call.MacroName),
			File:             file.Path,
			Line:             origLine,
			Object:           fmt.Sprintf("%s.%s", tableName, indexName),
			CurrentProductID: file.DsProductID,
		})
	}

	return findings, nil
}

func (r *Runner) checkForeignPTables(ctx context.Context, parsed *sqlparser.ParseResult, file *indexedFile) ([]Finding, error) {
	tables := dedupeTableRefs(parsed.Tables, "p")
	if len(tables) == 0 {
		return []Finding{}, nil
	}
	apiNames, err := r.findAPITableNames(ctx, tableNames(tables))
	if err != nil {
		return nil, err
	}
	filtered := make([]tableRef, 0, len(tables))
	for _, table := range tables {
		if _, exists := apiNames[strings.ToLower(table.Name)]; exists {
			continue
		}
		filtered = append(filtered, table)
	}
	findings := make([]Finding, 0)
	for _, table := range filtered {
		targetProductIDs := r.cachedLookupTableProductIDs(ctx, table.Name)
		if len(targetProductIDs) == 0 {
			continue
		}
		if _, ok := targetProductIDs[file.DsProductID]; ok {
			continue
		}
		var targetProductID int64
		for id := range targetProductIDs {
			targetProductID = id
			break
		}
		findings = append(findings, Finding{
			Rule:             RuleForeignPTablesUsing,
			Severity:         SeverityFineCode,
			Message:          "Использование p-таблицы чужого продукта",
			File:             file.Path,
			Line:             table.Line,
			Object:           table.Name,
			CurrentProductID: file.DsProductID,
			TargetProductID:  targetProductID,
		})
	}
	return findings, nil
}

// isAPIProcedure — общий предикат API-процедуры (change
// add-review-api-proc-direct-call-rule): имя с префиксом API_ без учёта
// регистра. SQL-идентификаторы регистронезависимы, поэтому один и тот же
// предикат используется в checkAPIProcDirectCall и в сужении
// checkForeignProcedures — иначе lowercase api_* уйдёт из-под
// deploy-stopper'а, но останется в severity 3. Для фасадных префиксов имени
// файла используется отдельный предикат isFacadeScriptName.
func isAPIProcedure(name string) bool {
	return strings.HasPrefix(normalizeIdentifier(name), "api_")
}

// facadeScriptPrefixes — регистронезависимые префиксы basename файлов,
// в которых препроцессор Diasoft раскрывает макрос API_EXEC. _fcd_ —
// seed-шаблоны генерации фасадов (_fcd_tpl_seed.sql).
var facadeScriptPrefixes = []string{"fcd_", "facade_", "api_", "_fcd_"}

// isFacadeScriptName сообщает, является ли файл фасадным скриптом по
// регистронезависимому префиксу basename. Боевые фасады поставки FA
// используют lowercase fcd_*.sql — сравнение обязано быть case-insensitive.
func isFacadeScriptName(path string) bool {
	base := strings.ToLower(filepath.Base(path))
	for _, prefix := range facadeScriptPrefixes {
		if strings.HasPrefix(base, prefix) {
			return true
		}
	}
	return false
}

// apiExecMacroRe — textual-scan макроса API_EXEC в содержимом файла.
// API_EXEC не матчится exec-regex'ом SQL-парсера (\bexec перед E стоит _),
// поэтому единственный способ увидеть его в review — скан по контенту.
var apiExecMacroRe = regexp.MustCompile(`(?i)\bAPI_EXEC\s*\(`)

// sanitizeSQLForMacroScan — однопроходной лексер для textual-scan'а API_EXEC:
// содержимое одинарных строковых литералов маскируется '?', комментарии
// (-- и /* */) забиваются пробелами; \n/\r сохраняются на своих позициях
// и общая длина текста не меняется, поэтому подсчёт строк по результату
// корректен. Лексемы разбираются в точке сканирования, что устраняет
// взаимовлияние «комментарий с апострофом» и «литерал с --» (двухфазная
// схема removeComments → mask давала на них false negative).
// Автомат — общий с maskSQLComments (maskLexemes); различие только в
// маскировке литералов.
func sanitizeSQLForMacroScan(s string) string {
	return maskLexemes(s, true)
}

func (r *Runner) checkAPIExecOutsideFacade(ctx context.Context, file *indexedFile) ([]Finding, error) {
	// Фасадные файлы (FCD_*/Facade_*/API_*/_fcd_*) составляют большинство
	// файлов с API_EXEC, а finding для них невозможен — выходим до чтения
	// и обработки контента.
	if isFacadeScriptName(file.Path) {
		return []Finding{}, nil
	}
	content, err := r.fileContent(ctx, file.Path)
	if err != nil {
		return nil, err
	}
	// Комментарии и строковые литералы не учитываются (требование).
	// Строки считаются в expanded-пространстве — централизованный ремап
	// выполняет runner.
	clean := sanitizeSQLForMacroScan(string(content))
	loc := apiExecMacroRe.FindStringIndex(clean)
	if loc == nil {
		return []Finding{}, nil
	}
	line := 1 + strings.Count(clean[:loc[0]], "\n")
	return []Finding{{
		Rule:             RuleAPIExecOutsideFacade,
		Severity:         SeverityDeployStopper,
		Message:          "Макрос API_EXEC вне фасадного скрипта (препроцессор раскрывает его только в FCD_*/Facade_*/API_*/_fcd_*)",
		File:             file.Path,
		Line:             line,
		Object:           filepath.Base(file.Path),
		CurrentProductID: file.DsProductID,
	}}, nil
}

// debugProfileDefineRe — активная директива #define PROFILE в санитизированном
// тексте (комментарии/литералы замаскированы лексером): \b отсекает
// PROFILE_AVAILABLE.
var debugProfileDefineRe = regexp.MustCompile(`(?i)^[ \t]*#[ \t]*define[ \t]+PROFILE\b`)

// debugProfileMacrosIncludeRe — первая директива #include <macros.h>
// (регистронезависимо, допускаются пробелы внутри <>). Условие порядка:
// препроцессор обрабатывает заголовок линейно, и #define PROFILE после
// этого include ничего не включает — MACROS.H уже развернул PROFILE_* в пустые
// строки.
var debugProfileMacrosIncludeRe = regexp.MustCompile(`(?i)^[ \t]*#[ \t]*include[ \t]*<[ \t]*macros\.h[ \t]*>`)

// debugProfileCarrierRe — точка профилирования: прямой вызов PROFILE_* или
// каркасный макрос-носитель, тело которого в MACROS.H содержит PROFILE_*.
// Список фиксирован требованием спеки review/deploy-stoppers.
var debugProfileCarrierRe = regexp.MustCompile(`(?i)\b(?:PROFILE_BEGIN_EX|PROFILE_BEGIN|PROFILE_TIME_VAR1|PROFILE_TIME_VAR2|PROFILE_TIME_VAR3|PROFILE_TIME_EX|PROFILE_TIME|PROFILE_END_EX|PROFILE_END|RETURN_PROFILE_EX|RETURN_PROFILE|DCL_PROC_BODY|DCL_PROC_END|COMMIT_TRAN|__END_TRAN__|__BEGIN_PROCEDURE__|__END_PROCEDURE__|__CHECK_ERROR__|M_TRACE_DCL_PROC_END_START)\b`)

// debugProfileDefineStartRe — начало блока определения макроса (#define с любым
// именем): блок вместе с \-продолжениями не считается точкой профилирования,
// иначе определение helper-макроса с носителем в теле флаговалось бы из-за
// самого определения.
var debugProfileDefineStartRe = regexp.MustCompile(`(?i)^[ \t]*#[ \t]*define\b`)

// checkDebugProfileEnabled — deploy-stopper: активный #define PROFILE плюс
// точка профилирования в файле. Работает по исходному тексту (rawFileContent):
// из expanded-контента stripMacroDeclarations вырезает все #define-строки.
// Один finding на файл, строка — первый активный define в координатах
// исходного файла (LineInOriginalSpace: центральный ремап его пропускает).
func (r *Runner) checkDebugProfileEnabled(ctx context.Context, file *indexedFile) ([]Finding, error) {
	// Guard расширения (сравнение без учёта регистра): боевые .SQL в
	// fa-generalledger обязаны проходить.
	ext := filepath.Ext(file.Path)
	if !strings.EqualFold(ext, ".sql") && !strings.EqualFold(ext, ".h") {
		return []Finding{}, nil
	}
	raw, err := r.rawFileContent(ctx, file.Path)
	if err != nil {
		return nil, err
	}
	// Комментарии и строковые литералы не учитываются; длина и \n/\r
	// сохраняются, номера строк совпадают с исходным файлом.
	clean := sanitizeSQLForMacroScan(string(raw))
	lines := strings.Split(clean, "\n")

	defineLine := 0
	includeLine := 0
	inDefineBlock := false
	for i, line := range lines {
		continues := strings.HasSuffix(strings.TrimRight(line, " \t\r"), "\\")
		// Внутри блока #define (строка определения + \-продолжения) нет
		// директив: текст тела макроса — в том числе #define PROFILE или
		// #include — препроцессором как директива не обрабатывается.
		if inDefineBlock {
			if !continues {
				inDefineBlock = false
			}
			continue
		}
		if debugProfileDefineRe.MatchString(line) {
			defineLine = i + 1
			break
		}
		if includeLine == 0 && debugProfileMacrosIncludeRe.MatchString(line) {
			includeLine = i + 1
		}
		// Старт чужого блока определений: его продолжения пропускаются.
		if debugProfileDefineStartRe.MatchString(line) && continues {
			inDefineBlock = true
		}
	}
	if defineLine == 0 {
		return []Finding{}, nil
	}
	// Условие порядка: первый активный define обязан предшествовать первому
	// #include <macros.h> (если он есть в файле).
	if includeLine > 0 && defineLine > includeLine {
		return []Finding{}, nil
	}

	// Поиск точки профилирования; строки внутри блоков #define (строка
	// определения + \-продолжения) пропускаются.
	inDefineBlock = false
	for _, line := range lines {
		continues := strings.HasSuffix(strings.TrimRight(line, " \t\r"), "\\")
		if inDefineBlock {
			if !continues {
				inDefineBlock = false
			}
			continue
		}
		if debugProfileDefineStartRe.MatchString(line) {
			if continues {
				inDefineBlock = true
			}
			continue
		}
		if carrier := debugProfileCarrierRe.FindString(line); carrier != "" {
			return []Finding{{
				Rule:     RuleDebugProfileEnabled,
				Severity: SeverityDeployStopper,
				Message: fmt.Sprintf("Включённое отладочное профилирование: активный #define PROFILE (строка %d) + точка профилирования %s; для деплоя закомментируйте директиву или удалите её",
					defineLine, strings.ToUpper(carrier)),
				File:                file.Path,
				Line:                defineLine,
				Object:              filepath.Base(file.Path),
				CurrentProductID:    file.DsProductID,
				LineInOriginalSpace: true,
			}}, nil
		}
	}
	return []Finding{}, nil
}

func (r *Runner) checkAPIProcDirectCall(ctx context.Context, parsed *sqlparser.ParseResult, file *indexedFile) ([]Finding, error) {
	calls := dedupeProcedureCalls(parsed.Calls)
	findings := make([]Finding, 0)
	// Дедуп на уникальное имя (без учёта регистра): finding на строку
	// первого вхождения. dedupeProcedureCalls дедуплицирует по «имя:строка»
	// и используется только как первичный фильтр (nil/keyword).
	seen := make(map[string]struct{})
	for _, call := range calls {
		if !isAPIProcedure(call.Name) {
			continue
		}
		key := normalizeIdentifier(call.Name)
		if _, exists := seen[key]; exists {
			continue
		}
		seen[key] = struct{}{}
		info, ok := r.cachedLookupProcedureScopeInfo(ctx, call.Name)
		if !ok {
			continue
		}
		if info.ProductID == 0 || info.ProductID == file.DsProductID {
			continue
		}
		findings = append(findings, Finding{
			Rule:             RuleAPIProcDirectCall,
			Severity:         SeverityDeployStopper,
			Message:          fmt.Sprintf("Прямой вызов API-процедуры чужого продукта %s (нужен фасад с API_EXEC)", call.Name),
			File:             file.Path,
			Line:             call.Line,
			Object:           call.Name,
			CurrentProductID: file.DsProductID,
			TargetProductID:  info.ProductID,
		})
	}
	return findings, nil
}

func (r *Runner) checkForeignProcedures(ctx context.Context, parsed *sqlparser.ParseResult, file *indexedFile) ([]Finding, error) {
	calls := dedupeProcedureCalls(parsed.Calls)
	findings := make([]Finding, 0)
	for _, call := range calls {
		// API_*-процедуры исключены: прямой вызов чужой API-процедуры —
		// юрисдикция deploy-stopper'а apiProcDirectCall, дубль severity 3
		// на тот же вызов не формируется.
		if isAPIProcedure(call.Name) {
			continue
		}
		info, ok := r.cachedLookupProcedureScopeInfo(ctx, call.Name)
		if !ok {
			continue
		}
		if info.ProductID == 0 || info.ProductID == file.DsProductID {
			continue
		}
		findings = append(findings, Finding{
			Rule:             RuleForeignProcedureUsing,
			Severity:         SeverityFineCode,
			Message:          "Использование процедуры чужого продукта",
			File:             file.Path,
			Line:             call.Line,
			Object:           call.Name,
			CurrentProductID: file.DsProductID,
			TargetProductID:  info.ProductID,
		})
	}
	return findings, nil
}

func (r *Runner) checkExecNotExistsProcedures(ctx context.Context, parsed *sqlparser.ParseResult, file *indexedFile) ([]Finding, error) {
	calls := dedupeProcedureCalls(parsed.Calls)
	findings := make([]Finding, 0)
	for _, call := range calls {
		// Existence-режим (design D3): имя найдено, но копии нет в разрешённой
		// области продукта-владельца (свой продукт — любая ветка файла/область
		// EXT, чужой — разрешённая линия профиля/default/область EXT).
		info, ok := r.cachedLookupProcedureScopeInfo(ctx, call.Name)
		if ok && info.ExistsInArea {
			continue
		}

		findings = append(findings, Finding{
			Rule:             RuleExecNotExistsProc,
			Severity:         SeverityDeployStopper,
			Message:          "Вызов несуществующей процедуры",
			File:             file.Path,
			Line:             call.Line,
			Object:           call.Name,
			CurrentProductID: file.DsProductID,
		})
	}
	return findings, nil
}

// tableExistsDMLContexts — контексты обращения к таблице, которые правило
// tableExistsInMetadata считает реальными DML-обращениями. Контекст unknown
// (имена курсоров из open/close/deallocate, аргументы DROP_IF) не проверяется;
// dfm_embedded/pas_embedded SQL-парсер review не эмитирует (признаки индекса).
var tableExistsDMLContexts = map[string]bool{
	"select": true, "insert": true, "update": true, "delete": true, "log": true,
}

// tableExistsStopNames — rule-local стоп-набор не-табличных имён для
// tableExistsInMetadata: триггерные pseudo-таблицы, системные каталоги и
// ключевые слова курсорных операций, отсутствующие в sqlKeywordsMap.
// Общий sqlKeywordsMap не расширяется, чтобы не менять поведение других правил.
var tableExistsStopNames = map[string]bool{
	"inserted": true, "deleted": true, "master": true,
	"information_schema": true,
	"open":               true, "fetch": true, "goto": true,
}

// tableExistsPlaceholderRe — placeholder-токены генераторов кода: имена,
// начинающиеся и заканчивающиеся подчёркиванием (`_tablename_`, `__table__`).
var tableExistsPlaceholderRe = regexp.MustCompile(`^_.+_$`)

// stripQuotedSegments удаляет из строки сегменты внутри одинарных кавычек
// (экранированный апостроф ” внутри литерала не закрывает его).
func stripQuotedSegments(line string) string {
	var b strings.Builder
	inQuote := false
	runes := []rune(line)
	for i := 0; i < len(runes); i++ {
		if runes[i] == '\'' {
			if inQuote && i+1 < len(runes) && runes[i+1] == '\'' {
				i++
				continue
			}
			inQuote = !inQuote
			continue
		}
		if !inQuote {
			b.WriteRune(runes[i])
		}
	}
	return b.String()
}

// isSQLWordChar — символ, входящий в состав SQL-идентификатора (для
// word-boundary проверки вхождения имени).
func isSQLWordChar(c byte) bool {
	return c == '_' || c == '#' || (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9')
}

// containsWord проверяет вхождение name в line как отдельного токена
// (word boundary), а не подстроки: имя "contract" не матчится в
// "subcontracting", но матчится в "[contract]" (скобки — не word-символы).
func containsWord(line, name string) bool {
	if name == "" {
		return false
	}
	n := len(name)
	for i := 0; i+n <= len(line); i++ {
		if line[i:i+n] != name {
			continue
		}
		var before, after byte
		if i > 0 {
			before = line[i-1]
		}
		if i+n < len(line) {
			after = line[i+n]
		}
		if isSQLWordChar(before) || isSQLWordChar(after) {
			continue
		}
		return true
	}
	return false
}

// onlyQuotedOccurrence сообщает, что имя на строке обращения встречается
// только внутри строковых литералов — профилировочные сообщения вида
// PROFILE_TIME_EX('update contract') дают парсеру ложную пару (update, contract).
func onlyQuotedOccurrence(lines []string, lineNumber int, lowerName string) bool {
	if lineNumber < 1 || lineNumber > len(lines) || lowerName == "" {
		return false
	}
	stripped := strings.ToLower(stripQuotedSegments(lines[lineNumber-1]))
	return !containsWord(stripped, lowerName)
}

// isTableExistsNoiseName определяет, что имя заведомо не является проверяемой
// таблицей: временные таблицы сессии (#/##), курсоры анализируемого файла,
// ключевые слова SQL и Diasoft-макросы, стоп-набор (pseudo-таблицы, системные
// каталоги), имена с префиксом sys и placeholder-токены генераторов.
func isTableExistsNoiseName(name string, cursorDecls map[string]cursorDeclaration) bool {
	if name == "" || strings.HasPrefix(name, "#") {
		return true
	}
	if cursorDecls != nil {
		if _, isCursor := cursorDecls[name]; isCursor {
			return true
		}
	}
	if tableExistsStopNames[name] || strings.HasPrefix(name, "sys") {
		return true
	}
	if sqlKeywordsMap[name] || strings.HasPrefix(name, "m_") {
		return true
	}
	if strings.HasPrefix(name, "__") || strings.Contains(name, "##") || tableExistsPlaceholderRe.MatchString(name) {
		return true
	}
	return false
}

// checkTableExistsInMetadata (ruleTableExistsInMetadata, severity 1): для
// каждой таблицы, к которой скрипт обращается в DML-контексте, проверяет
// наличие в индексе источника, создающего таблицу (DDL-патч/TmpTbl,
// SELECT ... INTO, объявление DSArchitect), с учётом создателей в самом
// анализируемом файле (защита от устаревшего индекса). Без создающего
// источника существование подтверждает свидетельство изменения структуры
// (ALTER ADD / M_ADD_FIELD / CREATE INDEX / M_CRT_INDEX) из снимка индекса
// (change table-existence-evidence, design D2) и регистрация в реестре
// продукта __REG_TABLE_NAME__ (reg_table_name, change
// table-existence-source-fixes, design D4).
func (r *Runner) checkTableExistsInMetadata(ctx context.Context, parsed *sqlparser.ParseResult, file *indexedFile) ([]Finding, error) {
	if parsed == nil {
		return []Finding{}, nil
	}

	// Создатели в самом файле: CREATE TABLE (context='create') и
	// SELECT ... INTO со списком проекции (DefinitionKind='select_into').
	created := make(map[string]struct{})
	for _, table := range parsed.Tables {
		if table == nil || table.Context != "create" {
			continue
		}
		if name := normalizeIdentifier(table.TableName); name != "" {
			created[name] = struct{}{}
		}
	}
	for _, definition := range parsed.ColumnDefinitions {
		if definition == nil || definition.DefinitionKind != "select_into" {
			continue
		}
		if name := normalizeIdentifier(definition.TableName); name != "" {
			created[name] = struct{}{}
		}
	}

	// Курсоры, объявленные в самом файле: FETCH ... FROM и WHERE CURRENT OF
	// дают DML-контекст (select/update), но таблицей курсор не является.
	// Достаточно name-set (последняя декларация имени выигрывает).
	var cursorDecls map[string]cursorDeclaration
	var lines []string
	if content, err := r.fileContent(ctx, file.Path); err == nil {
		contentStr := string(content)
		cursorDecls = cursorDeclarationSet(parseCursorDeclarations(contentStr))
		lines = strings.Split(contentStr, "\n")
	}

	findings := make([]Finding, 0)
	seen := make(map[string]struct{})
	for _, table := range parsed.Tables {
		if table == nil || !tableExistsDMLContexts[table.Context] {
			continue
		}
		name := normalizeIdentifier(table.TableName)
		if name == "" {
			continue
		}
		key := fmt.Sprintf("%s:%d", name, table.LineNumber)
		if _, exists := seen[key]; exists {
			continue
		}
		seen[key] = struct{}{}

		if isTableExistsNoiseName(name, cursorDecls) {
			continue
		}
		// Шум из строковых литералов: PROFILE_TIME_EX('update contract').
		if onlyQuotedOccurrence(lines, table.LineNumber, name) {
			continue
		}
		if _, isCreated := created[name]; isCreated {
			continue
		}
		if r.cachedLookupTableCreator(ctx, name) {
			continue
		}
		// Свидетельство изменения структуры: базовая таблица, DDL которой
		// поставляется вне исходников. Берётся из индекса, а не из parsed —
		// при устаревшем индексе finding остаётся до codebase update.
		if r.cachedLookupTableEvidence(ctx, name) {
			continue
		}
		// Обращение к представлению: атрибутируется правилу
		// viewUsageInServerCode, а не «таблица отсутствует». Fail-open:
		// при ошибке загрузки множества view имя не распознано и работает
		// прежняя ветка (finding формируется, как до изменения).
		if r.isViewTable(ctx, table.TableName) {
			continue
		}

		findings = append(findings, Finding{
			Rule:             RuleTableExistsInMetadata,
			Severity:         SeverityDeployStopper,
			Message:          fmt.Sprintf("Таблица %s отсутствует в метаданных: не найден создающий DDL, изменение структуры патчем, реестр таблиц продукта, SELECT INTO или объявление DSArchitect", table.TableName),
			File:             file.Path,
			Line:             table.LineNumber,
			Object:           table.TableName,
			CurrentProductID: file.DsProductID,
		})
	}
	return findings, nil
}

// checkViewUsageInServerCode (ruleViewUsageInServerCode, severity 1): каждое
// обращение SQL-файла к представлению (VIEW) в DML-контексте — finding.
// Множество имён view — глобальное, без product-scope (представления —
// объекты общего namespace БД, паттерн memory_tables). Фильтры исключений
// ложных ссылок переиспользуются от tableExistsInMetadata (единая точка
// фильтрации шума). Fail-open: при ошибке загрузки множества правило
// молчит, review не падает.
func (r *Runner) checkViewUsageInServerCode(ctx context.Context, parsed *sqlparser.ParseResult, file *indexedFile) ([]Finding, error) {
	if parsed == nil {
		return []Finding{}, nil
	}

	// Таблицы, созданные в самом файле (CREATE TABLE / SELECT ... INTO):
	// локальное имя, совпавшее с view из другой ветки/продукта, — это ссылка
	// на локальную таблицу, а не на view (симметрия с
	// checkTableExistsInMetadata; защита от generic-имён view: Account,
	// Balance, Branch, ...).
	created := make(map[string]struct{})
	for _, table := range parsed.Tables {
		if table == nil || table.Context != "create" {
			continue
		}
		if name := normalizeIdentifier(table.TableName); name != "" {
			created[name] = struct{}{}
		}
	}
	for _, definition := range parsed.ColumnDefinitions {
		if definition == nil || definition.DefinitionKind != "select_into" {
			continue
		}
		if name := normalizeIdentifier(definition.TableName); name != "" {
			created[name] = struct{}{}
		}
	}

	// Курсоры, объявленные в самом файле, и строки для фильтра литералов.
	// Достаточно name-set (последняя декларация имени выигрывает).
	var cursorDecls map[string]cursorDeclaration
	var lines []string
	if content, err := r.fileContent(ctx, file.Path); err == nil {
		contentStr := string(content)
		cursorDecls = cursorDeclarationSet(parseCursorDeclarations(contentStr))
		lines = strings.Split(contentStr, "\n")
	}

	findings := make([]Finding, 0)
	seen := make(map[string]struct{})
	for _, table := range parsed.Tables {
		if table == nil || !tableExistsDMLContexts[table.Context] {
			continue
		}
		name := normalizeIdentifier(table.TableName)
		if name == "" {
			continue
		}
		key := fmt.Sprintf("%s:%d", name, table.LineNumber)
		if _, exists := seen[key]; exists {
			continue
		}
		seen[key] = struct{}{}

		if isTableExistsNoiseName(name, cursorDecls) {
			continue
		}
		// Шум из строковых литералов: PROFILE_TIME_EX('update contract').
		if onlyQuotedOccurrence(lines, table.LineNumber, name) {
			continue
		}
		if _, isCreated := created[name]; isCreated {
			continue
		}
		if !r.isViewTable(ctx, table.TableName) {
			continue
		}

		findings = append(findings, Finding{
			Rule:             RuleViewUsageInServerCode,
			Severity:         SeverityDeployStopper,
			Message:          fmt.Sprintf("Представление %s используется в серверном коде: обращения к VIEW запрещены (сессионная фильтрация tUserResSel, недоступность index-хинтов, непрозрачное разворачивание планировщиком)", table.TableName),
			File:             file.Path,
			Line:             table.LineNumber,
			Object:           table.TableName,
			CurrentProductID: file.DsProductID,
		})
	}
	return findings, nil
}

// reProcDuplicateHeader — заголовок CREATE PROCEDURE для within-file детекта
// дублирования: парсер дедуплицирует parsed.Procedures по имени, поэтому
// повторные определения видны только в контенте файла.
var reProcDuplicateHeader = regexp.MustCompile(`(?i)create\s+proc(?:edure)?\s+(#?[a-z_][a-z0-9_#]*)`)

// checkProcDuplicate обнаруживает дублирование имён процедур (design D5):
// within-file — несколько CREATE PROCEDURE одного имени в самом файле
// (скан контента, без БД), и межфайловый — одинаковое имя в разных
// файлах разрешённой области СВОЕГО продукта (lookupProcedureCreateFiles,
// включая EXT-union; upload/.t01 исключаются). Копии в других ветках вне
// области и в других продуктах дублями не считаются. Finding — одно на
// дублированное имя (строка второго определения для within-file).
func (r *Runner) checkProcDuplicate(ctx context.Context, parsed *sqlparser.ParseResult, file *indexedFile) ([]Finding, error) {
	findings := make([]Finding, 0)
	reported := make(map[string]struct{})
	appendFinding := func(procName string, line int) {
		key := strings.ToLower(strings.TrimSpace(procName))
		if key == "" {
			return
		}
		if _, exists := reported[key]; exists {
			return
		}
		reported[key] = struct{}{}
		findings = append(findings, Finding{
			Rule:             RuleProcDuplicate,
			Severity:         SeverityDeployStopper,
			Message:          "Процедура создаётся в нескольких файлах",
			File:             file.Path,
			Line:             line,
			Object:           procName,
			CurrentProductID: file.DsProductID,
		})
	}

	// Within-file: повторные определения одного имени в проверяемом файле.
	content, err := r.fileContent(ctx, file.Path)
	if err != nil {
		return nil, err
	}
	headerCount := make(map[string]int)
	for i, line := range strings.Split(string(content), "\n") {
		for _, m := range reProcDuplicateHeader.FindAllStringSubmatch(line, -1) {
			key := strings.ToLower(strings.TrimSpace(m[1]))
			if key == "" {
				continue
			}
			headerCount[key]++
			if headerCount[key] == 2 {
				appendFinding(m[1], i+1)
			}
		}
	}

	// Межфайловый: имя в разных файлах одной области своего продукта.
	for _, proc := range parsed.Procedures {
		if proc == nil || proc.ProcName == "" {
			continue
		}
		key := strings.ToLower(strings.TrimSpace(proc.ProcName))
		if _, exists := reported[key]; exists {
			continue
		}
		fileIDs, err := r.lookupProcedureCreateFiles(ctx, proc.ProcName)
		if err != nil {
			return nil, err
		}
		if len(fileIDs) > 1 {
			appendFinding(proc.ProcName, proc.LineStart)
		}
	}
	return findings, nil
}

func (r *Runner) checkProcParamDefValue(ctx context.Context, parsed *sqlparser.ParseResult, file *indexedFile) ([]Finding, error) {
	findings := make([]Finding, 0)

	// Читаем содержимое файла один раз для извлечения тел процедур
	content, err := r.fileContent(ctx, file.Path)
	if err != nil {
		return nil, err
	}
	lines := strings.Split(string(content), "\n")

	for _, proc := range parsed.Procedures {
		if proc == nil || len(proc.Params) == 0 {
			continue
		}

		// Извлекаем тело процедуры по границам строк
		procBody := r.extractProcedureBody(ctx, lines, proc.LineStart, proc.LineEnd)

		// Для каждого параметра с default=null проверяем защиту в теле
		for _, param := range proc.Params {
			if !r.needsDefaultAssignment(ctx, param) {
				continue
			}
			if !r.hasDefaultAssignmentInBody(ctx, procBody, param.Name) {
				findings = append(findings, Finding{
					Rule:             RuleProcParamDefValue,
					Severity:         SeverityDeployStopper,
					Message:          "Параметр со значением по умолчанию NULL требует присвоения в начале процедуры",
					File:             file.Path,
					Line:             proc.LineStart,
					Object:           param.Name,
					CurrentProductID: file.DsProductID,
				})
			}
		}
	}
	return findings, nil
}

// needsDefaultAssignment проверяет, нужен ли параметру default в начале процедуры
func (r *Runner) needsDefaultAssignment(ctx context.Context, param model.SQLParam) bool {
	_ = ctx
	// Только параметры с default=null требуют присвоения в начале процедуры
	// Параметры без default (обязательные) - это нормально
	return param.DefaultValue == "null"
}

// extractProcedureBody извлекает тело процедуры из строк файла по границам
func (r *Runner) extractProcedureBody(ctx context.Context, lines []string, lineStart, lineEnd int) string {
	_ = ctx
	// Проверяем валидность границ
	if lineStart < 1 || lineEnd > len(lines) || lineStart > lineEnd {
		return ""
	}
	// Корректируем верхнюю границу если она выходит за пределы
	if lineEnd > len(lines) {
		lineEnd = len(lines)
	}
	// Преобразуем в 0-based индексы
	startIdx := lineStart - 1
	endIdx := lineEnd
	return strings.Join(lines[startIdx:endIdx], "\n")
}

// hasDefaultAssignmentInBody проверяет, есть ли в теле процедуры присвоение default для параметра
// до первого использования параметра
func (r *Runner) hasDefaultAssignmentInBody(ctx context.Context, procBody string, paramName string) bool {
	_ = ctx
	if procBody == "" || paramName == "" {
		return false
	}

	// Нормализуем имя параметра (убираем @ если есть)
	searchParam := paramName
	if strings.HasPrefix(paramName, "@") {
		searchParam = paramName[1:]
	}
	paramPattern := "@" + searchParam

	// Удаляем блок-комментарии /* ... */ перед анализом
	cleanedBody := removeBlockComments(procBody)

	// Разбиваем тело на строки для анализа позиций
	lines := strings.Split(cleanedBody, "\n")

	// Пропускаем строки до ключевого слова "as" (заголовок процедуры с параметрами)
	bodyStartIdx := 0
	for i, line := range lines {
		lower := strings.ToLower(strings.TrimSpace(line))
		if strings.HasPrefix(lower, "as") || strings.HasPrefix(lower, "as ") {
			bodyStartIdx = i + 1
			break
		}
	}

	// Ищем первую позицию присваивания и первую позицию использования
	firstAssignmentPos := -1
	firstUsagePos := -1

	// Отслеживаем, находимся ли внутри select-оператора
	inSelect := false

	for i := bodyStartIdx; i < len(lines); i++ {
		line := lines[i]
		trimmed := strings.TrimSpace(line)
		lower := strings.ToLower(trimmed)

		// Пропускаем комментарии
		if strings.HasPrefix(trimmed, "--") {
			continue
		}

		// Пропускаем строки-макросы (M_*, PROFILE_*, __*__) — это препроцессорные
		// директивы (логирование, профилирование), а не реальное использование параметра
		if strings.HasPrefix(trimmed, "M_") || strings.HasPrefix(trimmed, "PROFILE_") || strings.HasPrefix(trimmed, "__") {
			continue
		}

		// Определяем начало нового оператора
		if strings.HasPrefix(lower, "select ") || strings.HasPrefix(lower, "select(") {
			inSelect = true
		} else if strings.HasPrefix(lower, "set ") || strings.HasPrefix(lower, "insert ") ||
			strings.HasPrefix(lower, "update ") || strings.HasPrefix(lower, "delete ") ||
			strings.HasPrefix(lower, "if ") || strings.HasPrefix(lower, "while ") ||
			strings.HasPrefix(lower, "begin") || strings.HasPrefix(lower, "end") ||
			strings.HasPrefix(lower, "create ") || strings.HasPrefix(lower, "alter ") ||
			strings.HasPrefix(lower, "drop ") || strings.HasPrefix(lower, "declare ") {
			inSelect = false
		}

		// Если строка заканчивается запятой, это продолжение текущего оператора - не сбрасываем inSelect
		if !strings.HasSuffix(trimmed, ",") {
			// Сбрасываем inSelect только если строка НЕ заканчивается запятой
			if strings.HasPrefix(lower, "set ") || strings.HasPrefix(lower, "insert ") ||
				strings.HasPrefix(lower, "update ") || strings.HasPrefix(lower, "delete ") ||
				strings.HasPrefix(lower, "if ") || strings.HasPrefix(lower, "while ") ||
				strings.HasPrefix(lower, "begin") || strings.HasPrefix(lower, "end") ||
				strings.HasPrefix(lower, "create ") || strings.HasPrefix(lower, "alter ") ||
				strings.HasPrefix(lower, "drop ") || strings.HasPrefix(lower, "declare ") {
				inSelect = false
			}
		}

		// Ищем присваивание: @param = (внутри select или set)
		isAssignment := false
		// Проверяем @param= с любым количеством пробелов вокруг = (удаляем пробелы для проверки)
		trimmedNoSpaces := strings.ReplaceAll(lower, " ", "")
		if inSelect && strings.Contains(trimmedNoSpaces, strings.ToLower(paramPattern)+"=") {
			// Внутри select-оператора любое @param = считается присваиванием
			isAssignment = true
		} else if strings.HasPrefix(lower, "set "+strings.ToLower(paramPattern)+" =") {
			isAssignment = true
		}

		if isAssignment {
			if firstAssignmentPos == -1 {
				firstAssignmentPos = i
			}
			continue
		}

		// Ищем использование параметра (кроме присваивания)
		// Используем проверку границ слова, чтобы @AmountPrc не матчило внутри @AmountPrcOvrDbt
		if containsParamUsage(lower, strings.ToLower(paramPattern)) {
			// Проверяем, что это не присваивание (уже проверено выше)
			if !isAssignment {
				if firstUsagePos == -1 {
					firstUsagePos = i
				}
			}
		}
	}

	// Если присваивание найдено и происходит до первого использования - OK
	if firstAssignmentPos != -1 && firstUsagePos != -1 {
		return firstAssignmentPos < firstUsagePos
	}

	// Если присваивание есть, а использования нет (или наоборот) - считаем OK если есть присваивание
	return firstAssignmentPos != -1
}

func (r *Runner) checkProcElseCase(ctx context.Context, file *indexedFile) ([]Finding, error) {
	findings := make([]Finding, 0)

	// Читаем содержимое файла
	content, err := r.fileContent(ctx, file.Path)
	if err != nil {
		return nil, err
	}
	lines := strings.Split(string(content), "\n")

	for i := 0; i < len(lines); i++ {
		lineNum := i + 1
		line := lines[i]

		// Ищем CASE в строке
		caseIdx := findCaseInLine(line)
		if caseIdx == -1 {
			continue
		}

		// Проверяем, что CASE не в комментарии
		if isInComment(line, caseIdx) {
			continue
		}

		// Ищем парный END с отслеживанием вложенности
		endLine, hasElse := findCaseEndAndElse(lines, i, caseIdx)
		if endLine == -1 {
			// Нет завершающего END - возможно синтаксическая ошибка
			continue
		}

		// Если нет ELSE - добавляем finding
		if !hasElse {
			findings = append(findings, Finding{
				Rule:             RuleProcElseCase,
				Severity:         SeverityDeployStopper,
				Message:          "Оператор CASE должен содержать ветку ELSE",
				File:             file.Path,
				Line:             lineNum,
				CurrentProductID: file.DsProductID,
			})
		}

		// Пропускаем обработанные строки (от CASE до END)
		i = endLine
	}

	return findings, nil
}

func (r *Runner) checkUseSelectAll(ctx context.Context, file *indexedFile) ([]Finding, error) {
	findings := make([]Finding, 0)

	macroResult, err := r.fileProcessedContent(ctx, file.Path)
	if err != nil {
		return nil, err
	}
	// Маскировка комментариев: закомментированный SQL-код (/* */ и хвостовые
	// --) не должен давать findings; длина и строки сохраняются.
	contentStr := maskSQLComments(macroResult.Content)
	lines := strings.Split(contentStr, "\n")

	for i, line := range lines {
		lineNum := i + 1

		// Ищем SELECT * (комментарии замаскированы)
		if selectAllRe.MatchString(line) {
			findings = append(findings, Finding{
				Rule:             RuleUseSelectAll,
				Severity:         SeverityDeployStopper,
				Message:          "Запрещено использование SELECT * в запросах",
				File:             file.Path,
				Line:             lineNum,
				CurrentProductID: file.DsProductID,
			})
		}
	}

	return findings, nil
}

func (r *Runner) checkTruncTbl(ctx context.Context, file *indexedFile) ([]Finding, error) {
	findings := make([]Finding, 0)

	// Читаем содержимое файла
	content, err := r.fileContent(ctx, file.Path)
	if err != nil {
		return nil, err
	}
	// Маскировка комментариев: закомментированный SQL-код (/* */ и хвостовые
	// --) не должен давать findings; длина и строки сохраняются.
	lines := strings.Split(maskSQLComments(string(content)), "\n")

	for i, line := range lines {
		lineNum := i + 1

		// Ищем TRUNCATE TABLE и извлекаем имя таблицы
		matches := truncateTblRe.FindStringSubmatch(line)
		if matches != nil {
			tableName := strings.TrimRight(matches[1], ";,")
			findings = append(findings, Finding{
				Rule:             RuleTruncTbl,
				Severity:         SeverityDeployStopper,
				Message:          "Запрещено использование TRUNCATE TABLE",
				File:             file.Path,
				Line:             lineNum,
				Object:           tableName,
				CurrentProductID: file.DsProductID,
			})
		}
	}

	return findings, nil
}

func (r *Runner) checkDatatype(ctx context.Context, parsed *sqlparser.ParseResult, file *indexedFile) ([]Finding, error) {
	findings := make([]Finding, 0)
	seen := map[string]string{}
	for _, definition := range parsed.ColumnDefinitions {
		tableName := normalizeIdentifier(definition.TableName)
		columnName := normalizeIdentifier(definition.ColumnName)
		dataType := normalizeDataType(definition.DataType)
		if tableName == "" || columnName == "" || dataType == "" || dataType == "dsunknown" {
			continue
		}
		key := tableName + "." + columnName
		if prev, exists := seen[key]; exists {
			if !areEquivalentTypes(prev, dataType) {
				findings = append(findings, Finding{
					Rule:             RuleDatatype,
					Severity:         SeverityFineCode,
					Message:          "Неэквивалентные типы данных для одной колонки",
					File:             file.Path,
					Line:             definition.LineNumber,
					Object:           definition.TableName + "." + definition.ColumnName,
					CurrentProductID: file.DsProductID,
				})
			}
			continue
		}
		seen[key] = dataType
	}

	insertSelectFindings, err := r.checkDatatypeInsertSelect(ctx, parsed, file)
	if err != nil {
		return nil, err
	}
	findings = append(findings, insertSelectFindings...)

	updateSetFindings, err := r.checkDatatypeUpdateSet(ctx, parsed, file)
	if err != nil {
		return nil, err
	}
	findings = append(findings, updateSetFindings...)

	selectAssignFindings, err := r.checkDatatypeSelectAssign(ctx, parsed, file)
	if err != nil {
		return nil, err
	}
	findings = append(findings, selectAssignFindings...)

	fetchIntoFindings, err := r.checkDatatypeFetchInto(ctx, parsed, file)
	if err != nil {
		return nil, err
	}
	findings = append(findings, fetchIntoFindings...)

	execParamsFindings, err := r.checkDatatypeExecParams(ctx, parsed, file)
	if err != nil {
		return nil, err
	}
	findings = append(findings, execParamsFindings...)

	return findings, nil
}

// checkDatatypeExecParams — проверка соответствия типов аргументов и параметров
// exec-вызовов (правило datatype). Направление потока данных учитывается:
// для output-аргументов (маркер output в вызове или параметр out/inout из
// индекса) проверяется поток param -> переменная, для input — переменная ->
// параметр. Для input-аргументов-переменных применяется файловый провенанс с
// отнесением писателей к области процедуры вызова: если все точки записи
// переменной в этой области совместимы с типом параметра без потери точности,
// finding подавляется; сбор точек записи выполняется лениво, при первой
// проверке.
func (r *Runner) checkDatatypeExecParams(ctx context.Context, parsed *sqlparser.ParseResult, file *indexedFile) ([]Finding, error) {
	findings := make([]Finding, 0)
	seen := make(map[string]struct{})

	// Тестовый seam: без БД ветка exec-параметров работает на
	// предзаполненном procParamsCache (как остальные cache-lookup'ы).
	if r.db == nil && r.procParamsCache == nil {
		return findings, nil
	}

	content, err := r.fileContent(ctx, file.Path)
	if err != nil {
		return nil, err
	}
	variableTypes := collectVariableTypes(parsed, string(content))
	r.enrichVariableTypesFromAPI(ctx, variableTypes, parsed, string(content))

	// Провенанс аргументов: точки записи переменных собираются лениво — при
	// первой фактической проверке input-аргумента-переменной (файлы без
	// exec-вызовов и без таких аргументов не платят за построчный проход).
	// Мемо-карта параметров общая для провенанса и основного цикла —
	// cachedLookupProcedureParams при промахе не кэширует результат, и без
	// мемо при procParamsCache == nil, db != nil запросы к БД дублировались бы.
	paramMemo := make(map[string][]model.SQLParam)
	var writeSites *variableWriteSites
	writeSitesCollected := false
	getWriteSites := func() *variableWriteSites {
		if !writeSitesCollected {
			writeSites = r.collectVariableWriteSites(ctx, parsed, string(content), variableTypes, paramMemo)
			writeSitesCollected = true
		}
		return writeSites
	}

	calls := dedupeProcedureCalls(parsed.Calls)
	for _, call := range calls {
		params := r.lookupProcedureParamsMemo(ctx, paramMemo, call.Name)
		if len(params) == 0 {
			continue
		}

		if call.Line < 1 || call.Line > len(r.exec.lines) {
			continue
		}
		callText := collectExecCallLines(r.exec.lines, call.Line)
		args := parseExecArguments(callText, call.Name)
		if len(args) == 0 {
			continue
		}

		paramMap := make(map[string]model.SQLParam)
		for _, p := range params {
			paramMap[normalizeIdentifier(p.Name)] = p
		}

		for i, arg := range args {
			// Пропускаем NULL — совместим с любым типом
			if strings.EqualFold(strings.TrimSpace(arg.Value), "null") {
				continue
			}

			// Сопоставляем аргумент с параметром
			var param model.SQLParam
			found := false
			if arg.IsNamed {
				param, found = paramMap[arg.Name]
			} else if i < len(params) {
				param = params[i]
				found = true
			}
			if !found {
				continue
			}

			paramType := normalizeDataType(param.Type)
			if paramType == "" || paramType == "dsunknown" {
				continue
			}

			argType := r.resolveArgType(ctx, arg.Value, variableTypes, nil)
			if argType == "" {
				continue
			}

			// Числовые литералы неявно приводятся сервером к типу параметра.
			// Если значение литерала помещается в целевой тип — потери точности нет.
			if reNumericLiteral.MatchString(strings.TrimSpace(arg.Value)) {
				if literalFitsType(strings.TrimSpace(arg.Value), paramType) {
					continue
				}
			}

			// Направление потока данных: output-аргумент (маркер output в вызове
			// или параметр out/inout из индекса) получает значение из процедуры —
			// поток param -> переменная; input — переменная -> параметр.
			// Из индекса фактически приходит только in/out (sql_parser.go),
			// поэтому основной сигнал — arg.IsOutput.
			paramDirection := strings.ToLower(strings.TrimSpace(param.Direction))
			isOutputArg := arg.IsOutput || paramDirection == "out" || paramDirection == "inout"

			// Провенанс input-аргументов-переменных: если все точки записи
			// переменной в области процедуры вызова типизированы и совместимы
			// с параметром без потери точности, сужение по декларированному
			// типу безопасно. Для output-аргументов и литеральных аргументов
			// провенанс не применяется.
			if !isOutputArg && arg.VarName != "" {
				writers := getWriteSites().writersForLine(arg.VarName, call.Line)
				if writeSitesCompatibleWithParam(writers, paramType) {
					continue
				}
			}

			var sourceType, targetType string
			if isOutputArg {
				sourceType, targetType = paramType, normalizeDataType(argType)
			} else {
				sourceType, targetType = normalizeDataType(argType), paramType
			}
			kind, loss := hasPrecisionLoss(sourceType, targetType)
			if !loss {
				continue
			}

			key := fmt.Sprintf("%d|%s|%s|%s", call.Line, normalizeIdentifier(param.Name), sourceType, targetType)
			if _, exists := seen[key]; exists {
				continue
			}
			seen[key] = struct{}{}

			// Формулировка отражает фактическое направление потока: для output —
			// получение из параметра, для input — передача в параметр; обе стороны
			// печатаются в нормализованном виде.
			var message string
			if isOutputArg {
				if kind == "incompatible" {
					message = fmt.Sprintf("Несовместимые типы при получении из параметра @%s: %s -> %s", param.Name, sourceType, targetType)
				} else {
					message = fmt.Sprintf("Потеря точности при получении из параметра @%s: %s -> %s", param.Name, sourceType, targetType)
				}
			} else {
				if kind == "incompatible" {
					message = fmt.Sprintf("Несовместимые типы при передаче в параметр @%s: %s -> %s", param.Name, sourceType, targetType)
				} else {
					message = fmt.Sprintf("Потеря точности при передаче в параметр @%s: %s -> %s", param.Name, sourceType, targetType)
				}
			}

			findings = append(findings, Finding{
				Rule:             RuleDatatype,
				Severity:         SeverityFineCode,
				Message:          message,
				File:             file.Path,
				Line:             call.Line,
				Object:           call.Name,
				CurrentProductID: file.DsProductID,
			})
		}
	}

	return findings, nil
}

func analyzeStatementForTableHintExists(lines []string, allLines []string, startLine int, file *indexedFile, stmtType string) []Finding {
	findings := make([]Finding, 0)
	if len(lines) == 0 || stmtType == "" {
		return findings
	}

	fullText := strings.Join(lines, " ")
	fullText = removeBlockComments(fullText)
	tablesSource := fullText
	if pre := parseCTEPreamble(fullText); pre.HasCTE {
		if mainType := cteMainStatementType(pre.Rest); mainType != "" {
			stmtType = mainType
		}
		fullText = strings.TrimSpace(pre.Rest)
	}

	tables := extractTablesFromFromClause(tablesSource)
	if len(tables) == 0 {
		return findings
	}

	insertTarget := ""
	if stmtType == "insert" {
		insertTarget = normalizeIdentifier(parseInsertTableName(fullText))
	}

	// Получаем текст строки для вывода в сообщении об ошибке
	lineText := ""
	if startLine > 0 && startLine <= len(allLines) {
		lineText = strings.TrimSpace(allLines[startLine-1])
	}

	for _, table := range tables {
		if shouldSkipTableCheck(table.TableName) {
			continue
		}

		if insertTarget != "" && normalizeIdentifier(table.TableName) == insertTarget {
			continue
		}

		if !isHintAllowed(table.Hint, allowedTableHints) {
			message := fmt.Sprintf("Таблица %s не имеет допустимого хинта индекса", table.TableName)
			if lineText != "" {
				message += fmt.Sprintf(" (строка: %s)", lineText)
			}
			findings = append(findings, Finding{
				Rule:             RuleTableHintExists,
				Severity:         SeverityDeployStopper,
				Message:          message,
				File:             file.Path,
				Line:             startLine,
				Object:           table.TableName,
				CurrentProductID: file.DsProductID,
			})
		}
	}

	return findings
}

func (r *Runner) checkDatatypeUpdateSet(ctx context.Context, parsed *sqlparser.ParseResult, file *indexedFile) ([]Finding, error) {
	findings := make([]Finding, 0)
	seen := make(map[string]struct{})

	for _, fragment := range parsed.Fragments {
		if fragment == nil {
			continue
		}
		stmt, ok := parseUpdateSetStatement(fragment.QueryText)
		if !ok {
			continue
		}

		aliasMap := parseAliasMap(stmt.FromClause)
		aliasMap = applyCTEToAliasMap(aliasMap, fragment.QueryText)
		if stmt.TargetAlias != "" {
			aliasMap[strings.ToLower(stmt.TargetAlias)] = stmt.TargetTable
		}

		for _, assignment := range stmt.Assignments {
			targetColumn := normalizeAssignmentTargetColumn(assignment.Target, stmt)
			if targetColumn == "" || assignment.Expression == "" {
				continue
			}

			targetType, err := r.cachedFindColumnDefinitionType(ctx, stmt.TargetTable, targetColumn)
			if err != nil {
				if err == sql.ErrNoRows {
					continue
				}
				return nil, err
			}

			// Пропускаем, если выражение уже содержит явное преобразование в targetType
			if hasExplicitConversion(assignment.Expression, targetType) {
				continue
			}

			sourceTypes := r.resolveExpressionTypes(ctx, assignment.Expression, aliasMap)
			for _, sourceType := range sourceTypes {
				if !isPotentialPrecisionLoss(sourceType, targetType) {
					continue
				}
				key := fmt.Sprintf("%d|%s|%s|%s", fragment.LineNumber, stmt.TargetTable, targetColumn, normalizeDataType(sourceType))
				if _, exists := seen[key]; exists {
					continue
				}
				seen[key] = struct{}{}
				findings = append(findings, Finding{
					Rule:             RuleDatatype,
					Severity:         SeverityFineCode,
					Message:          fmt.Sprintf("Потеря точности типов данных: %s -> %s", sourceType, targetType),
					File:             file.Path,
					Line:             fragment.LineNumber,
					Object:           fmt.Sprintf("%s.%s", stmt.TargetTable, targetColumn),
					CurrentProductID: file.DsProductID,
				})
			}
		}
	}

	return findings, nil
}

func (r *Runner) checkDatatypeInsertSelect(ctx context.Context, parsed *sqlparser.ParseResult, file *indexedFile) ([]Finding, error) {
	findings := make([]Finding, 0)
	seen := make(map[string]struct{})

	for _, fragment := range parsed.Fragments {
		if fragment == nil {
			continue
		}
		stmt, ok := parseInsertSelectStatement(fragment.QueryText)
		if !ok {
			continue
		}

		aliasMap := parseAliasMap(stmt.FromClause)
		aliasMap = applyCTEToAliasMap(aliasMap, fragment.QueryText)
		count := len(stmt.TargetColumns)
		if len(stmt.SelectExpressions) < count {
			count = len(stmt.SelectExpressions)
		}
		for i := 0; i < count; i++ {
			targetColumn := normalizeQualifiedPreserve(strings.TrimSpace(stmt.TargetColumns[i]))
			expression := strings.TrimSpace(stmt.SelectExpressions[i])
			if targetColumn == "" || expression == "" {
				continue
			}

			targetType, err := r.cachedFindColumnDefinitionType(ctx, stmt.TargetTable, targetColumn)
			if err != nil {
				if err == sql.ErrNoRows {
					continue
				}
				return nil, err
			}

			// Пропускаем, если выражение уже содержит явное преобразование в targetType
			if hasExplicitConversion(expression, targetType) {
				continue
			}

			sourceTypes := r.resolveExpressionTypes(ctx, expression, aliasMap)
			if len(sourceTypes) == 0 {
				if argType := r.resolveArgType(ctx, expression, nil, aliasMap); argType != "" {
					sourceTypes = []string{argType}
				}
			}
			for _, sourceType := range sourceTypes {
				if !isPotentialPrecisionLoss(sourceType, targetType) {
					continue
				}
				key := fmt.Sprintf("%d|%s|%s|%s", fragment.LineNumber, stmt.TargetTable, targetColumn, normalizeDataType(sourceType))
				if _, exists := seen[key]; exists {
					continue
				}
				seen[key] = struct{}{}
				findings = append(findings, Finding{
					Rule:             RuleDatatype,
					Severity:         SeverityFineCode,
					Message:          fmt.Sprintf("Потеря точности типов данных: %s -> %s", sourceType, targetType),
					File:             file.Path,
					Line:             fragment.LineNumber,
					Object:           fmt.Sprintf("%s.%s", stmt.TargetTable, targetColumn),
					CurrentProductID: file.DsProductID,
				})
			}
		}
	}

	return findings, nil
}

func (r *Runner) resolveExpressionTypes(ctx context.Context, expression string, aliasMap map[string]string) []string {
	// Для CASE-выражений извлекаем типы только из THEN/ELSE-результатов,
	// а не из WHEN-условий, чтобы избежать ложных срабатываний.
	lowerExpr := strings.ToLower(expression)
	if strings.Contains(lowerExpr, "case") {
		thenElseParts := extractCaseThenElseExpressions(expression)
		if len(thenElseParts) > 0 {
			result := make([]string, 0)
			seen := make(map[string]struct{})
			for _, part := range thenElseParts {
				partTypes := r.resolveExpressionTypes(ctx, part, aliasMap)
				for _, t := range partTypes {
					normalized := normalizeDataType(t)
					if normalized == "" {
						continue
					}
					if _, exists := seen[normalized]; exists {
						continue
					}
					seen[normalized] = struct{}{}
					result = append(result, t)
				}
			}
			return result
		}
	}

	candidates := extractColumnRefsFromExpression(expression)
	result := make([]string, 0, len(candidates))
	seen := make(map[string]struct{})
	for _, ref := range candidates {
		tableName := ref.Table
		if mapped, exists := aliasMap[strings.ToLower(strings.TrimSpace(tableName))]; exists {
			tableName = mapped
		}
		if strings.TrimSpace(tableName) == "" || strings.TrimSpace(ref.Column) == "" {
			continue
		}
		typeName, err := r.cachedFindColumnDefinitionType(ctx, tableName, ref.Column)
		if err != nil {
			continue
		}
		normalized := normalizeDataType(typeName)
		if normalized == "" {
			continue
		}
		if _, exists := seen[normalized]; exists {
			continue
		}
		seen[normalized] = struct{}{}
		result = append(result, typeName)
	}
	return result
}

func (r *Runner) resolveCursorSourceTypes(ctx context.Context, expression string, aliasMap map[string]string, defaultTable string) []string {
	types := r.resolveExpressionTypes(ctx, expression, aliasMap)
	if len(types) > 0 {
		return types
	}

	columnName := extractBareColumnName(expression)
	if columnName == "" || strings.TrimSpace(defaultTable) == "" {
		return nil
	}

	typeName, err := r.cachedFindColumnDefinitionType(ctx, defaultTable, columnName)
	if err != nil {
		return nil
	}

	return []string{typeName}
}

func (r *Runner) checkAnsiInJoin(ctx context.Context, file *indexedFile) ([]Finding, error) {
	findings := make([]Finding, 0)

	macroResult, err := r.fileProcessedContent(ctx, file.Path)
	if err != nil {
		return nil, err
	}
	contentStr := macroResult.Content

	contentStr = maskBlockCommentsKeepLines(contentStr)
	lines := strings.Split(contentStr, "\n")

	// Состояние парсера
	inFromClause := false
	parenDepth := 0
	hasJoin := false
	hasComma := false
	commaLine := 0
	firstTable := ""

	// closeFromClause фиксирует finding (запятая без JOIN) и сбрасывает регион FROM.
	closeFromClause := func() {
		if hasComma && !hasJoin {
			findings = append(findings, Finding{
				Rule:             RuleAnsiInJoin,
				Severity:         SeverityDeployStopper,
				Message:          "Используйте ANSI-синтаксис для соединения таблиц (JOIN вместо запятой в FROM)",
				File:             file.Path,
				Line:             commaLine,
				Object:           firstTable,
				CurrentProductID: file.DsProductID,
			})
		}
		inFromClause = false
		hasJoin = false
		hasComma = false
		commaLine = 0
		firstTable = ""
	}

	for i, line := range lines {
		lineNum := i + 1

		// Пропускаем комментарии целиком
		trimmed := strings.TrimSpace(line)
		if strings.HasPrefix(trimmed, "--") {
			continue
		}

		lower := strings.ToLower(line)

		// Начало нового оператора (select/insert/update/delete/declare/...)
		// закрывает «прилипшую» FROM-часть предыдущего оператора: запятые
		// SELECT-списков, SET/DECLARE-списков и присваиваний
		// select @a = 0, @b = 0 не относятся к FROM. Подзапросы защищены
		// условием parenDepth <= 0 (внутри скобок глубина >= 1).
		if inFromClause && parenDepth <= 0 && ansiJoinLineStartsStatement(strings.TrimSpace(lower)) {
			closeFromClause()
		}

		// Ищем начало FROM clause
		fromIdx := -1
		openedHere := false
		if !inFromClause {
			fromIdx = findKeywordPosition(lower, "from")
			if fromIdx >= 0 && !isInComment(line, fromIdx) {
				// Проверяем, что это не подзапрос (проверяем глубину скобок до FROM)
				depthBefore := 0
				for j := 0; j < fromIdx; j++ {
					switch line[j] {
					case '(':
						depthBefore++
					case ')':
						depthBefore--
					}
				}
				if depthBefore == 0 && !cursorOpPrecedesFrom(lower, fromIdx) {
					inFromClause = true
					openedHere = true
					parenDepth = 0
					hasJoin = false
					hasComma = false
					firstTable = extractFirstTableFromFromClause(line[fromIdx+4:])
				}
			}
		}

		if !inFromClause {
			continue
		}

		// Мы внутри FROM clause - анализируем строку
		// Проверяем наличие JOIN ключевых слов на полной строке
		if strings.Contains(lower, " join ") ||
			strings.Contains(lower, "inner join") ||
			strings.Contains(lower, "left join") ||
			strings.Contains(lower, "right join") ||
			strings.Contains(lower, "full join") ||
			strings.Contains(lower, "cross join") {
			hasJoin = true
		}

		// Считаем скобки и ищем запятую. Подсчёт начинается после FROM на строке
		// открытия региона (запятые SELECT-списка до FROM не считаются) и
		// останавливается на терминаторе FROM-части нулевой глубины: запятые
		// WHERE/GROUP BY/ORDER BY-хвоста и следующего оператора — не из FROM.
		maskedScan := maskAtVarsPreservingLen(lower)
		scanFrom := 0
		if openedHere && fromIdx >= 0 {
			scanFrom = fromIdx + 4
		}
		for j := scanFrom; j < len(line); j++ {
			if parenDepth == 0 && ansiJoinTerminatorAt(maskedScan, j) {
				break
			}
			switch line[j] {
			case '(':
				parenDepth++
			case ')':
				parenDepth--
			case ',':
				if parenDepth == 0 && !isInComment(line, j) {
					hasComma = true
					commaLine = lineNum
				}
			}
		}

		// Проверяем конец FROM clause (WHERE, GROUP BY, HAVING, ORDER BY, UNION, EXCEPT, INTERSECT, ;)
		if hasFromClauseEnded(lower) {
			closeFromClause()
		}
	}

	// Проверяем, если файл закончился во время FROM clause
	if inFromClause && hasComma && !hasJoin {
		findings = append(findings, Finding{
			Rule:             RuleAnsiInJoin,
			Severity:         SeverityDeployStopper,
			Message:          "Используйте ANSI-синтаксис для соединения таблиц (JOIN вместо запятой в FROM)",
			File:             file.Path,
			Line:             commaLine,
			Object:           firstTable,
			CurrentProductID: file.DsProductID,
		})
	}

	return findings, nil
}

// ansiJoinStatementStartKeywords — ключевые слова начала оператора для
// строковой машины ansiInJoin: строка, начинающаяся с такого слова,
// открывает новый оператор и закрывает FROM-часть предыдущего.
// `end` исключён: это токен уровня выражения (CASE…end может стоять
// отдельной строкой внутри JOIN…ON), закрытие региона на нём — FN-риск
// без защитной ценности (блочный end недостижим: begin/while/if/if-ветки
// закрывают регион раньше).
var ansiJoinStatementStartKeywords = []string{
	"select", "insert", "update", "delete",
	"exec", "execute", "declare", "if", "while", "begin",
	"return", "goto", "go", "commit", "rollback",
	"open", "fetch", "close", "deallocate",
	"__declare_cursor__", "__fetch_next__", "__deallocate_cursor__",
}

// ansiJoinCursorOpKeywords — курсорные операции, которые не могут открывать
// FROM-список таблиц: `fetch next from C into @a, @b` — FROM курсора.
var ansiJoinCursorOpKeywords = []string{
	"fetch", "open", "close", "deallocate", "__fetch_next__", "__deallocate_cursor__",
}

// ansiJoinLineStartsStatement проверяет, что строка (trim + lower) начинается
// с ключевого слова начала оператора; следующий символ — не часть слова
// (макро-литералы вида __DECLARE_CURSOR__(C) отделяются скобкой).
func ansiJoinLineStartsStatement(trimmedLower string) bool {
	if isCTEPreambleStart(trimmedLower) {
		return true
	}
	for _, kw := range ansiJoinStatementStartKeywords {
		if !strings.HasPrefix(trimmedLower, kw) {
			continue
		}
		if len(trimmedLower) == len(kw) {
			return true
		}
		if !isWordChar(trimmedLower[len(kw)]) {
			return true
		}
	}
	return false
}

// cursorOpPrecedesFrom сообщает, стоит ли курсорная операция раньше FROM
// на строке (`fetch next from C into @a, @b`): такой FROM ссылается на
// курсор, а не на таблицы, и регион FROM на нём не открывается.
// @-переменные маскируются (длина сохраняется — позиции совпадают).
func cursorOpPrecedesFrom(lower string, fromIdx int) bool {
	masked := maskAtVarsPreservingLen(lower)
	for _, kw := range ansiJoinCursorOpKeywords {
		if pos := findKeywordPosition(masked, kw); pos >= 0 && pos < fromIdx {
			return true
		}
	}
	return false
}

// ansiJoinTerminatorAt проверяет терминатор FROM-части (словарь
// fromClauseTerminators) в позиции pos строки masked: нижний регистр,
// @-переменные замаскированы NUL с сохранением длины. `;` — терминатор
// независимо от предыдущего символа (конец оператора: запятые после
// `from tA t; select @x = 1, @y = 2` — не из FROM).
func ansiJoinTerminatorAt(masked string, pos int) bool {
	if masked[pos] == ';' {
		return true
	}
	if pos > 0 && isWordChar(masked[pos-1]) {
		return false
	}
	for _, kw := range fromClauseTerminators {
		if keywordMatchAt(masked, pos, kw) {
			return true
		}
	}
	return false
}

func (r *Runner) checkInsertRowLock(ctx context.Context, file *indexedFile) ([]Finding, error) {
	findings := make([]Finding, 0)

	// Читаем содержимое файла
	content, err := r.fileContent(ctx, file.Path)
	if err != nil {
		return nil, err
	}
	// Маскировка комментариев: закомментированный SQL-код (/* */ и хвостовые
	// --) не должен давать findings; длина и строки сохраняются, в том числе
	// внутри буфера INSERT (комментарий не завершает оператор).
	lines := strings.Split(maskSQLComments(string(content)), "\n")

	// Состояние парсера
	inInsert := false
	insertStartLine := 0
	insertBuffer := make([]string, 0)
	parenDepth := 0

	for i, line := range lines {
		lineNum := i + 1

		// Пропускаем пустые (в том числе замаскированные) строки
		trimmed := strings.TrimSpace(line)
		if trimmed == "" {
			continue
		}

		lower := strings.ToLower(line)

		// Ищем начало INSERT
		if !inInsert {
			insertIdx := findKeywordPosition(lower, "insert")
			if insertIdx >= 0 && !isInComment(line, insertIdx) && !isInStringLiteral(line, insertIdx) {
				// Проверяем, что INSERT не внутри подзапроса
				if !isInsertInSubquery(line) {
					inInsert = true
					insertStartLine = lineNum
					insertBuffer = []string{line}
					// Считаем скобки в строке
					parenDepth = countParensRespectingStrings(line)
				}
			}
		} else {
			// Мы внутри INSERT - добавляем строку в буфер
			insertBuffer = append(insertBuffer, line)
			parenDepth += countParensRespectingStrings(line)

			// Проверяем конец INSERT (точка с запятой, начало нового оператора, или конец запроса)
			if strings.Contains(lower, ";") || isNewSQLStatement(line) {
				// Анализируем собранный INSERT
				if finding := analyzeInsertForRowLock(insertBuffer, insertStartLine, file); finding != nil {
					findings = append(findings, *finding)
				}
				inInsert = false
				insertBuffer = nil
				parenDepth = 0

				// Если начался новый оператор, обрабатываем текущую строку как начало нового цикла
				if isNewSQLStatement(line) && !strings.Contains(lower, "insert") {
					continue
				}
			}
		}
	}

	// Проверяем, если файл закончился во время INSERT
	if inInsert && len(insertBuffer) > 0 {
		if finding := analyzeInsertForRowLock(insertBuffer, insertStartLine, file); finding != nil {
			findings = append(findings, *finding)
		}
	}

	return findings, nil
}

// analyzeInsertForRowLock анализирует многострочный INSERT на наличие ROWLOCK
func analyzeInsertForRowLock(lines []string, startLine int, file *indexedFile) *Finding {
	if len(lines) == 0 {
		return nil
	}

	// Объединяем все строки для анализа
	fullText := strings.Join(lines, " ")
	lower := strings.ToLower(fullText)

	// Проверяем наличие M_WITH_ROWLOCK или WITH (ROWLOCK)
	if hasRowLock(lower) {
		return nil
	}

	// Парсим имя таблицы из первой строки
	tableName := parseInsertTableName(lines[0])
	if tableName == "" {
		// Пробуем найти имя таблицы во всем тексте
		tableName = parseInsertTableName(fullText)
	}
	if tableName == "" {
		return nil
	}

	// Исключаем temp-таблицы (#...) — rowlock на session-local temp tables бессмысленен
	if strings.HasPrefix(tableName, "#") {
		return nil
	}

	return &Finding{
		Rule:             RuleInsertRowLock,
		Severity:         SeverityDeployStopper,
		Message:          "Для INSERT необходимо использовать M_WITH_ROWLOCK для предотвращения эскалации блокировок",
		File:             file.Path,
		Line:             startLine,
		Object:           tableName,
		CurrentProductID: file.DsProductID,
	}
}

func (r *Runner) checkUseEqColumn(ctx context.Context, file *indexedFile) ([]Finding, error) {
	findings := make([]Finding, 0)

	content, err := r.fileContent(ctx, file.Path)
	if err != nil {
		return nil, err
	}
	lines := strings.Split(string(content), "\n")

	inCondition := false
	conditionStartLine := 0
	conditionBuffer := make([]string, 0)
	parenDepth := 0
	inBlockComment := false

	for i, line := range lines {
		lineNum := i + 1

		// Обрабатываем блочные комментарии /* ... */
		if inBlockComment {
			if idx := strings.Index(line, "*/"); idx >= 0 {
				inBlockComment = false
				line = line[idx+2:]
				if strings.TrimSpace(line) == "" {
					continue
				}
			} else {
				continue
			}
		}
		// Проверяем начало блочного комментария
		if idx := strings.Index(line, "/*"); idx >= 0 {
			beforeComment := line[:idx]
			rest := line[idx+2:]
			if strings.Contains(rest, "*/") {
				endIdx := strings.Index(rest, "*/")
				line = beforeComment + rest[endIdx+2:]
			} else {
				line = beforeComment
				inBlockComment = true
			}
		}

		trimmed := strings.TrimSpace(line)
		if strings.HasPrefix(trimmed, "--") {
			continue
		}
		if strings.HasPrefix(trimmed, "//") {
			continue
		}

		lower := strings.ToLower(line)

		if !inCondition {
			condIdx := findConditionStart(lower)
			if condIdx >= 0 && !isInComment(line, condIdx) {
				depthBefore := 0
				for j := 0; j < condIdx; j++ {
					switch line[j] {
					case '(':
						depthBefore++
					case ')':
						depthBefore--
					}
				}
				if depthBefore == 0 {
					inCondition = true
					conditionStartLine = lineNum
					conditionBuffer = []string{line}
					parenDepth = countParensRespectingStrings(line)
				}
			}
			continue
		}

		conditionBuffer = append(conditionBuffer, line)
		parenDepth += countParensRespectingStrings(line)

		if hasConditionEnded(lower) {
			items := analyzeConditionForEqColumn(conditionBuffer, conditionStartLine, file)
			findings = append(findings, items...)
			inCondition = false
			conditionBuffer = nil
			parenDepth = 0

			condIdx := findConditionStart(lower)
			if condIdx >= 0 && !isInComment(line, condIdx) && !hasConditionEnded(lower) {
				inCondition = true
				conditionStartLine = lineNum
				conditionBuffer = []string{line}
				parenDepth = countParensRespectingStrings(line)
			}
		}
	}

	if inCondition && len(conditionBuffer) > 0 {
		items := analyzeConditionForEqColumn(conditionBuffer, conditionStartLine, file)
		findings = append(findings, items...)
	}

	return findings, nil
}

func analyzeConditionForEqColumn(lines []string, startLine int, file *indexedFile) []Finding {
	findings := make([]Finding, 0)
	if len(lines) == 0 {
		return findings
	}

	fullText := strings.Join(lines, " ")
	seen := make(map[string]struct{})

	// Проверяем ВСЁ условие на битовые операторы ДО применения regex
	// Если в условии есть &, |, ^ — пропускаем всё условие,
	// потому что это скорее всего проверка битовых флагов
	// Пример: column & mask = mask — это не сравнение столбца с самим собой
	if containsBitwiseOperator(fullText) {
		return findings
	}

	// Захватываем опциональный @ для переменных T-SQL
	matches := reEqOperands.FindAllStringSubmatchIndex(fullText, -1)
	bodyEnd := conditionBodyEnd(lines)

	for _, m := range matches {
		if len(m) < 6 {
			continue
		}
		leftStart, leftEnd := m[2], m[3]
		rightStart, rightEnd := m[4], m[5]
		leftRaw := fullText[leftStart:leftEnd]
		rightRaw := fullText[rightStart:rightEnd]

		// Самосравнение переменной @X = @X — заведомо истинное условие.
		// Проверяем до общего @-skip, который отсекает присваивания и аргументы.
		if isSelfComparedUserVariable(fullText, leftStart, rightStart, leftRaw, rightRaw) {
			// Буфер условия может захватить следующий оператор (exec/API_EXEC)
			// с named-args: там @X = @X штатный синтаксис, а не предикат.
			if leftStart >= bodyEnd {
				continue
			}
			// Пропускаем присваивание в SELECT (например, в подзапросе условия).
			if isInSelectClause(lines, leftStart) {
				continue
			}
			key := "var:" + strings.ToLower(leftRaw)
			if _, exists := seen[key]; exists {
				continue
			}
			seen[key] = struct{}{}

			matchLine := startLine
			if posLine := positionToLine(lines, leftStart); posLine > 0 {
				matchLine = startLine + posLine - 1
			}

			findings = append(findings, Finding{
				Rule:             RuleUseEqColumn,
				Severity:         SeverityDeployStopper,
				Message:          fmt.Sprintf("Заведомо истинное сравнение: %s = %s", leftRaw, rightRaw),
				File:             file.Path,
				Line:             matchLine,
				Object:           strings.ToLower(leftRaw),
				CurrentProductID: file.DsProductID,
			})
			continue
		}

		// Пропускаем присваивание в SELECT: @var = column или column = @var
		// @var — переменная, не колонка, это не сравнение столбца с самим собой
		if strings.HasPrefix(leftRaw, "@") || strings.HasPrefix(rightRaw, "@") {
			continue
		}
		left := normalizeIdentifier(leftRaw)
		right := normalizeIdentifier(rightRaw)
		if left == "" || right == "" {
			continue
		}
		// Пропускаем числовые литералы (например, where 1=1)
		if isNumericLiteral(left) || isNumericLiteral(right) {
			continue
		}
		if left != right {
			continue
		}
		// Пропускаем алиасы в SELECT: select Alias = Column
		if isInSelectClause(lines, leftStart) {
			continue
		}
		key := left
		if _, exists := seen[key]; exists {
			continue
		}
		seen[key] = struct{}{}

		matchLine := startLine
		if posLine := positionToLine(lines, leftStart); posLine > 0 {
			matchLine = startLine + posLine - 1
		}

		findings = append(findings, Finding{
			Rule:             RuleUseEqColumn,
			Severity:         SeverityDeployStopper,
			Message:          "Нельзя сравнивать столбец с самим собой",
			File:             file.Path,
			Line:             matchLine,
			Object:           left,
			CurrentProductID: file.DsProductID,
		})
	}

	return findings
}

// isSelfComparedUserVariable проверяет, что оба операнда — одна и та же
// пользовательская переменная T-SQL (@name), а не системная (@@name).
func isSelfComparedUserVariable(fullText string, leftStart, rightStart int, leftRaw, rightRaw string) bool {
	if !isUserVariableOperand(fullText, leftStart, leftRaw) ||
		!isUserVariableOperand(fullText, rightStart, rightRaw) {
		return false
	}
	return strings.EqualFold(leftRaw, rightRaw)
}

// isUserVariableOperand: операнд начинается с одного @, без квалификации точкой;
// символ перед матчем не @ — иначе @@spid матчится как @spid.
func isUserVariableOperand(fullText string, start int, raw string) bool {
	if len(raw) < 2 || raw[0] != '@' || strings.Contains(raw, ".") {
		return false
	}
	if start > 0 && fullText[start-1] == '@' {
		return false
	}
	return true
}

// conditionBodyEnd возвращает позицию конца выражения условия в склеенном
// тексте: начало первой строки после WHERE/ON/HAVING на нулевой глубине
// скобок, которая открывает новый оператор или макрос (exec/API_EXEC/M_*/$_IF/
// if/begin/...). Сборщик условия может захватить такой хвост вплоть до
// M_KEEPPLAN/go, а в нём @X = @X — это штатные named-args, а не предикат.
func conditionBodyEnd(lines []string) int {
	offset := 0
	depth := 0
	for i, line := range lines {
		if i > 0 && depth == 0 && isConditionTerminatorLine(line) {
			return offset
		}
		depth += countParensRespectingStrings(line)
		if depth < 0 {
			depth = 0
		}
		offset += len(line) + 1
	}
	return offset
}

// isConditionTerminatorLine сообщает, что строка начинает новый оператор или
// вызов макроса, а не продолжает выражение условия.
func isConditionTerminatorLine(line string) bool {
	trimmed := strings.ToLower(strings.TrimSpace(line))
	if trimmed == "" || strings.HasPrefix(trimmed, "--") {
		return false
	}
	first := trimmed
	if idx := strings.IndexAny(first, " \t(["); idx >= 0 {
		first = first[:idx]
	}
	switch first {
	case "exec", "execute", "begin", "end", "if", "while", "return", "goto",
		"declare", "set", "fetch", "open", "close", "deallocate",
		"select", "insert", "update", "delete", "truncate", "merge",
		"print", "raiserror", "break", "continue", "waitfor":
		return true
	}
	if strings.HasPrefix(first, "api_") || strings.HasPrefix(first, "m_") ||
		strings.HasPrefix(first, "profile_") || strings.HasPrefix(first, "_") ||
		strings.HasPrefix(first, "$") {
		return true
	}
	// Вызов макроса/функции отдельной строкой: Name(...)
	if idx := strings.Index(trimmed, "("); idx > 0 {
		name := trimmed[:idx]
		if strings.TrimSpace(name) != "" && !strings.ContainsAny(name, " =<>,+-*/") {
			return true
		}
	}
	return false
}

// isInSelectClause проверяет, что позиция в объединённом тексте условия
// находится внутри SELECT-list (между SELECT и FROM/INTO/WHERE/UNION на нулевой глубине).
func isInSelectClause(lines []string, pos int) bool {
	text := strings.Join(lines, " ")
	if pos < 0 || pos >= len(text) {
		return false
	}

	selectIdx := -1
	for i := 0; i < len(text); i++ {
		if isWordBoundary(text, i-1) && hasPrefixFold(text[i:], "select") && isWordBoundary(text, i+6) {
			selectIdx = i
			break
		}
	}
	if selectIdx < 0 || pos < selectIdx {
		return false
	}

	parenDepth := 0
	caseDepth := 0
	for i := selectIdx; i < len(text) && i <= pos; i++ {
		ch := text[i]
		if ch == '(' {
			parenDepth++
		} else if ch == ')' && parenDepth > 0 {
			parenDepth--
		}
		if isWordBoundary(text, i-1) && hasPrefixFold(text[i:], "case") && isWordBoundary(text, i+4) {
			caseDepth++
		}
		if isWordBoundary(text, i-1) && hasPrefixFold(text[i:], "end") && isWordBoundary(text, i+3) && caseDepth > 0 {
			caseDepth--
		}
		if parenDepth == 0 && caseDepth == 0 && i > selectIdx && i <= pos {
			for _, kw := range []string{" from ", " into ", " where ", " union ", " except ", " intersect ", " group by ", " order by ", " having "} {
				kwLen := len(kw)
				if i+kwLen-1 <= len(text) && strings.EqualFold(text[i:i+kwLen], kw) {
					return false
				}
			}
		}
	}

	return true
}

func (r *Runner) checkTableFullScan(ctx context.Context, file *indexedFile) ([]Finding, error) {
	findings := make([]Finding, 0)

	macroResult, err := r.fileProcessedContent(ctx, file.Path)
	if err != nil {
		return nil, err
	}
	contentStr := macroResult.Content
	lines := strings.Split(contentStr, "\n")

	inStatement := false
	stmtStartLine := 0
	stmtBuffer := make([]string, 0)
	parenDepth := 0
	stmtType := ""

	for i, line := range lines {
		lineNum := i + 1

		trimmed := strings.TrimSpace(line)
		if strings.HasPrefix(trimmed, "--") {
			continue
		}

		lower := strings.ToLower(line)

		if !inStatement {
			var startIdx int
			// Мин-позиция по всем DML-типам, включая INSERT: оператор
			// INSERT…SELECT должен ловиться со строки insert
			stmtType, startIdx = findStatementStartForTableHintExists(lower)
			if startIdx >= 0 && !isInComment(line, startIdx) {
				depthBefore := 0
				for j := 0; j < startIdx; j++ {
					switch line[j] {
					case '(':
						depthBefore++
					case ')':
						depthBefore--
					}
				}
				if depthBefore == 0 {
					inStatement = true
					stmtStartLine = lineNum
					stmtBuffer = []string{line}
					parenDepth = countParensRespectingStrings(line)
				}
			}
			continue
		}

		stmtBuffer = append(stmtBuffer, line)
		parenDepth += countParensRespectingStrings(line)

		if hasStatementEnded(lower, stmtBuffer) {
			if finding := analyzeStatementForFullScan(stmtBuffer, stmtStartLine, file, stmtType); finding != nil {
				findings = append(findings, *finding)
			}
			inStatement = false
			stmtBuffer = nil
			parenDepth = 0

			var newStartIdx int
			stmtType, newStartIdx = findStatementStartForTableHintExists(lower)
			if newStartIdx >= 0 && !isInComment(line, newStartIdx) && !hasStatementEnded(lower, stmtBuffer) {
				depthBefore := 0
				for j := 0; j < newStartIdx; j++ {
					switch line[j] {
					case '(':
						depthBefore++
					case ')':
						depthBefore--
					}
				}
				if depthBefore == 0 {
					inStatement = true
					stmtStartLine = lineNum
					stmtBuffer = []string{line}
					parenDepth = countParensRespectingStrings(line)
				}
			}
		}
	}

	if inStatement && len(stmtBuffer) > 0 {
		if finding := analyzeStatementForFullScan(stmtBuffer, stmtStartLine, file, stmtType); finding != nil {
			findings = append(findings, *finding)
		}
	}

	return findings, nil
}

// scopeRefs — кэш WHERE/ON-ссылок одной области фильтрации
type scopeRefs struct {
	where whereAnalysisResult
	on    []string
}

func analyzeStatementForFullScan(lines []string, startLine int, file *indexedFile, stmtType string) *Finding {
	if len(lines) == 0 || stmtType == "" {
		return nil
	}

	// Чистим комментарии построчно ДО склейки: в тексте, собранном в одну
	// строку, однострочный комментарий съел бы весь хвост оператора
	cleanedLines := make([]string, len(lines))
	for i, ln := range lines {
		cleanedLines[i] = removeComments(ln)
	}
	fullText := strings.Join(cleanedLines, " ")
	tablesSource := fullText
	if pre := parseCTEPreamble(fullText); pre.HasCTE {
		fullText = strings.TrimSpace(pre.Rest)
		if mainType := cteMainStatementType(fullText); mainType != "" {
			stmtType = mainType
		}
	}
	lower := strings.ToLower(fullText)

	// Для MERGE проверяем наличие ON условия
	if stmtType == "merge" {
		if !hasJoinCondition(lower) {
			tableName := extractTableNameFromStatement(fullText, stmtType)
			return &Finding{
				Rule:             RuleTableFullScan,
				Severity:         SeverityDeployStopper,
				Message:          "Операция MERGE без условия соединения (полное сканирование таблицы)",
				File:             file.Path,
				Line:             startLine,
				Object:           tableName,
				CurrentProductID: file.DsProductID,
			}
		}
		return nil
	}

	// Извлекаем все таблицы из FROM clause (с CTE-фильтрацией)
	tables := extractTablesFromFromClause(tablesSource)

	// Для UPDATE: дополняем алиасы целевых таблиц из FROM-части
	// Если целевая таблица без алиаса, но есть в FROM с алиасом — используем тот алиас
	if stmtType == "update" {
		tables = enrichUpdateTargetAliases(tables)
	}

	if len(tables) == 0 {
		// UPDATE без FROM: проверяем target-таблицу напрямую
		if stmtType == "update" {
			targetName := extractUpdateTargetTable(fullText)
			if targetName == "" || strings.HasPrefix(strings.ToLower(targetName), "#") {
				return nil
			}
			// Если есть JOIN — соединение покрывает фильтрацию
			if hasJoinCondition(lower) {
				return nil
			}
			// Если в SET есть подзапрос (SELECT) — подзапрос сам фильтрует данные
			setIdx := strings.Index(lower, " set ")
			if setIdx > 0 {
				setPart := lower[setIdx+5:]
				// Проверяем есть ли SELECT в SET (подзапрос)
				if strings.Contains(setPart, "select") {
					return nil
				}
			}
			wherePart := extractWherePartForIndexWrong(lower)
			if wherePart == "" {
				return &Finding{
					Rule:             RuleTableFullScan,
					Severity:         SeverityDeployStopper,
					Message:          fmt.Sprintf("Таблица %s не имеет условия фильтрации (полное сканирование)", strings.ToLower(targetName)),
					File:             file.Path,
					Line:             startLine,
					Object:           strings.ToLower(targetName),
					CurrentProductID: file.DsProductID,
				}
			}
		}
		return nil
	}

	// Извлекаем таблицы; каждая несёт ScopeText — текст области фильтрации
	// (весь оператор или тело derived table), из которого берутся WHERE/ON-условия
	whereResult := extractColumnRefsFromWhere(lower)
	onRefs := extractColumnRefsFromOn(lower)
	refsByScope := make(map[string]scopeRefs)

	// Проверяем каждую таблицу
	for _, table := range tables {
		if strings.HasPrefix(strings.ToLower(table.TableName), "#") {
			continue
		}
		scopeLen := table.ScopeLen
		if scopeLen == 0 {
			scopeLen = len(tables)
		}
		if table.ScopeText != "" {
			refs, ok := refsByScope[table.ScopeText]
			if !ok {
				refs = scopeRefs{
					where: extractColumnRefsFromWhere(table.ScopeText),
					on:    extractColumnRefsFromOn(table.ScopeText),
				}
				refsByScope[table.ScopeText] = refs
			}
			whereResult = refs.where
			onRefs = refs.on
		}
		if !isTableFiltered(table, scopeLen, whereResult, onRefs) {
			return &Finding{
				Rule:             RuleTableFullScan,
				Severity:         SeverityDeployStopper,
				Message:          fmt.Sprintf("Таблица %s не имеет условия фильтрации (полное сканирование)", table.TableName),
				File:             file.Path,
				Line:             startLine,
				Object:           table.TableName,
				CurrentProductID: file.DsProductID,
			}
		}
	}

	return nil
}

func (r *Runner) checkTableHintExists(ctx context.Context, file *indexedFile) ([]Finding, error) {
	findings := make([]Finding, 0)

	macroResult, err := r.fileProcessedContent(ctx, file.Path)
	if err != nil {
		return nil, err
	}
	contentStr := macroResult.Content
	lines := strings.Split(contentStr, "\n")

	inStatement := false
	stmtStartLine := 0
	stmtBuffer := make([]string, 0)
	parenDepth := 0
	stmtType := ""

	for i, line := range lines {
		lineNum := i + 1

		trimmed := strings.TrimSpace(line)
		if strings.HasPrefix(trimmed, "--") {
			continue
		}

		lower := strings.ToLower(line)

		if !inStatement {
			var startIdx int
			stmtType, startIdx = findStatementStartForTableHintExists(lower)
			if startIdx >= 0 && !isInComment(line, startIdx) {
				depthBefore := 0
				for j := 0; j < startIdx; j++ {
					switch line[j] {
					case '(':
						depthBefore++
					case ')':
						depthBefore--
					}
				}
				if depthBefore == 0 {
					inStatement = true
					stmtStartLine = lineNum
					stmtBuffer = []string{line}
					parenDepth = countParensRespectingStrings(line)
				}
			}
			continue
		}

		stmtBuffer = append(stmtBuffer, line)
		parenDepth += countParensRespectingStrings(line)

		if hasStatementEnded(lower, stmtBuffer) {
			items := analyzeStatementForTableHintExists(stmtBuffer, lines, stmtStartLine, file, stmtType)
			findings = append(findings, items...)
			inStatement = false
			stmtBuffer = nil
			parenDepth = 0

			var newStartIdx int
			stmtType, newStartIdx = findStatementStartForTableHintExists(lower)
			if newStartIdx >= 0 && !isInComment(line, newStartIdx) && !hasStatementEnded(lower, stmtBuffer) {
				depthBefore := 0
				for j := 0; j < newStartIdx; j++ {
					switch line[j] {
					case '(':
						depthBefore++
					case ')':
						depthBefore--
					}
				}
				if depthBefore == 0 {
					inStatement = true
					stmtStartLine = lineNum
					stmtBuffer = []string{line}
					parenDepth = countParensRespectingStrings(line)
				}
			}
		}
	}

	if inStatement && len(stmtBuffer) > 0 {
		items := analyzeStatementForTableHintExists(stmtBuffer, lines, stmtStartLine, file, stmtType)
		findings = append(findings, items...)
	}

	return findings, nil
}

func (r *Runner) checkTableHintIsRight(ctx context.Context, file *indexedFile) ([]Finding, error) {
	findings := make([]Finding, 0)

	macroResult, err := r.fileProcessedContent(ctx, file.Path)
	if err != nil {
		return nil, err
	}
	contentStr := macroResult.Content
	lines := strings.Split(contentStr, "\n")

	inStatement := false
	stmtStartLine := 0
	stmtBuffer := make([]string, 0)
	parenDepth := 0
	inBlockComment := false
	isInsertStmt := false // INSERT...SELECT: не разрываем на внутреннем SELECT

	for i, line := range lines {
		lineNum := i + 1

		// Отслеживаем блочные комментарии /* */
		if inBlockComment {
			if idx := strings.Index(line, "*/"); idx >= 0 {
				inBlockComment = false
				line = line[idx+2:]
			} else {
				continue
			}
		}

		trimmed := strings.TrimSpace(line)
		if strings.HasPrefix(trimmed, "--") {
			continue
		}

		// Проверяем начало блочного комментария
		for {
			if idx := strings.Index(line, "/*"); idx >= 0 {
				endIdx := strings.Index(line[idx:], "*/")
				if endIdx > 0 {
					line = line[:idx] + " " + line[idx+endIdx+2:]
				} else {
					inBlockComment = true
					line = line[:idx]
					break
				}
			} else {
				break
			}
		}

		if inBlockComment {
			continue
		}

		lower := strings.ToLower(line)

		if !inStatement {
			kw, startIdx := findStatementStartHint(lower)
			if startIdx >= 0 && !isInComment(line, startIdx) {
				depthBefore := 0
				for j := 0; j < startIdx; j++ {
					switch line[j] {
					case '(':
						depthBefore++
					case ')':
						depthBefore--
					}
				}
				if depthBefore == 0 {
					inStatement = true
					stmtStartLine = lineNum
					stmtBuffer = []string{line}
					parenDepth = countParensRespectingStrings(line)
					isInsertStmt = (kw == "insert")
				}
			}
			continue
		}

		if nextKw, nextStartIdx := findStatementStartHint(lower); nextStartIdx >= 0 && !isInComment(line, nextStartIdx) {
			depthBefore := 0
			for j := 0; j < nextStartIdx; j++ {
				switch line[j] {
				case '(':
					depthBefore++
				case ')':
					depthBefore--
				}
			}
			// Для INSERT...SELECT не разрываем на внутреннем SELECT
			if isInsertStmt && nextKw == "select" {
				// продолжаем накапливать буфер
			} else if isOnlyCTEPreamble(strings.Join(stmtBuffer, " ")) && nextKw != "" {
				// Основной оператор после CTE-преамбулы — часть того же оператора.
			} else if parenDepth == 0 && depthBefore == 0 {
				items := analyzeStatementForHintType(stmtBuffer, stmtStartLine, file)
				findings = append(findings, items...)

				stmtStartLine = lineNum
				stmtBuffer = []string{line}
				parenDepth = countParensRespectingStrings(line)
				isInsertStmt = (nextKw == "insert")
				continue
			}
		}

		stmtBuffer = append(stmtBuffer, line)
		parenDepth += countParensRespectingStrings(line)
	}

	if inStatement && len(stmtBuffer) > 0 {
		items := analyzeStatementForHintType(stmtBuffer, stmtStartLine, file)
		findings = append(findings, items...)
	}

	return findings, nil
}

func analyzeStatementForHintType(lines []string, startLine int, file *indexedFile) []Finding {
	findings := make([]Finding, 0)
	if len(lines) == 0 {
		return findings
	}

	fullText := strings.Join(lines, " ")
	trimmedText := normalizeHintStatementText(strings.TrimSpace(fullText))

	// Вычисляем смещения строк в fullText
	offsets := make([]int, len(lines)+1)
	offsets[0] = 0
	for i := 0; i < len(lines); i++ {
		offsets[i+1] = offsets[i] + len(lines[i]) + 1 // +1 за пробел
	}

	// Вычисляем смещение обрезки от normalizeHintStatementText
	trimOffset := 0
	if len(trimmedText) < len(fullText) {
		fullLower := strings.ToLower(fullText)
		trimLower := strings.ToLower(trimmedText)
		if idx := strings.Index(fullLower, trimLower); idx >= 0 {
			trimOffset = idx
		}
	}

	// Разбиваем текст на отдельные операторы SELECT/UPDATE/DELETE на нулевом уровне
	statements := splitStatementsForHintType(trimmedText)

	for _, stmtRange := range statements {
		stmt := stmtRange.Text
		stmtStartPos := stmtRange.StartPos + trimOffset
		mainStmt := stmt
		if pre := parseCTEPreamble(mainStmt); pre.HasCTE {
			mainStmt = strings.TrimSpace(pre.Rest)
			if mainStmt == "" {
				continue
			}
		}

		lowerStmt := strings.ToLower(mainStmt)

		// Определяем тип операции
		var stmtType string
		if strings.HasPrefix(lowerStmt, "select") {
			stmtType = "select"
		} else if strings.HasPrefix(lowerStmt, "update") {
			stmtType = "update"
		} else if strings.HasPrefix(lowerStmt, "delete") {
			stmtType = "delete"
		} else {
			continue
		}

		// Извлекаем таблицы из FROM clause (с CTE-фильтрацией)
		tables := extractTablesFromFromClause(stmt)

		// Определяем целевую таблицу
		targetTable := ""
		switch stmtType {
		case "update":
			targetTable = extractUpdateTargetTable(mainStmt)
		case "delete":
			targetTable = extractDeleteTargetTable(mainStmt)
		}

		// Подсчитываем, сколько раз каждая таблица встречается в FROM
		tableCounts := make(map[string]int)
		for _, t := range tables {
			normalized := normalizeIdentifier(t.TableName)
			if normalized != "" {
				tableCounts[normalized]++
			}
		}

		// Вычисляем actualStartLine по позиции в fullText
		actualStartLine := startLine
		for i := 0; i < len(lines); i++ {
			if offsets[i] <= stmtStartPos && stmtStartPos < offsets[i+1] {
				actualStartLine = startLine + i
				break
			}
		}
		// Проверяем все таблицы из FROM
		for _, table := range tables {
			// Пропускаем переменные и служебные
			if shouldSkipTableCheck(table.TableName) {
				continue
			}

			// Используем хинт извлеченный при парсинге FROM clause
			hint := table.Hint
			if hint == "" {
				continue // Нет хинта - это проверяется другим правилом tableHintExists
			}

			var allowedHints []string
			normalizedTableName := normalizeIdentifier(table.TableName)
			normalizedTarget := normalizeIdentifier(targetTable)
			normalizedAlias := normalizeIdentifier(table.Alias)

			// Проверяем, является ли таблица целевой
			isTarget := false
			if sameTableReference(table.TableName, targetTable) || sameTableReference(table.Alias, targetTable) {
				// Если таблица с тем же именем встречается несколько раз,
				// целевой считается только экземпляр с совпадающим алиасом
				if tableCounts[normalizedTableName] > 1 {
					// Целевая таблица - та, у которой алиас совпадает с именем целевой таблицы
					// (или первый экземпляр без явного алиаса, когда алиас совпадает с именем таблицы)
					if normalizedAlias == normalizedTarget || (normalizedAlias == "" && normalizedTableName == normalizedTarget) {
						isTarget = true
					}
				} else {
					isTarget = true
				}
			}

			if isTarget {
				// Целевая таблица
				switch stmtType {
				case "delete":
					allowedHints = deleteHints
				case "update":
					allowedHints = updateHints
				default:
					allowedHints = readHints
				}
			} else {
				// Вспомогательная таблица
				allowedHints = readHints
			}

			if !isHintAllowed(hint, allowedHints) {
				findings = append(findings, Finding{
					Rule:             RuleTableHintIsRight,
					Severity:         SeverityDeployStopper,
					Message:          fmt.Sprintf("Таблица %s имеет неправильный хинт %s для операции %s", table.TableName, hint, stmtType),
					File:             file.Path,
					Line:             actualStartLine,
					Object:           table.TableName,
					CurrentProductID: file.DsProductID,
				})
			}
		}
	}

	return findings
}

func (r *Runner) checkNullComparison(ctx context.Context, file *indexedFile) ([]Finding, error) {
	findings := make([]Finding, 0)

	content, err := r.fileContent(ctx, file.Path)
	if err != nil {
		return nil, err
	}

	lines := strings.Split(string(content), "\n")
	inBlockComment := false

	for lineIdx, rawLine := range lines {
		lineNo := lineIdx + 1

		// Обрабатываем блочные комментарии /* ... */
		stripped, stillInBlock := stripLineComments(rawLine, inBlockComment)
		inBlockComment = stillInBlock

		if strings.TrimSpace(stripped) == "" {
			continue
		}

		// Пропускаем объявления параметров/переменных с дефолтом = null: @Name DSTYPE = null
		if nullParamDefaultRe.MatchString(stripped) {
			continue
		}

		// Пропускаем строки присвоения в SELECT: @Var = null (continuation многострочного SELECT)
		if nullSelectAssignRe.MatchString(stripped) {
			continue
		}

		// Проверяем бинарные операторы: = NULL, <> NULL, < NULL и т.д.
		if nullComparisonBinaryRe.MatchString(stripped) {
			findings = append(findings, Finding{
				Rule:             RuleNullComparison,
				Severity:         SeverityPostgreReq,
				Message:          "Сравнение с NULL через оператор недопустимо, используйте IS NULL или IS NOT NULL",
				File:             file.Path,
				Line:             lineNo,
				Object:           strings.TrimSpace(rawLine),
				CurrentProductID: file.DsProductID,
			})
			continue
		}

		// Проверяем IN (NULL) / IN (..., NULL, ...)
		if nullComparisonInRe.MatchString(stripped) {
			findings = append(findings, Finding{
				Rule:             RuleNullComparison,
				Severity:         SeverityPostgreReq,
				Message:          "Сравнение с NULL через IN недопустимо, используйте IS NULL или IS NOT NULL",
				File:             file.Path,
				Line:             lineNo,
				Object:           strings.TrimSpace(rawLine),
				CurrentProductID: file.DsProductID,
			})
		}
	}

	return findings, nil
}

func (r *Runner) checkShouldBeCP866(ctx context.Context, file *indexedFile) ([]Finding, error) {
	_ = ctx
	data, err := os.ReadFile(file.Path)
	if err != nil {
		return nil, err
	}

	enc := detectFileEncoding(data)
	if enc == "CP866" || enc == "ASCII" {
		return nil, nil
	}

	msg := fmt.Sprintf("Файл имеет кодировку %s, требуется CP866", enc)
	return []Finding{{
		Rule:             RuleShouldBeCP866,
		Severity:         SeverityPostgreReq,
		Message:          msg,
		File:             file.Path,
		Object:           file.Path,
		CurrentProductID: file.DsProductID,
	}}, nil
}

func (r *Runner) checkTooManyJoins(ctx context.Context, file *indexedFile) ([]Finding, error) {
	content, err := r.fileContent(ctx, file.Path)
	if err != nil {
		return nil, err
	}

	text := string(content)
	statements := splitStatementsWithOffsets(text)
	findings := make([]Finding, 0)

	for _, entry := range statements {
		count := countTopLevelJoins(entry.stmt)
		if count <= MaxJoinsAllowed {
			continue
		}
		// Точный номер строки по сохранённому offset
		lineNo := strings.Count(text[:entry.offset], "\n") + 1
		// Object — первая непустая строка оператора
		firstLine := entry.stmt
		if nl := strings.IndexByte(entry.stmt, '\n'); nl >= 0 {
			firstLine = strings.TrimSpace(entry.stmt[:nl])
		}
		firstLine = strings.TrimSpace(firstLine)
		findings = append(findings, Finding{
			Rule:             RuleTooManyJoins,
			Severity:         SeverityPostgreReq,
			Message:          fmt.Sprintf("Количество JOIN в запросе (%d) превышает допустимое (%d)", count, MaxJoinsAllowed),
			File:             file.Path,
			Line:             lineNo,
			Object:           firstLine,
			CurrentProductID: file.DsProductID,
		})
	}

	return findings, nil
}

func (r *Runner) checkMaxProcParam(ctx context.Context, parsed *sqlparser.ParseResult, file *indexedFile) ([]Finding, error) {
	_ = ctx
	findings := make([]Finding, 0)
	for _, proc := range parsed.Procedures {
		if proc == nil || proc.ProcName == "" {
			continue
		}
		if len(proc.Params) <= MaxProcParamsAllowed {
			continue
		}
		findings = append(findings, Finding{
			Rule:             RuleMaxProcParam,
			Severity:         SeverityPostgreReq,
			Message:          fmt.Sprintf("Количество параметров процедуры (%d) превышает допустимое (%d)", len(proc.Params), MaxProcParamsAllowed),
			File:             file.Path,
			Line:             proc.LineStart,
			Object:           proc.ProcName,
			CurrentProductID: file.DsProductID,
		})
	}
	return findings, nil
}

const maxModifyOutProcCTELines = 200

func (r *Runner) checkModifyOutProc(ctx context.Context, parsed *sqlparser.ParseResult, file *indexedFile) ([]Finding, error) {
	if isDataOrPatchPath(file.Path) {
		return nil, nil
	}

	macroResult, err := r.fileProcessedContent(ctx, file.Path)
	if err != nil {
		return nil, err
	}
	text := maskBlockCommentsKeepLines(macroResult.Content)

	// Строим set номеров строк, защищённых телом процедуры (1-based)
	inProc := make(map[int]bool)
	for _, proc := range parsed.Procedures {
		if proc == nil {
			continue
		}
		for ln := proc.LineStart; ln <= proc.LineEnd; ln++ {
			inProc[ln] = true
		}
	}

	lines := strings.Split(text, "\n")
	findings := make([]Finding, 0)
	var cteBuffer strings.Builder
	inCTE := false
	cteStartLine := 0

	for i, line := range lines {
		lineNo := i + 1
		if inProc[lineNo] {
			cteBuffer.Reset()
			inCTE = false
			continue
		}
		trimmed := strings.TrimSpace(line)
		if trimmed == "" {
			continue
		}
		// Однострочный комментарий
		if strings.HasPrefix(trimmed, "--") {
			continue
		}
		// CTE-преамбула в начале оператора: многострочную накапливаем, чтобы
		// разобрать `) update/insert/delete/truncate` на строке закрытия CTE.
		if inCTE {
			cteBuffer.WriteString("\n")
			cteBuffer.WriteString(line)
			pre := parseCTEPreamble(cteBuffer.String())
			if !pre.HasCTE {
				if lineNo-cteStartLine < maxModifyOutProcCTELines {
					continue
				}
				// Защита от незавершённой преамбулы: не копим буфер до EOF,
				// сбрасываем состояние и пробуем разобрать текущую строку.
				cteBuffer.Reset()
				inCTE = false
			} else {
				rest := strings.TrimSpace(pre.Rest)
				cteBuffer.Reset()
				inCTE = false
				if rest == "" {
					continue
				}
				trimmed = rest
			}
		} else if isCTEPreambleStart(trimmed) || startsWithCTEPreambleHeader(trimmed) {
			pre := parseCTEPreamble(trimmed)
			if pre.HasCTE {
				rest := strings.TrimSpace(pre.Rest)
				if rest == "" {
					continue
				}
				trimmed = rest
			} else {
				cteBuffer.Reset()
				cteBuffer.WriteString(line)
				inCTE = true
				cteStartLine = lineNo
				continue
			}
		}

		var tableName string
		var keyword string

		if m := modifyOutProcInsertRe.FindStringSubmatch(trimmed); m != nil {
			tableName = normalizeQualifiedPreserve(m[1])
			keyword = "INSERT"
		} else if m := modifyOutProcUpdateRe.FindStringSubmatch(trimmed); m != nil {
			// UPDATE STATISTICS — пропускаем
			if strings.HasPrefix(strings.ToLower(m[1]), "statistics") {
				continue
			}
			tableName = normalizeQualifiedPreserve(m[1])
			keyword = "UPDATE"
		} else if m := modifyOutProcDeleteRe.FindStringSubmatch(trimmed); m != nil {
			tableName = normalizeQualifiedPreserve(m[1])
			keyword = "DELETE"
		} else if m := modifyOutProcTruncateRe.FindStringSubmatch(trimmed); m != nil {
			tableName = normalizeQualifiedPreserve(m[1])
			keyword = "TRUNCATE"
		} else {
			continue
		}

		// Пропускаем операции над #-таблицами
		if isTempTable(tableName) {
			continue
		}

		findings = append(findings, Finding{
			Rule:             RuleModifyOutProc,
			Severity:         SeverityPostgreReq,
			Message:          fmt.Sprintf("Оператор %s над таблицей %s вне тела процедуры", keyword, tableName),
			File:             file.Path,
			Line:             lineNo,
			Object:           tableName,
			CurrentProductID: file.DsProductID,
		})
	}

	return findings, nil
}

func (r *Runner) checkEmptyReturn(ctx context.Context, file *indexedFile) ([]Finding, error) {
	findings := make([]Finding, 0)
	content, err := r.fileContent(ctx, file.Path)
	if err != nil {
		return nil, err
	}
	lines := strings.Split(string(content), "\n")
	inBlockComment := false

	for lineIdx, rawLine := range lines {
		lineNo := lineIdx + 1
		stripped, stillInBlock := stripLineComments(rawLine, inBlockComment)
		inBlockComment = stillInBlock

		if hasEmptyReturn(stripped) {
			findings = append(findings, Finding{
				Rule:             RuleEmptyReturn,
				Severity:         SeverityPostgreReq,
				Message:          "Использование RETURN без явного указания возвращаемого значения не допускается",
				File:             file.Path,
				Line:             lineNo,
				Object:           strings.TrimSpace(rawLine),
				CurrentProductID: file.DsProductID,
			})
		}
	}
	return findings, nil
}

func (r *Runner) checkRawTransactionControl(ctx context.Context, file *indexedFile) ([]Finding, error) {
	findings := make([]Finding, 0)
	content, err := r.fileContent(ctx, file.Path)
	if err != nil {
		return nil, err
	}
	lines := strings.Split(string(content), "\n")
	inBlockComment := false

	for lineIdx, rawLine := range lines {
		lineNo := lineIdx + 1
		stripped, stillInBlock := stripLineComments(rawLine, inBlockComment)
		inBlockComment = stillInBlock

		if hasRawTransactionControl(stripped) {
			findings = append(findings, Finding{
				Rule:             RuleRawTransactionControl,
				Severity:         SeverityPostgreReq,
				Message:          "Управление транзакциями разрешается только с использованием макросов: BEGIN_TRAN, GOEND, COMMIT_TRAN, __BEGIN_TRAN__, __ERR_TRAN__, __COMMIT_TRAN__, __END_TRAN__",
				File:             file.Path,
				Line:             lineNo,
				Object:           strings.TrimSpace(rawLine),
				CurrentProductID: file.DsProductID,
			})
		}
	}
	return findings, nil
}

func (r *Runner) checkDeferredUpdate(ctx context.Context, file *indexedFile) ([]Finding, error) {
	findings := make([]Finding, 0)
	content, err := r.fileContent(ctx, file.Path)
	if err != nil {
		return nil, err
	}
	text := string(content)

	statements := splitStatementsWithOffsets(text)
	for _, s := range statements {
		lower := strings.ToLower(s.stmt)
		if !strings.HasPrefix(lower, "update") {
			continue
		}

		lineNo := 1
		for i := 0; i < s.offset && i < len(text); i++ {
			if text[i] == '\n' {
				lineNo++
			}
		}

		targetTable := extractUpdateTargetTable(s.stmt)
		if targetTable == "" || strings.HasPrefix(strings.ToLower(targetTable), "#") {
			continue
		}

		setColumns := extractSetColumns(s.stmt)
		if len(setColumns) == 0 {
			continue
		}

		tables := extractTablesFromFromClause(s.stmt)

		var indexName string
		for _, t := range tables {
			if sameTableReference(t.TableName, targetTable) || sameTableReference(t.Alias, targetTable) {
				if t.IndexName != "" {
					indexName = t.IndexName
					break
				}
			}
		}

		if indexName == "" {
			continue
		}

		indexColumns, err := r.lookupIndexFieldsByName(ctx, indexName)
		if err != nil {
			return nil, err
		}
		if len(indexColumns) == 0 {
			continue
		}

		for _, col := range setColumns {
			for _, idxCol := range indexColumns {
				if strings.EqualFold(col, idxCol) {
					findings = append(findings, Finding{
						Rule:             RuleDeferredUpdate,
						Severity:         SeverityDeployStopper,
						Message:          fmt.Sprintf("Колонка %s входит в индекс %s, используемый в хинте этого UPDATE. Изменение значений индексированных полей вызывает эффект deferred update.", col, indexName),
						File:             file.Path,
						Line:             lineNo,
						Object:           targetTable,
						CurrentProductID: file.DsProductID,
					})
				}
			}
		}
	}

	return findings, nil
}

// uniqueIndexHit — сопоставление SET-колонки UPDATE с уникальным индексом таблицы.
type uniqueIndexHit struct {
	Column    string
	IndexName string
}

// matchUniqueIndexColumns возвращает пары (SET-колонка, уникальный индекс),
// поле которого совпадает с колонкой (регистронезависимо). Дедуп по
// (нормализованная колонка, нормализованное имя индекса): дубли кандидатов
// одного индекса из разных файлов/веток не размножают результат.
func matchUniqueIndexColumns(setColumns []string, candidates []tableIndexCandidate) []uniqueIndexHit {
	hits := make([]uniqueIndexHit, 0)
	seen := make(map[string]struct{})
	for _, col := range setColumns {
		normCol := normalizeIdentifier(col)
		if normCol == "" {
			continue
		}
		for _, cand := range candidates {
			if !cand.IsUnique {
				continue
			}
			normIndex := normalizeIdentifier(cand.Name)
			for _, field := range cand.Fields {
				if normCol != normalizeIdentifier(field) {
					continue
				}
				key := normCol + "|" + normIndex
				if _, dup := seen[key]; dup {
					continue
				}
				seen[key] = struct{}{}
				hits = append(hits, uniqueIndexHit{Column: col, IndexName: cand.Name})
			}
		}
	}
	return hits
}

// checkMemoryUniqueIndexUpdate проверяет, что UPDATE таблицы, объявленной
// «таблицей в памяти», не изменяет колонки, входящие в уникальный индекс
// таблицы: у in-memory таблиц уникальные индексы enforcement'ются немедленно
// (внутри оператора), приёмы, рассчитанные на отложенное применение
// индексных изменений, на них не работают.
func (r *Runner) checkMemoryUniqueIndexUpdate(ctx context.Context, file *indexedFile) ([]Finding, error) {
	findings := make([]Finding, 0)
	content, err := r.fileContent(ctx, file.Path)
	if err != nil {
		return nil, err
	}
	text := string(content)

	statements := splitStatementsWithOffsets(text)
	for _, s := range statements {
		lower := strings.ToLower(s.stmt)
		if !strings.HasPrefix(lower, "update") {
			continue
		}

		lineNo := 1
		for i := 0; i < s.offset && i < len(text); i++ {
			if text[i] == '\n' {
				lineNo++
			}
		}

		targetTable := extractUpdateTargetTable(s.stmt)
		if targetTable == "" || strings.HasPrefix(strings.ToLower(targetTable), "#") {
			continue
		}

		// Резолв алиаса цели (UPDATE x SET ... FROM pT x): реальная таблица
		// берётся из FROM по совпадению имени или алиаса ДО проверки in-memory.
		realTable := targetTable
		for _, t := range extractTablesFromFromClause(s.stmt) {
			if sameTableReference(t.TableName, targetTable) || sameTableReference(t.Alias, targetTable) {
				realTable = t.TableName
				break
			}
		}
		if realTable == "" || strings.HasPrefix(strings.ToLower(realTable), "#") {
			continue
		}

		if !r.isMemoryTable(ctx, realTable) {
			continue
		}

		setColumns := extractSetColumns(s.stmt)
		if len(setColumns) == 0 {
			continue
		}

		// Ключ кэша индексов — в той же нормализации, что и проверка in-memory
		// (dbo.[pT] не должен расщеплять цель на «память найдена / индексы нет»)
		normTable := normalizeTableKey(realTable)
		if normTable == "" {
			continue
		}
		candidates, err := r.lookupTableIndexCandidates(ctx, normTable)
		if err != nil {
			return nil, err
		}

		for _, hit := range matchUniqueIndexColumns(setColumns, candidates) {
			findings = append(findings, Finding{
				Rule:             RuleMemoryUniqueIndexUpdate,
				Severity:         SeverityDeployStopper,
				Message:          fmt.Sprintf("Колонка %s входит в уникальный индекс %s таблицы %s, объявленной таблицей в памяти: изменение полей уникального индекса in-memory таблицы в UPDATE не допускается.", hit.Column, hit.IndexName, normTable),
				File:             file.Path,
				Line:             lineNo,
				Object:           normTable,
				CurrentProductID: file.DsProductID,
			})
		}
	}

	return findings, nil
}

func (r *Runner) checkInSubQuery(ctx context.Context, file *indexedFile) ([]Finding, error) {
	findings := make([]Finding, 0)
	content, err := r.fileContent(ctx, file.Path)
	if err != nil {
		return nil, err
	}
	text := string(content)

	statements := splitStatementsWithOffsets(text)
	for _, s := range statements {
		lineNo := 1
		for i := 0; i < s.offset && i < len(text); i++ {
			if text[i] == '\n' {
				lineNo++
			}
		}

		positions := findInSubqueryPositions(s.stmt)
		for range positions {
			findings = append(findings, Finding{
				Rule:             RuleInSubQuery,
				Severity:         SeverityDeployStopper,
				Message:          "Использование IN/NOT IN с подзапросом запрещено. Используйте EXISTS для проверки наличия значения.",
				File:             file.Path,
				Line:             lineNo,
				Object:           "",
				CurrentProductID: file.DsProductID,
			})
		}
	}

	return findings, nil
}

func (r *Runner) checkVarcharSize(ctx context.Context, parsed *sqlparser.ParseResult, file *indexedFile) ([]Finding, error) {
	findings := make([]Finding, 0)

	// Проверяем параметры процедур через parsed
	for _, proc := range parsed.Procedures {
		if proc == nil {
			continue
		}
		for _, param := range proc.Params {
			if isVarCharLikeType(param.Type) && !hasSizeInType(param.Type) {
				findings = append(findings, Finding{
					Rule:             RuleVarcharSize,
					Severity:         SeverityDeployStopper,
					Message:          fmt.Sprintf("Переменная %s объявлена как %s без указания размера.", param.Name, strings.ToUpper(param.Type)),
					File:             file.Path,
					Line:             proc.LineStart,
					Object:           proc.ProcName,
					CurrentProductID: file.DsProductID,
				})
			}
		}
	}

	// Проверяем DECLARE в теле файла
	content, err := r.fileContent(ctx, file.Path)
	if err != nil {
		return nil, err
	}
	lines := strings.Split(string(content), "\n")
	inBlockComment := false

	for i, line := range lines {
		lineNum := i + 1

		if inBlockComment {
			if idx := strings.Index(line, "*/"); idx >= 0 {
				inBlockComment = false
				line = line[idx+2:]
			} else {
				continue
			}
		}

		trimmed := strings.TrimSpace(line)
		if strings.HasPrefix(trimmed, "--") {
			continue
		}

		for {
			if idx := strings.Index(line, "/*"); idx >= 0 {
				endIdx := strings.Index(line[idx:], "*/")
				if endIdx > 0 {
					line = line[:idx] + " " + line[idx+endIdx+2:]
				} else {
					inBlockComment = true
					line = line[:idx]
					break
				}
			} else {
				break
			}
		}

		if inBlockComment {
			continue
		}

		lower := strings.ToLower(line)

		// DECLARE @var type, @var2 type
		if idx := findKeywordPosition(lower, "declare"); idx >= 0 && !isInComment(line, idx) {
			declPart := line[idx+len("declare"):]
			// Обрезаем до ; или до ключевых слов на нулевом уровне
			endIdx := len(declPart)
			lowerDecl := strings.ToLower(declPart)
			for _, kw := range []string{"select", "update", "delete", "insert", "begin", "if", "while", "return", "print", "exec", "execute", ";"} {
				if kwIdx := findKeywordPosition(lowerDecl, kw); kwIdx >= 0 {
					if kwIdx < endIdx {
						endIdx = kwIdx
					}
				}
			}
			declPart = declPart[:endIdx]
			items := splitTopLevelCSV(declPart)
			for _, item := range items {
				if varName, varType, fullType := parseVarDeclaration(item); varName != "" {
					if isVarCharLikeType(varType) && !hasSizeInType(fullType) {
						findings = append(findings, Finding{
							Rule:             RuleVarcharSize,
							Severity:         SeverityDeployStopper,
							Message:          fmt.Sprintf("Переменная %s объявлена как %s без указания размера.", varName, strings.ToUpper(varType)),
							File:             file.Path,
							Line:             lineNum,
							Object:           varName,
							CurrentProductID: file.DsProductID,
						})
					}
				}
			}
		}
	}

	return findings, nil
}

func (r *Runner) checkColumnInsert(ctx context.Context, file *indexedFile) ([]Finding, error) {
	findings := make([]Finding, 0)
	macroResult, err := r.fileProcessedContent(ctx, file.Path)
	if err != nil {
		return nil, err
	}
	text := macroResult.Content

	positions := findInsertWithoutColumns(text)
	for _, pos := range positions {
		lineNo := strings.Count(text[:pos], "\n") + 1
		tableName := extractInsertTableName(text, pos)
		findings = append(findings, Finding{
			Rule:             RuleColumnInsert,
			Severity:         SeverityDeployStopper,
			Message:          "В операторе INSERT отсутствует явное перечисление столбцов. Укажите столбцы: INSERT INTO table (col1, col2) VALUES ...",
			File:             file.Path,
			Line:             lineNo,
			Object:           tableName,
			CurrentProductID: file.DsProductID,
		})
	}

	return findings, nil
}

// reGoBatchSeparator — граница батча T-SQL: строка, состоящая только из "go"
// (допускается форма "go N" — повтор батча N раз). Поддержка "go N" — намеренное
// расширение относительно SQL-парсера (sql_parser.go проверяет строгое
// EqualFold(trimmed, "go") без счётчика).
var reGoBatchSeparator = regexp.MustCompile(`^go(\s+\d+)?$`)

// reProcEndMacroSeparator — вызов макроса-завершителя процедуры
// (ARC_PROC_END / DCL_PROC_END / PROC_END с аргументом в скобках). Макросы
// раскрываются в хвост с "go" (archive.h:162 — ARC_PROC_END → go … go;
// MACROS.H:762 — DCL_PROC_END → … end \ go \ X_ANYMODE(NAME) \ go \ grant … \ go),
// но replaceMacros резолвит только in-file #define и не раскрывает #include,
// поэтому в анализируемом контенте граница батча остаётся литеральным вызовом.
// Открывающая скобка обязательна: отличает вызов макроса PROC_END(имя) от метки
// PROC_END: (встречается в Exponent_ShiftNumber.sql и в раскрытии DCL_PROC_END).
var reProcEndMacroSeparator = regexp.MustCompile(`^(arc_proc_end|dcl_proc_end|proc_end)\s*\(`)

func (r *Runner) checkPostgreLabelGotoLevel(ctx context.Context, file *indexedFile) ([]Finding, error) {
	findings := make([]Finding, 0)
	content, err := r.fileContent(ctx, file.Path)
	if err != nil {
		return nil, err
	}
	lines := strings.Split(string(content), "\n")

	type gotoRef struct {
		name  string
		line  int
		batch int
	}
	type labelRef struct {
		line  int
		batch int
	}

	gotos := make([]gotoRef, 0)
	labels := make(map[string][]labelRef)
	inBlockComment := false
	batch := 0

	for i, line := range lines {
		lineNum := i + 1

		if inBlockComment {
			if idx := strings.Index(line, "*/"); idx >= 0 {
				inBlockComment = false
				line = line[idx+2:]
			} else {
				continue
			}
		}

		if idx := strings.Index(line, "--"); idx >= 0 {
			line = line[:idx]
		}

		for {
			if idx := strings.Index(line, "/*"); idx >= 0 {
				endIdx := strings.Index(line[idx:], "*/")
				if endIdx > 0 {
					line = line[:idx] + " " + line[idx+endIdx+2:]
				} else {
					inBlockComment = true
					line = line[:idx]
					break
				}
			} else {
				break
			}
		}

		if inBlockComment {
			continue
		}

		cleaned := strings.Builder{}
		inString := false
		for j := 0; j < len(line); j++ {
			ch := line[j]
			if ch == '\'' {
				if j+1 < len(line) && line[j+1] == '\'' {
					cleaned.WriteString("  ")
					j++
					continue
				}
				inString = !inString
				cleaned.WriteByte(' ')
				continue
			}
			if inString {
				cleaned.WriteByte(' ')
				continue
			}
			cleaned.WriteByte(ch)
		}
		cleanLine := cleaned.String()
		lower := strings.ToLower(cleanLine)

		// Граница батча: строка "go" (или "go N") либо вызов макроса-завершителя
		// процедуры (ARC_PROC_END/DCL_PROC_END/PROC_END с аргументом) на зачищенной
		// строке. TrimSpace обязателен: файлы FA — CRLF, Split("\n") оставляет
		// хвостовой "\r". В T-SQL метка видима только в своём батче, поэтому метки
		// предыдущих батчей не должны давать findings для goto последующих батчей.
		trimmed := strings.TrimSpace(lower)
		if reGoBatchSeparator.MatchString(trimmed) || reProcEndMacroSeparator.MatchString(trimmed) {
			batch++
			continue
		}

		for j := 0; j < len(lower); j++ {
			if keywordMatchAt(lower, j, "goto") {
				k := j + len("goto")
				for k < len(lower) && (lower[k] == ' ' || lower[k] == '\t') {
					k++
				}
				nameStart := k
				for k < len(lower) && isWordChar(lower[k]) {
					k++
				}
				if nameStart < k {
					labelName := cleanLine[nameStart:k]
					gotos = append(gotos, gotoRef{name: labelName, line: lineNum, batch: batch})
				}
			}
		}

		for j := 0; j < len(lower); j++ {
			if isWordChar(lower[j]) {
				nameStart := j
				for j < len(lower) && isWordChar(lower[j]) {
					j++
				}
				if j < len(lower) && lower[j] == ':' {
					labelName := cleanLine[nameStart:j]
					labels[labelName] = append(labels[labelName], labelRef{line: lineNum, batch: batch})
				}
			}
		}
	}

	for _, g := range gotos {
		positions, ok := labels[g.name]
		if !ok {
			continue
		}
		for _, lr := range positions {
			if lr.batch != g.batch {
				continue // метка из другого батча невидима для goto
			}
			if lr.line <= g.line {
				findings = append(findings, Finding{
					Rule:             RulePostgreLabelGotoLevel,
					Severity:         SeverityPostgreReq,
					Message:          fmt.Sprintf("Метка '%s' для GOTO расположена выше оператора перехода.", g.name),
					File:             file.Path,
					Line:             g.line,
					Object:           fmt.Sprintf("goto %s", g.name),
					CurrentProductID: file.DsProductID,
				})
				break
			}
		}
	}

	return findings, nil
}

func (r *Runner) checkDateIntoString(ctx context.Context, parsed *sqlparser.ParseResult, file *indexedFile) ([]Finding, error) {
	findings := make([]Finding, 0)
	content, err := r.fileContent(ctx, file.Path)
	if err != nil {
		return nil, err
	}
	text := string(content)
	variableTypes := collectVariableTypes(parsed, text)

	// 1+4+5. Единый проход по фрагментам: SELECT @var=, UPDATE SET, INSERT SELECT
	assignRe := reSelectAssign
	for _, fragment := range parsed.Fragments {
		if fragment == nil {
			continue
		}

		// 1. SELECT @var = expr
		var assignments []selectAssignment
		if selStmt, ok := parseSelectAssignStatement(fragment.QueryText); ok {
			assignments = selStmt.Assignments
		} else {
			ftext := strings.TrimSpace(fragment.QueryText)
			flower := strings.ToLower(ftext)
			if strings.HasPrefix(flower, "select") {
				selectPart := strings.TrimSpace(ftext[len("select"):])
				for _, part := range splitTopLevelCSV(selectPart) {
					m := assignRe.FindStringSubmatch(strings.TrimSpace(part))
					if len(m) == 3 {
						assignments = append(assignments, selectAssignment{
							TargetVariable: strings.TrimSpace(m[1]),
							Expression:     strings.TrimSpace(m[2]),
						})
					}
				}
			}
		}
		for _, a := range assignments {
			targetVar := normalizeVariableName(a.TargetVariable)
			targetType, exists := variableTypes[targetVar]
			if !exists || typeGroup(targetType) != "string" {
				continue
			}
			if hasExplicitConversion(a.Expression, targetType) {
				continue
			}
			if isDateExpression(a.Expression, variableTypes) {
				findings = append(findings, Finding{
					Rule:             RuleDateIntoString,
					Severity:         SeverityPostgreReq,
					Message:          fmt.Sprintf("Вставка значения типа datetime в строковую переменную: %s -> %s", a.Expression, targetType),
					File:             file.Path,
					Line:             fragment.LineNumber,
					Object:           a.TargetVariable,
					CurrentProductID: file.DsProductID,
				})
			}
		}

		// 4. UPDATE ... SET col = expr
		if updStmt, ok := parseUpdateSetStatement(fragment.QueryText); ok {
			for _, a := range updStmt.Assignments {
				col := normalizeAssignmentTargetColumn(a.Target, updStmt)
				if col == "" || a.Expression == "" {
					continue
				}
				targetType, err := r.cachedFindColumnDefinitionType(ctx, updStmt.TargetTable, col)
				if err != nil {
					if err == sql.ErrNoRows {
						continue
					}
					return nil, err
				}
				if typeGroup(targetType) != "string" {
					continue
				}
				if hasExplicitConversion(a.Expression, targetType) {
					continue
				}
				if isDateExpression(a.Expression, variableTypes) {
					findings = append(findings, Finding{
						Rule:             RuleDateIntoString,
						Severity:         SeverityPostgreReq,
						Message:          fmt.Sprintf("Вставка значения типа datetime в строковый столбец: %s -> %s.%s", a.Expression, updStmt.TargetTable, col),
						File:             file.Path,
						Line:             fragment.LineNumber,
						Object:           fmt.Sprintf("%s.%s", updStmt.TargetTable, col),
						CurrentProductID: file.DsProductID,
					})
				}
			}
		}

		// 5. INSERT ... SELECT
		if insStmt, ok := parseInsertSelectStatement(fragment.QueryText); ok {
			count := len(insStmt.TargetColumns)
			if len(insStmt.SelectExpressions) < count {
				count = len(insStmt.SelectExpressions)
			}
			for i := 0; i < count; i++ {
				col := normalizeIdentifier(insStmt.TargetColumns[i])
				expr := strings.TrimSpace(insStmt.SelectExpressions[i])
				if col == "" || expr == "" {
					continue
				}
				targetType, err := r.cachedFindColumnDefinitionType(ctx, insStmt.TargetTable, col)
				if err != nil {
					if err == sql.ErrNoRows {
						continue
					}
					return nil, err
				}
				if typeGroup(targetType) != "string" {
					continue
				}
				if hasExplicitConversion(expr, targetType) {
					continue
				}
				if isDateExpression(expr, variableTypes) {
					findings = append(findings, Finding{
						Rule:             RuleDateIntoString,
						Severity:         SeverityPostgreReq,
						Message:          fmt.Sprintf("Вставка значения типа datetime в строковый столбец: %s -> %s.%s", expr, insStmt.TargetTable, col),
						File:             file.Path,
						Line:             fragment.LineNumber,
						Object:           fmt.Sprintf("%s.%s", insStmt.TargetTable, col),
						CurrentProductID: file.DsProductID,
					})
				}
			}
		}
	}

	// 2. SET @var = expr
	setRe := reSetAssign
	lines := strings.Split(text, "\n")
	for i, line := range lines {
		if !strings.Contains(line, "@") {
			continue
		}
		m := setRe.FindStringSubmatch(line)
		if len(m) != 3 {
			continue
		}
		targetVar := normalizeVariableName(m[1])
		targetType, exists := variableTypes[targetVar]
		if !exists || typeGroup(targetType) != "string" {
			continue
		}
		expr := strings.TrimSpace(m[2])
		if hasExplicitConversion(expr, targetType) {
			continue
		}
		if isDateExpression(expr, variableTypes) {
			findings = append(findings, Finding{
				Rule:             RuleDateIntoString,
				Severity:         SeverityPostgreReq,
				Message:          fmt.Sprintf("Вставка значения типа datetime в строковую переменную: %s -> %s", expr, targetType),
				File:             file.Path,
				Line:             i + 1,
				Object:           "@" + targetVar,
				CurrentProductID: file.DsProductID,
			})
		}
	}

	// 3. DECLARE @var TYPE = expr
	declRe := reDeclareAssign
	for i, line := range lines {
		if !strings.Contains(line, "@") {
			continue
		}
		m := declRe.FindStringSubmatch(line)
		if len(m) != 4 {
			continue
		}
		targetVar := normalizeVariableName(m[1])
		targetType := strings.TrimSpace(m[2])
		if typeGroup(targetType) != "string" {
			continue
		}
		expr := strings.TrimSpace(m[3])
		if hasExplicitConversion(expr, targetType) {
			continue
		}
		if isDateExpression(expr, variableTypes) {
			findings = append(findings, Finding{
				Rule:             RuleDateIntoString,
				Severity:         SeverityPostgreReq,
				Message:          fmt.Sprintf("Вставка значения типа datetime в строковую переменную: %s -> %s", expr, targetType),
				File:             file.Path,
				Line:             i + 1,
				Object:           "@" + targetVar,
				CurrentProductID: file.DsProductID,
			})
		}
	}

	// 6. INSERT ... VALUES
	for i, line := range lines {
		if !strings.Contains(strings.ToLower(line), "insert") {
			continue
		}
		table, cols, exprs, ok := parseInsertValuesStatement(line)
		if !ok {
			continue
		}
		count := len(cols)
		if len(exprs) < count {
			count = len(exprs)
		}
		for j := 0; j < count; j++ {
			col := normalizeQualifiedPreserve(cols[j])
			expr := strings.TrimSpace(exprs[j])
			if col == "" || expr == "" {
				continue
			}
			targetType, err := r.cachedFindColumnDefinitionType(ctx, table, col)
			if err != nil {
				if err == sql.ErrNoRows {
					continue
				}
				return nil, err
			}
			if typeGroup(targetType) != "string" {
				continue
			}
			if hasExplicitConversion(expr, targetType) {
				continue
			}
			if isDateExpression(expr, variableTypes) {
				findings = append(findings, Finding{
					Rule:             RuleDateIntoString,
					Severity:         SeverityPostgreReq,
					Message:          fmt.Sprintf("Вставка значения типа datetime в строковый столбец: %s -> %s.%s", expr, table, col),
					File:             file.Path,
					Line:             i + 1,
					Object:           fmt.Sprintf("%s.%s", table, col),
					CurrentProductID: file.DsProductID,
				})
			}
		}
	}

	return findings, nil
}

// inFetchSkipSpan сообщает, что строка попадает в спан одного из FETCH'ей,
// исключённых из скана: строки-продолжения многострочного FETCH не являются
// использованием переменных.
func inFetchSkipSpan(lineNumber int, spans [][2]int) bool {
	for _, span := range spans {
		if lineNumber >= span[0] && lineNumber <= span[1] {
			return true
		}
	}
	return false
}

// Регэкспы kill-детектора правила varUseAfterCursor: присваивание
// отслеживаемой переменной в окне ниже DEALLOCATE прекращает её отслеживание.
// Матчатся по стрипнутой строке в нижнем регистре текста с маскированными
// строковыми литералами (length-preserving).
var (
	// Строка-объявление (declare @var / declare cursor).
	reVuacDeclareStart = regexp.MustCompile(`^declare\b`)
	// SET-оператор (любой отступ).
	reVuacSetStart = regexp.MustCompile(`^set\b`)
	// Заголовок SELECT-присваивания: @var в позиции первого элемента списка
	// (сразу после select [top N]).
	reVuacSelectHeader = regexp.MustCompile(`^select(\s+top\s+[^\s,=]+)?\s*(@[A-Za-z_][A-Za-z0-9_]*)\s*(\+=|-=|\*=|/=|%=|&=|\|=|\^=|=)`)
	// Строка-продолжение открытого списка SELECT-присваиваний: @var в начале
	// строки (запятая необязательна — она может закрывать предыдущую строку).
	reVuacSelectCont = regexp.MustCompile(`^,?\s*(@[A-Za-z_][A-Za-z0-9_]*)\s*(\+=|-=|\*=|/=|%=|&=|\|=|\^=|=)`)
	// @var в позиции левой части присваивания (якорь к началу фрагмента).
	reVuacAssignCandidate = regexp.MustCompile(`^(@[A-Za-z_][A-Za-z0-9_]*)\s*(\+=|-=|\*=|/=|%=|&=|\|=|\^=|=)`)
	// Секции, завершающие список SELECT-присваиваний.
	reVuacNewSection = regexp.MustCompile(`^(from|where|group|order|having|union|option|compute|for)\b`)
	// Новый SQL-оператор: закрывает список присваиваний и сам список не
	// открывает (кроме select — обрабатывается заголовком выше).
	reVuacNewOperator = regexp.MustCompile(`^(exec|execute|select|set|declare|if|else|while|insert|update|delete|print|fetch|__fetch_next__|open|close|deallocate|__deallocate_cursor__|__declare_cursor__|return|begin|end|goto|break|continue|create|drop|alter|grant|revoke|truncate|merge|waitfor|raiserror|use|go)\b`)
	// Standalone-вызов макроса/профайлера: закрывает список присваиваний.
	reVuacStandaloneCall = regexp.MustCompile(`^(m_[a-z0-9_]+|profile_time_[a-z0-9_]+|__[a-z0-9_]+)\s*\(`)
)

// vuacSameLineAssignments возвращает имена переменных (нижний регистр, с @),
// стоящих в левой части присваиваний на той же строке после запятых верхнего
// уровня: select @a = 1, @b = 2. Запятые внутри скобок (аргументы функций,
// подзапросы) позиций присваивания не создают — сравнения вида
// iif(@c = 1, 2, 3) kill не дают. Скан идёт от индекса from (конец
// предыдущего матча) до конца строки.
func vuacSameLineAssignments(line string, from int) []string {
	names := make([]string, 0)
	depth := 0
	i := from
	for i < len(line) {
		switch line[i] {
		case '(':
			depth++
		case ')':
			if depth > 0 {
				depth--
			}
		case ',':
			if depth != 0 {
				break
			}
			rest := strings.TrimLeft(line[i+1:], " \t")
			if m := reVuacAssignCandidate.FindStringSubmatchIndex(rest); m != nil {
				names = append(names, rest[m[2]:m[3]])
				// Продолжаем скан за концом матча: позиция в line равна
				// i+1 + (число пропущенных пробелов) + m[1].
				i = i + 1 + (len(line) - i - 1 - len(rest)) + m[1]
				continue
			}
		}
		i++
	}
	return names
}

// checkVarUseAfterCursor ищет использование переменных курсора после его
// деалокации. Окно анализа после DEALLOCATE ограничивается сверху следующей
// декларацией того же имени (переобъявление открывает новую жизнь курсора);
// переменные берутся из FETCH'ей текущей жизни — между предыдущей декларацией
// и DEALLOCATE. Все структуры парсятся на одном expanded-тексте.
//
// Переопределение переменной в окне ниже DEALLOCATE прекращает её
// отслеживание (kill-семантика): присваивание set/select (включая
// многострочные списки и составные операторы), объявление declare и FETCH
// другого курсора удаляют переменную из активного множества; строки ниже
// переопределения finding для неё не формируют. Kill-детектор работает по
// тексту с маскированными строковыми литералами (содержимое '...' не даёт
// kill); скан использований остаётся на comment-masked тексте и подстрочным.
func (r *Runner) checkVarUseAfterCursor(ctx context.Context, file *indexedFile) ([]Finding, error) {
	findings := make([]Finding, 0)
	seen := make(map[string]struct{})
	macroResult, err := r.fileProcessedContent(ctx, file.Path)
	if err != nil {
		return nil, err
	}
	// Маскировка комментариев: парсеры курсора (parseAllFetchIntoStatements,
	// parseDeallocateStatements, parseCursorDeclarations) матчат сырые строки
	// без состояния блока, поэтому закомментированные fetch/deallocate/declare
	// cursor считались операторами. Длина и строки сохраняются, Line-координаты
	// валидны. Расширение skip-спана fetchVariablesLineEnd по упоминанию
	// переменной в комментарии после маскировки неактуально, но
	// непротиворечиво: парсер и скан использования работают по одному
	// маскированному тексту.
	text := maskSQLComments(macroResult.Content)
	lines := strings.Split(text, "\n")
	// Дополнительная маскировка строковых литералов для kill-детектора:
	// length-preserving ('\n' сохраняются), координаты строк совпадают.
	// Тексты профайлера вида ', @var = %1!' внутри литералов переопределением
	// не являются; скан использований ниже идёт по lines (литералы видны).
	litLines := strings.Split(sanitizeSQLForMacroScan(text), "\n")

	fetches := parseAllFetchIntoStatements(text)
	if len(fetches) == 0 {
		return findings, nil
	}

	deallocs := parseDeallocateStatements(text)
	decls := parseCursorDeclarations(text)

	for _, da := range deallocs {
		cursorName := normalizeIdentifier(da.CursorName)

		// Границы жизни: предыдущая декларация того же имени (или начало
		// файла) и следующая декларация ниже DEALLOCATE (или конец файла).
		nextDeclLine := len(lines) + 1
		prevDeclLine := 0
		for _, decl := range decls {
			if normalizeIdentifier(decl.CursorName) != cursorName {
				continue
			}
			if decl.Line > da.Line {
				if decl.Line < nextDeclLine {
					nextDeclLine = decl.Line
				}
			} else {
				prevDeclLine = decl.Line
			}
		}

		// Переменные текущей жизни: FETCH'и между предыдущей декларацией и
		// DEALLOCATE. FETCH'и ниже DEALLOCATE дают skip-спаны: их строки
		// (включая продолжения многострочного INTO) использованием не считаются.
		vars := make([]string, 0)
		skipSpans := make([][2]int, 0)
		for _, fetch := range fetches {
			if normalizeIdentifier(fetch.CursorName) != cursorName {
				continue
			}
			if fetch.LineStart > da.Line {
				skipSpans = append(skipSpans, [2]int{fetch.LineStart, fetch.LineEnd})
				continue
			}
			if fetch.LineStart > prevDeclLine {
				vars = append(vars, fetch.Variables...)
			}
		}
		if len(vars) == 0 {
			continue
		}

		// Активное множество переменных на окно DEALLOCATE: сет нижних имён
		// (дубликаты из нескольких FETCH'ей жизни схлопываются) с сохранением
		// исходного написания для findings; orderedVars фиксирует порядок.
		orderedVars := make([]string, 0, len(vars))
		active := make(map[string]string, len(vars))
		for _, v := range vars {
			key := strings.ToLower(v)
			if _, ok := active[key]; ok {
				continue
			}
			active[key] = v
			orderedVars = append(orderedVars, key)
		}

		// Kill по FETCH других курсоров окна: FETCH с другим именем курсора
		// переприсваивает свои переменные — kill привязан к строке FETCH
		// (LineStart), продолжения многострочного INTO накрываются удалением
		// переменных из активного множества.
		fetchKills := make(map[int]map[string]struct{})
		for _, fetch := range fetches {
			if normalizeIdentifier(fetch.CursorName) == cursorName {
				continue
			}
			if fetch.LineStart <= da.Line || fetch.LineStart >= nextDeclLine {
				continue
			}
			for _, v := range fetch.Variables {
				key := strings.ToLower(v)
				if _, ok := active[key]; !ok {
					continue
				}
				if fetchKills[fetch.LineStart] == nil {
					fetchKills[fetch.LineStart] = make(map[string]struct{})
				}
				fetchKills[fetch.LineStart][key] = struct{}{}
			}
		}

		// Сканируем строки окна после DEALLOCATE (i 0-based, поэтому окно
		// 1-based — da.Line+1 .. nextDeclLine-1) последовательно: сначала
		// детекторы переопределения (kill), затем поиск использований
		// оставшихся переменных. Машина состояний SELECT-списка обязана
		// видеть каждую строку окна (включая строки FETCH), поэтому проверка
		// skip-спанов стоит после kill-детекторов.
		selectListOpen := false
		for i := da.Line; i < len(lines) && i+1 < nextDeclLine; i++ {
			line := lines[i]
			lower := strings.ToLower(line)

			killLine := strings.ToLower(litLines[i])
			killTrimmed := strings.TrimSpace(killLine)

			// Kill по FETCH другого курсора.
			if fk, ok := fetchKills[i+1]; ok {
				for name := range fk {
					delete(active, name)
				}
			}

			if killTrimmed != "" {
				// declare @var ниже DEALLOCATE — повторное объявление
				// перезапускает жизнь переменной.
				if reVuacDeclareStart.MatchString(killTrimmed) {
					for name := range active {
						if containsWord(killLine, name) {
							delete(active, name)
						}
					}
				}

				// SET-оператор с любым отступом: @var перед = или составным
				// оператором присваивания. Убивается только левая часть.
				if reVuacSetStart.MatchString(killTrimmed) {
					rest := strings.TrimLeft(killTrimmed[len("set"):], " \t")
					if m := reVuacAssignCandidate.FindStringSubmatchIndex(rest); m != nil {
						delete(active, rest[m[2]:m[3]])
					}
				}

				// SELECT-присваивание в контексте оператора: заголовок
				// select [top N] @var = открывает список; строки-продолжения
				// ^,?\s*@var = действуют, пока список не закрыт новой секцией
				// (from/where/...), новым оператором или standalone-макросом.
				// Именованные параметры EXEC (@p = @v output) контекстом
				// SELECT не накрываются: exec закрывает список, а строки
				// параметров ниже exec-а списком не являются.
				if m := reVuacSelectHeader.FindStringSubmatchIndex(killTrimmed); m != nil {
					delete(active, killTrimmed[m[4]:m[5]])
					for _, name := range vuacSameLineAssignments(killTrimmed, m[1]) {
						delete(active, name)
					}
					selectListOpen = true
				} else if selectListOpen {
					if reVuacNewSection.MatchString(killTrimmed) || reVuacNewOperator.MatchString(killTrimmed) || reVuacStandaloneCall.MatchString(killTrimmed) {
						selectListOpen = false
					} else if cm := reVuacSelectCont.FindStringSubmatchIndex(killTrimmed); cm != nil {
						delete(active, killTrimmed[cm[2]:cm[3]])
						for _, name := range vuacSameLineAssignments(killTrimmed, cm[1]) {
							delete(active, name)
						}
					}
				}
			}

			if len(active) == 0 {
				break
			}

			if inFetchSkipSpan(i+1, skipSpans) {
				continue
			}

			// Пропускаем строки с declare/fetch/open/close/deallocate/для этого курсора
			if strings.Contains(lower, "declare") && strings.Contains(lower, cursorName) {
				continue
			}
			if strings.Contains(lower, "open") && strings.Contains(lower, cursorName) {
				continue
			}
			if strings.Contains(lower, "close") && strings.Contains(lower, cursorName) {
				continue
			}
			if strings.Contains(lower, "fetch") && strings.Contains(lower, cursorName) {
				continue
			}
			if strings.Contains(lower, "__fetch_next__") && strings.Contains(lower, cursorName) {
				continue
			}
			if strings.Contains(lower, "deallocate") && strings.Contains(lower, cursorName) {
				continue
			}
			if strings.Contains(lower, "__deallocate_cursor__") && strings.Contains(lower, cursorName) {
				continue
			}

			// Ищем использование оставшихся активных переменных курсора
			for _, name := range orderedVars {
				orig, ok := active[name]
				if !ok {
					continue
				}
				if !strings.Contains(lower, name) {
					continue
				}
				// Проверяем что это не declare с инициализацией той же переменной
				if strings.Contains(lower, "declare") && strings.Contains(lower, name) {
					continue
				}

				key := fmt.Sprintf("%d|%s|%s", i+1, normalizeVariableName(orig), cursorName)
				if _, exists := seen[key]; exists {
					continue
				}
				seen[key] = struct{}{}

				findings = append(findings, Finding{
					Rule:             RuleVarUseAfterCursor,
					Severity:         SeverityPostgreReq,
					Message:          fmt.Sprintf("Использование переменной %s из курсора %s после его деалокации", orig, da.CursorName),
					File:             file.Path,
					Line:             i + 1,
					Object:           orig,
					CurrentProductID: file.DsProductID,
				})
			}
		}
	}

	return findings, nil
}

func (r *Runner) checkEmptyStringDate(ctx context.Context, parsed *sqlparser.ParseResult, file *indexedFile) ([]Finding, error) {
	findings := make([]Finding, 0)
	content, err := r.fileContent(ctx, file.Path)
	if err != nil {
		return nil, err
	}
	text := string(content)
	variableTypes := collectVariableTypes(parsed, text)
	lines := strings.Split(text, "\n")

	// 1. Параметры процедур с DefaultValue = пустая строка
	for _, proc := range parsed.Procedures {
		if proc == nil {
			continue
		}
		for _, p := range proc.Params {
			if typeGroup(p.Type) != "datetime" {
				continue
			}
			if isEmptyStringLiteral(p.DefaultValue) {
				findings = append(findings, Finding{
					Rule:             RuleEmptyStringDate,
					Severity:         SeverityPostgreReq,
					Message:          fmt.Sprintf("Параметр %s типа %s имеет пустую строку по умолчанию", p.Name, p.Type),
					File:             file.Path,
					Line:             proc.LineStart,
					Object:           p.Name,
					CurrentProductID: file.DsProductID,
				})
			}
		}
	}

	// 2+5+6. Единый проход по фрагментам: SELECT @var=, UPDATE SET, INSERT SELECT
	assignRe := reSelectAssign
	for _, fragment := range parsed.Fragments {
		if fragment == nil {
			continue
		}

		// 2. SELECT @var = ''
		var assignments []selectAssignment
		if selStmt, ok := parseSelectAssignStatement(fragment.QueryText); ok {
			assignments = selStmt.Assignments
		} else {
			ftext := strings.TrimSpace(fragment.QueryText)
			flower := strings.ToLower(ftext)
			if strings.HasPrefix(flower, "select") {
				selectPart := strings.TrimSpace(ftext[len("select"):])
				for _, part := range splitTopLevelCSV(selectPart) {
					m := assignRe.FindStringSubmatch(strings.TrimSpace(part))
					if len(m) == 3 {
						assignments = append(assignments, selectAssignment{
							TargetVariable: strings.TrimSpace(m[1]),
							Expression:     strings.TrimSpace(m[2]),
						})
					}
				}
			}
		}
		for _, a := range assignments {
			targetVar := normalizeVariableName(a.TargetVariable)
			targetType, exists := variableTypes[targetVar]
			if !exists || typeGroup(targetType) != "datetime" {
				continue
			}
			if isEmptyStringLiteral(a.Expression) {
				findings = append(findings, Finding{
					Rule:             RuleEmptyStringDate,
					Severity:         SeverityPostgreReq,
					Message:          fmt.Sprintf("Присваивание пустой строки переменной %s типа %s", a.TargetVariable, targetType),
					File:             file.Path,
					Line:             fragment.LineNumber,
					Object:           a.TargetVariable,
					CurrentProductID: file.DsProductID,
				})
			}
		}

		// 5. UPDATE ... SET dateCol = ''
		if updStmt, ok := parseUpdateSetStatement(fragment.QueryText); ok {
			for _, a := range updStmt.Assignments {
				col := normalizeAssignmentTargetColumn(a.Target, updStmt)
				if col == "" || a.Expression == "" {
					continue
				}
				targetType, err := r.cachedFindColumnDefinitionType(ctx, updStmt.TargetTable, col)
				if err != nil {
					if err == sql.ErrNoRows {
						continue
					}
					return nil, err
				}
				if typeGroup(targetType) != "datetime" {
					continue
				}
				if isEmptyStringLiteral(a.Expression) {
					findings = append(findings, Finding{
						Rule:             RuleEmptyStringDate,
						Severity:         SeverityPostgreReq,
						Message:          fmt.Sprintf("Присваивание пустой строки столбцу %s.%s типа %s", updStmt.TargetTable, col, targetType),
						File:             file.Path,
						Line:             fragment.LineNumber,
						Object:           fmt.Sprintf("%s.%s", updStmt.TargetTable, col),
						CurrentProductID: file.DsProductID,
					})
				}
			}
		}

		// 6. INSERT ... SELECT
		if insStmt, ok := parseInsertSelectStatement(fragment.QueryText); ok {
			count := len(insStmt.TargetColumns)
			if len(insStmt.SelectExpressions) < count {
				count = len(insStmt.SelectExpressions)
			}
			for i := 0; i < count; i++ {
				col := normalizeIdentifier(insStmt.TargetColumns[i])
				expr := strings.TrimSpace(insStmt.SelectExpressions[i])
				if col == "" || expr == "" {
					continue
				}
				targetType, err := r.cachedFindColumnDefinitionType(ctx, insStmt.TargetTable, col)
				if err != nil {
					if err == sql.ErrNoRows {
						continue
					}
					return nil, err
				}
				if typeGroup(targetType) != "datetime" {
					continue
				}
				if isEmptyStringLiteral(expr) {
					findings = append(findings, Finding{
						Rule:             RuleEmptyStringDate,
						Severity:         SeverityPostgreReq,
						Message:          fmt.Sprintf("Присваивание пустой строки столбцу %s.%s типа %s", insStmt.TargetTable, col, targetType),
						File:             file.Path,
						Line:             fragment.LineNumber,
						Object:           fmt.Sprintf("%s.%s", insStmt.TargetTable, col),
						CurrentProductID: file.DsProductID,
					})
				}
			}
		}
	}

	// 3. SET @var = ''
	setRe := reSetAssign
	for i, line := range lines {
		if !strings.Contains(line, "@") {
			continue
		}
		m := setRe.FindStringSubmatch(line)
		if len(m) != 3 {
			continue
		}
		targetVar := normalizeVariableName(m[1])
		targetType, exists := variableTypes[targetVar]
		if !exists || typeGroup(targetType) != "datetime" {
			continue
		}
		expr := strings.TrimSpace(m[2])
		if isEmptyStringLiteral(expr) {
			findings = append(findings, Finding{
				Rule:             RuleEmptyStringDate,
				Severity:         SeverityPostgreReq,
				Message:          fmt.Sprintf("Присваивание пустой строки переменной @%s типа %s", targetVar, targetType),
				File:             file.Path,
				Line:             i + 1,
				Object:           "@" + targetVar,
				CurrentProductID: file.DsProductID,
			})
		}
	}

	// 4. DECLARE @var datetime = ''
	declRe := reDeclareAssign
	for i, line := range lines {
		if !strings.Contains(line, "@") {
			continue
		}
		m := declRe.FindStringSubmatch(line)
		if len(m) != 4 {
			continue
		}
		targetVar := normalizeVariableName(m[1])
		targetType := strings.TrimSpace(m[2])
		if typeGroup(targetType) != "datetime" {
			continue
		}
		expr := strings.TrimSpace(m[3])
		if isEmptyStringLiteral(expr) {
			findings = append(findings, Finding{
				Rule:             RuleEmptyStringDate,
				Severity:         SeverityPostgreReq,
				Message:          fmt.Sprintf("Присваивание пустой строки переменной @%s типа %s", targetVar, targetType),
				File:             file.Path,
				Line:             i + 1,
				Object:           "@" + targetVar,
				CurrentProductID: file.DsProductID,
			})
		}
	}

	// 7. INSERT ... VALUES
	for i, line := range lines {
		if !strings.Contains(strings.ToLower(line), "insert") {
			continue
		}
		table, cols, exprs, ok := parseInsertValuesStatement(line)
		if !ok {
			continue
		}
		count := len(cols)
		if len(exprs) < count {
			count = len(exprs)
		}
		for j := 0; j < count; j++ {
			col := normalizeQualifiedPreserve(cols[j])
			expr := strings.TrimSpace(exprs[j])
			if col == "" || expr == "" {
				continue
			}
			targetType, err := r.cachedFindColumnDefinitionType(ctx, table, col)
			if err != nil {
				if err == sql.ErrNoRows {
					continue
				}
				return nil, err
			}
			if typeGroup(targetType) != "datetime" {
				continue
			}
			if isEmptyStringLiteral(expr) {
				findings = append(findings, Finding{
					Rule:             RuleEmptyStringDate,
					Severity:         SeverityPostgreReq,
					Message:          fmt.Sprintf("Присваивание пустой строки столбцу %s.%s типа %s", table, col, targetType),
					File:             file.Path,
					Line:             i + 1,
					Object:           fmt.Sprintf("%s.%s", table, col),
					CurrentProductID: file.DsProductID,
				})
			}
		}
	}

	// 8. convert(datetime, '') / cast('' as datetime)
	for i, line := range lines {
		for _, m := range reConvertTypedCall.FindAllStringSubmatch(line, -1) {
			if len(m) >= 3 {
				convType := strings.TrimSpace(m[1])
				expr := strings.TrimSpace(m[2])
				if typeGroup(convType) == "datetime" && isEmptyStringLiteral(expr) {
					findings = append(findings, Finding{
						Rule:             RuleEmptyStringDate,
						Severity:         SeverityPostgreReq,
						Message:          fmt.Sprintf("Передача пустой строки в convert(%s, ...)", convType),
						File:             file.Path,
						Line:             i + 1,
						Object:           fmt.Sprintf("convert(%s, %s)", convType, expr),
						CurrentProductID: file.DsProductID,
					})
				}
			}
		}
		for _, m := range reCastTypedCall.FindAllStringSubmatch(line, -1) {
			if len(m) >= 3 {
				expr := strings.TrimSpace(m[1])
				castType := strings.TrimSpace(m[2])
				if typeGroup(castType) == "datetime" && isEmptyStringLiteral(expr) {
					findings = append(findings, Finding{
						Rule:             RuleEmptyStringDate,
						Severity:         SeverityPostgreReq,
						Message:          fmt.Sprintf("Передача пустой строки в cast(... as %s)", castType),
						File:             file.Path,
						Line:             i + 1,
						Object:           fmt.Sprintf("cast(%s as %s)", expr, castType),
						CurrentProductID: file.DsProductID,
					})
				}
			}
		}
	}

	return findings, nil
}

func (r *Runner) checkExcessProcParams(ctx context.Context, parsed *sqlparser.ParseResult, file *indexedFile) ([]Finding, error) {
	calls := dedupeProcedureCalls(parsed.Calls)
	findings := make([]Finding, 0)

	for _, call := range calls {
		params := r.cachedLookupProcedureParams(ctx, call.Name)
		if len(params) == 0 {
			continue // Процедура отсутствует в БД — это ловит execNotExistsProc
		}

		if call.Line < 1 || call.Line > len(r.exec.lines) {
			continue
		}
		callText := collectExecCallLines(r.exec.lines, call.Line)

		args := parseExecArguments(callText, call.Name)
		if hasFinding, detail := validateExecArguments(args, params); hasFinding {
			findings = append(findings, Finding{
				Rule:             RuleExcessProcParams,
				Severity:         SeverityPostgreReq,
				Message:          "Передача лишних параметров или дублирование параметров в вызове процедуры" + detail,
				File:             file.Path,
				Line:             call.Line,
				Object:           call.Name,
				CurrentProductID: file.DsProductID,
			})
		}
	}
	return findings, nil
}

func (r *Runner) checkDuplicateOutputVariable(ctx context.Context, parsed *sqlparser.ParseResult, file *indexedFile) ([]Finding, error) {
	calls := dedupeProcedureCalls(parsed.Calls)
	findings := make([]Finding, 0)

	for _, call := range calls {
		if call.Line < 1 || call.Line > len(r.exec.lines) {
			continue
		}
		callText := collectExecCallLines(r.exec.lines, call.Line)

		args := parseExecArguments(callText, call.Name)

		params := r.cachedLookupProcedureParams(ctx, call.Name)

		paramMap := make(map[string]model.SQLParam)
		for _, p := range params {
			paramMap[normalizeIdentifier(p.Name)] = p
		}

		seenOutVars := make(map[string][]string) // varName -> list of parameter names
		for i, arg := range args {
			isOut := arg.IsOutput

			if !isOut && len(params) > 0 {
				if arg.IsNamed {
					if p, exists := paramMap[arg.Name]; exists {
						dir := strings.ToLower(p.Direction)
						if dir == "out" || dir == "inout" {
							isOut = true
						}
					}
				} else {
					if i < len(params) {
						p := params[i]
						dir := strings.ToLower(p.Direction)
						if dir == "out" || dir == "inout" {
							isOut = true
						}
					}
				}
			}

			if isOut && arg.VarName != "" {
				paramLabel := fmt.Sprintf("#%d", i+1)
				if arg.IsNamed {
					paramLabel = "@" + arg.Name
				}
				seenOutVars[arg.VarName] = append(seenOutVars[arg.VarName], paramLabel)
			}
		}

		for varName, params := range seenOutVars {
			if len(params) > 1 {
				findings = append(findings, Finding{
					Rule:             RuleDuplicateOutputVariable,
					Severity:         SeverityPostgreReq,
					Message:          fmt.Sprintf("В вызове процедуры в качестве OUT параметров используется одна и та же переменная %s для параметров: %s", varName, strings.Join(params, ", ")),
					File:             file.Path,
					Line:             call.Line,
					Object:           call.Name,
					CurrentProductID: file.DsProductID,
				})
			}
		}
	}
	return findings, nil
}

// checkUseOnlyDeclaredCursors проверяет, что все используемые курсоры были объявлены в том же scope
func (r *Runner) checkUseOnlyDeclaredCursors(ctx context.Context, parsed *sqlparser.ParseResult, file *indexedFile) ([]Finding, error) {
	findings := make([]Finding, 0)

	// Читаем expanded-контент review-сессии: как и границы процедур
	// (proc.LineStart/LineEnd), он живёт в expanded-пространстве; номера строк
	// findings ремапятся к исходному файлу централизованно в RunSQLFileCtx.
	content, err := r.fileContent(ctx, file.Path)
	if err != nil {
		return nil, err
	}
	lines := strings.Split(string(content), "\n")

	// Регулярки для поиска объявлений и использований курсоров (используем package-level vars)
	declareCursorRe := reDeclareCursor
	declareMacroRe := reDeclareCursorMacro
	openCursorRe := reOpenCursor
	fetchCursorRe := reFetchCursorFrom
	fetchCursorDirectRe := reFetchCursorDirect
	closeCursorRe := reCloseCursor
	deallocCursorRe := reDeallocCursor
	deallocMacroRe := reDeallocCursorMacro
	systemCursorRe := reSystemCursor

	// Проверяем курсоры для каждой процедуры
	for _, proc := range parsed.Procedures {
		declaredCursors := make(map[string]int) // имя курсора -> номер строки объявления

		// Определяем границы процедуры (индексы строк 0-based)
		startLine := proc.LineStart - 1
		endLine := proc.LineEnd
		if startLine < 0 {
			startLine = 0
		}
		if endLine > len(lines) {
			endLine = len(lines)
		}

		// Первый проход: собираем объявленные курсоры
		for i := startLine; i < endLine && i < len(lines); i++ {
			line := lines[i]
			lineNum := i + 1

			// Удаляем комментарии для чистого анализа
			cleanLine := removeComments(line)

			// Ищем DECLARE ... CURSOR FOR
			matches := declareCursorRe.FindStringSubmatch(cleanLine)
			if len(matches) > 1 {
				cursorName := strings.ToLower(matches[1])
				// Пропускаем временные курсоры (начинаются с #)
				if !strings.HasPrefix(cursorName, "#") {
					declaredCursors[cursorName] = lineNum
				}
				continue
			}

			// Ищем __DECLARE_CURSOR__(NAME)
			macroMatches := declareMacroRe.FindStringSubmatch(cleanLine)
			if len(macroMatches) > 1 {
				cursorName := strings.ToLower(macroMatches[1])
				if !strings.HasPrefix(cursorName, "#") {
					declaredCursors[cursorName] = lineNum
				}
			}
		}

		// Второй проход: проверяем использования курсоров
		for i := startLine; i < endLine && i < len(lines); i++ {
			line := lines[i]
			lineNum := i + 1

			cleanLine := removeComments(line)

			// Проверяем OPEN
			if matches := openCursorRe.FindStringSubmatch(cleanLine); len(matches) > 1 {
				cursorName := strings.ToLower(matches[1])
				if !systemCursorRe.MatchString(cursorName) && !strings.HasPrefix(cursorName, "#") {
					if _, declared := declaredCursors[cursorName]; !declared {
						findings = append(findings, Finding{
							Rule:             RuleUseOnlyDeclaredCursors,
							Severity:         SeverityPostgreReq,
							Message:          fmt.Sprintf("Использование необъявленного курсора '%s' в операции OPEN", matches[1]),
							File:             file.Path,
							Line:             lineNum,
							Object:           proc.ProcName,
							CurrentProductID: file.DsProductID,
						})
					}
				}
			}

			// Проверяем FETCH
			if matches := fetchCursorRe.FindStringSubmatch(cleanLine); len(matches) > 1 {
				cursorName := strings.ToLower(matches[1])
				if !systemCursorRe.MatchString(cursorName) && !strings.HasPrefix(cursorName, "#") {
					if _, declared := declaredCursors[cursorName]; !declared {
						findings = append(findings, Finding{
							Rule:             RuleUseOnlyDeclaredCursors,
							Severity:         SeverityPostgreReq,
							Message:          fmt.Sprintf("Использование необъявленного курсора '%s' в операции FETCH", matches[1]),
							File:             file.Path,
							Line:             lineNum,
							Object:           proc.ProcName,
							CurrentProductID: file.DsProductID,
						})
					}
				}
			}

			// Проверяем FETCH без FROM (fetch cursor_name into ...)
			if matches := fetchCursorDirectRe.FindStringSubmatch(cleanLine); len(matches) > 1 {
				cursorName := strings.ToLower(matches[1])
				if !systemCursorRe.MatchString(cursorName) && !strings.HasPrefix(cursorName, "#") {
					if _, declared := declaredCursors[cursorName]; !declared {
						findings = append(findings, Finding{
							Rule:             RuleUseOnlyDeclaredCursors,
							Severity:         SeverityPostgreReq,
							Message:          fmt.Sprintf("Использование необъявленного курсора '%s' в операции FETCH (возможно опечатка?)", matches[1]),
							File:             file.Path,
							Line:             lineNum,
							Object:           proc.ProcName,
							CurrentProductID: file.DsProductID,
						})
					}
				}
			}

			// Проверяем CLOSE
			if matches := closeCursorRe.FindStringSubmatch(cleanLine); len(matches) > 1 {
				cursorName := strings.ToLower(matches[1])
				if !systemCursorRe.MatchString(cursorName) && !strings.HasPrefix(cursorName, "#") {
					if _, declared := declaredCursors[cursorName]; !declared {
						findings = append(findings, Finding{
							Rule:             RuleUseOnlyDeclaredCursors,
							Severity:         SeverityPostgreReq,
							Message:          fmt.Sprintf("Использование необъявленного курсора '%s' в операции CLOSE", matches[1]),
							File:             file.Path,
							Line:             lineNum,
							Object:           proc.ProcName,
							CurrentProductID: file.DsProductID,
						})
					}
				}
			}

			// Проверяем DEALLOCATE
			if matches := deallocCursorRe.FindStringSubmatch(cleanLine); len(matches) > 1 {
				cursorName := strings.ToLower(matches[1])
				if !systemCursorRe.MatchString(cursorName) && !strings.HasPrefix(cursorName, "#") {
					if _, declared := declaredCursors[cursorName]; !declared {
						findings = append(findings, Finding{
							Rule:             RuleUseOnlyDeclaredCursors,
							Severity:         SeverityPostgreReq,
							Message:          fmt.Sprintf("Использование необъявленного курсора '%s' в операции DEALLOCATE", matches[1]),
							File:             file.Path,
							Line:             lineNum,
							Object:           proc.ProcName,
							CurrentProductID: file.DsProductID,
						})
					}
				}
			}

			// Проверяем __DEALLOCATE_CURSOR__(NAME)
			if matches := deallocMacroRe.FindStringSubmatch(cleanLine); len(matches) > 1 {
				cursorName := strings.ToLower(matches[1])
				if !systemCursorRe.MatchString(cursorName) && !strings.HasPrefix(cursorName, "#") {
					if _, declared := declaredCursors[cursorName]; !declared {
						findings = append(findings, Finding{
							Rule:             RuleUseOnlyDeclaredCursors,
							Severity:         SeverityPostgreReq,
							Message:          fmt.Sprintf("Использование необъявленного курсора '%s' в операции DEALLOCATE (макрос)", matches[1]),
							File:             file.Path,
							Line:             lineNum,
							Object:           proc.ProcName,
							CurrentProductID: file.DsProductID,
						})
					}
				}
			}
		}
	}

	return findings, nil
}

// checkCursorFetchArguments проверяет, что FETCH INTO из курсора содержит
// столько же переменных, сколько выражений в SELECT объявления курсора.
// Сопоставление позиционное: FETCH сравнивается с ближайшей декларацией того
// же имени выше по файлу; FETCH выше первой декларации не проверяется.
func (r *Runner) checkCursorFetchArguments(ctx context.Context, parsed *sqlparser.ParseResult, file *indexedFile) ([]Finding, error) {
	findings := make([]Finding, 0)

	content, err := r.fileContent(ctx, file.Path)
	if err != nil {
		return nil, err
	}

	contentStr := string(content)
	cursorDeclarations := parseCursorDeclarations(contentStr)
	if len(cursorDeclarations) == 0 {
		return findings, nil
	}

	for _, fragment := range parsed.Fragments {
		if fragment == nil {
			continue
		}

		stmt, ok := parseFetchIntoStatement(fragment.QueryText)
		if !ok {
			continue
		}

		// Строка FETCH вычисляется по смещению префикса внутри фрагмента:
		// fragment.LineNumber может указывать на склеенный оператор (open).
		fetchLine := fetchIntoStatementLine(fragment.QueryText, fragment.LineNumber)

		cursorDecl, exists := nearestCursorDeclaration(cursorDeclarations, stmt.CursorName, fetchLine)
		if !exists {
			continue
		}
		// Декларация с неразобранным SELECT (пустые SelectExpressions) —
		// аритмета неизвестна, сравнение невозможно.
		if len(cursorDecl.SelectExpressions) == 0 {
			continue
		}

		fetchCount := len(stmt.Variables)
		declareCount := len(cursorDecl.SelectExpressions)
		if fetchCount == declareCount {
			continue
		}

		findings = append(findings, Finding{
			Rule:             RuleCursorFetchArguments,
			Severity:         SeverityPostgreReq,
			Message:          fmt.Sprintf("FETCH из курсора %s: %d переменных, а в DECLARE %d выражений", stmt.CursorName, fetchCount, declareCount),
			File:             file.Path,
			Line:             fetchLine,
			Object:           stmt.CursorName,
			CurrentProductID: file.DsProductID,
		})
	}

	return findings, nil
}

// checkUsageVarInSameSelect проверяет, что в одном SELECT-операторе
// переменная, присваиваемая в одном assignment, не используется в выражении
// другого assignment, вычисляемого позже.
func (r *Runner) checkUsageVarInSameSelect(ctx context.Context, parsed *sqlparser.ParseResult, file *indexedFile) ([]Finding, error) {
	_ = ctx
	findings := make([]Finding, 0)

	for _, fragment := range parsed.Fragments {
		if fragment == nil {
			continue
		}

		var assignments []selectAssignment
		queryText := strings.TrimSpace(fragment.QueryText)
		// Standalone-макросы (M_BUSINESSLOG_PARAM и т.п.), склеенные парсером с
		// оператором, не являются частью SELECT-выражений — вырезаем до разбора,
		// сохраняя нумерацию строк для поиска offset'а якоря.
		queryText = stripStandaloneMacroLines(queryText)
		// Комментарии не должны попадать в разбор assignment'ов: иначе упоминание
		// @var внутри `-- ...` ложно считается использованием переменной.
		// removeComments заменяет текст пробелами с сохранением переводов строк,
		// поэтому нумерация строк не меняется.
		queryText = removeComments(queryText)
		queryText = truncateAtStatementBoundary(queryText)
		bodyText := stripCTEPreambleText(queryText)

		stmt, ok := parseSelectAssignStatement(bodyText)
		if ok {
			assignments = stmt.Assignments
		} else {
			lower := strings.ToLower(bodyText)
			if !strings.HasPrefix(lower, "select") {
				continue
			}
			selectPart := strings.TrimSpace(bodyText[len("select"):])
			parts := splitTopLevelCSV(selectPart)
			for _, part := range parts {
				m := reVarAssignInSelect.FindStringSubmatch(strings.TrimSpace(part))
				if len(m) != 3 {
					continue
				}
				assignments = append(assignments, selectAssignment{
					TargetVariable: strings.TrimSpace(m[1]),
					Expression:     strings.TrimSpace(m[2]),
				})
			}
		}

		// Дополнительный проход: извлекаем assignment'ы из CASE-выражений
		lower := strings.ToLower(bodyText)
		if strings.HasPrefix(lower, "select") {
			fromPos := findTopLevelKeywordPosition(bodyText, "from")
			var selectPart string
			if fromPos >= 0 {
				selectPart = strings.TrimSpace(bodyText[len("select"):fromPos])
			} else {
				selectPart = strings.TrimSpace(bodyText[len("select"):])
			}
			parts := splitTopLevelCSV(selectPart)
			for _, part := range parts {
				trimmedPart := strings.TrimSpace(part)
				if !strings.HasPrefix(strings.ToLower(trimmedPart), "case") {
					continue
				}
				assignments = append(assignments, parseCasePartAssignments(trimmedPart)...)
			}
		}

		if len(assignments) < 2 {
			continue
		}

		seenVars := make(map[string]bool)
		for j, a := range assignments {
			for seenVar := range seenVars {
				if containsVarReference(a.Expression, seenVar) {
					lineOffset := findAssignmentLineOffset(queryText, assignments, j)
					findings = append(findings, Finding{
						Rule:             RuleUsageVarInSameSelect,
						Severity:         SeverityPostgreReq,
						Message:          fmt.Sprintf("Переменная %s используется в выражении для %s, но вычислена в этом же SELECT", seenVar, a.TargetVariable),
						File:             file.Path,
						Line:             fragment.LineNumber + lineOffset,
						Object:           a.TargetVariable,
						CurrentProductID: file.DsProductID,
					})
				}
			}
			seenVars[normalizeVariableName(a.TargetVariable)] = true
		}
	}

	return findings, nil
}

// checkStatementsWithJoinsRequireAliases проверяет, что в SELECT/UPDATE/DELETE
// с JOIN (2+ таблицы) все ссылки на столбцы квалифицированы алиасом.
func (r *Runner) checkStatementsWithJoinsRequireAliases(ctx context.Context, parsed *sqlparser.ParseResult, file *indexedFile) ([]Finding, error) {
	findings := make([]Finding, 0)

	for _, fragment := range parsed.Fragments {
		if fragment == nil {
			continue
		}

		fullQuery := strings.TrimSpace(fragment.QueryText)
		// Обрезаем на границе следующего оператора, если парсер объединил несколько в один фрагмент
		fullQuery = truncateAtStatementBoundary(fullQuery)
		queryText := truncateAtStatementBoundary(stripCTEPreambleText(fullQuery))
		lower := strings.ToLower(queryText)

		var selectPart string
		var wherePart string
		var onParts []string
		isUpdate := false

		if strings.HasPrefix(lower, "select") {
			fromPos := findTopLevelKeywordPosition(queryText, "from")
			if fromPos < 0 {
				continue
			}
			selectPart = truncateAtStatementBoundary(strings.TrimSpace(queryText[len("select"):fromPos]))
			wherePos := findTopLevelKeywordPosition(queryText, "where")
			if wherePos >= 0 {
				wherePart = truncateAtStatementBoundary(strings.TrimSpace(queryText[wherePos+len("where"):]))
			}
			onParts = extractOnClauses(queryText)
		} else if strings.HasPrefix(lower, "update") {
			isUpdate = true
			setPos := findTopLevelKeywordPosition(queryText, "set")
			if setPos < 0 {
				continue
			}
			fromPos := findTopLevelKeywordPosition(queryText, "from")
			if fromPos < 0 {
				continue
			}
			wherePos := findTopLevelKeywordPosition(queryText, "where")
			setEnd := fromPos
			selectPart = truncateAtStatementBoundary(strings.TrimSpace(queryText[setPos+len("set") : setEnd]))
			if wherePos >= 0 {
				wherePart = truncateAtStatementBoundary(strings.TrimSpace(queryText[wherePos+len("where"):]))
			}
			onParts = extractOnClauses(queryText)
		} else if strings.HasPrefix(lower, "delete") {
			fromPos := findTopLevelKeywordPosition(queryText, "from")
			if fromPos < 0 {
				continue
			}
			wherePos := findTopLevelKeywordPosition(queryText, "where")
			if wherePos >= 0 {
				wherePart = truncateAtStatementBoundary(strings.TrimSpace(queryText[wherePos+len("where"):]))
			}
		} else {
			continue
		}

		// ORDER BY может ссылаться на выходные алиасы SELECT (не на столбцы),
		// поэтому хвост WHERE не должен захватывать ORDER BY-часть.
		if wherePart != "" {
			if orderPos := findTopLevelKeywordPosition(wherePart, "order"); orderPos >= 0 {
				wherePart = strings.TrimSpace(wherePart[:orderPos])
			}
		}

		tables := extractTablesFromFromClause(fullQuery)
		if len(tables) < 2 {
			continue
		}

		// Строим set известных имён таблиц и алиасов для фильтрации ложных срабатываний
		knownTableNames := make(map[string]bool)
		for _, t := range tables {
			knownTableNames[strings.ToLower(t.TableName)] = true
			if t.Alias != "" {
				knownTableNames[strings.ToLower(t.Alias)] = true
			}
			if t.IndexName != "" {
				knownTableNames[strings.ToLower(t.IndexName)] = true
			}
		}

		if selectPart != "" {
			parts := splitTopLevelCSV(removeComments(selectPart))
			for _, part := range parts {
				trimmed := strings.TrimSpace(part)
				if trimmed == "" || trimmed == "*" {
					continue
				}
				// Для UPDATE SET: проверяем только правую часть присваивания (выражение)
				if isUpdate {
					eqIdx := strings.Index(trimmed, "=")
					if eqIdx >= 0 {
						trimmed = strings.TrimSpace(trimmed[eqIdx+1:])
					}
				}
				// offsetPart сохраняет исходную часть для корректного расчёта
				// номера строки: findColLineOffsetInPart ищет подстроку в queryText.
				offsetPart := trimmed
				if !isUpdate {
					// Assignment-style алиас T-SQL: `alias = expression` —
					// LHS является определением имени, а не ссылкой на столбец.
					if m := reParserSelectAssignAlias.FindStringSubmatch(trimmed); len(m) == 3 {
						trimmed = strings.TrimSpace(m[2])
					}
					if asIdx := findTopLevelKeywordPosition(trimmed, "as"); asIdx >= 0 {
						trimmed = strings.TrimSpace(trimmed[:asIdx])
					}
					trimmed = stripImplicitSelectAlias(trimmed)
				}
				if trimmed == "" {
					continue
				}
				colNames := findAllUnqualifiedColumnRefs(trimmed)
				colNames = r.filterKnownNames(ctx, colNames)
				colNames = filterOutTableNames(colNames, knownTableNames)
				for _, colName := range colNames {
					lineOffset := findColLineOffsetInPart(fullQuery, offsetPart, colName)
					findings = append(findings, Finding{
						Rule:             RuleStatementsWithJoinsRequireAliases,
						Severity:         SeverityPostgreReq,
						Message:          fmt.Sprintf("Неквалифицированная ссылка на столбец %s в запросе с JOIN — укажите алиас таблицы", colName),
						File:             file.Path,
						Line:             fragment.LineNumber + lineOffset,
						Object:           colName,
						CurrentProductID: file.DsProductID,
					})
				}
			}
		}

		if wherePart != "" {
			colNames := findAllUnqualifiedColumnRefs(removeComments(wherePart))
			colNames = r.filterKnownNames(ctx, colNames)
			colNames = filterOutTableNames(colNames, knownTableNames)
			for _, colName := range colNames {
				lineOffset := findColLineOffsetInPart(fullQuery, wherePart, colName)
				findings = append(findings, Finding{
					Rule:             RuleStatementsWithJoinsRequireAliases,
					Severity:         SeverityPostgreReq,
					Message:          fmt.Sprintf("Неквалифицированная ссылка на столбец %s в WHERE запроса с JOIN — укажите алиас таблицы", colName),
					File:             file.Path,
					Line:             fragment.LineNumber + lineOffset,
					Object:           colName,
					CurrentProductID: file.DsProductID,
				})
			}
		}

		// Проверяем ON-условия JOIN
		for _, onPart := range onParts {
			colNames := findAllUnqualifiedColumnRefs(removeComments(onPart))
			colNames = r.filterKnownNames(ctx, colNames)
			colNames = filterOutTableNames(colNames, knownTableNames)
			for _, colName := range colNames {
				lineOffset := findColLineOffsetInPart(fullQuery, onPart, colName)
				findings = append(findings, Finding{
					Rule:             RuleStatementsWithJoinsRequireAliases,
					Severity:         SeverityPostgreReq,
					Message:          fmt.Sprintf("Неквалифицированная ссылка на столбец %s в ON-условии JOIN — укажите алиас таблицы", colName),
					File:             file.Path,
					Line:             fragment.LineNumber + lineOffset,
					Object:           colName,
					CurrentProductID: file.DsProductID,
				})
			}
		}
	}

	return findings, nil
}

// checkVarAssignInUpdate проверяет, что в UPDATE SET не присваиваются значения
// переменным (@var = expr). Любое такое присваивание запрещено.
func (r *Runner) checkVarAssignInUpdate(ctx context.Context, parsed *sqlparser.ParseResult, file *indexedFile) ([]Finding, error) {
	_ = ctx
	findings := make([]Finding, 0)

	for _, fragment := range parsed.Fragments {
		if fragment == nil {
			continue
		}

		stmt, ok := parseUpdateSetStatement(fragment.QueryText)
		if !ok {
			continue
		}

		queryText := strings.TrimSpace(fragment.QueryText)
		for _, a := range stmt.Assignments {
			target := strings.TrimSpace(a.Target)
			if !strings.HasPrefix(target, "@") {
				continue
			}

			lineOffset := 0
			idx := strings.Index(strings.ToLower(queryText), strings.ToLower(target))
			if idx >= 0 {
				lineOffset = strings.Count(queryText[:idx], "\n")
			}

			findings = append(findings, Finding{
				Rule:             RuleVarAssignInUpdate,
				Severity:         SeverityPostgreReq,
				Message:          fmt.Sprintf("Установка значения переменной %s в UPDATE SET запрещена", target),
				File:             file.Path,
				Line:             fragment.LineNumber + lineOffset,
				Object:           target,
				CurrentProductID: file.DsProductID,
			})
		}
	}

	return findings, nil
}

// checkUseFuncInIndCol проверяет, что в WHERE и ON не используются функции
// от столбцов, входящих в индекс, указанный в M_*_INDEX(...).
func (r *Runner) checkUseFuncInIndCol(ctx context.Context, file *indexedFile) ([]Finding, error) {
	findings := make([]Finding, 0)

	macroResult, err := r.fileProcessedContent(ctx, file.Path)
	if err != nil {
		return nil, err
	}
	contentStr := macroResult.Content
	lines := strings.Split(contentStr, "\n")

	inStatement := false
	stmtStartLine := 0
	stmtBuffer := make([]string, 0)
	parenDepth := 0
	inBlockComment := false

	for i, line := range lines {
		lineNum := i + 1

		if inBlockComment {
			if idx := strings.Index(line, "*/"); idx >= 0 {
				inBlockComment = false
				line = line[idx+2:]
			} else {
				continue
			}
		}

		trimmed := strings.TrimSpace(line)
		if strings.HasPrefix(trimmed, "--") {
			continue
		}

		for {
			if idx := strings.Index(line, "/*"); idx >= 0 {
				endIdx := strings.Index(line[idx:], "*/")
				if endIdx > 0 {
					line = line[:idx] + " " + line[idx+endIdx+2:]
				} else {
					inBlockComment = true
					line = line[:idx]
					break
				}
			} else {
				break
			}
		}

		if inBlockComment {
			continue
		}

		lower := strings.ToLower(line)

		if !inStatement {
			_, startIdx := findStatementStartHint(lower)
			if startIdx >= 0 && !isInComment(line, startIdx) {
				depthBefore := 0
				for j := 0; j < startIdx; j++ {
					switch line[j] {
					case '(':
						depthBefore++
					case ')':
						depthBefore--
					}
				}
				if depthBefore == 0 {
					inStatement = true
					stmtStartLine = lineNum
					stmtBuffer = []string{line}
					parenDepth = countParensRespectingStrings(line)
				}
			}
			continue
		}

		stmtBuffer = append(stmtBuffer, line)
		parenDepth += countParensRespectingStrings(line)

		if hasStatementEnded(lower, stmtBuffer) {
			items, err := r.analyzeStatementForUseFuncInIndCol(ctx, stmtBuffer, stmtStartLine, file)
			if err != nil {
				return nil, err
			}
			findings = append(findings, items...)
			inStatement = false
			stmtBuffer = nil
			parenDepth = 0
		}
	}

	if inStatement && len(stmtBuffer) > 0 {
		items, err := r.analyzeStatementForUseFuncInIndCol(ctx, stmtBuffer, stmtStartLine, file)
		if err != nil {
			return nil, err
		}
		findings = append(findings, items...)
	}

	return findings, nil
}

// analyzeStatementForUseFuncInIndCol анализирует один оператор на использование
// функций от индексных столбцов в WHERE и ON.
func (r *Runner) analyzeStatementForUseFuncInIndCol(ctx context.Context, lines []string, startLine int, file *indexedFile) ([]Finding, error) {
	findings := make([]Finding, 0)
	if len(lines) == 0 {
		return findings, nil
	}

	fullText := strings.Join(lines, " ")
	trimmedText := normalizeHintStatementText(strings.TrimSpace(fullText))
	tables := extractTablesFromFromClause(trimmedText)
	if len(tables) == 0 {
		return findings, nil
	}

	wherePart := extractWherePartForIndexWrong(trimmedText)
	onParts := extractOnPartsForIndexWrong(trimmedText)

	seen := make(map[string]struct{})

	for _, table := range tables {
		if shouldSkipTableCheck(table.TableName) {
			continue
		}
		if table.IndexName == "" {
			continue
		}

		tableName := normalizeIdentifier(table.TableName)
		indexName := normalizeIdentifier(table.IndexName)
		if tableName == "" || indexName == "" {
			continue
		}

		key := tableName + "|" + indexName
		if _, exists := seen[key]; exists {
			continue
		}
		seen[key] = struct{}{}

		indexFields, err := r.lookupIndexFieldsByName(ctx, indexName)
		if err != nil {
			return nil, err
		}
		if len(indexFields) == 0 {
			continue
		}

		indexFieldSet := make(map[string]bool)
		for _, f := range indexFields {
			indexFieldSet[normalizeIdentifier(f)] = true
		}
		alias := normalizeIdentifier(table.Alias)

		// Проверяем WHERE
		if wherePart != "" {
			funcRefs := extractFuncColumnRefs(wherePart)
			for _, fr := range funcRefs {
				// Если в ссылке есть алиас (oa.SPID) и он не совпадает с алиасом таблицы — пропускаем
				if fr.alias != "" {
					frAlias := normalizeIdentifier(fr.alias)
					if alias != "" && frAlias != alias {
						continue
					}
				}
				if isIndexedColumn(fr.column, alias, indexFieldSet) {
					findings = append(findings, Finding{
						Rule:             RuleUseFuncInIndCol,
						Severity:         SeverityPostgreReq,
						Message:          fmt.Sprintf("Функция %s от столбца %s в WHERE разрушает использование индекса %s", fr.funcName, fr.column, indexName),
						File:             file.Path,
						Line:             startLine,
						Object:           fmt.Sprintf("%s(%s)", fr.funcName, fr.column),
						CurrentProductID: file.DsProductID,
					})
				}
			}
		}

		// Проверяем ON-условия
		for _, onPart := range onParts {
			funcRefs := extractFuncColumnRefs(onPart)
			for _, fr := range funcRefs {
				// Если в ссылке есть алиас (oa.SPID) и он не совпадает с алиасом таблицы — пропускаем
				if fr.alias != "" {
					frAlias := normalizeIdentifier(fr.alias)
					if alias != "" && frAlias != alias {
						continue
					}
				}
				if isIndexedColumn(fr.column, alias, indexFieldSet) {
					findings = append(findings, Finding{
						Rule:             RuleUseFuncInIndCol,
						Severity:         SeverityPostgreReq,
						Message:          fmt.Sprintf("Функция %s от столбца %s в ON-условии разрушает использование индекса %s", fr.funcName, fr.column, indexName),
						File:             file.Path,
						Line:             startLine,
						Object:           fmt.Sprintf("%s(%s)", fr.funcName, fr.column),
						CurrentProductID: file.DsProductID,
					})
				}
			}
		}
	}

	return findings, nil
}

// checkIsNullSameTypes проверяет, что в ISNULL(expr1, expr2) оба выражения
// имеют эквивалентные типы.
func (r *Runner) checkIsNullSameTypes(ctx context.Context, parsed *sqlparser.ParseResult, file *indexedFile) ([]Finding, error) {
	findings := make([]Finding, 0)
	seen := make(map[string]struct{})

	content, err := r.fileContent(ctx, file.Path)
	if err != nil {
		return nil, err
	}
	variableTypes := collectVariableTypes(parsed, string(content))

	for _, fragment := range parsed.Fragments {
		if fragment == nil {
			continue
		}
		queryText := fragment.QueryText
		isnullCalls := extractIsnullCalls(queryText)
		if len(isnullCalls) == 0 {
			continue
		}

		aliasMap := parseAliasMap(extractFromClause(queryText))
		aliasMap = applyCTEToAliasMap(aliasMap, queryText)

		for _, call := range isnullCalls {
			type1 := r.resolveArgType(ctx, call[0], variableTypes, aliasMap)
			type2 := r.resolveArgType(ctx, call[1], variableTypes, aliasMap)

			// Пропускаем если хотя бы один тип не определён (NULL или не удалось резолвить)
			if type1 == "" || type2 == "" {
				continue
			}

			// Пропускаем литералы во втором аргументе — SQL Server неявно приводит
			// литерал к типу первого аргумента ISNULL
			if isLiteralArg(call[1]) {
				continue
			}

			if areEquivalentTypes(type1, type2) {
				continue
			}

			key := fmt.Sprintf("%d|%s|%s|%s", fragment.LineNumber, call[0], call[1], normalizeDataType(type1)+normalizeDataType(type2))
			if _, exists := seen[key]; exists {
				continue
			}
			seen[key] = struct{}{}

			findings = append(findings, Finding{
				Rule:             RuleIsNullSameTypes,
				Severity:         SeverityPostgreReq,
				Message:          fmt.Sprintf("ISNULL с разными типами: %s (%s) и %s (%s)", strings.TrimSpace(call[0]), type1, strings.TrimSpace(call[1]), type2),
				File:             file.Path,
				Line:             fragment.LineNumber,
				Object:           fmt.Sprintf("ISNULL(%s, %s)", strings.TrimSpace(call[0]), strings.TrimSpace(call[1])),
				CurrentProductID: file.DsProductID,
			})
		}
	}

	return findings, nil
}

// extractIsnullCalls ищет все вызовы ISNULL(...) в тексте и возвращает пары аргументов.
func extractIsnullCalls(text string) [][2]string {
	result := make([][2]string, 0)
	lower := strings.ToLower(text)

	searchFrom := 0
	for {
		idx := findKeywordPosition(lower[searchFrom:], "isnull")
		if idx < 0 {
			break
		}
		idx += searchFrom

		// Пропускаем whitespace после isnull
		pos := idx + len("isnull")
		for pos < len(text) && (text[pos] == ' ' || text[pos] == '\t' || text[pos] == '\n' || text[pos] == '\r') {
			pos++
		}
		if pos >= len(text) || text[pos] != '(' {
			searchFrom = idx + len("isnull")
			continue
		}

		// Извлекаем содержимое скобок с учётом вложенности
		depth := 0
		start := pos
		end := pos
		for end < len(text) {
			switch text[end] {
			case '(':
				depth++
			case ')':
				depth--
				if depth == 0 {
					goto foundEnd
				}
			}
			end++
		}
	foundEnd:
		if end >= len(text) {
			// Закрывающая ')' не найдена — некорректный/неполный вызов ISNULL, пропускаем
			searchFrom = idx + len("isnull")
			continue
		}
		if end <= start {
			searchFrom = idx + len("isnull")
			continue
		}

		args := text[start+1 : end]
		argParts := splitTopLevelCSV(args)
		if len(argParts) >= 2 {
			result = append(result, [2]string{argParts[0], argParts[1]})
		}
		searchFrom = end + 1
	}

	return result
}

// resolveArgType определяет тип аргумента выражения.
// Возвращает пустую строку если тип не удалось определить или это NULL.
func (r *Runner) resolveArgType(ctx context.Context, arg string, variableTypes map[string]string, aliasMap map[string]string) string {
	trimmed := strings.TrimSpace(arg)
	if trimmed == "" {
		return ""
	}

	lower := strings.ToLower(trimmed)

	// NULL — пропускаем
	if lower == "null" {
		return ""
	}

	// CASE ... END — определяем тип по THEN-выражениям
	if reCaseStart.MatchString(trimmed) {
		return r.resolveCaseType(ctx, trimmed, variableTypes, aliasMap)
	}

	// Вызов функции: funcName(...) — проверяем ДО арифметики,
	// т.к. аргументы функции могут содержать +, -, *, / (например substring(s, x + 1, y - 1))
	funcRe := reFuncCall
	if m := funcRe.FindStringSubmatch(trimmed); m != nil {
		funcName := strings.ToLower(m[1])
		// Сначала проверяем известные функции с фиксированным типом возврата
		if rt, ok := knownFunctionReturnType(funcName); ok {
			return rt
		}
		// convert(type, expr) и cast(expr AS type) — обрабатываем до macro lookup,
		// так как тип определяется напрямую из аргумента
		innerArgs := extractFuncInnerArgs(trimmed)
		if funcName == "convert" && len(innerArgs) >= 2 {
			return normalizeDataType(strings.TrimSpace(innerArgs[0]))
		}
		if funcName == "cast" && len(innerArgs) >= 1 {
			inner := innerArgs[0]
			if asIdx := findTopLevelKeywordPosition(inner, "as"); asIdx >= 0 {
				return normalizeDataType(strings.TrimSpace(inner[asIdx+2:]))
			}
		}
		// Проверяем, является ли вызов макросом #define с известным типом результата
		if macroType := r.cachedLookupMacroType(ctx, funcName); macroType != "" {
			return macroType
		}
		// Для прочих функций пытаемся вывести тип из аргументов
		if len(innerArgs) > 0 {
			// dateadd(datepart, number, date) — всегда возвращает datetime-тип
			if funcName == "dateadd" && len(innerArgs) >= 3 {
				lastArgType := r.resolveArgType(ctx, innerArgs[len(innerArgs)-1], variableTypes, aliasMap)
				if lastArgType != "" && typeGroup(lastArgType) != "datetime" {
					return "datetime"
				}
				return lastArgType
			}
			return r.resolveArgType(ctx, innerArgs[0], variableTypes, aliasMap)
		}
		return ""
	}

	// Арифметическое выражение: разбиваем по операторам +, -, *, /
	// (до проверки @var, чтобы @MaxID - @MinID + 1 не трактовалось как имя переменной)
	if reArithOp.MatchString(trimmed) {
		return r.resolveArithmeticExprType(ctx, trimmed, variableTypes, aliasMap)
	}

	// Переменная @var
	if strings.HasPrefix(trimmed, "@") {
		varName := normalizeVariableName(trimmed)
		if typeName, exists := variableTypes[varName]; exists {
			return typeName
		}
		return ""
	}

	// Строковый литерал
	if strings.HasPrefix(trimmed, "'") {
		return "varchar"
	}

	// Числовой литерал
	if reNumericLiteral.MatchString(trimmed) {
		return "int"
	}

	// Ссылка на столбец: alias.column или просто column
	refs := extractColumnRefsFromExpression(trimmed)
	if len(refs) > 0 {
		ref := refs[0]
		tableName := ref.Table
		if mapped, exists := aliasMap[strings.ToLower(strings.TrimSpace(tableName))]; exists {
			tableName = mapped
		}
		typeName, err := r.cachedFindColumnDefinitionType(ctx, tableName, ref.Column)
		if err != nil {
			return ""
		}
		return typeName
	}

	// Fallback: колонка без префикса таблицы — ищем по всем таблицам из aliasMap
	colNameRe := reColumnNameOnly
	if colNameRe.MatchString(trimmed) && len(aliasMap) > 0 {
		seenTables := make(map[string]struct{})
		for _, tbl := range aliasMap {
			if _, seen := seenTables[tbl]; seen {
				continue
			}
			seenTables[tbl] = struct{}{}
			typeName, err := r.cachedFindColumnDefinitionType(ctx, tbl, trimmed)
			if err == nil && typeName != "" {
				return typeName
			}
		}
	}

	return ""
}

// resolveArithmeticExprType разбирает арифметическое выражение по операторам +, -, *, /
// и возвращает тип операнда с максимальной numeric precision.
func (r *Runner) resolveArithmeticExprType(ctx context.Context, expr string, variableTypes map[string]string, aliasMap map[string]string) string {
	// Разбиваем по операторам +, -, *, / (с пробелами вокруг)
	parts := reArithOp.Split(expr, -1)
	bestType := ""
	bestP, bestS := 0, 0
	for _, part := range parts {
		trimmed := strings.TrimSpace(part)
		if trimmed == "" {
			continue
		}
		t := r.resolveArgType(ctx, trimmed, variableTypes, aliasMap)
		if t == "" {
			continue
		}
		normalized := normalizeDataType(t)
		if normalized == "" {
			continue
		}
		p, s, ok := numericPrecisionScale(normalized)
		if !ok {
			// Не числовой тип — пропускаем
			continue
		}
		if p > bestP || (p == bestP && s > bestS) {
			bestP = p
			bestS = s
			bestType = t
		}
	}
	return bestType
}

// resolveCaseType определяет тип результата CASE ... END по THEN/ELSE-выражениям.
// Если все THEN-значения — строковые литералы, возвращает varchar.
// Если все числовые — int. Иначе берёт тип первого нетривиального THEN/ELSE-выражения.
func (r *Runner) resolveCaseType(ctx context.Context, expr string, variableTypes map[string]string, aliasMap map[string]string) string {
	// Извлекаем THEN-выражения
	thenRe := reThenExpr
	matches := thenRe.FindAllStringSubmatch(expr, -1)
	if len(matches) == 0 {
		return ""
	}

	allString := true
	allNumeric := true
	var firstType string

	// Собираем все THEN-выражения для анализа
	var expressions []string
	for _, m := range matches {
		thenExpr := strings.TrimSpace(m[1])
		if thenExpr == "" {
			continue
		}
		expressions = append(expressions, thenExpr)
		if !strings.HasPrefix(thenExpr, "'") {
			allString = false
		}
		if !reNumericLiteral.MatchString(thenExpr) {
			allNumeric = false
		}
	}

	// Также извлекаем ELSE-выражение
	if elseMatch := reElseExpr.FindStringSubmatch(expr); len(elseMatch) >= 2 {
		elseExpr := strings.TrimSpace(elseMatch[1])
		if elseExpr != "" {
			expressions = append(expressions, elseExpr)
			if !strings.HasPrefix(elseExpr, "'") {
				allString = false
			}
			if !reNumericLiteral.MatchString(elseExpr) {
				allNumeric = false
			}
		}
	}

	// Определяем тип по первому выражению с непустым типом
	for _, e := range expressions {
		t := r.resolveArgType(ctx, e, variableTypes, aliasMap)
		if t != "" {
			firstType = t
			break
		}
	}

	if allString {
		return "varchar"
	}
	if allNumeric {
		return "int"
	}
	return firstType
}

// checkDiffTypesComparison проверяет, что в сравнениях (WHERE, ON, IF, CASE WHEN)
// оба операнда имеют эквивалентные типы. Присвоения (UPDATE SET, SELECT @var =) не проверяются.
func (r *Runner) checkDiffTypesComparison(ctx context.Context, parsed *sqlparser.ParseResult, file *indexedFile) ([]Finding, error) {
	findings := make([]Finding, 0)
	seen := make(map[string]struct{})

	content, err := r.fileContent(ctx, file.Path)
	if err != nil {
		return nil, err
	}
	variableTypes := collectVariableTypes(parsed, string(content))

	// Кэш aliasMap по содержимому FROM-части: большинство фрагментов в одной
	// процедуре имеют одинаковую FROM-часть, parseAliasMap вызывается один раз.
	aliasCache := make(map[string]map[string]string)

	for _, fragment := range parsed.Fragments {
		if fragment == nil {
			continue
		}
		queryText := removeComments(fragment.QueryText)

		fromClause := extractFromClause(queryText)
		aliasMap, ok := aliasCache[fromClause]
		if !ok {
			aliasMap = parseAliasMap(fromClause)
			aliasCache[fromClause] = aliasMap
		}
		aliasMap = applyCTEToAliasMap(aliasMap, queryText)

		// Собираем все выражения для проверки: WHERE, ON, CASE WHEN
		exprParts := make([]string, 0)

		wherePart := extractWherePartForIndexWrong(queryText)
		if wherePart != "" {
			exprParts = append(exprParts, wherePart)
		}

		onParts := extractOnPartsForIndexWrong(queryText)
		exprParts = append(exprParts, onParts...)

		// CASE WHEN проверяем всегда, даже в присвоениях
		caseWhenParts := extractCaseWhenConditions(queryText)
		exprParts = append(exprParts, caseWhenParts...)

		for _, exprPart := range exprParts {
			comparisons := extractComparisons(exprPart)
			for _, cmp := range comparisons {
				// Пропускаем сравнения с литералами: SQL неявно приводит литерал
				// к типу колонки/переменной
				if isLiteralArg(cmp.left) || isLiteralArg(cmp.right) {
					continue
				}

				// Fast-path: оба операнда — переменные (@), DB не нужен
				if strings.HasPrefix(cmp.left, "@") && strings.HasPrefix(cmp.right, "@") {
					t1 := variableTypes[strings.ToLower(strings.TrimPrefix(cmp.left, "@"))]
					t2 := variableTypes[strings.ToLower(strings.TrimPrefix(cmp.right, "@"))]
					if t1 == "" || t2 == "" || areEquivalentTypes(t1, t2) {
						continue
					}
					key := fmt.Sprintf("%d|%s|%s|%s", fragment.LineNumber, cmp.left, cmp.right, cmp.op)
					if _, exists := seen[key]; exists {
						continue
					}
					seen[key] = struct{}{}
					findings = append(findings, Finding{
						Rule:             RuleDiffTypesComparison,
						Severity:         SeverityPostgreReq,
						Message:          fmt.Sprintf("Сравнение переменных разных типов: %s (%s) %s %s (%s)", cmp.left, t1, cmp.op, cmp.right, t2),
						File:             file.Path,
						Line:             fragment.LineNumber + findComparisonLineOffset(queryText, cmp.left, cmp.right),
						Object:           fmt.Sprintf("%s %s %s", cmp.left, cmp.op, cmp.right),
						CurrentProductID: file.DsProductID,
					})
					continue
				}

				type1 := r.resolveArgType(ctx, cmp.left, variableTypes, aliasMap)
				type2 := r.resolveArgType(ctx, cmp.right, variableTypes, aliasMap)

				if type1 == "" || type2 == "" {
					continue
				}

				if areEquivalentTypes(type1, type2) {
					continue
				}

				key := fmt.Sprintf("%d|%s|%s|%s", fragment.LineNumber, cmp.left, cmp.right, cmp.op)
				if _, exists := seen[key]; exists {
					continue
				}
				seen[key] = struct{}{}

				findings = append(findings, Finding{
					Rule:             RuleDiffTypesComparison,
					Severity:         SeverityPostgreReq,
					Message:          fmt.Sprintf("Сравнение разных типов: %s (%s) %s %s (%s)", strings.TrimSpace(cmp.left), type1, cmp.op, strings.TrimSpace(cmp.right), type2),
					File:             file.Path,
					Line:             fragment.LineNumber + findComparisonLineOffset(queryText, cmp.left, cmp.right),
					Object:           fmt.Sprintf("%s %s %s", strings.TrimSpace(cmp.left), cmp.op, strings.TrimSpace(cmp.right)),
					CurrentProductID: file.DsProductID,
				})
			}
		}
	}

	// Построчная проверка IF ... = ...
	ifLines := strings.Split(string(content), "\n")
	inBlockComment := false
	for lineIdx, rawLine := range ifLines {
		stripped, stillInBlock := stripLineComments(rawLine, inBlockComment)
		inBlockComment = stillInBlock
		trimmed := strings.TrimSpace(stripped)
		if trimmed == "" {
			continue
		}
		lower := strings.ToLower(trimmed)
		if !strings.HasPrefix(lower, "if ") && !strings.HasPrefix(lower, "if(") {
			continue
		}

		// Отрезаем if-префикс
		ifExpr := strings.TrimSpace(trimmed[2:])
		if strings.HasPrefix(strings.ToLower(ifExpr), "(") && strings.HasSuffix(ifExpr, ")") {
			ifExpr = ifExpr[1 : len(ifExpr)-1]
		}

		comparisons := extractComparisons(ifExpr)
		for _, cmp := range comparisons {
			if isLiteralArg(cmp.left) || isLiteralArg(cmp.right) {
				continue
			}

			type1 := r.resolveArgType(ctx, cmp.left, variableTypes, nil)
			type2 := r.resolveArgType(ctx, cmp.right, variableTypes, nil)

			if type1 == "" || type2 == "" {
				continue
			}

			if areEquivalentTypes(type1, type2) {
				continue
			}

			lineNo := lineIdx + 1
			key := fmt.Sprintf("%d|%s|%s|%s", lineNo, cmp.left, cmp.right, cmp.op)
			if _, exists := seen[key]; exists {
				continue
			}
			seen[key] = struct{}{}

			findings = append(findings, Finding{
				Rule:             RuleDiffTypesComparison,
				Severity:         SeverityPostgreReq,
				Message:          fmt.Sprintf("Сравнение разных типов: %s (%s) %s %s (%s)", strings.TrimSpace(cmp.left), type1, cmp.op, strings.TrimSpace(cmp.right), type2),
				File:             file.Path,
				Line:             lineNo,
				Object:           fmt.Sprintf("%s %s %s", strings.TrimSpace(cmp.left), cmp.op, strings.TrimSpace(cmp.right)),
				CurrentProductID: file.DsProductID,
			})
		}
	}

	return findings, nil
}

// checkFloatToStringConvert проверяет, что CONVERT и CAST не используются
// для приведения float/DSFLOAT к строковому типу.
func (r *Runner) checkFloatToStringConvert(ctx context.Context, parsed *sqlparser.ParseResult, file *indexedFile) ([]Finding, error) {
	findings := make([]Finding, 0)
	seen := make(map[string]struct{})

	content, err := r.fileContent(ctx, file.Path)
	if err != nil {
		return nil, err
	}
	variableTypes := collectVariableTypes(parsed, string(content))

	for _, fragment := range parsed.Fragments {
		if fragment == nil {
			continue
		}
		queryText := fragment.QueryText
		aliasMap := parseAliasMap(extractFromClause(queryText))
		aliasMap = applyCTEToAliasMap(aliasMap, queryText)

		// Ищем CONVERT(targetType, floatExpr, ...)
		convertMatches := reConvertStart.FindAllStringIndex(queryText, -1)
		for _, m := range convertMatches {
			start := m[0]
			parenStart := strings.Index(queryText[start:], "(")
			if parenStart < 0 {
				continue
			}
			parenStart += start
			inner, endIdx := extractParenContent(queryText, parenStart)
			if inner == "" {
				continue
			}
			args := splitTopLevelCSV(inner)
			if len(args) < 2 {
				continue
			}
			targetType := strings.TrimSpace(args[0])
			sourceExpr := strings.TrimSpace(args[1])
			if targetType == "" || sourceExpr == "" {
				continue
			}
			if typeGroup(targetType) != "string" {
				continue
			}
			sourceType := r.resolveArgType(ctx, sourceExpr, variableTypes, aliasMap)
			if sourceType == "" {
				continue
			}
			if isFloatType(sourceType) {
				lineOffset := findColLineOffsetInPart(queryText, queryText[start:endIdx], "convert")
				key := fmt.Sprintf("%d|%s|%s", fragment.LineNumber, sourceExpr, targetType)
				if _, exists := seen[key]; exists {
					continue
				}
				seen[key] = struct{}{}
				findings = append(findings, Finding{
					Rule:             RuleFloatToStringConvert,
					Severity:         SeverityPostgreReq,
					Message:          fmt.Sprintf("Использование CONVERT для приведения float к строке запрещено: CONVERT(%s, %s)", targetType, sourceExpr),
					File:             file.Path,
					Line:             fragment.LineNumber + lineOffset,
					Object:           fmt.Sprintf("CONVERT(%s, %s)", targetType, sourceExpr),
					CurrentProductID: file.DsProductID,
				})
			}
		}

		// Ищем CAST(floatExpr AS targetType)
		castMatches := reCastStart.FindAllStringIndex(queryText, -1)
		for _, m := range castMatches {
			start := m[0]
			parenStart := strings.Index(queryText[start:], "(")
			if parenStart < 0 {
				continue
			}
			parenStart += start
			inner, endIdx := extractParenContent(queryText, parenStart)
			if inner == "" {
				continue
			}
			// Разделяем по AS (top-level)
			asIdx := findTopLevelKeywordPosition(inner, "as")
			if asIdx < 0 {
				continue
			}
			sourceExpr := strings.TrimSpace(inner[:asIdx])
			targetType := strings.TrimSpace(inner[asIdx+2:])
			if sourceExpr == "" || targetType == "" {
				continue
			}
			if typeGroup(targetType) != "string" {
				continue
			}
			sourceType := r.resolveArgType(ctx, sourceExpr, variableTypes, aliasMap)
			if sourceType == "" {
				continue
			}
			if isFloatType(sourceType) {
				lineOffset := findColLineOffsetInPart(queryText, queryText[start:endIdx], "cast")
				key := fmt.Sprintf("%d|%s|%s", fragment.LineNumber, sourceExpr, targetType)
				if _, exists := seen[key]; exists {
					continue
				}
				seen[key] = struct{}{}
				findings = append(findings, Finding{
					Rule:             RuleFloatToStringConvert,
					Severity:         SeverityPostgreReq,
					Message:          fmt.Sprintf("Использование CAST для приведения float к строке запрещено: CAST(%s AS %s)", sourceExpr, targetType),
					File:             file.Path,
					Line:             fragment.LineNumber + lineOffset,
					Object:           fmt.Sprintf("CAST(%s AS %s)", sourceExpr, targetType),
					CurrentProductID: file.DsProductID,
				})
			}
		}
	}

	return findings, nil
}

// checkSelectAfterSetRowcount проверяет, что после SET ROWCOUNT N (N != 0)
// SELECT-присвоения в переменные и INSERT...SELECT имеют ORDER BY.
func (r *Runner) checkSelectAfterSetRowcount(ctx context.Context, parsed *sqlparser.ParseResult, file *indexedFile) ([]Finding, error) {
	_ = ctx
	findings := make([]Finding, 0)
	seen := make(map[string]struct{})

	rowcountActive := false

	for _, fragment := range parsed.Fragments {
		if fragment == nil {
			continue
		}
		queryText := fragment.QueryText
		lower := strings.ToLower(queryText)

		// Отслеживаем SET ROWCOUNT
		rowcountMatches := reSetRowcount.FindAllStringSubmatch(lower, -1)
		for _, m := range rowcountMatches {
			if len(m) < 2 {
				continue
			}
			n := strings.TrimSpace(m[1])
			if n == "0" {
				rowcountActive = false
			} else {
				rowcountActive = true
			}
		}

		if !rowcountActive {
			continue
		}

		// Проверяем SELECT @var = expr FROM ... без ORDER BY
		if hasOrderBy(lower) {
			continue
		}

		// Case 1: SELECT @var = field FROM ...
		if stmt, ok := parseSelectAssignStatement(queryText); ok {
			for _, assign := range stmt.Assignments {
				if containsColumnRef(assign.Expression) {
					key := fmt.Sprintf("%d|%s|%s", fragment.LineNumber, assign.TargetVariable, assign.Expression)
					if _, exists := seen[key]; exists {
						continue
					}
					seen[key] = struct{}{}
					findings = append(findings, Finding{
						Rule:             RuleSelectAfterSetRowcount,
						Severity:         SeverityPostgreReq,
						Message:          fmt.Sprintf("SELECT %s = %s после SET ROWCOUNT без ORDER BY — результат недетерминирован", assign.TargetVariable, assign.Expression),
						File:             file.Path,
						Line:             fragment.LineNumber,
						Object:           fmt.Sprintf("SELECT %s = %s", assign.TargetVariable, assign.Expression),
						CurrentProductID: file.DsProductID,
					})
				}
			}
			continue
		}

		// Case 2: INSERT INTO ... SELECT ... FROM ... без ORDER BY
		if isInsertSelectFragment(queryText) {
			selectExpr := extractInsertSelectExpr(stripCTEPreambleText(queryText))
			if selectExpr != "" && containsColumnRef(selectExpr) {
				key := fmt.Sprintf("%d|%s", fragment.LineNumber, selectExpr)
				if _, exists := seen[key]; exists {
					continue
				}
				seen[key] = struct{}{}
				findings = append(findings, Finding{
					Rule:             RuleSelectAfterSetRowcount,
					Severity:         SeverityPostgreReq,
					Message:          "INSERT...SELECT после SET ROWCOUNT без ORDER BY — результат недетерминирован",
					File:             file.Path,
					Line:             fragment.LineNumber,
					Object:           "INSERT...SELECT",
					CurrentProductID: file.DsProductID,
				})
			}
		}
	}

	return findings, nil
}

// checkAliasWhenUsingUnion проверяет, что при использовании ORDER BY после
// SELECT-ов объединённых UNION, все имена из ORDER BY содержатся в алиасах
// первого SELECT.
func (r *Runner) checkAliasWhenUsingUnion(ctx context.Context, parsed *sqlparser.ParseResult, file *indexedFile) ([]Finding, error) {
	_ = ctx
	findings := make([]Finding, 0)
	seen := make(map[string]struct{})

	for _, fragment := range parsed.Fragments {
		if fragment == nil {
			continue
		}
		queryText := strings.TrimSpace(stripCTEPreambleText(fragment.QueryText))
		lower := strings.ToLower(queryText)

		// Проверяем только если есть UNION на top-level
		if !containsTopLevelUnion(lower) {
			continue
		}

		// Проверяем только если есть ORDER BY на top-level
		if !hasOrderBy(lower) {
			continue
		}

		// Извлекаем первый SELECT (от начала до первого UNION)
		firstSelect, ok := extractFirstSelectBeforeUnion(queryText)
		if !ok {
			continue
		}

		// Извлекаем имена колонок первого SELECT
		firstSelectNames := extractSelectColumnNames(firstSelect)
		if len(firstSelectNames) == 0 {
			continue
		}

		// Извлекаем колонки из ORDER BY
		orderByCols := extractOrderByColumns(queryText)
		if len(orderByCols) == 0 {
			continue
		}

		// Проверяем каждую колонку ORDER BY
		for _, col := range orderByCols {
			colTrimmed := strings.TrimSpace(col)
			if colTrimmed == "" {
				continue
			}
			// Порядковый номер — всегда валиден
			if isNumericLiteral(colTrimmed) {
				continue
			}
			// Убираем квалификацию (alias.col → col)
			if dotIdx := strings.LastIndex(colTrimmed, "."); dotIdx >= 0 {
				colTrimmed = colTrimmed[dotIdx+1:]
			}
			colLower := strings.ToLower(strings.TrimSpace(colTrimmed))
			if _, exists := firstSelectNames[colLower]; !exists {
				key := fmt.Sprintf("%d|%s", fragment.LineNumber, colTrimmed)
				if _, exists := seen[key]; exists {
					continue
				}
				seen[key] = struct{}{}
				findings = append(findings, Finding{
					Rule:             RuleAliasWhenUsingUnion,
					Severity:         SeverityPostgreReq,
					Message:          fmt.Sprintf("Колонка ORDER BY '%s' отсутствует в алиасах первого SELECT при использовании UNION", colTrimmed),
					File:             file.Path,
					Line:             fragment.LineNumber,
					Object:           colTrimmed,
					CurrentProductID: file.DsProductID,
				})
			}
		}
	}

	return findings, nil
}
