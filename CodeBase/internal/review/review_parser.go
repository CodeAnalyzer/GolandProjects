package review

import (
	"regexp"
	"sort"
	"strings"
	"unicode"
	"unicode/utf8"

	sqlparser "github.com/codebase/internal/parser/sql"
)

var (
	// conditionNewStmtRe определяет начало нового SQL-оператора для прерывания условия WHERE/ON/HAVING.
	conditionNewStmtRe = regexp.MustCompile(`(?i)^\s*;?\s*(?:select|update|delete|insert|with)\b`)

	// dmlParserRegexes используются парсерами DML-операторов.
	reParserUpdateSet    = regexp.MustCompile(`(?is)^update\s+` + sqlparser.QualifiedIdentPrefixPattern + sqlparser.QualifiedIdentLastCapture + `(?:\s+(?:as\s+)?(` + sqlparser.IdentSegmentPattern + `))?\s+set\s+(.+)$`)
	reParserSelectAssign = regexp.MustCompile(`(?is)^\s*(@[A-Za-z_][A-Za-z0-9_]*)\s*=\s*(.+)$`)

	// cursorParserRegexes используются парсерами курсоров.
	reParserFetchIntoPrefix    = regexp.MustCompile(`(?is)(?:__fetch_next__|fetch)(?:\s+next)?(?:\s+from)?\s+([a-z_#][a-z0-9_#]*)\s+into\s+`)
	reParserFetchIntoVar       = regexp.MustCompile(`(?is)^\s*(@[A-Za-z_][A-Za-z0-9_]*)\s*$`)
	reParserCursorExplicitDecl = regexp.MustCompile(`(?is)^declare\s+([a-z_#][a-z0-9_#]*)\s+(?:insensitive\s+)?cursor\s+for\s*(.*)$`)
	reParserCursorMacroDecl    = regexp.MustCompile(`(?is)^__declare_cursor__\s*\(\s*([a-z_#][a-z0-9_#]*)\s*\)\s*(.*)$`)
	reParserCursorDealloc      = regexp.MustCompile(`(?is)^(?:__deallocate_cursor__|deallocate(?:\s+cursor)?)\s+([a-z_#][a-z0-9_#]*)`)
	// reParserFetchCursorStart детектирует начало оператора FETCH без
	// требования INTO в той же строке: формы `__FETCH_NEXT__ c` / `into @A`
	// разбираются сбором строк оператора.
	reParserFetchCursorStart = regexp.MustCompile(`(?is)^\s*(?:__fetch_next__|fetch(?:\s+next)?(?:\s+from)?)\s+[a-z_#][a-z0-9_#]*`)

	// aliasMapRegexes используются при построении map алиасов таблиц.
	reParserAliasFromJoin        = regexp.MustCompile(`(?is)\b(?:from|join)\s+(` + sqlparser.IdentSegmentPattern + `(?:\s*\.\s*` + sqlparser.IdentSegmentPattern + `)*)(?:\s+(?:as\s+)?(` + sqlparser.IdentSegmentPattern + `))?`)
	reParserAliasFromJoinNoAlias = regexp.MustCompile(`(?is)\b(?:from|join)\s+(` + sqlparser.IdentSegmentPattern + `(?:\s*\.\s*` + sqlparser.IdentSegmentPattern + `)*)(?:\s|$)`)

	// statementBoundaryRegexes используются в hasStatementEnded.
	// Курсорные open/fetch/close/deallocate и макро-литералы Diasoft
	// (__DECLARE_CURSOR__/__FETCH_NEXT__/__DEALLOCATE_CURSOR__) — операторы
	// T-SQL: без них оператор перед курсорным блоком поглощает fetch-списки.
	// \b-границы не накрывают макро-литералы сами по себе (_ — word-символ),
	// поэтому они перечислены явно; @-переменные маскируются перед матчем
	// (см. hasStatementEnded), иначе \bclose\b матчит @Close.
	reParserStmtBoundary = regexp.MustCompile(`(?i)([;]|\b(?:go|begin|if|while|declare|exec|execute|return|open|fetch|close|deallocate)\b|\b__DECLARE_CURSOR__\b|\b__FETCH_NEXT__\b|\b__DEALLOCATE_CURSOR__\b)`)
	reParserStmtEnd      = regexp.MustCompile(`(?i)^end(?:\s|;|$)`)
	reParserBlockBegin   = regexp.MustCompile(`(?i)\b(begin|if|while|declare)\b`)
	reParserSelectStart  = regexp.MustCompile(`(?i)^\s*select\b`)

	// execArgRegexes используются парсером аргументов exec.
	reParserExecOut = regexp.MustCompile(`(?i)\s+\b(out(?:put)?)\b\s*$`)

	// caseAssignRegexes используются при парсинге присваиваний в CASE.
	reParserCaseBranchAssign = regexp.MustCompile(`(?i)(?:then|else)\s+(@[A-Za-z_][A-Za-z0-9_]*)\s*=`)

	// columnRefRegexes используются при извлечении ссылок на колонки/алиасы.
	reParserCommentSingleLineC   = regexp.MustCompile(`//[^\n]*`)
	reParserCommentSingleLineSQL = regexp.MustCompile(`--[^\n]*`)
	reParserCommentBlock         = regexp.MustCompile(`(?s)/\*.*?\*/`)
	reParserQualifiedRef         = regexp.MustCompile(`(?i)(?:` + sqlparser.IdentSegmentPattern + `)[ \t]*\.[ \t]*(?:` + sqlparser.IdentSegmentPattern + `)`)
	reParserAtVar                = regexp.MustCompile(`(?i)@@?[a-z_][a-z0-9_]*`)
	reParserStringLiteral        = regexp.MustCompile(`'[^']*'`)
	reParserNumberLiteral        = regexp.MustCompile(`\b\d+(\.\d+)?\b`)
	reParserIndexMacro           = regexp.MustCompile(`(?i)\bM_\w+_INDEX\s*\([^)]*\)`)
	reParserIdentifier           = regexp.MustCompile(`(?i)(` + sqlparser.IdentSegmentPattern + `)`)
	reParserTopN                 = regexp.MustCompile(`(?i)^\s*top\s+\d+\s+`)
	// reParserSelectTopPrefix распознаёт ведущий модификатор TOP с необязательными
	// PERCENT / WITH TIES и выражением в скобках (@n). Используется при снятии
	// неявного алиаса, чтобы не принять реальную колонку за алиас.
	reParserSelectTopPrefix = regexp.MustCompile(`(?i)^top\s+(?:\(\s*@?[a-z_][a-z0-9_]*\s*\)|\d+)(?:\s+percent)?(?:\s+with\s+ties)?\s+`)
	// reParserSelectAssignAlias распознаёт assignment-style алиас столбца
	// в списке выборки T-SQL: `alias = expression`. LHS — плейн-идентификатор,
	// поэтому `@var = ...` и `case when a = b` сюда не попадают.
	reParserSelectAssignAlias = regexp.MustCompile(`(?is)^\s*([a-z_][a-z0-9_]*)\s*=\s*(.+)$`)
	// reParserPreprocessorDirective удаляет строки препроцессора (#ifdef/#else/#endif
	// и т.п.) с их аргументами — они не являются ссылками на столбцы.
	reParserPreprocessorDirective = regexp.MustCompile(`(?im)^[ \t]*#[ \t]*(?:ifdef|ifndef|else|elif|endif|define|undef|include)\b[^\n]*`)
	// reParserDeletePTableMacro удаляет вызовы макросов управления p-таблицами
	// вместе с аргументом-именем таблицы (не колонкой).
	reParserDeletePTableMacro = regexp.MustCompile(`(?i)\bM_DELETE_PTABLE(?:_SPID_INDEX|_INDEX)?\s*\([^)]*\)`)
	reParserAsAlias           = regexp.MustCompile(`(?i)\bas\s+([a-z_][a-z0-9_]*)\s*$`)
	reParserIdentifierOnly    = regexp.MustCompile(`(?i)^[a-z_][a-z0-9_]*$`)
	reParserOrderAscDesc      = regexp.MustCompile(`(?i)\s+(asc|desc)\s*$`)

	reParserMacro = regexp.MustCompile(`(?i)\bM_\w+\b`)

	// reParserFuncCall — удаляет имя функции перед открывающей скобкой (stuff(...) -> (...))
	reParserFuncCall = regexp.MustCompile(`(?i)\b[a-z_][a-z0-9_]*\s*\(`)
)

func parseUpdateSetStatement(queryText string) (updateSetStatement, bool) {
	text := strings.TrimSpace(queryText)
	if text == "" {
		return updateSetStatement{}, false
	}
	pre := parseCTEPreamble(text)
	if pre.HasCTE {
		text = strings.TrimSpace(pre.Rest)
		if text == "" {
			return updateSetStatement{}, false
		}
	}
	m := reParserUpdateSet.FindStringSubmatch(text)
	if len(m) != 4 {
		return updateSetStatement{}, false
	}

	targetTable := normalizeQualifiedPreserve(m[1])
	targetAlias := normalizeQualifiedPreserve(m[2])
	remainder := strings.TrimSpace(m[3])
	if targetTable == "" || remainder == "" {
		return updateSetStatement{}, false
	}

	fromPos := findTopLevelKeywordPosition(remainder, "from")
	wherePos := findTopLevelKeywordPosition(remainder, "where")

	setPart := remainder
	fromClause := ""
	if fromPos >= 0 {
		setPart = strings.TrimSpace(remainder[:fromPos])
		fromStart := fromPos + len("from")
		fromEnd := len(remainder)
		if wherePos > fromPos {
			fromEnd = wherePos
		}
		fromClause = strings.TrimSpace(remainder[fromStart:fromEnd])
	} else if wherePos >= 0 {
		setPart = strings.TrimSpace(remainder[:wherePos])
	}

	parts := splitTopLevelCSV(setPart)
	assignments := make([]updateAssignment, 0, len(parts))
	for _, part := range parts {
		eqIdx := strings.Index(part, "=")
		if eqIdx <= 0 {
			continue
		}
		target := strings.TrimSpace(part[:eqIdx])
		expression := strings.TrimSpace(part[eqIdx+1:])
		if target == "" || expression == "" {
			continue
		}
		assignments = append(assignments, updateAssignment{Target: target, Expression: expression})
	}
	if len(assignments) == 0 {
		return updateSetStatement{}, false
	}

	return updateSetStatement{
		TargetTable: targetTable,
		TargetAlias: targetAlias,
		Assignments: assignments,
		FromClause:  fromClause,
	}, true
}

func hasPrefixFold(s, prefix string) bool {
	if len(s) < len(prefix) {
		return false
	}
	return strings.EqualFold(s[:len(prefix)], prefix)
}

func findTopLevelKeywordPosition(text string, keyword string) int {
	parenDepth := 0
	caseDepth := 0
	for i := 0; i < len(text); i++ {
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
		if parenDepth == 0 && caseDepth == 0 && hasPrefixFold(text[i:], keyword) && isWordBoundary(text, i-1) && isWordBoundary(text, i+len(keyword)) {
			return i
		}
	}
	return -1
}

// insertHead — разобранная шапка INSERT: цель, явный список колонок (если
// есть) и позиция хвоста (SELECT/VALUES/...).
type insertHead struct {
	Target     string
	Columns    []string
	HasColumns bool
	TailPos    int
}

// parseInsertHead разбирает INSERT [INTO] target [hint...] [(cols)].
// Хинты WITH (...) и макро-хинты M_* пропускаются; группа скобок после них
// считается списком колонок. M_WITH_ROWLOCK(cols) трактуется как список
// колонок внутри макро-хинта (историческая форма Diasoft).
func parseInsertHead(text string, insertPos int) (insertHead, bool) {
	var result insertHead
	if insertPos < 0 || insertPos+len("insert") > len(text) {
		return result, false
	}
	p := insertPos + len("insert")
	p = skipSQLWSAndComments(text, p)
	if keywordAtFold(text, p, "into") {
		p = skipSQLWSAndComments(text, p+len("into"))
	}
	rawTarget, targetEnd, ok := readQualifiedSQLIdentifierAt(text, p)
	if !ok {
		return result, false
	}
	result.Target = normalizeQualifiedPreserve(rawTarget)
	if result.Target == "" {
		return result, false
	}
	p = skipSQLWSAndComments(text, targetEnd)

	for p < len(text) {
		if keywordAtFold(text, p, "with") {
			q := skipSQLWSAndComments(text, p+len("with"))
			if q < len(text) && text[q] == '(' {
				end, closed := skipBalancedParens(text, q)
				if !closed {
					return result, false
				}
				p = skipSQLWSAndComments(text, end)
				continue
			}
			break
		}
		if (text[p] == 'm' || text[p] == 'M') && p+1 < len(text) && text[p+1] == '_' {
			rawMacro, macroEnd, _, macroOK := readSQLIdentifierAt(text, p)
			if macroOK {
				lowerMacro := strings.ToLower(rawMacro)
				q := skipSQLWSAndComments(text, macroEnd)
				if lowerMacro == "m_with_rowlock" && q < len(text) && text[q] == '(' {
					end, closed := skipBalancedParens(text, q)
					if !closed {
						return result, false
					}
					cols := splitTopLevelCSV(text[q+1 : end-1])
					normalized := make([]string, 0, len(cols))
					for _, col := range cols {
						if n := normalizeQualifiedPreserve(col); n != "" {
							normalized = append(normalized, n)
						}
					}
					result.Columns = normalized
					result.HasColumns = len(normalized) > 0
					p = skipSQLWSAndComments(text, end)
					break
				}
				if strings.HasSuffix(lowerMacro, "_index") && q < len(text) && text[q] == '(' {
					end, closed := skipBalancedParens(text, q)
					if !closed {
						return result, false
					}
					p = skipSQLWSAndComments(text, end)
					continue
				}
				p = q
				continue
			}
		}
		if text[p] == '(' {
			end, closed := skipBalancedParens(text, p)
			if !closed {
				break
			}
			cols := splitTopLevelCSV(text[p+1 : end-1])
			normalized := make([]string, 0, len(cols))
			for _, col := range cols {
				if n := normalizeQualifiedPreserve(col); n != "" {
					normalized = append(normalized, n)
				}
			}
			result.Columns = normalized
			result.HasColumns = len(normalized) > 0
			p = skipSQLWSAndComments(text, end)
			break
		}
		break
	}
	result.TailPos = skipSQLWSAndComments(text, p)
	return result, true
}

// parseInsertValuesStatement разбирает однострочный INSERT ... (cols) VALUES (...)
// с поддержкой квотированных имён и хинтов WITH (...).
func parseInsertValuesStatement(text string) (string, []string, []string, bool) {
	lower := strings.ToLower(text)
	insertPos := findKeywordPosition(lower, "insert")
	if insertPos < 0 {
		return "", nil, nil, false
	}
	head, ok := parseInsertHead(text, insertPos)
	if !ok || !head.HasColumns || len(head.Columns) == 0 {
		return "", nil, nil, false
	}
	tail := text[head.TailPos:]
	if !hasPrefixFold(strings.TrimSpace(tail), "values") {
		return "", nil, nil, false
	}
	p := skipSQLWSAndComments(tail, len("values"))
	if p >= len(tail) || tail[p] != '(' {
		return "", nil, nil, false
	}
	end, closed := skipBalancedParens(tail, p)
	if !closed {
		return "", nil, nil, false
	}
	values := splitTopLevelCSV(tail[p+1 : end-1])
	return head.Target, head.Columns, values, true
}

func parseInsertSelectStatement(queryText string) (insertSelectStatement, bool) {
	text := strings.TrimSpace(queryText)
	if text == "" {
		return insertSelectStatement{}, false
	}
	pre := parseCTEPreamble(text)
	if pre.HasCTE {
		text = strings.TrimSpace(pre.Rest)
		if text == "" {
			return insertSelectStatement{}, false
		}
	}
	lower := strings.ToLower(text)
	insertPos := findKeywordPosition(lower, "insert")
	if insertPos != 0 {
		return insertSelectStatement{}, false
	}
	head, ok := parseInsertHead(text, insertPos)
	if !ok || !head.HasColumns || len(head.Columns) == 0 {
		return insertSelectStatement{}, false
	}
	tail := strings.TrimSpace(text[head.TailPos:])
	if !hasPrefixFold(tail, "select") {
		return insertSelectStatement{}, false
	}
	fromPos := findTopLevelKeywordPosition(tail, "from")
	if fromPos < 0 {
		return insertSelectStatement{}, false
	}
	selectExpressions := splitTopLevelCSV(strings.TrimSpace(tail[len("select"):fromPos]))
	if len(selectExpressions) == 0 {
		return insertSelectStatement{}, false
	}
	return insertSelectStatement{
		TargetTable:       head.Target,
		TargetColumns:     head.Columns,
		SelectExpressions: selectExpressions,
		FromClause:        strings.TrimSpace(tail[fromPos:]),
	}, true
}

func parseSelectAssignStatement(queryText string) (selectAssignStatement, bool) {
	text := strings.TrimSpace(queryText)
	if text == "" {
		return selectAssignStatement{}, false
	}
	pre := parseCTEPreamble(text)
	if pre.HasCTE {
		text = strings.TrimSpace(pre.Rest)
		if text == "" {
			return selectAssignStatement{}, false
		}
	}
	lower := strings.ToLower(text)
	if !strings.HasPrefix(lower, "select") {
		return selectAssignStatement{}, false
	}

	fromPos := findTopLevelKeywordPosition(text, "from")
	var selectPart, fromClause string
	if fromPos < 0 {
		selectPart = strings.TrimSpace(text[len("select"):])
		fromClause = ""
	} else {
		selectPart = strings.TrimSpace(text[len("select"):fromPos])
		fromClause = strings.TrimSpace(text[fromPos:])
	}

	if selectPart == "" {
		return selectAssignStatement{}, false
	}

	parts := splitTopLevelCSV(selectPart)
	assignments := make([]selectAssignment, 0, len(parts))
	for _, part := range parts {
		m := reParserSelectAssign.FindStringSubmatch(strings.TrimSpace(part))
		if len(m) != 3 {
			continue
		}
		targetVariable := strings.TrimSpace(m[1])
		expression := strings.TrimSpace(m[2])
		if targetVariable == "" || expression == "" {
			continue
		}
		assignments = append(assignments, selectAssignment{TargetVariable: targetVariable, Expression: expression})
	}

	if len(assignments) == 0 {
		return selectAssignStatement{}, false
	}

	return selectAssignStatement{Assignments: assignments, FromClause: fromClause}, true
}

// stripCommentsFromText удаляет из текста SQL однострочные (--) и блочные
// (/* */) комментарии построчно, перенося inBlock-состояние между строками.
// Строки не удаляются и не сливаются (склейка через \n), поэтому нумерация
// строк сохраняется; \r в конце строк CRLF-текста остаётся внутри «строк»
// (теряется только хвост комментария после --, включая его \r).
func stripCommentsFromText(text string) string {
	lines := strings.Split(text, "\n")
	result := make([]string, len(lines))
	inBlock := false
	for i, line := range lines {
		var stripped string
		stripped, inBlock = stripLineComments(line, inBlock)
		result[i] = stripped
	}
	return strings.Join(result, "\n")
}

func parseFetchIntoStatement(queryText string) (fetchIntoStatement, bool) {
	// Комментарии стриппятся до разбора: хвостовой -- или /* */ после
	// переменной не должен отбрасывать её (анкорный reParserFetchIntoVar
	// не допускает текста после переменной). Единая точка для обоих путей:
	// fragment-level вызовы правил и file-level сборка parseAllFetchIntoStatements.
	text := strings.TrimSpace(stripCommentsFromText(queryText))
	if text == "" {
		return fetchIntoStatement{}, false
	}

	loc := reParserFetchIntoPrefix.FindStringSubmatchIndex(text)
	if len(loc) < 4 {
		return fetchIntoStatement{}, false
	}

	cursorName := strings.TrimSpace(text[loc[2]:loc[3]])
	if cursorName == "" {
		return fetchIntoStatement{}, false
	}

	variablesPart := text[loc[1]:]
	if boundary := findFetchIntoTailBoundary(variablesPart); boundary >= 0 {
		variablesPart = variablesPart[:boundary]
	}
	variablesPart = strings.TrimSpace(variablesPart)
	if variablesPart == "" {
		return fetchIntoStatement{}, false
	}

	parts := splitTopLevelCSV(variablesPart)
	variables := make([]string, 0, len(parts))
	for _, part := range parts {
		match := reParserFetchIntoVar.FindStringSubmatch(strings.TrimSpace(part))
		if len(match) != 2 {
			continue
		}
		variables = append(variables, strings.TrimSpace(match[1]))
	}

	if len(variables) == 0 {
		return fetchIntoStatement{}, false
	}

	return fetchIntoStatement{CursorName: cursorName, Variables: variables}, true
}

func findFetchIntoTailBoundary(value string) int {
	if strings.TrimSpace(value) == "" {
		return -1
	}

	// Построчный скан по белому списку продолжений (RE2 без lookahead не
	// позволяет выразить «строка не матчит ^[@,]» одним регэкспом): первая
	// строка после хвоста строки с into, не являющаяся продолжением списка
	// переменных, — граница; пустые (после стрипа комментариев) строки
	// прозрачны и список не прерывают. Первая строка всегда остаётся частью
	// списка (same-line хвост — Non-Goal): variablesPart никогда не начинается
	// с пустой строки, потому что жадный \s+ в reParserFetchIntoPrefix
	// забирает все переводы строк сразу после into.
	offset := 0
	for lineIndex, line := range strings.Split(value, "\n") {
		if lineIndex > 0 && !isFetchVariablesContinuationLine(line) {
			return offset
		}
		offset += len(line) + 1
	}
	return -1
}

// parseCursorDeclarations возвращает декларации курсоров упорядоченным списком
// в порядке следования по файлу: при переобъявлении (DECLARE → DEALLOCATE →
// DECLARE того же имени) каждая жизнь остаётся отдельной записью с номером
// строки. Name-set представление (последняя декларация имени выигрывает)
// строится поверх через cursorDeclarationSet.
func parseCursorDeclarations(content string) []cursorDeclaration {
	result := make([]cursorDeclaration, 0)
	if strings.TrimSpace(content) == "" {
		return result
	}

	content = strings.ReplaceAll(content, "\r\n", "\n")
	content = strings.ReplaceAll(content, "\r", "\n")
	lines := strings.Split(content, "\n")

	for i := 0; i < len(lines); i++ {
		trimmed := strings.TrimSpace(lines[i])
		if trimmed == "" {
			continue
		}

		var (
			cursorName string
			remainder  string
			matched    bool
		)

		if m := reParserCursorExplicitDecl.FindStringSubmatch(trimmed); len(m) == 3 {
			cursorName = strings.TrimSpace(m[1])
			remainder = strings.TrimSpace(m[2])
			matched = true
		} else if m := reParserCursorMacroDecl.FindStringSubmatch(trimmed); len(m) == 3 {
			cursorName = strings.TrimSpace(m[1])
			remainder = strings.TrimSpace(m[2])
			matched = true
		}

		if !matched || cursorName == "" {
			continue
		}

		// Строка декларации фиксируется до цикла продолжений, мутирующего i.
		declLine := i + 1

		statementLines := make([]string, 0)
		if remainder != "" {
			statementLines = append(statementLines, remainder)
		}

		j := i + 1
		inBlock := false
		for ; j < len(lines); j++ {
			nextLine := strings.TrimSpace(lines[j])
			if isCursorDeclarationBoundary(nextLine) {
				break
			}
			stripped, newInBlock := stripLineComments(lines[j], inBlock)
			inBlock = newInBlock
			statementLines = append(statementLines, stripped)
		}
		i = j - 1

		queryText := strings.TrimSpace(strings.Join(statementLines, " "))
		if queryText == "" {
			continue
		}

		// Декларация фиксируется даже когда SELECT не разбирается (например,
		// `select 1` без FROM): строка декларации — граница жизни курсора для
		// позиционных окон и name-set. Правила, сравнивающие аритмету,
		// пропускают декларации с пустыми SelectExpressions (арность неизвестна).
		selectStmt, _ := parseSelectSourceStatement(queryText)
		cteTables := resolveCTEBaseTables(parseCTEPreamble(queryText))

		result = append(result, cursorDeclaration{
			CursorName:        cursorName,
			SelectExpressions: selectStmt.SelectExpressions,
			FromClause:        selectStmt.FromClause,
			CTETables:         cteTables,
			Line:              declLine,
		})
	}

	return result
}

// cursorDeclarationSet строит name-set представление деклараций (последняя
// декларация имени выигрывает) для name-set потребителей вроде
// isTableExistsNoiseName, которым позиционность не нужна.
func cursorDeclarationSet(decls []cursorDeclaration) map[string]cursorDeclaration {
	result := make(map[string]cursorDeclaration, len(decls))
	for _, decl := range decls {
		result[normalizeIdentifier(decl.CursorName)] = decl
	}
	return result
}

// nearestCursorDeclaration возвращает ближайшую декларацию курсора name,
// расположенную не ниже строки line (последняя декларация с decl.Line <= line).
// FETCH, выше которого нет декларации, сопоставлению не подлежит.
func nearestCursorDeclaration(decls []cursorDeclaration, name string, line int) (cursorDeclaration, bool) {
	key := normalizeIdentifier(name)
	result := cursorDeclaration{}
	found := false
	for _, decl := range decls {
		if normalizeIdentifier(decl.CursorName) != key || decl.Line > line {
			continue
		}
		result = decl
		found = true
	}
	return result, found
}

func parseDeallocateStatements(content string) []deallocateStatement {
	result := make([]deallocateStatement, 0)
	if strings.TrimSpace(content) == "" {
		return result
	}

	content = strings.ReplaceAll(content, "\r\n", "\n")
	content = strings.ReplaceAll(content, "\r", "\n")
	lines := strings.Split(content, "\n")

	for i, line := range lines {
		trimmed := strings.TrimSpace(line)
		if trimmed == "" {
			continue
		}
		if m := reParserCursorDealloc.FindStringSubmatch(trimmed); len(m) == 2 {
			result = append(result, deallocateStatement{CursorName: strings.TrimSpace(m[1]), Line: i + 1})
		}
	}
	return result
}

// parseAllFetchIntoStatements собирает все операторы FETCH ... INTO файла
// упорядоченным списком со спаном строк. Строки оператора накапливаются до
// границы нового оператора (isCursorDeclarationBoundary) и прогоняются через
// parseFetchIntoStatement, поэтому формы с INTO на следующей строке
// (`__FETCH_NEXT__ c` / `into @A`) тоже распознаются. LineEnd — последняя
// строка с вхождением переменной, включая упоминание в комментарии:
// skip-спан не сжимается (комментарий-упоминание не должен становиться
// находкой varUseAfterCursor), строки-границы в спан не входят.
func parseAllFetchIntoStatements(content string) []fetchStatement {
	result := make([]fetchStatement, 0)
	if strings.TrimSpace(content) == "" {
		return result
	}

	content = strings.ReplaceAll(content, "\r\n", "\n")
	content = strings.ReplaceAll(content, "\r", "\n")
	lines := strings.Split(content, "\n")

	for i := 0; i < len(lines); i++ {
		trimmed := strings.TrimSpace(lines[i])
		if trimmed == "" {
			continue
		}

		if !reParserFetchCursorStart.MatchString(trimmed) {
			continue
		}

		// Строка FETCH фиксируется до цикла сбора продолжений, мутирующего i.
		lineStart := i + 1

		// Собираем строки оператора до границы нового оператора: строка,
		// начинающая новый SQL-оператор (select/set/exec/...), завершает
		// FETCH — иначе переменные и LineEnd захватят следующий оператор.
		// Граница определяется по стрипнутой копии строки с переносом
		// inBlock между строками: строка внутри многострочного /* */,
		// начинающаяся с ключевого слова оператора, границей не является.
		// В statementLines кладётся сырая строка (спаны FETCH не сжимаются:
		// комментарий-упоминание переменной остаётся под skip-спаном),
		// включая пустые и чисто-комментарные — индекс k соответствует
		// физической строке lineStart+k.
		// inBlock инициализируется по первой строке оператора: /* на ней
		// открывает блочный комментарий для последующих строк.
		_, inBlock := stripLineComments(lines[i], false)
		statementLines := []string{lines[i]}
		j := i + 1
		for ; j < len(lines); j++ {
			stripped, nextInBlock := stripLineComments(lines[j], inBlock)
			strippedTrimmed := strings.TrimSpace(stripped)
			if strippedTrimmed != "" &&
				(isCursorDeclarationBoundary(strippedTrimmed) || isFetchStatementStopLine(strippedTrimmed)) {
				break
			}
			inBlock = nextInBlock
			statementLines = append(statementLines, lines[j])
		}
		i = j - 1

		// Строки соединяются через \n: parseFetchIntoStatement обрезает хвост
		// по findFetchIntoTailBoundary, который ищет перевод строки.
		stmt, ok := parseFetchIntoStatement(strings.Join(statementLines, "\n"))
		if !ok {
			continue
		}

		result = append(result, fetchStatement{
			CursorName: stmt.CursorName,
			Variables:  stmt.Variables,
			LineStart:  lineStart,
			LineEnd:    fetchVariablesLineEnd(statementLines, lineStart, stmt.Variables),
		})
	}
	return result
}

// fetchVariablesLineEnd возвращает номер последней строки спана, содержащей
// вхождение одной из переменных FETCH (по сырой строке, включая упоминание
// в комментарии — skip-спан не сжимается). Строка-граница и не-переменные
// строки в спан не входят, иначе skip-спаны скроют реальные использования.
func fetchVariablesLineEnd(statementLines []string, lineStart int, variables []string) int {
	for k := len(statementLines) - 1; k >= 0; k-- {
		lowerLine := strings.ToLower(statementLines[k])
		for _, v := range variables {
			if containsWord(lowerLine, strings.ToLower(v)) {
				return lineStart + k
			}
		}
	}
	return lineStart
}

// fetchIntoStatementLine вычисляет номер строки FETCH внутри фрагмента:
// fragment.LineNumber может указывать на склеенный с FETCH оператор (open),
// поэтому строка определяется по смещению префикса FETCH в тексте фрагмента.
// Префикс ищется по стрипнутому от комментариев тексту (стриппинг сохраняет
// количество \n): phantom-FETCH в комментарии выше реального оператора
// не смещает строку относительно реально разобранного оператора.
func fetchIntoStatementLine(queryText string, fragmentLine int) int {
	strippedText := stripCommentsFromText(queryText)
	loc := reParserFetchIntoPrefix.FindStringSubmatchIndex(strippedText)
	if len(loc) < 4 {
		return fragmentLine
	}
	return fragmentLine + strings.Count(strippedText[:loc[0]], "\n")
}

func parseSelectSourceStatement(queryText string) (insertSelectStatement, bool) {
	text := strings.TrimSpace(queryText)
	if text == "" {
		return insertSelectStatement{}, false
	}
	pre := parseCTEPreamble(text)
	if pre.HasCTE {
		text = strings.TrimSpace(pre.Rest)
		if text == "" {
			return insertSelectStatement{}, false
		}
	}
	lower := strings.ToLower(text)
	if !strings.HasPrefix(lower, "select") {
		return insertSelectStatement{}, false
	}

	// Граница SELECT-части — первый top-level from либо union, что раньше:
	// при UNION арность и выражения спаривания определяются по первой ветке,
	// а from может лежать только во второй (select @Perc, @Date union
	// select PrcValue, PrcDate from pX). Отсутствие обоих ключей —
	// декларация не распознаётся.
	fromPos := findTopLevelKeywordPosition(text, "from")
	unionPos := findTopLevelKeywordPosition(text, "union")
	boundary := fromPos
	if unionPos >= 0 && (fromPos < 0 || unionPos < fromPos) {
		boundary = unionPos
	}
	if boundary < 0 {
		return insertSelectStatement{}, false
	}

	selectPart := strings.TrimSpace(text[len("select"):boundary])
	fromClause := strings.TrimSpace(text[boundary:])
	if selectPart == "" || fromClause == "" {
		return insertSelectStatement{}, false
	}

	items := splitTopLevelCSV(selectPart)
	if len(items) == 0 {
		return insertSelectStatement{}, false
	}

	return insertSelectStatement{SelectExpressions: items, FromClause: fromClause}, true
}

func isCursorDeclarationBoundary(line string) bool {
	trimmed := strings.TrimSpace(strings.ToLower(line))
	if trimmed == "" {
		return false
	}

	keywords := []string{"open", "fetch", "__fetch_next__", "close", "deallocate", "__deallocate_cursor__", "declare", "__declare_cursor__", "if", "while", "return", "begin", "end", "go"}
	for _, kw := range keywords {
		if strings.HasPrefix(trimmed, kw+" ") || strings.HasPrefix(trimmed, kw+"\t") || strings.HasPrefix(trimmed, kw+"(") || trimmed == kw {
			return true
		}
	}

	return false
}

// isFetchVariablesContinuationLine сообщает, что строка может быть
// продолжением списка переменных FETCH ... INTO: пустая строка (в том числе
// ставшая пустой после стрипа комментариев — закомментированная переменная)
// прозрачна и список не прерывает; непустая обязана начинаться с @-переменной
// или запятой (разделитель, перенесённый на новую строку). Любая иная строка —
// начало нового оператора (standalone-вызов макроса M_*, профайлера
// PROFILE_TIME_*, функции или SQL-ключевое слово) и завершает список.
// Сама тримит строку.
func isFetchVariablesContinuationLine(line string) bool {
	trimmed := strings.TrimSpace(line)
	if trimmed == "" {
		return true
	}
	return strings.HasPrefix(trimmed, "@") || strings.HasPrefix(trimmed, ",")
}

// isFetchStatementStopLine определяет строку, начинающую новый SQL-оператор:
// сбор строк FETCH ... INTO останавливается на ней, чтобы переменные и спан
// строк не захватывали следующий оператор. Белый список продолжений:
// заголовок into (многострочная форма `fetch c` / `into @A, @B`) или строка
// списка переменных (@-переменная либо запятая после trim, включая
// прозрачные пустые); всё иное — новый оператор, в том числе standalone-вызов
// макроса M_XXX(...), профайлера PROFILE_TIME_* или функции после списка
// переменных.
func isFetchStatementStopLine(line string) bool {
	trimmed := strings.TrimSpace(strings.ToLower(line))
	if trimmed == "" {
		return false
	}
	if trimmed == "into" || strings.HasPrefix(trimmed, "into ") || strings.HasPrefix(trimmed, "into\t") {
		return false
	}
	return !isFetchVariablesContinuationLine(line)
}

func splitTopLevelCSV(value string) []string {
	items := make([]string, 0)
	b := strings.Builder{}
	parenDepth := 0
	caseDepth := 0
	for i := 0; i < len(value); i++ {
		ch := value[i]
		if ch == '(' {
			parenDepth++
		} else if ch == ')' && parenDepth > 0 {
			parenDepth--
		}

		if isWordBoundary(value, i-1) && strings.HasPrefix(strings.ToLower(value[i:]), "case") && isWordBoundary(value, i+4) {
			caseDepth++
		}
		if isWordBoundary(value, i-1) && strings.HasPrefix(strings.ToLower(value[i:]), "end") && isWordBoundary(value, i+3) && caseDepth > 0 {
			caseDepth--
		}

		if ch == ',' && parenDepth == 0 && caseDepth == 0 {
			item := strings.TrimSpace(b.String())
			if item != "" {
				items = append(items, item)
			}
			b.Reset()
			continue
		}
		b.WriteByte(ch)
	}
	last := strings.TrimSpace(b.String())
	if last != "" {
		items = append(items, last)
	}
	return items
}

func isWordBoundary(value string, index int) bool {
	if index < 0 || index >= len(value) {
		return true
	}
	r := value[index]
	if (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') || r == '_' {
		return false
	}
	return true
}

func isAliasNoise(raw string) bool {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return true
	}
	if strings.HasPrefix(trimmed, "[") || strings.HasPrefix(trimmed, "\"") {
		return false // квотированный идентификатор не отбрасываем как ключевое слово
	}
	lower := strings.ToLower(trimmed)
	if sqlKeywordsMap[lower] {
		return true
	}
	if strings.HasPrefix(lower, "m_") || strings.HasPrefix(lower, "__") {
		return true
	}
	switch lower {
	case "nolock", "rowlock", "tablock", "tablockx", "updlock", "holdlock", "readpast",
		"forceseek", "noexpand", "index", "with", "where", "group", "order", "having",
		"union", "except", "intersect", "on", "using", "inner", "left", "right", "full",
		"cross", "outer", "join", "from":
		return true
	}
	return false
}

func parseAliasMap(fromClause string) map[string]string {
	result := make(map[string]string)
	if strings.TrimSpace(fromClause) == "" {
		return result
	}
	scan := maskSQLComments(fromClause)
	for i := 0; i < len(scan); i++ {
		kwLen := 0
		if isWordBoundary(scan, i-1) {
			if keywordAtFold(scan, i, "from") {
				kwLen = len("from")
			} else if keywordAtFold(scan, i, "join") {
				kwLen = len("join")
			}
		}
		if kwLen == 0 {
			continue
		}
		p := skipSQLWSAndComments(fromClause, i+kwLen)
		rawTable, end, ok := readQualifiedSQLIdentifierAt(fromClause, p)
		if !ok {
			continue
		}
		tableName := normalizeQualifiedPreserve(rawTable)
		if tableName == "" || strings.HasPrefix(tableName, "@") {
			continue
		}
		tableKey := strings.ToLower(tableName)
		result[tableKey] = tableName
		if alias := parseAliasAfterTable(fromClause, end); alias != "" {
			result[strings.ToLower(alias)] = tableName
		}
		i = end - 1
	}
	return result
}

// parseAliasAfterTable читает необязательный алиас таблицы после её имени,
// пропуская комментарии, хинты WITH (...) и макросы M_* (в т.ч. с аргументами).
func parseAliasAfterTable(text string, pos int) string {
	p := skipSQLWSAndComments(text, pos)
	if keywordAtFold(text, p, "as") {
		p = skipSQLWSAndComments(text, p+len("as"))
		raw, _, quoted, ok := readSQLIdentifierAt(text, p)
		if ok && (quoted || !isAliasNoise(raw)) {
			return normalizeQualifiedPreserve(raw)
		}
		return ""
	}
	for p < len(text) {
		p = skipSQLWSAndComments(text, p)
		raw, end, quoted, ok := readSQLIdentifierAt(text, p)
		if !ok {
			return ""
		}
		if quoted || !isAliasNoise(raw) {
			return normalizeQualifiedPreserve(raw)
		}
		lowerRaw := strings.ToLower(raw)
		if isAliasBoundaryKeyword(lowerRaw) {
			return ""
		}
		if !strings.HasPrefix(lowerRaw, "m_") && !strings.HasPrefix(lowerRaw, "__") {
			switch lowerRaw {
			case "with", "nolock", "rowlock", "tablock", "tablockx", "updlock", "holdlock",
				"readpast", "forceseek", "noexpand", "index":
			default:
				return ""
			}
		}
		p = end
		q := skipSQLWSAndComments(text, p)
		if q < len(text) && text[q] == '(' {
			if closeIdx, closed := skipBalancedParens(text, q); closed {
				p = closeIdx
			}
		}
	}
	return ""
}

func isAliasBoundaryKeyword(lower string) bool {
	switch lower {
	case "from", "join", "inner", "left", "right", "full", "cross", "outer", "on",
		"where", "group", "order", "having", "union", "except", "intersect", "using",
		"option", "select", "insert", "update", "delete", "merge", "end", "begin",
		"apply", "pivot", "unpivot", "tablesample", "for", "set", "output":
		return true
	}
	return false
}

func normalizeAssignmentTargetColumn(target string, stmt updateSetStatement) string {
	clean := strings.TrimSpace(target)
	if clean == "" {
		return ""
	}
	segments := sqlparser.SplitQualifiedIdentifier(clean)
	if len(segments) >= 2 {
		prefix := segments[len(segments)-2]
		column := segments[len(segments)-1]
		prefixLower := strings.ToLower(prefix)
		tableLower := normalizeIdentifier(stmt.TargetTable)
		aliasLower := normalizeIdentifier(stmt.TargetAlias)
		if prefixLower == tableLower || (aliasLower != "" && prefixLower == aliasLower) {
			return column
		}
		return ""
	}
	return sqlparser.NormalizeIdentifier(clean)
}

type macroDefinition struct {
	Name          string
	Params        []string
	BodyLines     []string
	DeclStartLine int
	DeclEndLine   int
}

type macroReplaceResult struct {
	Content   string
	SourceMap []int
	Macros    []macroDefinition

	// fix-cyrillic-macro-names: маркеры остановок раскрытия.
	// GuardTripped — бюджет роста (D4): раскрытие строки остановлено лимитом
	// строк/байт, частично раскрытый текст ушёл в правила (fail-open).
	// PassesExhausted — выход из проходного цикла с незавершёнными
	// изменениями: вторая «тихая» остановка усечения, существовавшая и до
	// изменения без наблюдаемости.
	GuardTripped         bool
	GuardTrippedLines    int
	PassesExhausted      bool
	PassesExhaustedLines int
}

// Бюджет роста раскрытия на исходную строку (design D4). Калибровка замером
// на корпусе dq228+mixed45 (tasks 4.1-4.2): фактический максимум легитимного
// раскрытия — 49 строк / 8823 байт на исходную строку (шаблонное семейство
// ExportToXml/Delta_XML). Лимиты = максимум × запас ≥ 8: 512 строк (10.4×),
// 1 МБ (118×). Замер и контрольный прогон: GuardTrippedLines = 0 по корпусу.
const (
	macroExpandLineBudget  = 512
	macroExpandBytesBudget = 1 << 20 // 1 МБ
	macroExpandMaxPasses   = 32
)

// macroExpandStats — статистика остановок раскрытия по файлу.
type macroExpandStats struct {
	GuardTrippedLines    int
	PassesExhaustedLines int
}

func replaceMacros(content string) macroReplaceResult {
	content = strings.ReplaceAll(content, "\r\n", "\n")
	content = strings.ReplaceAll(content, "\r", "\n")

	lines := strings.Split(content, "\n")
	macros := collectMacroDefinitions(lines)

	withoutDecl, withoutDeclMap := stripMacroDeclarations(lines, macros)
	expandedLines, expandedMap, usedNames, stats := expandMacrosInLines(withoutDecl, withoutDeclMap, macros)

	usedMacros := make([]macroDefinition, 0, len(usedNames))
	for _, macro := range macros {
		if _, exists := usedNames[strings.ToLower(macro.Name)]; exists {
			usedMacros = append(usedMacros, macro)
		}
	}

	return macroReplaceResult{
		Content:              strings.Join(expandedLines, "\n"),
		SourceMap:            expandedMap,
		Macros:               usedMacros,
		GuardTripped:         stats.GuardTrippedLines > 0,
		GuardTrippedLines:    stats.GuardTrippedLines,
		PassesExhausted:      stats.PassesExhaustedLines > 0,
		PassesExhaustedLines: stats.PassesExhaustedLines,
	}
}

func collectMacroDefinitions(lines []string) []macroDefinition {
	result := make([]macroDefinition, 0)

	for i := 0; i < len(lines); i++ {
		trimmed := strings.TrimSpace(lines[i])
		if !strings.HasPrefix(trimmed, "#define") {
			continue
		}

		start := i
		definitionLines := make([]string, 0)

		for {
			raw := strings.TrimRight(lines[i], " \t")
			hasContinuation := strings.HasSuffix(raw, "\\")
			if hasContinuation {
				raw = strings.TrimRight(raw[:len(raw)-1], " \t")
			}
			definitionLines = append(definitionLines, raw)

			if !hasContinuation || i >= len(lines)-1 {
				break
			}
			i++
		}

		name, params, bodyLines := parseMacroDefinition(definitionLines)
		if name == "" {
			continue
		}

		result = append(result, macroDefinition{
			Name:          name,
			Params:        params,
			BodyLines:     bodyLines,
			DeclStartLine: start + 1,
			DeclEndLine:   i + 1,
		})
	}

	return result
}

func parseMacroDefinition(definitionLines []string) (string, []string, []string) {
	if len(definitionLines) == 0 {
		return "", nil, nil
	}

	header := strings.TrimSpace(definitionLines[0])
	header = strings.TrimSpace(strings.TrimPrefix(header, "#define"))
	if header == "" {
		return "", nil, nil
	}

	// fix-cyrillic-macro-names: имя макроса — Unicode-идентификатор (буква
	// любого алфавита, цифра, '_'). Байтовый ASCII-скан останавливался на
	// первом байте кириллицы: `#define _ЦелоеПолож_(_InpValue_)` парсился
	// как макрос `_` с потерянными параметрами.
	nameEnd := 0
	for nameEnd < len(header) {
		r, size := utf8.DecodeRuneInString(header[nameEnd:])
		if !isUnicodeIdentRune(r) {
			break
		}
		nameEnd += size
	}
	if nameEnd == 0 {
		return "", nil, nil
	}

	name := strings.TrimSpace(header[:nameEnd])
	rest := strings.TrimLeft(header[nameEnd:], " \t")

	params := make([]string, 0)
	bodyLines := make([]string, 0)

	if strings.HasPrefix(rest, "(") {
		depth := 0
		end := -1
	scanParams:
		for i := 0; i < len(rest); i++ {
			switch rest[i] {
			case '(':
				depth++
			case ')':
				depth--
				if depth == 0 {
					end = i
					break scanParams
				}
			}
		}
		if end > 0 {
			paramPart := strings.TrimSpace(rest[1:end])
			if paramPart != "" {
				for _, p := range splitTopLevelCSV(paramPart) {
					param := strings.TrimSpace(p)
					if param != "" {
						params = append(params, param)
					}
				}
			}
			rest = strings.TrimSpace(rest[end+1:])
		}
	}

	if rest != "" {
		bodyLines = append(bodyLines, rest)
	}
	for _, line := range definitionLines[1:] {
		bodyLines = append(bodyLines, strings.TrimSpace(line))
	}

	if len(bodyLines) == 0 {
		bodyLines = []string{""}
	}

	return name, params, bodyLines
}

func stripMacroDeclarations(lines []string, macros []macroDefinition) ([]string, []int) {
	skip := make(map[int]struct{})
	for _, macro := range macros {
		for ln := macro.DeclStartLine; ln <= macro.DeclEndLine; ln++ {
			skip[ln] = struct{}{}
		}
	}

	resultLines := make([]string, 0, len(lines))
	resultMap := make([]int, 0, len(lines))
	for i, line := range lines {
		lineNo := i + 1
		if _, shouldSkip := skip[lineNo]; shouldSkip {
			continue
		}
		resultLines = append(resultLines, line)
		resultMap = append(resultMap, lineNo)
	}

	return resultLines, resultMap
}

type macroCall struct {
	Macro macroDefinition
	Start int
	End   int
	Args  []string
}

func expandMacrosInLines(lines []string, sourceMap []int, macros []macroDefinition) ([]string, []int, map[string]struct{}, macroExpandStats) {
	stats := macroExpandStats{}
	byName := make(map[string]macroDefinition, len(macros))
	names := make([]string, 0, len(macros))
	for _, macro := range macros {
		key := strings.ToLower(strings.TrimSpace(macro.Name))
		if key == "" {
			continue
		}
		// fix-cyrillic-macro-names: дедуп — одноимённые декларации не
		// создают дубликатов в списке сканирования (byName остаётся last-wins).
		if _, exists := byName[key]; !exists {
			names = append(names, key)
		}
		byName[key] = macro
	}

	sort.Slice(names, func(i, j int) bool {
		if len(names[i]) == len(names[j]) {
			return names[i] < names[j]
		}
		return len(names[i]) > len(names[j])
	})

	usedNames := make(map[string]struct{})
	resultLines := make([]string, 0, len(lines))
	resultMap := make([]int, 0, len(sourceMap))

	for idx := 0; idx < len(lines); idx++ {
		lineSource := idx + 1
		if idx < len(sourceMap) && sourceMap[idx] > 0 {
			lineSource = sourceMap[idx]
		}

		currentLines := []string{lines[idx]}
		currentMap := []int{lineSource}

		// stopped — раскрытие завершено (сходимость или бюджет);
		// иначе после 32 проходов с изменениями — тихое усечение (маркер).
		stopped := false
		for pass := 0; pass < macroExpandMaxPasses; pass++ {
			changedAny := false
			nextLines := make([]string, 0, len(currentLines))
			nextMap := make([]int, 0, len(currentMap))

			for lineIdx, line := range currentLines {
				srcLine := currentMap[lineIdx]
				updatedLines, updatedMap, changed := expandFirstMacroCall(line, srcLine, names, byName, usedNames)
				nextLines = append(nextLines, updatedLines...)
				nextMap = append(nextMap, updatedMap...)
				if changed {
					changedAny = true
				}
			}

			currentLines = nextLines
			currentMap = nextMap
			if !changedAny {
				stopped = true
				break
			}

			// Бюджет роста (fail-open): частично раскрытая строка уходит
			// дальше по пайплайну — обработка файла завершается всегда.
			if len(currentLines) > macroExpandLineBudget || macroExpandTotalBytes(currentLines) > macroExpandBytesBudget {
				stats.GuardTrippedLines++
				stopped = true
				break
			}
		}
		if !stopped {
			stats.PassesExhaustedLines++
		}

		resultLines = append(resultLines, currentLines...)
		resultMap = append(resultMap, currentMap...)
	}

	return resultLines, resultMap, usedNames, stats
}

// macroExpandTotalBytes — суммарный объём строк для байтового лимита бюджета.
func macroExpandTotalBytes(lines []string) int {
	total := 0
	for _, line := range lines {
		total += len(line)
	}
	return total
}

func expandFirstMacroCall(line string, sourceLine int, names []string, byName map[string]macroDefinition, usedNames map[string]struct{}) ([]string, []int, bool) {
	call, ok := findEarliestMacroCall(line, names, byName)
	if !ok {
		return []string{line}, []int{sourceLine}, false
	}

	usedNames[strings.ToLower(call.Macro.Name)] = struct{}{}
	replacement := applyMacroArguments(call.Macro, call.Args)
	if len(replacement) == 0 {
		replacement = []string{""}
	}

	prefix := line[:call.Start]
	suffix := line[call.End:]

	if len(replacement) == 1 {
		return []string{prefix + replacement[0] + suffix}, []int{sourceLine}, true
	}

	updatedLines := make([]string, 0, len(replacement))
	updatedMap := make([]int, 0, len(replacement))
	for i := 0; i < len(replacement); i++ {
		part := replacement[i]
		if i == 0 {
			part = prefix + part
		}
		if i == len(replacement)-1 {
			part += suffix
		}
		updatedLines = append(updatedLines, part)
		updatedMap = append(updatedMap, sourceLine)
	}

	return updatedLines, updatedMap, true
}

func findEarliestMacroCall(line string, names []string, byName map[string]macroDefinition) (macroCall, bool) {
	best := macroCall{}
	found := false

	for _, name := range names {
		macro := byName[name]
		call, ok := findMacroCall(line, macro)
		if !ok {
			continue
		}
		if !found || call.Start < best.Start || (call.Start == best.Start && call.End > best.End) {
			best = call
			found = true
		}
	}

	return best, found
}

func findMacroCall(line string, macro macroDefinition) (macroCall, bool) {
	name := strings.TrimSpace(macro.Name)
	if name == "" {
		return macroCall{}, false
	}

	lowerLine := strings.ToLower(line)
	lowerName := strings.ToLower(name)
	searchPos := 0

	for {
		idx := strings.Index(lowerLine[searchPos:], lowerName)
		if idx < 0 {
			return macroCall{}, false
		}
		idx += searchPos
		afterName := idx + len(name)

		// fix-cyrillic-macro-names: руна-границы токена. byte-скан isWordChar
		// считает continuation-байты кириллицы «не словом» — `_` внутри
		// кириллического слова ложно распознавался как самостоятельный вызов.
		if idx > 0 && unicodeIdentRuneBefore(line, idx) {
			searchPos = idx + 1
			continue
		}

		// Обработка ## (token paste operator): если перед именем макроса
		// стоит ##, включаем его в диапазон замены, чтобы sp.##M_LOGINTIME
		// раскрывалось в sp.loggedindatetime, а не в sp.##loggedindatetime.
		startIdx := idx
		if startIdx >= 2 && line[startIdx-1] == '#' && line[startIdx-2] == '#' {
			startIdx -= 2
		}

		if len(macro.Params) == 0 {
			if unicodeIdentRuneAt(line, afterName) {
				searchPos = idx + 1
				continue
			}
			return macroCall{Macro: macro, Start: startIdx, End: afterName}, true
		}

		openPos := afterName
		for openPos < len(line) && (line[openPos] == ' ' || line[openPos] == '\t') {
			openPos++
		}
		if openPos >= len(line) || line[openPos] != '(' {
			searchPos = idx + 1
			continue
		}

		argsText, closePos, ok := parseMacroCallArguments(line, openPos)
		if !ok {
			searchPos = idx + 1
			continue
		}

		args := splitTopLevelCSV(argsText)
		for i := range args {
			args[i] = strings.TrimSpace(args[i])
		}

		return macroCall{Macro: macro, Start: startIdx, End: closePos + 1, Args: args}, true
	}
}

// isUnicodeIdentRune — буква любого алфавита, цифра или '_': имя макроса и
// границы его вызова трактуются как Unicode-идентификаторы (fix-cyrillic-macro-names).
func isUnicodeIdentRune(r rune) bool {
	return unicode.IsLetter(r) || unicode.IsDigit(r) || r == '_'
}

// unicodeIdentRuneBefore — руна, заканчивающаяся непосредственно перед idx,
// является частью Unicode-идентификатора. Глобальный byte-скан isWordChar
// не трогаем: он используется в keywordMatchAt и byte-индексных местах.
func unicodeIdentRuneBefore(s string, idx int) bool {
	if idx <= 0 {
		return false
	}
	r, _ := utf8.DecodeLastRuneInString(s[:idx])
	return isUnicodeIdentRune(r)
}

// unicodeIdentRuneAt — руна, начинающаяся в idx, является частью
// Unicode-идентификатора.
func unicodeIdentRuneAt(s string, idx int) bool {
	if idx < 0 || idx >= len(s) {
		return false
	}
	r, _ := utf8.DecodeRuneInString(s[idx:])
	return isUnicodeIdentRune(r)
}

func parseMacroCallArguments(line string, openPos int) (string, int, bool) {
	if openPos < 0 || openPos >= len(line) || line[openPos] != '(' {
		return "", 0, false
	}

	depth := 0
	inString := false
	for i := openPos; i < len(line); i++ {
		ch := line[i]
		if ch == '\'' {
			if inString && i+1 < len(line) && line[i+1] == '\'' {
				i++
				continue
			}
			inString = !inString
			continue
		}
		if inString {
			continue
		}

		switch ch {
		case '(':
			depth++
		case ')':
			depth--
			if depth == 0 {
				return line[openPos+1 : i], i, true
			}
		}
	}

	return "", 0, false
}

func applyMacroArguments(macro macroDefinition, args []string) []string {
	result := make([]string, len(macro.BodyLines))
	copy(result, macro.BodyLines)

	for i := range result {
		line := result[i]
		for pIdx, param := range macro.Params {
			if strings.TrimSpace(param) == "" {
				continue
			}
			replacement := ""
			if pIdx < len(args) {
				replacement = args[pIdx]
			}
			line = replaceIdentifierToken(line, param, replacement)
		}
		result[i] = line
	}

	return result
}

func replaceIdentifierToken(text string, token string, replacement string) string {
	trimmedToken := strings.TrimSpace(token)
	if trimmedToken == "" {
		return text
	}

	// Token-paste: `##`, примыкающий к имени параметра, поглощается вместе
	// с подстановкой (ch##mx## → ch1). `\b` стоит вокруг имени параметра,
	// поэтому обычный mx по-прежнему подставляется, а подстроки (LinkID при
	// параметре id) не портятся. ReplaceAllLiteralString не трактует `$` в
	// значении аргумента как группы замены.
	re := cachedRegexp(`(?i)(?:##)?\b` + regexp.QuoteMeta(trimmedToken) + `\b(?:##)?`)
	return re.ReplaceAllLiteralString(text, replacement)
}

// maskBlockCommentsKeepLines маскирует блочные комментарии /* */ с сохранением строк
func maskBlockCommentsKeepLines(text string) string {
	if text == "" {
		return text
	}

	runes := []rune(text)
	masked := make([]rune, len(runes))
	inBlock := false

	for i := 0; i < len(runes); i++ {
		ch := runes[i]

		if !inBlock && i+1 < len(runes) && runes[i] == '/' && runes[i+1] == '*' {
			inBlock = true
			masked[i] = ' '
			masked[i+1] = ' '
			i++
			continue
		}

		if inBlock {
			if i+1 < len(runes) && runes[i] == '*' && runes[i+1] == '/' {
				inBlock = false
				masked[i] = ' '
				masked[i+1] = ' '
				i++
				continue
			}
			if ch == '\n' || ch == '\r' {
				masked[i] = ch
			} else {
				masked[i] = ' '
			}
			continue
		}

		masked[i] = ch
	}

	return string(masked)
}

// isCharWordBoundary проверяет, является ли символ границей слова
func isCharWordBoundary(ch byte) bool {
	return ch == ' ' || ch == '\t' || ch == '\n' || ch == '\r' || ch == ';' || ch == '(' || ch == ')' || ch == ',' || ch == '\x00'
}

// fromClauseTerminators — ключевые слова, закрывающие FROM-часть: SQL-клаузы
// плюс операторы T-SQL, которые не могут встретиться внутри FROM. Словарь
// зеркалит reParserStmtBoundary (границы оператора): курсорные open/fetch/
// close/deallocate и макро-литералы не дают FROM «течь» через курсорный блок
// (cursor-select без WHERE), M_ISOLAT/M_FORCEORDER — хинты, не терминаторы.
var fromClauseTerminators = []string{
	"where", "group by", "having", "order by", "union", "except", "intersect",
	"open", "fetch", "close", "deallocate",
	"while", "begin", "declare", "exec", "execute", "if", "return", "go",
	"__declare_cursor__", "__fetch_next__", "__deallocate_cursor__",
}

// hasFromClauseEnded проверяет, закончился ли FROM clause.
// Матчинг — по границам слова (findKeywordPosition), @-переменные маскируются:
// `@Close` не закрывает FROM (@ — не word-символ, граница слова проходит и по нему).
func hasFromClauseEnded(lowerLine string) bool {
	// Проверяем точку с запятой (конец запроса)
	if strings.Contains(lowerLine, ";") {
		return true
	}
	masked := reParserAtVar.ReplaceAllString(lowerLine, "@")
	for _, kw := range fromClauseTerminators {
		if findKeywordPosition(masked, kw) >= 0 {
			return true
		}
	}
	return false
}

// isNewSQLStatement проверяет, начинается ли строка с нового SQL оператора (не INSERT)
func isNewSQLStatement(line string) bool {
	trimmed := strings.TrimSpace(strings.ToLower(line))
	if isCTEPreambleStart(trimmed) || startsWithCTEPreambleHeader(trimmed) {
		return true
	}
	// Ключевые слова начала операторов (кроме INSERT который мы уже обрабатываем)
	keywords := []string{"if", "exec", "execute", "select", "update", "delete", "begin", "end", "return", "goto", "while", "declare", "fetch", "close", "open", "commit", "rollback"}
	for _, kw := range keywords {
		if strings.HasPrefix(trimmed, kw+" ") ||
			strings.HasPrefix(trimmed, kw+"\t") ||
			trimmed == kw {
			return true
		}
	}
	return false
}

// maskSingleQuotedStringContent заменяет символы внутри одинарных кавычек
// на символ '?' чтобы терминаторы внутри строковых литералов (;, go, begin и т.д.)
// не приводили к ложному разделению SQL-операторов. Учитывает экранирование кавычек (”).
func maskSingleQuotedStringContent(s string) string {
	result := []byte(s)
	inString := false
	for i := 0; i < len(s); i++ {
		ch := s[i]
		if ch == '\'' {
			if inString && i+1 < len(s) && s[i+1] == '\'' {
				// Экранированная одинарная кавычка — оставляем как есть
				result[i] = '\''
				result[i+1] = '\''
				i++
				continue
			}
			inString = !inString
			continue
		}
		if inString {
			result[i] = '?'
		}
	}
	return string(result)
}

// hasStatementEnded проверяет, закончился ли SQL оператор
// stmtBuffer передаётся для контекста: если новый DML начинается, разрываем только если предыдущий уже "полный"
func hasStatementEnded(lower string, stmtBuffer []string) bool {
	// Используем regex с границами слова, чтобы избежать ложных срабатываний на подстроках
	// Например, "dependantinfo" содержит "end", но это не ключевое слово
	// UNION не разрывает оператор - он часть составного оператора
	// @-переменные маскируются: `\bclose\b` матчит `@Close` (@ — не word-символ,
	// граница слова проходит и по нему); `@@FETCH_STATUS`/`__FETCH_STATUS__` сами
	// по себе не матчатся (за FETCH идёт word-символ, `\b` не проходит), маска
	// дополнительно поглощает @-переменные целиком (см. D1)
	trimmed := strings.TrimSpace(lower)
	joined := strings.Join(stmtBuffer, " ")
	if isCTEPreambleInProgress(joined) {
		return false
	}
	if reParserStmtBoundary.MatchString(reParserAtVar.ReplaceAllString(maskSingleQuotedStringContent(lower), "@")) {
		return true
	}
	pre := parseCTEPreamble(joined)
	currentStmt := joined
	if pre.HasCTE {
		// Если предыдущие строки уже содержали полную CTE-преамбулу и её
		// основной оператор ещё не начинался, текущая строка — первая строка
		// основного оператора; она не завершает оператор сама по себе.
		if len(stmtBuffer) > 1 {
			prevJoined := strings.Join(stmtBuffer[:len(stmtBuffer)-1], " ")
			prevPre := parseCTEPreamble(prevJoined)
			if prevPre.HasCTE && strings.TrimSpace(prevPre.Rest) == "" {
				return false
			}
		}
		currentStmt = pre.Rest
		if strings.TrimSpace(currentStmt) == "" {
			return false
		}
	}
	currentLower := strings.ToLower(currentStmt)

	if reParserStmtEnd.MatchString(trimmed) {
		if strings.Contains(currentLower, "update") && strings.Contains(currentLower, " set ") {
			hasCase := strings.Contains(currentLower, " case") || strings.Contains(currentLower, " case ")
			hasFrom := strings.Contains(currentLower, " from ")
			hasWhere := strings.Contains(currentLower, " where ")
			if hasCase && !hasFrom && !hasWhere {
				return false
			}
		}

		// END CASE внутри выражения (ON/WHERE/SELECT-list) не завершает оператор
		// Standalone END без блоковых конструкций в буфере — тоже END CASE
		trimmedLower := strings.ToLower(strings.TrimSpace(trimmed))
		isStandaloneEnd := trimmedLower == "end" || strings.HasPrefix(trimmedLower, "end;") || strings.HasPrefix(trimmedLower, "end --")
		if strings.Contains(currentLower, " case") {
			if !isStandaloneEnd {
				return false
			}
			// Standalone END: если в буфере нет BEGIN/IF/WHILE/DECLARE — это END CASE
			hasBlock := reParserBlockBegin.MatchString(currentLower)
			if !hasBlock {
				return false
			}
		}

		return true
	}

	// Если начинается новый DML/CTE оператор, проверяем нужно ли разрывать предыдущий
	if !lineStartsNewStatement(lower) {
		return false
	}

	// Если stmtBuffer пустой - нечего разрывать
	if len(stmtBuffer) == 0 {
		return false
	}

	// INSERT может продолжаться SELECT - не разрываем
	if strings.Contains(currentLower, "insert") && !strings.Contains(currentLower, "from") {
		return false
	}

	// UNION - не разрываем только если новая строка начинается с SELECT
	// (SELECT ... UNION SELECT — это один оператор).
	// DELETE/UPDATE/INSERT после UNION — это новый оператор.
	if strings.Contains(currentLower, "union") {
		if reParserSelectStart.MatchString(lower) {
			return false
		}
	}

	// SELECT/UPDATE/DELETE с FROM/SET считаются полными - разрываем
	if strings.Contains(currentLower, "select") && strings.Contains(currentLower, "from") {
		return true
	}
	if strings.Contains(currentLower, "update") && strings.Contains(currentLower, "set") {
		return true
	}
	if strings.Contains(currentLower, "delete") && strings.Contains(currentLower, "from") {
		return true
	}

	// В остальных случаях разрываем при новом DML
	return true
}

// findConditionStart находит начало условия (WHERE/ON/HAVING)
func findConditionStart(lower string) int {
	kws := []string{"where", "on", "having"}
	for _, kw := range kws {
		idx := findKeywordPosition(lower, kw)
		if idx >= 0 {
			return idx
		}
	}
	return -1
}

// hasConditionEnded проверяет, закончилось ли условие (WHERE/ON/HAVING).
func hasConditionEnded(lower string) bool {
	// Классические терминаторы SQL.
	kws := []string{"group by", "order by", "union", "except", "intersect", ";"}
	for _, kw := range kws {
		if strings.Contains(lower, kw) {
			return true
		}
	}

	// Разделители батчей T-SQL.
	if strings.TrimSpace(lower) == "go" {
		return true
	}

	// Макросы завершения запроса и блоков в Diasoft 5NT. Список force-order
	// макросов берётся из единого источника forceOrderMacros (types.go), чтобы
	// новый макрос семейства не терялся в отдельном литеральном перечне.
	for _, macro := range forceOrderMacrosLower {
		if findKeywordPosition(lower, macro) >= 0 {
			return true
		}
	}
	for _, macro := range []string{"m_keepplan", "m_isolat"} {
		if findKeywordPosition(lower, macro) >= 0 {
			return true
		}
	}

	// Блочные макросы процедур.
	for _, macro := range []string{"__end_procedure__", "$_end"} {
		if strings.Contains(lower, macro) {
			return true
		}
	}

	// Новый SQL-оператор начинается — условие закончилось.
	// Исключение: UNION SELECT не разрывает условие (обрабатывается вызывающей стороной при необходимости).
	return lineStartsNewStatement(lower)
}

// hasJoinCondition проверяет наличие ON условия
func hasJoinCondition(lower string) bool {
	return strings.Contains(lower, " on ")
}

// containsBitwiseOperator проверяет наличие битовых операторов (&, |, ^) в выражении
func containsBitwiseOperator(expr string) bool {
	return strings.Contains(expr, "&") ||
		strings.Contains(expr, "|") ||
		strings.Contains(expr, "^")
}

// isNumericLiteral проверяет, является ли строка числовым литералом
func isNumericLiteral(s string) bool {
	if s == "" {
		return false
	}
	for _, ch := range s {
		if ch < '0' || ch > '9' {
			return false
		}
	}
	return true
}

// isInsideConvert проверяет, находится ли позиция внутри convert(...) или cast(...)
func isInsideConvert(expr string, pos int) bool {
	// Проверяем, находится ли позиция внутри convert(...) или cast(...)
	lower := strings.ToLower(expr[:pos])

	// Ищем последний convert( или cast( перед позицией
	lastConvert := strings.LastIndex(lower, "convert(")
	lastCast := strings.LastIndex(lower, "cast(")

	var funcNameLen int
	var lastFunc int

	if lastCast > lastConvert {
		lastFunc = lastCast
		funcNameLen = 5 // len("cast(")
	} else if lastConvert > lastCast {
		lastFunc = lastConvert
		funcNameLen = 8 // len("convert(")
	} else {
		return false
	}

	// Считаем скобки: если открывающих больше закрывающих — мы внутри
	// Начинаем с 1, т.к. convert( или cast( уже содержат открывающую скобку
	parenDepth := 1
	for i := lastFunc + funcNameLen; i < pos; i++ {
		if i >= len(expr) {
			break
		}
		switch expr[i] {
		case '(':
			parenDepth++
		case ')':
			parenDepth--
		}
	}

	return parenDepth > 0
}

// isOperandChar проверяет, является ли символ операндом
func isOperandChar(ch byte) bool {
	// Операнд может начинаться с цифры, буквы или @
	return (ch >= '0' && ch <= '9') || (ch >= 'a' && ch <= 'z') || (ch >= 'A' && ch <= 'Z') || ch == '_' || ch == '@'
}

// isInsertInSubquery проверяет, находится ли INSERT внутри подзапроса/CTE
func isInsertInSubquery(line string) bool {
	// Если перед INSERT есть открывающая скобка - это подзапрос
	lower := strings.ToLower(maskSingleQuotedStringContent(line))
	insertIdx := strings.Index(lower, "insert")
	if insertIdx == -1 {
		return false
	}

	// Считаем скобки до INSERT
	parenDepth := 0
	for i := 0; i < insertIdx; i++ {
		switch line[i] {
		case '(':
			parenDepth++
		case ')':
			parenDepth--
		}
	}

	return parenDepth > 0
}

// hasRowLock проверяет наличие M_WITH_ROWLOCK или WITH (ROWLOCK)
func hasRowLock(line string) bool {
	lower := strings.ToLower(line)

	// Проверяем M_WITH_ROWLOCK
	if strings.Contains(lower, "m_with_rowlock") {
		return true
	}

	// Проверяем WITH (ROWLOCK)
	if strings.Contains(lower, "with") && strings.Contains(lower, "rowlock") {
		return true
	}

	return false
}

type execArgument struct {
	Raw      string
	IsNamed  bool
	Name     string // Имя параметра без '@'
	Value    string
	IsOutput bool   // Указывает, передан ли параметр как OUTPUT/OUT
	VarName  string // Имя передаваемой переменной (например, "@locObjectID")
}

func parseExecArguments(line string, calleeName string) []execArgument {
	cleaned := removeComments(line)

	lowerLine := strings.ToLower(cleaned)
	lowerCallee := strings.ToLower(calleeName)

	idx := strings.Index(lowerLine, lowerCallee)
	if idx < 0 {
		return nil
	}

	argsPart := strings.TrimSpace(cleaned[idx+len(calleeName):])
	if argsPart == "" {
		return nil
	}

	rawArgs := splitByCommasRespectingParens(argsPart)

	var result []execArgument
	for _, raw := range rawArgs {
		raw = strings.TrimSpace(raw)
		if raw == "" {
			continue
		}

		if strings.HasPrefix(raw, "@") {
			eqIdx := strings.Index(raw, "=")
			if eqIdx > 0 {
				paramName := strings.TrimSpace(raw[1:eqIdx])
				val := strings.TrimSpace(raw[eqIdx+1:])

				isOutput := false
				varName := ""
				valClean := val

				if m := reParserExecOut.FindStringSubmatch(valClean); m != nil {
					isOutput = true
					valClean = strings.TrimSpace(valClean[:len(valClean)-len(m[0])])
				}

				if strings.HasPrefix(valClean, "@") {
					varName = strings.ToLower(valClean)
				}

				result = append(result, execArgument{
					Raw:      raw,
					IsNamed:  true,
					Name:     normalizeIdentifier(paramName),
					Value:    valClean,
					IsOutput: isOutput,
					VarName:  varName,
				})
				continue
			}
		}

		isOutput := false
		varName := ""
		valClean := raw

		if m := reParserExecOut.FindStringSubmatch(valClean); m != nil {
			isOutput = true
			valClean = strings.TrimSpace(valClean[:len(valClean)-len(m[0])])
		}

		if strings.HasPrefix(valClean, "@") {
			varName = strings.ToLower(valClean)
		}

		result = append(result, execArgument{
			Raw:      raw,
			IsNamed:  false,
			Value:    valClean,
			IsOutput: isOutput,
			VarName:  varName,
		})
	}
	return result
}

func cleanAndTrim(line string) string {
	return strings.TrimSpace(removeComments(line))
}

func collectExecCallLines(lines []string, startLine int) string {
	if startLine < 1 || startLine > len(lines) {
		return ""
	}

	var collected []string
	firstLine := lines[startLine-1]
	collected = append(collected, firstLine)

	for i := startLine; i < len(lines); i++ {
		line := lines[i]
		trimmed := strings.TrimSpace(line)
		if trimmed == "" {
			continue
		}

		if strings.HasPrefix(trimmed, "--") {
			continue
		}
		if strings.HasPrefix(trimmed, "/*") && strings.HasSuffix(trimmed, "*/") {
			continue
		}

		cleanedPrev := cleanAndTrim(collected[len(collected)-1])
		cleanedCur := cleanAndTrim(line)

		isPrevLineDangling := strings.HasSuffix(cleanedPrev, ",")
		isCurLineContinuing := strings.HasPrefix(cleanedCur, ",") || strings.HasPrefix(cleanedCur, "@")

		if !isPrevLineDangling && !isCurLineContinuing {
			break
		}

		lower := strings.ToLower(trimmed)
		ends := strings.HasSuffix(lower, ";")

		if !strings.HasPrefix(trimmed, "@") {
			isNew := false
			keywords := []string{"select", "insert", "update", "delete", "truncate", "declare", "begin", "end", "return", "go", "set", "if", "while", "exec", "execute"}
			for _, kw := range keywords {
				if strings.HasPrefix(lower, kw+" ") || strings.HasPrefix(lower, kw+"\t") || lower == kw {
					isNew = true
					break
				}
			}
			if isNew {
				break
			}
		}

		collected = append(collected, line)
		if ends {
			break
		}
	}

	return strings.Join(collected, "\n")
}

// maskLexemes — общий байтовый автомат sanitizeSQLForMacroScan и
// maskSQLComments: один проход по []byte с состояниями normal/string/
// line-comment/block-comment. Комментарии (-- до конца строки и /* */)
// заменяются пробелами; \n и \r сохраняются на своих позициях; состояние
// литерала (экранирование — удвоенная кавычка) переносится через \n, как в
// splitStatementsWithOffsets. Инвариант len(результат) == len(вход) в байтах
// критичен: контент декодирован CP866→UTF-8 (кириллица — 2 байта), и
// offset-арифметика splitStatementsWithOffsets с подсчётом Line по исходному
// тексту разъехалась бы при rune-маскировке. При maskStringLiterals
// содержимое литералов заменяется на '?', иначе байты литералов сохраняются.
func maskLexemes(s string, maskStringLiterals bool) string {
	result := []byte(s)
	const (
		stateNormal = iota
		stateInString
		stateLineComment
		stateBlockComment
	)
	state := stateNormal
	for i := 0; i < len(s); i++ {
		ch := s[i]
		switch state {
		case stateNormal:
			if ch == '\'' {
				state = stateInString
			} else if ch == '-' && i+1 < len(s) && s[i+1] == '-' {
				state = stateLineComment
				result[i], result[i+1] = ' ', ' '
				i++
			} else if ch == '/' && i+1 < len(s) && s[i+1] == '*' {
				state = stateBlockComment
				result[i], result[i+1] = ' ', ' '
				i++
			}
		case stateInString:
			if ch == '\'' {
				if i+1 < len(s) && s[i+1] == '\'' {
					i++ // экранированная кавычка '' — оставляем обе
					continue
				}
				state = stateNormal
				continue
			}
			if maskStringLiterals && ch != '\n' && ch != '\r' {
				result[i] = '?'
			}
		case stateLineComment:
			if ch == '\n' || ch == '\r' {
				state = stateNormal
				continue
			}
			result[i] = ' '
		case stateBlockComment:
			if ch == '*' && i+1 < len(s) && s[i+1] == '/' {
				result[i], result[i+1] = ' ', ' '
				i++
				state = stateNormal
				continue
			}
			if ch != '\n' && ch != '\r' {
				result[i] = ' '
			}
		}
	}
	return string(result)
}

// maskSQLComments маскирует SQL-комментарии (-- и /* */) пробелами с
// сохранением байтовой длины, \n и \r; строковые литералы сохраняются
// (в отличие от sanitizeSQLForMacroScan). Применяется на входе
// splitStatementsWithOffsets и построчных сканеров (insertRowLock,
// useSelectAll, truncTbl, varUseAfterCursor) — закомментированный SQL-код
// не должен давать findings. Принятое ограничение (как у остальных сканеров
// пакета): bracket-quoted идентификаторы ([a--b], "a--b") не распознаются
// как литералы — их содержимое может быть ошибочно принято за комментарий.
func maskSQLComments(text string) string {
	return maskLexemes(text, false)
}

// splitStatementsWithOffsets разбивает текст на отдельные операторы
// SELECT/UPDATE/DELETE на нулевом уровне вложенности; аналогична
// splitStatementsForHintType, но дополнительно сохраняет байтовый offset
// начала каждого оператора в исходном тексте. Все потребители —
// правила review (deferredUpdate, memoryUniqueIndexUpdate, inSubQuery,
// tooManyJoins); внешних зависимостей от текста комментариев нет, поэтому
// вход маскируется maskSQLComments: фантомные операторы из закомментированного
// кода не создаются, байтовые offset и подсчёт \n не меняются.
func splitStatementsWithOffsets(text string) []stmtWithOffset {
	masked := maskSQLComments(text)
	lower := toLowerASCII(masked)
	result := make([]stmtWithOffset, 0)
	depth := 0
	inString := false
	startIdx := 0

	for i := 0; i < len(lower); i++ {
		ch := lower[i]
		if ch == '\'' {
			if i+1 < len(lower) && lower[i+1] == '\'' {
				i++
				continue
			}
			inString = !inString
			continue
		}
		if inString {
			continue
		}
		switch ch {
		case '(':
			depth++
		case ')':
			if depth > 0 {
				depth--
			}
		}
		if depth == 0 && i > 0 {
			if keywordMatchAt(lower, i, "with") && isCharWordBoundary(lower[i-1]) && isCTEPreambleStart(masked[i:]) {
				seg := strings.TrimSpace(masked[startIdx:i])
				if seg != "" && strings.TrimSpace(strings.Trim(seg, ";")) != "" {
					result = append(result, stmtWithOffset{stmt: seg, offset: startIdx})
				}
				startIdx = i
				continue
			}
			if keywordMatchAt(lower, i, "select") || keywordMatchAt(lower, i, "update") || keywordMatchAt(lower, i, "delete") {
				if i > 0 && isCharWordBoundary(lower[i-1]) {
					// Основной оператор сразу после CTE-преамбулы — часть того же
					// оператора, не отрываем преамбулу.
					if isOnlyCTEPreamble(masked[startIdx:i]) {
						continue
					}
					if startIdx < i {
						stmt := strings.TrimSpace(masked[startIdx:i])
						if stmt != "" {
							result = append(result, stmtWithOffset{stmt: stmt, offset: startIdx})
						}
					}
					startIdx = i
				}
			}
		}
	}
	if startIdx < len(masked) {
		stmt := strings.TrimSpace(masked[startIdx:])
		if stmt != "" {
			result = append(result, stmtWithOffset{stmt: stmt, offset: startIdx})
		}
	}
	return result
}

// countTopLevelJoins считает количество JOIN-ов на верхнем уровне вложенности (вне подзапросов).
func countTopLevelJoins(stmt string) int {
	lower := strings.ToLower(stmt)
	count := 0
	depth := 0
	inString := false

	for i := 0; i < len(lower); i++ {
		ch := lower[i]

		if ch == '\'' {
			if i+1 < len(lower) && lower[i+1] == '\'' {
				i++
				continue
			}
			inString = !inString
			continue
		}
		if inString {
			continue
		}

		switch ch {
		case '(':
			depth++
		case ')':
			if depth > 0 {
				depth--
			}
		}

		if depth == 0 && keywordMatchAt(lower, i, "join") {
			count++
		}
	}

	return count
}

// splitStatementsForHintType разбивает текст на отдельные операторы SELECT/UPDATE/DELETE на нулевом уровне вложенности
func splitStatementsForHintType(text string) []statementRange {
	lower := strings.ToLower(text)
	statements := make([]statementRange, 0)
	depth := 0
	inString := false
	startIdx := 0
	// Отслеживаем, начинается ли текущий оператор с INSERT (для INSERT...SELECT)
	currentStartsWithInsert := false

	for i := 0; i < len(lower); i++ {
		ch := lower[i]
		if ch == '\'' {
			if i+1 < len(lower) && lower[i+1] == '\'' {
				i++
				continue
			}
			inString = !inString
			continue
		}
		if inString {
			continue
		}

		switch ch {
		case '(':
			depth++
		case ')':
			if depth > 0 {
				depth--
			}
		}

		// Если на нулевом уровне и встречаем новое ключевое слово SELECT/UPDATE/DELETE
		if depth == 0 && i > 0 {
			if keywordMatchAt(lower, i, "with") && isCharWordBoundary(lower[i-1]) && isCTEPreambleStart(text[i:]) {
				seg := strings.TrimSpace(text[startIdx:i])
				if seg != "" && strings.TrimSpace(strings.Trim(seg, ";")) != "" {
					statements = append(statements, statementRange{Text: seg, StartPos: startIdx})
				}
				startIdx = i
				currentStartsWithInsert = false
				continue
			}
			if keywordMatchAt(lower, i, "insert") && isOnlyCTEPreamble(text[startIdx:i]) {
				currentStartsWithInsert = true
			}
			if keywordMatchAt(lower, i, "select") || keywordMatchAt(lower, i, "update") || keywordMatchAt(lower, i, "delete") {
				// Проверяем, что это не часть другого слова
				if i > 0 && isCharWordBoundary(lower[i-1]) {
					// Основной оператор сразу после CTE-преамбулы не отрываем.
					if isOnlyCTEPreamble(text[startIdx:i]) {
						continue
					}
					// Для INSERT...SELECT не разрываем на внутреннем SELECT
					if currentStartsWithInsert && keywordMatchAt(lower, i, "select") {
						continue
					}
					// Добавляем предыдущий оператор
					if startIdx < i {
						stmt := strings.TrimSpace(text[startIdx:i])
						if stmt != "" {
							statements = append(statements, statementRange{Text: stmt, StartPos: startIdx})
						}
					}
					startIdx = i
					currentStartsWithInsert = false
				}
			}
		}

		// Определяем, начинается ли текущий оператор с INSERT
		if i == startIdx && keywordMatchAt(lower, i, "insert") {
			currentStartsWithInsert = true
		}
	}

	// Добавляем последний оператор
	if startIdx < len(text) {
		stmt := strings.TrimSpace(text[startIdx:])
		if stmt != "" {
			statements = append(statements, statementRange{Text: stmt, StartPos: startIdx})
		}
	}

	return statements
}

func findInSubqueryPositions(stmt string) []int {
	positions := make([]int, 0)
	lower := strings.ToLower(stmt)
	depth := 0
	inString := false

	for i := 0; i < len(lower); i++ {
		ch := lower[i]
		if ch == '\'' {
			if i+1 < len(lower) && lower[i+1] == '\'' {
				i++
				continue
			}
			inString = !inString
			continue
		}
		if inString {
			continue
		}
		switch ch {
		case '(':
			depth++
		case ')':
			if depth > 0 {
				depth--
			}
		}

		if depth == 0 {
			if keywordMatchAt(lower, i, "not in") {
				j := i + len("not in")
				for j < len(lower) && (lower[j] == ' ' || lower[j] == '\t' || lower[j] == '\n' || lower[j] == '\r') {
					j++
				}
				if j < len(lower) && lower[j] == '(' {
					if hasSelectInsideParens(lower, j) {
						positions = append(positions, i)
					}
					i = j
					continue
				}
			}
			if keywordMatchAt(lower, i, "in") {
				j := i + len("in")
				for j < len(lower) && (lower[j] == ' ' || lower[j] == '\t' || lower[j] == '\n' || lower[j] == '\r') {
					j++
				}
				if j < len(lower) && lower[j] == '(' {
					if hasSelectInsideParens(lower, j) {
						positions = append(positions, i)
					}
					i = j
					continue
				}
			}
		}
	}
	return positions
}

func parseVarDeclaration(item string) (string, string, string) {
	item = strings.TrimSpace(item)
	if item == "" {
		return "", "", ""
	}
	// @name [AS] type[(size)]
	if !strings.HasPrefix(item, "@") {
		return "", "", ""
	}
	// Находим конец имени переменной
	nameEnd := 1
	for nameEnd < len(item) && (isWordChar(item[nameEnd]) || item[nameEnd] == '_') {
		nameEnd++
	}
	varName := item[:nameEnd]
	rest := strings.TrimSpace(item[nameEnd:])

	// Пропускаем AS если есть
	if strings.HasPrefix(strings.ToLower(rest), "as ") {
		rest = strings.TrimSpace(rest[3:])
	}

	// Извлекаем тип (слово до whitespace, (, или конца)
	if rest == "" {
		return varName, "", ""
	}
	typeEnd := 0
	for typeEnd < len(rest) && (isWordChar(rest[typeEnd]) || rest[typeEnd] == '_') {
		typeEnd++
	}
	varType := rest[:typeEnd]
	return varName, varType, rest
}

func extractInsertTableName(text string, pos int) string {
	head, ok := parseInsertHead(text, pos)
	if !ok {
		return ""
	}
	return head.Target
}

func findInsertWithoutColumns(text string) []int {
	positions := make([]int, 0)
	lower := toLowerASCIIPreservingLen(text)
	depth := 0
	inString := false
	inBlockComment := false

	for i := 0; i < len(lower); i++ {
		ch := lower[i]

		if inBlockComment {
			if ch == '*' && i+1 < len(lower) && lower[i+1] == '/' {
				inBlockComment = false
				i++
			}
			continue
		}
		if ch == '/' && i+1 < len(lower) && lower[i+1] == '*' {
			inBlockComment = true
			i++
			continue
		}
		if ch == '-' && i+1 < len(lower) && lower[i+1] == '-' {
			for i < len(lower) && lower[i] != '\n' {
				i++
			}
			continue
		}
		if ch == '\'' {
			if i+1 < len(lower) && lower[i+1] == '\'' {
				i++
				continue
			}
			inString = !inString
			continue
		}
		if inString {
			continue
		}
		switch ch {
		case '(':
			depth++
		case ')':
			if depth > 0 {
				depth--
			}
		}
		if depth != 0 {
			continue
		}

		if keywordMatchAt(lower, i, "insert") {
			head, ok := parseInsertHead(lower, i)
			if !ok {
				positions = append(positions, i)
				i += len("insert") - 1
				continue
			}
			if !head.HasColumns {
				positions = append(positions, i)
			}
			next := head.TailPos
			if next <= i {
				next = i + len("insert")
			}
			i = next - 1
		}
	}
	return positions
}

func extractSetColumns(stmt string) []string {
	columns := make([]string, 0)
	stmt = stripCTEPreambleText(stmt)
	lower := strings.ToLower(stmt)

	setIdx := findKeywordPosition(lower, "set")
	if setIdx == -1 {
		return columns
	}

	setPart := stmt[setIdx+3:]
	lowerSetPart := strings.ToLower(setPart)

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

	assignments := splitTopLevelSetAssignments(setPart)
	for _, assignment := range assignments {
		assignment = strings.TrimSpace(assignment)
		if assignment == "" {
			continue
		}
		eqIdx := strings.Index(assignment, "=")
		if eqIdx == -1 {
			continue
		}
		leftPart := strings.TrimSpace(assignment[:eqIdx])
		if segs := sqlparser.SplitQualifiedIdentifier(leftPart); len(segs) > 0 {
			leftPart = normalizeIdentifier(segs[len(segs)-1])
		} else {
			leftPart = normalizeIdentifier(leftPart)
		}
		if leftPart != "" && !strings.HasPrefix(leftPart, "@") {
			columns = append(columns, leftPart)
		}
	}

	return columns
}

// findAssignmentLineOffset возвращает смещение строки (0-based) от начала текста
// до позиции j-го assignment в многострочном SELECT.
func findAssignmentLineOffset(queryText string, assignments []selectAssignment, j int) int {
	if j < 0 || j >= len(assignments) {
		return 0
	}
	searchFrom := 0
	for i := 0; i <= j; i++ {
		idx := strings.Index(strings.ToLower(queryText[searchFrom:]), strings.ToLower(assignments[i].TargetVariable))
		if idx < 0 {
			return 0
		}
		if i == j {
			absPos := searchFrom + idx
			return strings.Count(queryText[:absPos], "\n")
		}
		searchFrom += idx + len(assignments[i].TargetVariable)
	}
	return 0
}

// findComparisonLineOffset ищет в тексте оператора первую строку, содержащую оба
// операнда comparison (case-insensitive), и возвращает её смещение относительно
// начала текста (0-based). Используется для якоря finding'а на строку фактического
// сравнения вместо начала query-фрагмента (фрагмент может начинаться со склеенного
// standalone-макроса). Если операнды не найдены на одной строке — 0 (fallback).
func findComparisonLineOffset(queryText, left, right string) int {
	left = strings.ToLower(strings.TrimSpace(left))
	right = strings.ToLower(strings.TrimSpace(right))
	if left == "" || right == "" {
		return 0
	}
	for i, line := range strings.Split(queryText, "\n") {
		lower := strings.ToLower(line)
		if strings.Contains(lower, left) && strings.Contains(lower, right) {
			return i
		}
	}
	return 0
}

// parseCasePartAssignments извлекает assignment'ы из THEN/ELSE веток CASE-выражения.
// Возвращает selectAssignment для каждой переменной, присваиваемой внутри CASE.
// Expression — весь CASE-текст целиком, чтобы cross-reference check мог найти
// ссылки на переменные в WHEN-условиях.
func parseCasePartAssignments(part string) []selectAssignment {
	lower := strings.ToLower(strings.TrimSpace(part))
	if !strings.HasPrefix(lower, "case") {
		return nil
	}

	result := make([]selectAssignment, 0)
	seen := make(map[string]bool)

	matches := reParserCaseBranchAssign.FindAllStringSubmatch(part, -1)
	for _, m := range matches {
		varName := strings.TrimSpace(m[1])
		if !seen[varName] {
			seen[varName] = true
			result = append(result, selectAssignment{
				TargetVariable: varName,
				Expression:     part,
			})
		}
	}
	return result
}

// findColLineOffsetInPart находит смещение строки для colName внутри part,
// относительно начала queryText. Ищет colName в part, затем определяет
// позицию part в queryText и вычисляет line offset.
func findColLineOffsetInPart(queryText, part, colName string) int {
	partIdx := strings.Index(strings.ToLower(queryText), strings.ToLower(part))
	if partIdx < 0 {
		partIdx = 0
	}
	colIdx := strings.Index(strings.ToLower(part), strings.ToLower(colName))
	if colIdx < 0 {
		colIdx = 0
	}
	absIdx := partIdx + colIdx
	return strings.Count(queryText[:absIdx], "\n")
}

// findAllUnqualifiedColumnRefs возвращает все неквалифицированные ссылки на столбцы.
func findAllUnqualifiedColumnRefs(expr string) []string {
	// Удаляем подзапросы в скобках (select ...) — алиасы и имена таблиц внутри
	// не должны считаться неквалифицированными колонками
	cleaned := stripSubqueries(expr)
	// Удаляем строки препроцессора (#ifdef/#else/#endif и аргументы-макросы)
	cleaned = reParserPreprocessorDirective.ReplaceAllString(cleaned, "")
	// Удаляем вызовы M_DELETE_PTABLE(...) с аргументом-именем p-таблицы
	cleaned = reParserDeletePTableMacro.ReplaceAllString(cleaned, "")
	// Удаляем однострочные комментарии //...
	cleaned = reParserCommentSingleLineC.ReplaceAllString(cleaned, "")
	// Удаляем однострочные комментарии --...
	cleaned = reParserCommentSingleLineSQL.ReplaceAllString(cleaned, "")
	// Удаляем многострочные комментарии /* ... */
	cleaned = reParserCommentBlock.ReplaceAllString(cleaned, "")
	// Удаляем qualified refs (alias.column)
	cleaned = reParserQualifiedRef.ReplaceAllString(cleaned, "")
	// Удаляем @variables и @@variables
	cleaned = reParserAtVar.ReplaceAllString(cleaned, "")
	// Удаляем строковые литералы
	cleaned = reParserStringLiteral.ReplaceAllString(cleaned, "")
	// Удаляем числовые литералы
	cleaned = reParserNumberLiteral.ReplaceAllString(cleaned, "")
	// Удаляем макросы-хинты M_*_INDEX(...) вместе с содержимым скобок
	cleaned = reParserIndexMacro.ReplaceAllString(cleaned, "")
	// Удаляем Diasoft-макросы M_*
	cleaned = reParserMacro.ReplaceAllString(cleaned, "")
	// Удаляем имена функций (identifier перед '(') — они не являются ссылками на столбцы
	cleaned = reParserFuncCall.ReplaceAllString(cleaned, "(")
	matches := reParserIdentifier.FindAllStringSubmatch(cleaned, -1)
	result := make([]string, 0, len(matches))
	seen := make(map[string]bool)
	for _, m := range matches {
		raw := strings.TrimSpace(m[1])
		name := normalizeIdentifier(raw)
		if name == "" {
			continue
		}
		quoted := strings.HasPrefix(raw, "[") || strings.HasPrefix(raw, "\"")
		if !quoted && (sqlKeywordsMap[name] || sqlFunctionsMap[name] || sqlDataTypesMap[name]) {
			continue
		}
		if seen[name] {
			continue
		}
		seen[name] = true
		result = append(result, sqlparser.NormalizeIdentifier(raw))
	}
	return result
}

// stripImplicitSelectAlias удаляет неявный алиас столбца (`expr alias` без AS)
// из элемента списка выборки, чтобы алиас не трактовался как ссылка на столбец.
// Сначала снимаются ведущие модификаторы DISTINCT/ALL/TOP; затем хвостовой
// идентификатор признаётся алиасом только при строгом guard'е: перед ним на
// верхнем уровне (вне скобок и строковых литералов) стоит «конец значения»
// (буква/цифра/_/)/]/кавычка), а сам он не ключевое слово/функция/тип.
// Если условия не выполнены, элемент возвращается без изменений.
func stripImplicitSelectAlias(expr string) string {
	working := stripSelectModifiers(strings.TrimSpace(expr))
	if working == "" {
		return working
	}

	end := len(working)
	if !isIdentByte(working[end-1]) {
		return working
	}
	start := end
	for start > 0 && isIdentByte(working[start-1]) {
		start--
	}
	// Токен-кандидат должен начинаться с буквы или '_'.
	if !isIdentStartByte(working[start]) {
		return working
	}
	// Перед токеном должен быть пробельный разделитель.
	if start == 0 || !isSpaceByte(working[start-1]) {
		return working
	}
	// Символ перед пробельным разделителем — «конец значения».
	prev := start - 1
	for prev >= 0 && isSpaceByte(working[prev]) {
		prev--
	}
	if prev < 0 || !isValueEndByte(working[prev]) {
		return working
	}
	candidate := strings.ToLower(working[start:end])
	if sqlKeywordsMap[candidate] || sqlFunctionsMap[candidate] || sqlDataTypesMap[candidate] {
		return working
	}
	if !isTopLevelAt(working, start) {
		return working
	}
	return strings.TrimSpace(working[:prev+1])
}

// stripSelectModifiers снимает ведущие модификаторы списка выборки
// (DISTINCT, ALL, TOP n / TOP (@n) [PERCENT] [WITH TIES]), чтобы они не мешали
// распознаванию неявного алиаса.
func stripSelectModifiers(s string) string {
	for {
		trimmed := strings.TrimLeft(s, " \t\r\n")
		lower := strings.ToLower(trimmed)
		if hasSelectModifierPrefix(lower, "distinct") {
			s = trimmed[len("distinct"):]
			continue
		}
		if hasSelectModifierPrefix(lower, "all") {
			s = trimmed[len("all"):]
			continue
		}
		if loc := reParserSelectTopPrefix.FindStringIndex(trimmed); loc != nil && loc[0] == 0 {
			s = trimmed[loc[1]:]
			continue
		}
		return strings.TrimSpace(s)
	}
}

// hasSelectModifierPrefix сообщает, начинается ли строка с ключевого слова
// модификатора на границе слова.
func hasSelectModifierPrefix(s, keyword string) bool {
	if !strings.HasPrefix(s, keyword) {
		return false
	}
	if len(s) == len(keyword) {
		return true
	}
	return isSpaceByte(s[len(keyword)])
}

// isTopLevelAt сообщает, находится ли позиция pos вне скобок и строковых литералов.
func isTopLevelAt(s string, pos int) bool {
	depth := 0
	inString := false
	for i := 0; i < pos && i < len(s); i++ {
		c := s[i]
		if inString {
			if c == '\'' {
				if i+1 < len(s) && s[i+1] == '\'' {
					i++
					continue
				}
				inString = false
			}
			continue
		}
		switch c {
		case '\'':
			inString = true
		case '(':
			depth++
		case ')':
			if depth > 0 {
				depth--
			}
		}
	}
	return depth == 0 && !inString
}

func isIdentByte(c byte) bool {
	return c == '_' || (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9')
}

func isIdentStartByte(c byte) bool {
	return c == '_' || (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z')
}

func isSpaceByte(c byte) bool {
	return c == ' ' || c == '\t' || c == '\n' || c == '\r'
}

func isValueEndByte(c byte) bool {
	return isIdentByte(c) || c == ')' || c == ']' || c == '\'' || c == '"'
}

// truncateAtStatementBoundary обрезает выражение на первой границе оператора
// (end, else, begin, insert, select, update, delete, exec, if, while и т.д.)
// на верхнем уровне (глубина скобок = 0). Это предотвращает захват кода
// из последующих операторов, когда парсер объединяет несколько операторов в один фрагмент.
func truncateAtStatementBoundary(expr string) string {
	// CTE-преамбула содержит SELECT/UPDATE/DELETE внутри скобок и собственный
	// основной оператор после них: сначала обрабатываем хвост после преамбулы,
	// чтобы не обрезать оператор на границе main DML.
	if pre := parseCTEPreamble(expr); pre.HasCTE && pre.RestOffset > 0 && pre.RestOffset <= len(expr) {
		rest := expr[pre.RestOffset:]
		cut := truncateAtStatementBoundary(rest)
		return expr[:pre.RestOffset] + cut
	}
	lower := strings.ToLower(expr)
	isUpdate := strings.HasPrefix(lower, "update")
	boundaries := []string{"end", "else", "begin", "insert", "select", "update",
		"delete", "exec", "execute", "if", "while", "print", "goto", "return",
		"break", "continue", "waitfor", "raiserror", "commit", "rollback", "set",
		"m_delete_ptable", "m_delete_ptable_index", "m_delete_ptable_spid_index"}
	depth := 0
	caseDepth := 0
	for i := 0; i < len(lower); i++ {
		c := lower[i]
		if c == '(' {
			depth++
			continue
		}
		if c == ')' {
			if depth > 0 {
				depth--
			}
			continue
		}
		// CASE…END — часть выражения, а не граница оператора. Учитываем
		// вложенность (как findTopLevelKeywordPosition), чтобы «end»/«else»
		// внутри CASE не обрезали запрос преждевременно.
		if isWordBoundary(lower, i-1) && hasPrefixFold(lower[i:], "case") && isWordBoundary(lower, i+4) {
			caseDepth++
			continue
		}
		if isWordBoundary(lower, i-1) && hasPrefixFold(lower[i:], "end") && isWordBoundary(lower, i+3) && caseDepth > 0 {
			caseDepth--
			continue
		}
		if depth > 0 {
			continue
		}
		if caseDepth > 0 {
			continue
		}
		// Не обрезаем в самом начале выражения — первый ключевое слово
		// является началом оператора, а не границей между операторами
		if i == 0 {
			continue
		}
		// Проверяем слово на границу
		if i > 0 && (lower[i-1] == '_' || (lower[i-1] >= 'a' && lower[i-1] <= 'z') || (lower[i-1] >= '0' && lower[i-1] <= '9')) {
			continue
		}
		// Макросы профилирования PROFILE_TIME_* — отдельные операторы
		if strings.HasPrefix(lower[i:], "profile_time") {
			return expr[:i]
		}
		for _, kw := range boundaries {
			// Для UPDATE «set» — часть синтаксиса (UPDATE ... SET), не граница оператора
			if kw == "set" && isUpdate {
				continue
			}
			if i+len(kw) <= len(lower) && lower[i:i+len(kw)] == kw {
				after := i + len(kw)
				if after >= len(lower) || lower[after] == ' ' || lower[after] == '\t' ||
					lower[after] == '\n' || lower[after] == '\r' || lower[after] == '(' {
					return expr[:i]
				}
			}
		}
	}
	return expr
}

// stripSubqueries удаляет подзапросы в скобках (select ...) из выражения.
// Это предотвращает ложные срабатывания, когда алиасы таблиц или имена таблиц
// внутри подзапросов воспринимаются как неквалифицированные ссылки на столбцы.
func stripSubqueries(expr string) string {
	lower := strings.ToLower(expr)
	var result strings.Builder
	i := 0
	for i < len(expr) {
		// Ищем открывающую скобку
		parenIdx := strings.IndexByte(expr[i:], '(')
		if parenIdx < 0 {
			result.WriteString(expr[i:])
			break
		}
		parenIdx += i
		// Копируем всё до скобки
		result.WriteString(expr[i:parenIdx])
		// Находим matching closing bracket
		depth := 1
		j := parenIdx + 1
		for j < len(expr) && depth > 0 {
			switch expr[j] {
			case '(':
				depth++
			case ')':
				depth--
			}
			j++
		}
		// Проверяем, содержит ли содержимое скобок SELECT (подзапрос)
		content := lower[parenIdx+1 : j-1]
		if strings.Contains(content, "select") {
			// Это подзапрос — пропускаем его целиком
		} else {
			// Не подзапрос — сохраняем содержимое скобок
			result.WriteString(expr[parenIdx:j])
		}
		i = j
	}
	return result.String()
}

// extractOnClauses извлекает ON-условия из JOIN-выражений в запросе.
func extractOnClauses(queryText string) []string {
	result := make([]string, 0)
	lower := strings.ToLower(queryText)

	stopWords := []string{
		"where", "group", "order", "having", "union",
		"join", "inner", "left", "right", "outer", "full", "cross",
		"option",
	}

	searchFrom := 0
	for {
		onIdx := findKeywordPosition(lower[searchFrom:], "on")
		if onIdx < 0 {
			break
		}
		onIdx += searchFrom
		start := onIdx + 2 // skip "on"
		// Пропускаем whitespace
		for start < len(lower) && (lower[start] == ' ' || lower[start] == '\t' || lower[start] == '\n' || lower[start] == '\r') {
			start++
		}
		// Ищем конец ON-условия — следующий stop-word или ; или конец строки
		end := start
		depth := 0
	stopLoop:
		for end < len(lower) {
			ch := lower[end]
			if ch == '(' {
				depth++
			} else if ch == ')' {
				if depth > 0 {
					depth--
				}
			} else if ch == ';' && depth == 0 {
				break
			} else if depth == 0 {
				for _, kw := range stopWords {
					if keywordMatchAt(lower, end, kw) {
						break stopLoop
					}
				}
			}
			end++
		}
		if end > start {
			result = append(result, strings.TrimSpace(queryText[start:end]))
		}
		searchFrom = onIdx + 2
	}
	return result
}

// skipStringLiteral пропускает строковый литерал, начинающийся с кавычки в
// позиции i, и возвращает индекс закрывающей кавычки. Для незакрытого литерала
// возвращает len(s). Предусловие: s[i] — символ одинарной кавычки.
func skipStringLiteral(s string, i int) int {
	i++
	for i < len(s) && s[i] != '\'' {
		i++
	}
	return i
}

// extractComparisons разбивает выражение на подусловия по AND/OR (top-level)
// и для каждого находит оператор сравнения на top-level (вне скобок).
// Если подусловие заключено в скобки и не содержит top-level оператора,
// рекурсивно обрабатывает содержимое скобок.
func extractComparisons(expr string) []comparisonExpr {
	result := make([]comparisonExpr, 0)

	// Разбиваем по AND/OR на top-level
	subExprs := splitByAndOr(expr)
	for _, sub := range subExprs {
		trimmed := strings.TrimSpace(sub)
		if trimmed == "" {
			continue
		}
		cmp := findComparisonOperator(trimmed)
		if cmp.op != "" {
			result = append(result, cmp)
			continue
		}
		// Если нет top-level оператора и выражение обёрнуто в скобки — рекурсивно
		if len(trimmed) >= 2 && trimmed[0] == '(' && trimmed[len(trimmed)-1] == ')' {
			// Проверяем что внешние скобки охватывают всё выражение
			depth := 0
			allMatched := true
			// Байтовый цикл (не range по рунам): '(' , ')' и '\'' — ASCII, а
			// UTF-8 continuation-байты (0x80–0xBF) с ними не конфликтуют, поэтому
			// поведение прежней итерации по рунам сохраняется. Строковые литералы
			// пропускаются: ')' внутри '...' не роняет глубину скобок.
			for i := 0; i < len(trimmed); i++ {
				ch := trimmed[i]
				if ch == '\'' {
					i = skipStringLiteral(trimmed, i)
					continue
				}
				if ch == '(' {
					depth++
				} else if ch == ')' {
					depth--
					if depth == 0 && i < len(trimmed)-1 {
						allMatched = false
						break
					}
				}
			}
			if allMatched {
				result = append(result, extractComparisons(trimmed[1:len(trimmed)-1])...)
			}
		}
	}
	return result
}

// splitByAndOr разбивает выражение по top-level AND/OR.
func splitByAndOr(expr string) []string {
	result := make([]string, 0)
	lower := strings.ToLower(expr)
	depth := 0
	caseDepth := 0
	start := 0

	for i := 0; i < len(lower); i++ {
		ch := lower[i]
		// Пропускаем строковые литералы: and/or и скобки внутри '...' не режут
		// выражение и не меняют глубину скобок. Индексы lower совпадают с expr
		// (ToLower сохраняет длину байтов для ASCII).
		if ch == '\'' {
			i = skipStringLiteral(lower, i)
			continue
		}
		if ch == '(' {
			depth++
		} else if ch == ')' && depth > 0 {
			depth--
		}
		// Отслеживаем CASE ... END
		if isWordBoundary(lower, i-1) && strings.HasPrefix(lower[i:], "case") && isWordBoundary(lower, i+4) {
			caseDepth++
		}
		if isWordBoundary(lower, i-1) && strings.HasPrefix(lower[i:], "end") && isWordBoundary(lower, i+3) && caseDepth > 0 {
			caseDepth--
		}

		if depth == 0 && caseDepth == 0 {
			if isWordBoundary(lower, i-1) && strings.HasPrefix(lower[i:], "and") && isWordBoundary(lower, i+3) {
				result = append(result, expr[start:i])
				start = i + 3
				i += 2
			} else if isWordBoundary(lower, i-1) && strings.HasPrefix(lower[i:], "or") && isWordBoundary(lower, i+2) {
				result = append(result, expr[start:i])
				start = i + 2
				i += 1
			}
		}
	}
	result = append(result, expr[start:])
	return result
}

// findComparisonOperator находит оператор сравнения на top-level (глубина скобок = 0)
// и возвращает пару операндов с оператором.
func findComparisonOperator(expr string) comparisonExpr {
	lower := strings.ToLower(expr)
	depth := 0
	caseDepth := 0

	// Список операторов в порядке проверки (длинные сначала)
	operators := []string{"<>", "!=", "<=", ">=", "=", "<", ">"}

	for i := 0; i < len(expr); i++ {
		ch := expr[i]

		// Пропускаем строковые литералы при любой глубине скобок — до инкремента
		// depth от '(' и до CASE/END-проверок: скобки и слова case/end внутри
		// '...' не влияют на счётчики глубины и границами не являются.
		if ch == '\'' {
			i = skipStringLiteral(expr, i)
			continue
		}

		if ch == '(' {
			depth++
			continue
		}
		if ch == ')' && depth > 0 {
			depth--
			continue
		}

		// Отслеживаем CASE ... END
		if isWordBoundary(lower, i-1) && strings.HasPrefix(lower[i:], "case") && isWordBoundary(lower, i+4) {
			caseDepth++
			continue
		}
		if isWordBoundary(lower, i-1) && strings.HasPrefix(lower[i:], "end") && isWordBoundary(lower, i+3) && caseDepth > 0 {
			caseDepth--
			continue
		}

		if depth > 0 || caseDepth > 0 {
			continue
		}

		for _, op := range operators {
			if i+len(op) <= len(expr) && expr[i:i+len(op)] == op {
				// Проверяем что это не часть слова (например, = в != уже обработан)
				if op == "=" && i > 0 && (expr[i-1] == '<' || expr[i-1] == '>' || expr[i-1] == '!') {
					continue
				}
				left := strings.TrimSpace(expr[:i])
				right := strings.TrimSpace(expr[i+len(op):])
				if left == "" || right == "" {
					return comparisonExpr{}
				}
				// Непарная закрывающая скобка в левом операнде — артефакт нарезки
				// query-фрагмента (захвачено начало объемлющего выражения):
				// валидного префикса нет, сравнение пропускаем.
				if hasUnbalancedCloseParen(left) {
					continue
				}
				// Правый операнд усекается на первой закрывающей скобке, не имеющей
				// парной открывающей внутри операнда: текст за ней принадлежит
				// объемлющему выражению (хвост огрызка фрагмента).
				if idx := scanUnbalancedCloseParen(right); idx >= 0 {
					right = strings.TrimSpace(right[:idx])
					if right == "" {
						return comparisonExpr{}
					}
				}
				// Отбрасываем сравнения, где операнд содержит SQL-ключевые слова
				// (join, on, where, from, select и т.д.) — это артефакт парсинга,
				// когда WHERE/ON часть захватила соседние конструкции
				if containsSQLStatementKeyword(left) || containsSQLStatementKeyword(right) {
					continue
				}
				return comparisonExpr{left: left, right: right, op: op}
			}
		}
	}
	return comparisonExpr{}
}

// scanUnbalancedCloseParen возвращает индекс первой закрывающей скобки, не
// имеющей парной открывающей внутри текста (уводящей глубину в минус), или -1,
// если такой скобки нет. Строковые литералы пропускаются (как и при поиске
// оператора): скобка внутри '...' границей операнда не является.
func scanUnbalancedCloseParen(s string) int {
	depth := 0
	for i := 0; i < len(s); i++ {
		switch s[i] {
		case '\'':
			i++
			for i < len(s) && s[i] != '\'' {
				i++
			}
		case '(':
			depth++
		case ')':
			depth--
			if depth < 0 {
				return i
			}
		}
	}
	return -1
}

// hasUnbalancedCloseParen сообщает, содержит ли текст закрывающую скобку,
// не имеющую парной открывающей внутри него (признак огрызка query-фрагмента).
func hasUnbalancedCloseParen(s string) bool {
	return scanUnbalancedCloseParen(s) >= 0
}

// extractCaseWhenConditions извлекает WHEN-условия из CASE ... END конструкций.
func extractCaseWhenConditions(queryText string) []string {
	result := make([]string, 0)
	lower := strings.ToLower(queryText)

	searchFrom := 0
	for {
		caseIdx := findKeywordPosition(lower[searchFrom:], "case")
		if caseIdx < 0 {
			break
		}
		caseIdx += searchFrom

		// Находим соответствующий END
		depth := 1
		endIdx := caseIdx + 4
		for endIdx < len(lower) {
			if isWordBoundary(lower, endIdx-1) && strings.HasPrefix(lower[endIdx:], "case") && isWordBoundary(lower, endIdx+4) {
				depth++
				endIdx += 4
				continue
			}
			if isWordBoundary(lower, endIdx-1) && strings.HasPrefix(lower[endIdx:], "end") && isWordBoundary(lower, endIdx+3) {
				depth--
				if depth == 0 {
					break
				}
				endIdx += 3
				continue
			}
			endIdx++
		}
		if endIdx >= len(lower) {
			// END не найден (парсер мог отрезать его в другой фрагмент) —
			// используем остаток текста как тело CASE
			endIdx = len(lower)
		}

		caseBody := queryText[caseIdx+4 : endIdx]
		caseBodyLower := lower[caseIdx+4 : endIdx]

		// Извлекаем WHEN-условия
		whenIdx := 0
		for {
			pos := findKeywordPosition(caseBodyLower[whenIdx:], "when")
			if pos < 0 {
				break
			}
			pos += whenIdx

			// Находим THEN на top-level
			thenIdx := pos + 4
			depth2 := 0
			for thenIdx < len(caseBodyLower) {
				ch := caseBodyLower[thenIdx]
				if ch == '(' {
					depth2++
				} else if ch == ')' && depth2 > 0 {
					depth2--
				}
				if depth2 == 0 && isWordBoundary(caseBodyLower, thenIdx-1) && strings.HasPrefix(caseBodyLower[thenIdx:], "then") && isWordBoundary(caseBodyLower, thenIdx+4) {
					break
				}
				thenIdx++
			}
			if thenIdx >= len(caseBodyLower) {
				break
			}

			whenCond := caseBody[pos+4 : thenIdx]
			result = append(result, strings.TrimSpace(whenCond))
			whenIdx = thenIdx + 4
		}

		searchFrom = endIdx + 3
		if searchFrom >= len(lower) {
			break
		}
	}

	return result
}

// extractCaseThenElseExpressions извлекает THEN/ELSE результатные выражения из CASE ... END.
// Возвращает список выражений (THEN-результаты + ELSE-результат), без WHEN-условий.
func extractCaseThenElseExpressions(queryText string) []string {
	result := make([]string, 0)
	lower := strings.ToLower(queryText)

	searchFrom := 0
	for {
		caseIdx := findKeywordPosition(lower[searchFrom:], "case")
		if caseIdx < 0 {
			break
		}
		caseIdx += searchFrom

		// Находим соответствующий END
		depth := 1
		endIdx := caseIdx + 4
		for endIdx < len(lower) {
			if isWordBoundary(lower, endIdx-1) && strings.HasPrefix(lower[endIdx:], "case") && isWordBoundary(lower, endIdx+4) {
				depth++
				endIdx += 4
				continue
			}
			if isWordBoundary(lower, endIdx-1) && strings.HasPrefix(lower[endIdx:], "end") && isWordBoundary(lower, endIdx+3) {
				depth--
				if depth == 0 {
					break
				}
				endIdx += 3
				continue
			}
			endIdx++
		}
		if endIdx >= len(lower) {
			endIdx = len(lower)
		}

		caseBody := queryText[caseIdx+4 : endIdx]
		caseBodyLower := lower[caseIdx+4 : endIdx]

		// Проходим по WHEN...THEN парам и ELSE, извлекая результатные выражения
		pos := 0
		for {
			whenIdx := findKeywordPosition(caseBodyLower[pos:], "when")
			if whenIdx < 0 {
				break
			}
			whenIdx += pos

			// Находим THEN на top-level
			thenIdx := whenIdx + 4
			depth2 := 0
			for thenIdx < len(caseBodyLower) {
				ch := caseBodyLower[thenIdx]
				if ch == '(' {
					depth2++
				} else if ch == ')' && depth2 > 0 {
					depth2--
				}
				if depth2 == 0 && isWordBoundary(caseBodyLower, thenIdx-1) && strings.HasPrefix(caseBodyLower[thenIdx:], "then") && isWordBoundary(caseBodyLower, thenIdx+4) {
					break
				}
				thenIdx++
			}
			if thenIdx >= len(caseBodyLower) {
				break
			}

			// Результат THEN — от thenIdx+4 до следующего WHEN/ELSE/END на top-level
			resultStart := thenIdx + 4
			resultEnd := resultStart
			depth3 := 0
			for resultEnd < len(caseBodyLower) {
				ch := caseBodyLower[resultEnd]
				if ch == '(' {
					depth3++
				} else if ch == ')' && depth3 > 0 {
					depth3--
				}
				if depth3 == 0 {
					if isWordBoundary(caseBodyLower, resultEnd-1) && strings.HasPrefix(caseBodyLower[resultEnd:], "when") && isWordBoundary(caseBodyLower, resultEnd+4) {
						break
					}
					if isWordBoundary(caseBodyLower, resultEnd-1) && strings.HasPrefix(caseBodyLower[resultEnd:], "else") && isWordBoundary(caseBodyLower, resultEnd+4) {
						break
					}
					if isWordBoundary(caseBodyLower, resultEnd-1) && strings.HasPrefix(caseBodyLower[resultEnd:], "end") && isWordBoundary(caseBodyLower, resultEnd+3) {
						break
					}
				}
				resultEnd++
			}
			thenExpr := strings.TrimSpace(caseBody[resultStart:resultEnd])
			if thenExpr != "" {
				result = append(result, thenExpr)
			}
			pos = resultEnd
		}

		// Извлекаем ELSE-результат
		elseIdx := findKeywordPosition(caseBodyLower[pos:], "else")
		if elseIdx >= 0 {
			elseIdx += pos
			elseStart := elseIdx + 4
			elseEnd := elseStart
			depth4 := 0
			for elseEnd < len(caseBodyLower) {
				ch := caseBodyLower[elseEnd]
				if ch == '(' {
					depth4++
				} else if ch == ')' && depth4 > 0 {
					depth4--
				}
				if depth4 == 0 && isWordBoundary(caseBodyLower, elseEnd-1) && strings.HasPrefix(caseBodyLower[elseEnd:], "end") && isWordBoundary(caseBodyLower, elseEnd+3) {
					break
				}
				elseEnd++
			}
			elseExpr := strings.TrimSpace(caseBody[elseStart:elseEnd])
			if elseExpr != "" {
				result = append(result, elseExpr)
			}
		}

		searchFrom = endIdx + 3
		if searchFrom >= len(lower) {
			break
		}
	}

	return result
}

// extractParenContent извлекает содержимое скобок начиная с позиции openIdx.
// Возвращает содержимое без внешних скобок и индекс закрывающей скобки.
func extractParenContent(text string, openIdx int) (string, int) {
	if openIdx >= len(text) || text[openIdx] != '(' {
		return "", openIdx
	}
	depth := 0
	for i := openIdx; i < len(text); i++ {
		switch text[i] {
		case '(':
			depth++
		case ')':
			depth--
			if depth == 0 {
				return text[openIdx+1 : i], i + 1
			}
		}
	}
	return "", len(text)
}

// extractInsertSelectExpr извлекает SELECT-часть из INSERT...SELECT.
func extractInsertSelectExpr(queryText string) string {
	selectIdx := findTopLevelKeywordPosition(queryText, "select")
	if selectIdx < 0 {
		return ""
	}
	// Ищем FROM после SELECT
	rest := queryText[selectIdx:]
	fromIdx := findTopLevelKeywordPosition(rest, "from")
	if fromIdx < 0 {
		return ""
	}
	return strings.TrimSpace(rest[:fromIdx])
}

// extractFirstSelectBeforeUnion извлекает первый SELECT до первого UNION.
func extractFirstSelectBeforeUnion(queryText string) (string, bool) {
	lower := strings.ToLower(queryText)
	if !strings.HasPrefix(strings.TrimSpace(lower), "select") {
		return "", false
	}
	unionIdx := findTopLevelKeywordPosition(queryText, "union")
	if unionIdx < 0 {
		return "", false
	}
	return strings.TrimSpace(queryText[:unionIdx]), true
}

// extractSelectColumnNames извлекает имена колонок из SELECT-части
// (между SELECT и FROM). Возвращает map нижнего регистра.
func extractSelectColumnNames(selectStmt string) map[string]struct{} {
	result := make(map[string]struct{})
	lower := strings.ToLower(selectStmt)
	if !strings.HasPrefix(strings.TrimSpace(lower), "select") {
		return result
	}
	fromIdx := findTopLevelKeywordPosition(selectStmt, "from")
	if fromIdx < 0 {
		return result
	}
	selectPart := strings.TrimSpace(selectStmt[len("select"):fromIdx])
	if selectPart == "" {
		return result
	}
	parts := splitTopLevelCSV(selectPart)
	for _, part := range parts {
		name := extractColumnAliasName(strings.TrimSpace(part))
		if name != "" {
			result[strings.ToLower(name)] = struct{}{}
		}
	}
	return result
}

// extractColumnAliasName извлекает имя/алиас из выражения колонки SELECT.
// "col AS alias" → "alias", "col alias" → "alias", "col" → "col".
func extractColumnAliasName(expr string) string {
	// Убираем TOP N
	expr = reParserTopN.ReplaceAllString(expr, "")
	expr = strings.TrimSpace(expr)
	if expr == "" {
		return ""
	}
	// Проверяем "expr AS alias"
	if m := reParserAsAlias.FindStringSubmatch(expr); len(m) == 2 {
		return m[1]
	}
	// Проверяем "expr alias" (последний идентификатор без ключевого слова)
	// Разбиваем по пробелам, берём последний токен если он идентификатор
	tokens := strings.Fields(expr)
	if len(tokens) == 0 {
		return ""
	}
	// Если один токен — это просто имя колонки
	if len(tokens) == 1 {
		// Убираем квалификацию table.column → column
		clean := tokens[0]
		if dotIdx := strings.LastIndex(clean, "."); dotIdx >= 0 {
			clean = clean[dotIdx+1:]
		}
		// Проверяем что это идентификатор
		if reParserIdentifierOnly.MatchString(clean) {
			return clean
		}
		return ""
	}
	// Несколько токенов: последний может быть алиасом
	last := tokens[len(tokens)-1]
	// Предпоследний не должен быть ключевым словом (AS уже обработано выше)
	if reParserIdentifierOnly.MatchString(last) {
		// Проверяем что предпоследний токен не ключевое слово
		prev := strings.ToLower(tokens[len(tokens)-2])
		keywords := map[string]bool{
			"from": true, "where": true, "and": true, "or": true,
			"not": true, "is": true, "in": true, "like": true,
			"between": true, "join": true, "on": true, "as": true,
			"case": true, "when": true, "then": true, "else": true,
			"end": true, "null": true, "select": true,
		}
		if !keywords[prev] {
			return last
		}
	}
	// Имя колонки из первого токена
	clean := tokens[0]
	if dotIdx := strings.LastIndex(clean, "."); dotIdx >= 0 {
		clean = clean[dotIdx+1:]
	}
	if reParserIdentifierOnly.MatchString(clean) {
		return clean
	}
	return ""
}

// extractOrderByColumns извлекает список колонок из ORDER BY.
func extractOrderByColumns(queryText string) []string {
	orderIdx := findTopLevelKeywordPosition(queryText, "order")
	if orderIdx < 0 {
		return nil
	}
	rest := queryText[orderIdx+5:]
	restLower := strings.ToLower(rest)
	restTrimmed := strings.TrimSpace(restLower)
	if !strings.HasPrefix(restTrimmed, "by") {
		return nil
	}
	byEnd := orderIdx + 5 + strings.Index(restLower, "by") + 2
	// ORDER BY может быть последним — берём до конца или до следующего top-level keyword
	remaining := queryText[byEnd:]
	// Ищем конец ORDER BY (следующий top-level keyword или конец текста)
	endKeywords := []string{"for", "compute", "option", "union", "except", "intersect"}
	endIdx := len(remaining)
	for _, kw := range endKeywords {
		kwIdx := findTopLevelKeywordPosition(remaining, kw)
		if kwIdx >= 0 && kwIdx < endIdx {
			endIdx = kwIdx
		}
	}
	orderByPart := strings.TrimSpace(remaining[:endIdx])
	if orderByPart == "" {
		return nil
	}
	// Обрезаем макросы M_FORCEORDER и подобные в конце
	orderByLower := strings.ToLower(orderByPart)
	for _, macro := range forceOrderMacros {
		macroLower := strings.ToLower(macro)
		if strings.HasSuffix(orderByLower, macroLower) {
			orderByPart = strings.TrimSpace(orderByPart[:len(orderByPart)-len(macro)])
			break
		}
	}
	// Разделяем по запятым на top-level
	cols := splitTopLevelCSV(orderByPart)
	result := make([]string, 0, len(cols))
	for _, col := range cols {
		colTrimmed := strings.TrimSpace(col)
		// Убираем ASC/DESC
		colTrimmed = reParserOrderAscDesc.ReplaceAllString(colTrimmed, "")
		colTrimmed = strings.TrimSpace(colTrimmed)
		if colTrimmed != "" {
			result = append(result, colTrimmed)
		}
	}
	return result
}

// extractFuncColumnRefs ищет в выражении вызовы функций вида funcName(arg1, arg2, ...)
// и возвращает пары (funcName, column) для аргументов, являющихся именами столбцов.
func extractFuncColumnRefs(expr string) []funcColumnRef {
	result := make([]funcColumnRef, 0)

	// Удаляем строковые литералы
	cleaned := reStringLiteral.ReplaceAllString(expr, "")

	// Ищем вызовы функций: identifier(args)
	funcRe := reFuncName
	matches := funcRe.FindAllStringSubmatchIndex(cleaned, -1)

	for _, m := range matches {
		funcName := cleaned[m[2]:m[3]]
		lowerFunc := strings.ToLower(funcName)

		// Пропускаем CAST/CONVERT — это не функции в классическом смысле
		if lowerFunc == "cast" || lowerFunc == "convert" {
			continue
		}
		// Пропускаем ключевые слова SQL (and, or, not, in, is, like, ...)
		if sqlKeywordsMap[lowerFunc] {
			continue
		}
		// Пропускаем макросы Diasoft (M_*)
		if sqlMacrosMap[lowerFunc] {
			continue
		}

		// Извлекаем содержимое скобок с учётом вложенности
		parenStart := m[1] - 1 // позиция '('
		depth := 0
		end := parenStart
		for end < len(cleaned) {
			switch cleaned[end] {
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
		if end <= parenStart {
			continue
		}
		args := cleaned[parenStart+1 : end]

		// Разбиваем аргументы по запятой (top-level)
		argParts := splitTopLevelCSV(args)
		for _, arg := range argParts {
			trimmed := strings.TrimSpace(arg)
			if trimmed == "" {
				continue
			}
			// Пропускаем переменные, числа, строки
			if strings.HasPrefix(trimmed, "@") {
				continue
			}
			if reDigitStart.MatchString(trimmed) {
				continue
			}
			if trimmed == "*" {
				continue
			}
			// Извлекаем имя столбца: может быть alias.column или просто column
			colRe := reColumnRef
			colMatch := colRe.FindStringSubmatch(trimmed)
			if colMatch == nil {
				continue
			}
			// Если есть alias.column, берём column; иначе берём просто column
			var colName string
			var colAlias string
			if colMatch[2] != "" {
				colName = sqlparser.NormalizeIdentifier(colMatch[2])
				colAlias = sqlparser.NormalizeIdentifier(colMatch[1])
			} else {
				colName = sqlparser.NormalizeIdentifier(colMatch[1])
			}
			// Пропускаем ключевые слова и функции
			lowerCol := strings.ToLower(colName)
			if sqlKeywordsMap[lowerCol] || sqlFunctionsMap[lowerCol] || sqlDataTypesMap[lowerCol] {
				continue
			}
			result = append(result, funcColumnRef{
				funcName: funcName,
				column:   colName,
				alias:    colAlias,
			})
		}
	}

	return result
}

// extractFuncInnerArgs извлекает аргументы из вызова функции funcName(arg1, arg2, ...).
func extractFuncInnerArgs(expr string) []string {
	// Находим первую '(' и соответствующую ')'
	start := strings.Index(expr, "(")
	if start < 0 {
		return nil
	}
	depth := 0
	end := start
	for end < len(expr) {
		switch expr[end] {
		case '(':
			depth++
		case ')':
			depth--
			if depth == 0 {
				goto found
			}
		}
		end++
	}
found:
	if end <= start {
		return nil
	}
	inner := expr[start+1 : end]
	return splitTopLevelCSV(inner)
}

// extractFromClause извлекает FROM-часть из текста запроса.
func extractFromClause(queryText string) string {
	fromIdx := findTopLevelKeywordPosition(queryText, "from")
	if fromIdx < 0 {
		return ""
	}
	endMarkers := []string{"where", "group", "order", "having", "union", "option"}
	end := len(queryText)
	for _, marker := range endMarkers {
		if idx := findTopLevelKeywordPosition(queryText[fromIdx:], marker); idx >= 0 {
			absIdx := fromIdx + idx
			if absIdx < end {
				end = absIdx
			}
		}
	}
	return queryText[fromIdx:end]
}
