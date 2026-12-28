package review

import (
	"strings"

	sqlparser "github.com/codebase/internal/parser/sql"
)

// ctePreamble — результат разбора CTE-преамбулы оператора.
// Rest — остаток текста после последнего CTE-тела (основной оператор),
// RestOffset — байтовое смещение Rest в исходном тексте.
type ctePreamble struct {
	HasCTE     bool
	Names      map[string]struct{}
	NameList   []string
	Bodies     []string
	Rest       string
	RestOffset int
}

// Contains сообщает, объявлено ли имя CTE в преамбуле (case-insensitive,
// с нормализацией квотирования и schema-префикса).
func (p ctePreamble) Contains(name string) bool {
	if len(p.Names) == 0 {
		return false
	}
	norm := strings.ToLower(sqlparser.NormalizeQualifiedIdentifier(strings.TrimSpace(name)))
	_, ok := p.Names[norm]
	return ok
}

// startsWithCTEPreambleHeader проверяет, что текст начинается с заголовка
// CTE-преамбулы (в т.ч. незавершённого и многострочного: `with name as` без
// открывающей `(` на текущей строке). Отличает `WITH (hint)` и `WITH TIES`.
func startsWithCTEPreambleHeader(text string) bool {
	p := skipSQLWSAndComments(text, 0)
	if p < len(text) && text[p] == ';' {
		p++
		p = skipSQLWSAndComments(text, p)
	}
	if !keywordAtFold(text, p, "with") {
		return false
	}
	p = skipSQLWSAndComments(text, p+len("with"))
	if p >= len(text) {
		return true
	}
	rawName, next, quoted, ok := readSQLIdentifierAt(text, p)
	if !ok {
		return false
	}
	if !quoted && strings.EqualFold(rawName, "recursive") {
		p = skipSQLWSAndComments(text, next)
		if p >= len(text) {
			return true
		}
		rawName, next, quoted, ok = readSQLIdentifierAt(text, p)
		if !ok {
			return false
		}
	}
	if !quoted {
		switch strings.ToUpper(rawName) {
		case "TIES", "AS", "SELECT", "INSERT", "UPDATE", "DELETE", "MERGE", "WITH":
			return false
		}
	}
	p = skipSQLWSAndComments(text, next)
	if p >= len(text) {
		return true
	}
	if text[p] == '(' {
		end, closed := skipBalancedParens(text, p)
		if !closed {
			return true
		}
		p = skipSQLWSAndComments(text, end)
		if p >= len(text) {
			return true
		}
	}
	if !keywordAtFold(text, p, "as") {
		return false
	}
	p = skipSQLWSAndComments(text, p+len("as"))
	if p >= len(text) {
		return true
	}
	return text[p] == '('
}

// isCTEPreambleInProgress возвращает true, пока оператор находится внутри CTE-
// преамбулы (заголовок/тело ещё не закрыты или основной оператор не начался).
func isCTEPreambleInProgress(text string) bool {
	pre := parseCTEPreamble(text)
	if pre.HasCTE {
		return strings.TrimSpace(pre.Rest) == ""
	}
	return isCTEPreambleStart(text) || startsWithCTEPreambleHeader(text)
}

func normalizeCTEName(raw string) string {
	return strings.ToLower(sqlparser.NormalizeIdentifier(strings.TrimSpace(raw)))
}

// parseCTEPreamble разбирает ведущую CTE-преамбулу
// `[;] WITH [RECURSIVE] name [(cols)] AS (query) [, ...]`.
// WITH (hint) и WITH TIES не считаются CTE. Скобки тела балансируются с
// учётом строк, комментариев и квотированных идентификаторов.
func parseCTEPreamble(text string) ctePreamble {
	no := ctePreamble{}
	p := skipSQLWSAndComments(text, 0)
	if p < len(text) && text[p] == ';' {
		p++
		p = skipSQLWSAndComments(text, p)
	}
	if !keywordAtFold(text, p, "with") {
		return no
	}
	p += len("with")
	p = skipSQLWSAndComments(text, p)

	readName := func(pos int) (raw string, end int, quoted bool, ok bool) {
		return readSQLIdentifierAt(text, pos)
	}

	rawName, p, quoted, ok := readName(p)
	if !ok {
		return no
	}
	if !quoted && strings.EqualFold(rawName, "recursive") {
		p = skipSQLWSAndComments(text, p)
		rawName, p, quoted, ok = readName(p)
		if !ok {
			return no
		}
	}
	if !quoted {
		upper := strings.ToUpper(rawName)
		switch upper {
		case "TIES", "AS", "SELECT", "INSERT", "UPDATE", "DELETE", "MERGE", "WITH":
			return no
		}
	}

	names := make(map[string]struct{})
	nameList := make([]string, 0)
	bodies := make([]string, 0)
	for {
		name := normalizeCTEName(rawName)
		if name == "" {
			return no
		}
		p = skipSQLWSAndComments(text, p)

		// Опциональный список колонок CTE: name (col1, col2)
		if p < len(text) && text[p] == '(' {
			end, closed := skipBalancedParens(text, p)
			if !closed {
				return no
			}
			p = skipSQLWSAndComments(text, end)
		}

		if !keywordAtFold(text, p, "as") {
			return no
		}
		p += len("as")
		p = skipSQLWSAndComments(text, p)
		if p >= len(text) || text[p] != '(' {
			return no
		}
		bodyStart := p
		bodyEnd, closed := skipBalancedParens(text, p)
		if !closed {
			return no
		}
		bodies = append(bodies, text[bodyStart+1:bodyEnd-1])
		if _, exists := names[name]; !exists {
			nameList = append(nameList, name)
		}
		names[name] = struct{}{}
		p = skipSQLWSAndComments(text, bodyEnd)

		if p < len(text) && text[p] == ',' {
			p = skipSQLWSAndComments(text, p+1)
			rawName, p, quoted, ok = readName(p)
			if !ok {
				return no
			}
			continue
		}
		break
	}

	return ctePreamble{
		HasCTE:     true,
		Names:      names,
		NameList:   nameList,
		Bodies:     bodies,
		Rest:       text[p:],
		RestOffset: p,
	}
}

// isCTEPreambleStart проверяет начало CTE-преамбулы, не требуя её полноты:
// используется построчными сканерами на первой строке многострочного CTE.
func isCTEPreambleStart(text string) bool {
	p := skipSQLWSAndComments(text, 0)
	if p < len(text) && text[p] == ';' {
		p++
		p = skipSQLWSAndComments(text, p)
	}
	if !keywordAtFold(text, p, "with") {
		return false
	}
	p = skipSQLWSAndComments(text, p+len("with"))
	rawName, p, quoted, ok := readSQLIdentifierAt(text, p)
	if !ok {
		return false
	}
	if !quoted && strings.EqualFold(rawName, "recursive") {
		p = skipSQLWSAndComments(text, p)
		rawName, p, quoted, ok = readSQLIdentifierAt(text, p)
		if !ok {
			return false
		}
	}
	if !quoted {
		switch strings.ToUpper(rawName) {
		case "TIES", "AS", "SELECT", "INSERT", "UPDATE", "DELETE", "MERGE", "WITH":
			return false
		}
	}
	p = skipSQLWSAndComments(text, p)
	if p >= len(text) {
		return false
	}
	// Опциональный список колонок CTE: name (col1, col2) AS (...)
	if text[p] == '(' {
		end, closed := skipBalancedParens(text, p)
		if !closed {
			return false
		}
		p = skipSQLWSAndComments(text, end)
	}
	if !keywordAtFold(text, p, "as") {
		return false
	}
	p = skipSQLWSAndComments(text, p+len("as"))
	return p < len(text) && text[p] == '('
}

// isOnlyCTEPreamble сообщает, что фрагмент содержит только CTE-преамбулу без
// основного оператора (нужно сегментаторам, чтобы не отрывать main DML).
func isOnlyCTEPreamble(segment string) bool {
	if strings.TrimSpace(segment) == "" {
		return false
	}
	pre := parseCTEPreamble(segment)
	return pre.HasCTE && strings.TrimSpace(pre.Rest) == ""
}

// cteMainStatementType возвращает тип основного оператора после CTE-преамбулы.
func cteMainStatementType(rest string) string {
	p := skipSQLWSAndComments(rest, 0)
	if p < len(rest) && rest[p] == ';' {
		p = skipSQLWSAndComments(rest, p+1)
	}
	raw, _, quoted, ok := readSQLIdentifierAt(rest, p)
	if !ok || quoted {
		return ""
	}
	switch strings.ToLower(raw) {
	case "select", "insert", "update", "delete", "merge":
		return strings.ToLower(raw)
	}
	return ""
}

// lineStartsNewStatement сообщает, что строка начинает новый SQL-оператор
// (DML или CTE-оператор). WITH (hint) и WITH TIES новым оператором не являются.
func lineStartsNewStatement(lower string) bool {
	trimmed := strings.TrimSpace(lower)
	trimmed = strings.TrimSpace(strings.TrimPrefix(trimmed, ";"))
	if conditionNewStmtRe.MatchString(lower) {
		if strings.HasPrefix(trimmed, "with") {
			return isCTEPreambleStart(lower) || startsWithCTEPreambleHeader(lower)
		}
		return true
	}
	return isCTEPreambleStart(lower) || startsWithCTEPreambleHeader(lower)
}

// findCTEStatementStart ищет в строке начало CTE-оператора и возвращает тип
// основного оператора (для неполной многострочной преамбулы — placeholder
// "select", уточняемый анализатором по накопленному буферу).
func findCTEStatementStart(lower string) (stmtType string, idx int, ok bool) {
	for i := 0; i+4 <= len(lower); i++ {
		if lower[i] != 'w' {
			continue
		}
		if !keywordAtFold(lower, i, "with") {
			continue
		}
		pre := parseCTEPreamble(lower[i:])
		if pre.HasCTE {
			t := cteMainStatementType(pre.Rest)
			if t == "" {
				t = "select"
			}
			return t, i, true
		}
		if isCTEPreambleStart(lower[i:]) || startsWithCTEPreambleHeader(lower[i:]) {
			return "select", i, true
		}
	}
	return "", -1, false
}

// stripCTEPreambleText возвращает основной оператор без CTE-преамбулы
// (или исходный текст, если преамбулы нет).
func stripCTEPreambleText(text string) string {
	pre := parseCTEPreamble(text)
	if !pre.HasCTE {
		return text
	}
	return strings.TrimSpace(pre.Rest)
}

// applyCTEToAliasMap подменяет в карте алиасов CTE-имена на простую базовую
// таблицу CTE (если тело CTE читает одну таблицу без соединений). Это
// ограниченный pass-through для типовых правил, не семантический резолв.
func resolveCTEBaseTables(pre ctePreamble) map[string]string {
	cteBase := make(map[string]string)
	// Несколько проходов, чтобы разрешить CTE, ссылающийся на предыдущий CTE.
	for pass := 0; pass < len(pre.Bodies)+1; pass++ {
		changed := false
		for i, body := range pre.Bodies {
			if i >= len(pre.NameList) {
				break
			}
			name := pre.NameList[i]
			if _, done := cteBase[name]; done {
				continue
			}
			base := firstSimpleFromTable(body)
			if base == "" {
				continue
			}
			baseNorm := strings.ToLower(sqlparser.NormalizeQualifiedIdentifier(base))
			if resolved, ok := cteBase[baseNorm]; ok {
				base = resolved
			}
			cteBase[name] = base
			changed = true
		}
		if !changed {
			break
		}
	}
	return cteBase
}

func applyCTETablesToAliasMap(aliasMap map[string]string, cteBase map[string]string) map[string]string {
	if len(aliasMap) == 0 || len(cteBase) == 0 {
		return aliasMap
	}
	result := make(map[string]string, len(aliasMap))
	for k, v := range aliasMap {
		norm := strings.ToLower(sqlparser.NormalizeQualifiedIdentifier(v))
		if base, ok := cteBase[norm]; ok {
			result[k] = base
		} else {
			result[k] = v
		}
	}
	return result
}

func applyCTEToAliasMap(aliasMap map[string]string, queryText string) map[string]string {
	if len(aliasMap) == 0 {
		return aliasMap
	}
	pre := parseCTEPreamble(queryText)
	if !pre.HasCTE {
		return aliasMap
	}
	cteBase := resolveCTEBaseTables(pre)
	if len(cteBase) == 0 {
		return aliasMap
	}
	return applyCTETablesToAliasMap(aliasMap, cteBase)
}

// firstSimpleFromTable возвращает имя первой таблицы из FROM-части простого
// SELECT (без JOIN) тела CTE.
func firstSimpleFromTable(query string) string {
	lower := strings.ToLower(query)
	if !strings.Contains(lower, "select") {
		return ""
	}
	fromIdx := findTopLevelKeywordPosition(query, "from")
	if fromIdx < 0 {
		return ""
	}
	rest := strings.TrimSpace(query[fromIdx+len("from"):])
	raw, _, ok := readQualifiedSQLIdentifierAt(rest, 0)
	if !ok {
		return ""
	}
	return normalizeQualifiedPreserve(raw)
}
