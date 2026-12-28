package sql

import "strings"

type insertLastKind int

const (
	insertLastTable insertLastKind = iota
	insertLastHint
	insertLastHintClose
	insertLastValues
	insertLastOther
)

type insertFieldsState struct {
	target          string
	pending         bool
	inList          bool
	inHint          bool
	depth           int
	expectHintParen bool
	lastKind        insertLastKind
	listStartLine   int
	listStartCol    int
	listText        strings.Builder
}

func newInsertFieldsState() *insertFieldsState {
	return &insertFieldsState{}
}

func (s *insertFieldsState) reset() {
	*s = insertFieldsState{}
}

// begin запускает разбор возможного списка колонок после имени целевой
// таблицы INSERT (remainder — текст строки после имени таблицы).
func (s *insertFieldsState) begin(target, remainder string, lineNum, baseCol int, emit func(target string, cols []string, lineNum, colNumber int)) {
	s.reset()
	s.target = target
	s.pending = true
	s.lastKind = insertLastTable
	if remainder != "" {
		s.feed(remainder, lineNum, baseCol, emit)
	}
}

// continueLine продолжает разбор на следующей строке оператора.
func (s *insertFieldsState) continueLine(text string, lineNum int, emit func(target string, cols []string, lineNum, colNumber int)) {
	if !s.pending && !s.inList && !s.inHint {
		return
	}
	s.feed(text, lineNum, 1, emit)
}

func (s *insertFieldsState) feed(text string, lineNum, baseCol int, emit func(target string, cols []string, lineNum, colNumber int)) {
	for i := 0; i < len(text); {
		ch := text[i]
		if ch == ' ' || ch == '\t' || ch == '\r' || ch == '\n' {
			i++
			continue
		}
		if ch == '-' && i+1 < len(text) && text[i+1] == '-' {
			break
		}
		if ch == '/' && i+1 < len(text) && text[i+1] == '*' {
			if end := strings.Index(text[i+2:], "*/"); end >= 0 {
				i += 2 + end + 2
				continue
			}
			break
		}
		if s.inHint {
			switch ch {
			case '(':
				s.depth++
			case ')':
				s.depth--
				if s.depth <= 0 {
					s.inHint = false
					s.depth = 0
					s.lastKind = insertLastHintClose
				}
			}
			i++
			continue
		}
		if s.inList {
			switch ch {
			case '(':
				s.depth++
				s.listText.WriteByte(ch)
			case ')':
				s.depth--
				if s.depth <= 0 {
					s.finishList(lineNum, emit)
					s.inList = false
					s.pending = false
					return
				}
				s.listText.WriteByte(ch)
			default:
				s.listText.WriteByte(ch)
			}
			i++
			continue
		}
		if !s.pending {
			return
		}
		if ch == '\'' {
			i++
			for i < len(text) {
				if text[i] == '\'' {
					if i+1 < len(text) && text[i+1] == '\'' {
						i += 2
						continue
					}
					i++
					break
				}
				i++
			}
			s.lastKind = insertLastOther
			continue
		}
		if ch == '[' || ch == '"' {
			closeCh := byte(']')
			if ch == '"' {
				closeCh = '"'
			}
			i++
			for i < len(text) {
				if text[i] == closeCh {
					if i+1 < len(text) && text[i+1] == closeCh {
						i += 2
						continue
					}
					i++
					break
				}
				i++
			}
			s.lastKind = insertLastOther
			continue
		}
		if ch == '(' {
			if s.expectHintParen {
				s.expectHintParen = false
				s.inHint = true
				s.depth = 1
				i++
				continue
			}
			if s.lastKind == insertLastValues {
				// values (...) — кортеж значений, не список колонок.
				s.pending = false
				return
			}
			if s.lastKind == insertLastTable || s.lastKind == insertLastHint || s.lastKind == insertLastHintClose {
				s.inList = true
				s.depth = 1
				s.listStartLine = lineNum
				s.listStartCol = baseCol + i
				s.listText.Reset()
				i++
				continue
			}
			i++
			continue
		}
		if ch == ')' || ch == ',' || ch == ';' || ch == '.' {
			i++
			continue
		}
		if isIdentStart(ch) {
			start := i
			i++
			for i < len(text) && isIdentPart(text[i]) {
				i++
			}
			word := text[start:i]
			upper := strings.ToUpper(word)
			if s.expectHintParen {
				// WITH без скобки хинта — не хинт; сбрасываем ожидание.
				s.expectHintParen = false
			}
			switch {
			case upper == "WITH":
				s.expectHintParen = true
				s.lastKind = insertLastOther
			case upper == "VALUES" || upper == "SELECT" || upper == "EXEC" || upper == "EXECUTE" || upper == "DEFAULT" || upper == "OUTPUT":
				s.pending = false
				return
			case hintMacroRe.MatchString(word):
				s.lastKind = insertLastHint
			default:
				s.lastKind = insertLastOther
			}
			continue
		}
		i++
	}
}

func (s *insertFieldsState) finishList(lineNum int, emit func(target string, cols []string, lineNum, colNumber int)) {
	if emit == nil {
		return
	}
	cols := parseInsertColumnList(s.listText.String())
	if len(cols) == 0 {
		return
	}
	emit(s.target, cols, lineNum, s.listStartCol)
}

// parseInsertColumnList разбирает содержимое списка колонок INSERT с учётом
// квотированных идентификаторов [a,b] / "a,b" и вложенных скобок.
func parseInsertColumnList(listText string) []string {
	var parts []string
	var current strings.Builder
	depth := 0
	inBracket := false
	inDouble := false
	for i := 0; i < len(listText); i++ {
		ch := listText[i]
		if inBracket {
			current.WriteByte(ch)
			if ch == ']' {
				if i+1 < len(listText) && listText[i+1] == ']' {
					current.WriteByte(']')
					i++
					continue
				}
				inBracket = false
			}
			continue
		}
		if inDouble {
			current.WriteByte(ch)
			if ch == '"' {
				if i+1 < len(listText) && listText[i+1] == '"' {
					current.WriteByte('"')
					i++
					continue
				}
				inDouble = false
			}
			continue
		}
		switch ch {
		case '[':
			inBracket = true
			current.WriteByte(ch)
		case '"':
			inDouble = true
			current.WriteByte(ch)
		case '(':
			depth++
			current.WriteByte(ch)
		case ')':
			if depth > 0 {
				depth--
			}
			current.WriteByte(ch)
		case ',':
			if depth == 0 {
				parts = append(parts, current.String())
				current.Reset()
			} else {
				current.WriteByte(ch)
			}
		default:
			current.WriteByte(ch)
		}
	}
	parts = append(parts, current.String())

	result := make([]string, 0, len(parts))
	for _, part := range parts {
		raw := strings.TrimSpace(part)
		if raw == "" {
			continue
		}
		// Комментарий в конце элемента списка.
		if idx := strings.Index(raw, "--"); idx >= 0 {
			raw = strings.TrimSpace(raw[:idx])
		}
		if raw == "" {
			continue
		}
		if strings.ContainsAny(raw, "()") {
			continue
		}
		quoted := IsQuotedIdentifier(raw)
		if !quoted {
			// Неквотированный элемент списка колонок должен быть одним идентификатором.
			if strings.TrimSpace(raw) != raw || strings.ContainsAny(raw, " \t\r\n") {
				continue
			}
			if !isPlainColumnIdent(raw) {
				continue
			}
		}
		name := NormalizeIdentifier(raw)
		if name == "" {
			continue
		}
		result = append(result, name)
	}
	return result
}

func isPlainColumnIdent(s string) bool {
	if s == "" {
		return false
	}
	ch := s[0]
	if !(ch == '_' || (ch >= 'a' && ch <= 'z') || (ch >= 'A' && ch <= 'Z')) {
		return false
	}
	for i := 1; i < len(s); i++ {
		ch = s[i]
		if !(ch == '_' || (ch >= 'a' && ch <= 'z') || (ch >= 'A' && ch <= 'Z') || (ch >= '0' && ch <= '9')) {
			return false
		}
	}
	return true
}
