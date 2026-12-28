package review

import (
	"strings"

	sqlparser "github.com/codebase/internal/parser/sql"
)

// skipSQLWSAndComments пропускает пробельные символы и SQL-комментарии
// (-- до конца строки, /* ... */) начиная с позиции p.
func skipSQLWSAndComments(s string, p int) int {
	for p < len(s) {
		ch := s[p]
		if ch == ' ' || ch == '\t' || ch == '\r' || ch == '\n' {
			p++
			continue
		}
		if ch == '-' && p+1 < len(s) && s[p+1] == '-' {
			p += 2
			for p < len(s) && s[p] != '\n' {
				p++
			}
			continue
		}
		if ch == '/' && p+1 < len(s) && s[p+1] == '*' {
			end := strings.Index(s[p+2:], "*/")
			if end < 0 {
				return len(s)
			}
			p += 2 + end + 2
			continue
		}
		break
	}
	return p
}

// skipBalancedParens возвращает позицию сразу после закрывающей скобки,
// соответствующей открывающей в openPos. Учитываются вложенные скобки,
// строковые литералы, квотированные идентификаторы и комментарии.
func skipBalancedParens(s string, openPos int) (int, bool) {
	if openPos < 0 || openPos >= len(s) || s[openPos] != '(' {
		return openPos, false
	}
	depth := 0
	for i := openPos; i < len(s); i++ {
		ch := s[i]
		switch {
		case ch == '\'':
			i++
			for i < len(s) {
				if s[i] == '\'' {
					if i+1 < len(s) && s[i+1] == '\'' {
						i += 2
						continue
					}
					break
				}
				i++
			}
		case ch == '[':
			i++
			for i < len(s) {
				if s[i] == ']' {
					if i+1 < len(s) && s[i+1] == ']' {
						i += 2
						continue
					}
					break
				}
				i++
			}
		case ch == '"':
			i++
			for i < len(s) {
				if s[i] == '"' {
					if i+1 < len(s) && s[i+1] == '"' {
						i += 2
						continue
					}
					break
				}
				i++
			}
		case ch == '-' && i+1 < len(s) && s[i+1] == '-':
			for i < len(s) && s[i] != '\n' {
				i++
			}
		case ch == '/' && i+1 < len(s) && s[i+1] == '*':
			end := strings.Index(s[i+2:], "*/")
			if end < 0 {
				return len(s), false
			}
			i += 2 + end + 1
		case ch == '(':
			depth++
		case ch == ')':
			depth--
			if depth == 0 {
				return i + 1, true
			}
		}
	}
	return len(s), false
}

// readSQLIdentifierAt читает один SQL-идентификатор: [name] (]] → ]),
// "name" ("" → ") или обычный идентификатор, начиная ровно с pos.
func readSQLIdentifierAt(s string, pos int) (raw string, end int, quoted bool, ok bool) {
	if pos < 0 || pos >= len(s) {
		return "", pos, false, false
	}
	ch := s[pos]
	if ch == '[' || ch == '"' {
		closeCh := byte(']')
		if ch == '"' {
			closeCh = '"'
		}
		i := pos + 1
		for i < len(s) {
			if s[i] == closeCh {
				if closeCh == ']' && i+1 < len(s) && s[i+1] == ']' {
					i += 2
					continue
				}
				if closeCh == '"' && i+1 < len(s) && s[i+1] == '"' {
					i += 2
					continue
				}
				return s[pos : i+1], i + 1, true, true
			}
			i++
		}
		return s[pos:], len(s), true, true
	}
	if !isSQLIdentStartChar(ch) {
		return "", pos, false, false
	}
	i := pos + 1
	for i < len(s) && isSQLIdentPartChar(s[i]) {
		i++
	}
	return s[pos:i], i, false, true
}

func isSQLIdentStartChar(ch byte) bool {
	return ch == '_' || ch == '#' || (ch >= 'a' && ch <= 'z') || (ch >= 'A' && ch <= 'Z')
}

func isSQLIdentPartChar(ch byte) bool {
	return isSQLIdentStartChar(ch) || (ch >= '0' && ch <= '9')
}

// readQualifiedSQLIdentifierAt читает квалифицированное имя a.b.c с
// независимо квотированными сегментами (пробелы вокруг точек допускаются).
// Возвращает сырой фрагмент исходного текста от первого до последнего сегмента.
func readQualifiedSQLIdentifierAt(s string, pos int) (raw string, end int, ok bool) {
	firstRaw, firstEnd, _, firstOK := readSQLIdentifierAt(s, pos)
	if !firstOK {
		return "", pos, false
	}
	_ = firstRaw
	end = firstEnd
	for {
		p := skipSQLWSAndComments(s, end)
		if p >= len(s) || s[p] != '.' {
			return s[pos:end], end, true
		}
		p = skipSQLWSAndComments(s, p+1)
		_, segEnd, _, segOK := readSQLIdentifierAt(s, p)
		if !segOK {
			return s[pos:end], end, true
		}
		end = segEnd
	}
}

// normalizeQualifiedPreserve снимает квотирование и schema-префикс, сохраняя
// исходный регистр имени последнего сегмента.
func normalizeQualifiedPreserve(raw string) string {
	return sqlparser.NormalizeQualifiedIdentifier(strings.TrimSpace(raw))
}

// keywordAtFold проверяет ключевое слово в позиции pos без учёта регистра и с
// границами слова.
func keywordAtFold(s string, pos int, keyword string) bool {
	if pos < 0 || pos+len(keyword) > len(s) {
		return false
	}
	if !strings.EqualFold(s[pos:pos+len(keyword)], keyword) {
		return false
	}
	if pos > 0 && isSQLIdentPartChar(s[pos-1]) {
		return false
	}
	if pos+len(keyword) < len(s) && isSQLIdentPartChar(s[pos+len(keyword)]) {
		return false
	}
	return true
}
