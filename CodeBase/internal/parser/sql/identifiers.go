package sql

import "strings"

// IdentSegmentPattern — общий regex-шаблон одного сегмента SQL-идентификатора:
// T-SQL [name] (с экранированием ]] → ]), PG "name" ("" → ") или обычный
// идентификатор. Используется в регулярках парсера и переиспользуется review.
const IdentSegmentPattern = `(?:\[(?:[^\]]|\]\])+\]|"(?:[^"]|"")+"|[A-Za-z_#][A-Za-z0-9_#]*)`

// QualifiedIdentPrefixPattern — префикс квалифицированного имени: ноль или
// более сегментов с точкой (пробелы вокруг точки допускаются).
const QualifiedIdentPrefixPattern = `(?:` + IdentSegmentPattern + `(?:\s*\.\s*)+)*`

// QualifiedIdentLastCapture — захватывающая группа последнего сегмента.
const QualifiedIdentLastCapture = `(` + IdentSegmentPattern + `)`

// IsQuotedIdentifier сообщает, является ли сырой идентификатор квотированным
// ([...] или "..."), а не обычным словом.
func IsQuotedIdentifier(raw string) bool {
	s := strings.TrimSpace(raw)
	return len(s) >= 2 &&
		((s[0] == '[' && s[len(s)-1] == ']') || (s[0] == '"' && s[len(s)-1] == '"'))
}

// NormalizeIdentifier снимает внешние [ ] / " ", раскрывает экранирование
// ]] → ] и "" → " и сохраняет внутренние точки/пробелы. Для неквотированного
// идентификатора возвращает строку без внешних пробелов.
func NormalizeIdentifier(raw string) string {
	s := strings.TrimSpace(raw)
	if len(s) >= 2 && s[0] == '[' && s[len(s)-1] == ']' {
		return strings.ReplaceAll(s[1:len(s)-1], "]]", "]")
	}
	if len(s) >= 2 && s[0] == '"' && s[len(s)-1] == '"' {
		return strings.ReplaceAll(s[1:len(s)-1], `""`, `"`)
	}
	return s
}

// SplitQualifiedIdentifier разбивает квалифицированное имя на сегменты с
// учётом квотирования (точки внутри [a.b] и "a.b" не являются разделителями)
// и возвращает нормализованные сегменты.
func SplitQualifiedIdentifier(raw string) []string {
	s := strings.TrimSpace(raw)
	if s == "" {
		return nil
	}
	var segments []string
	var current strings.Builder
	inBracket := false
	inDouble := false
	flush := func() {
		seg := strings.TrimSpace(current.String())
		if seg != "" {
			segments = append(segments, NormalizeIdentifier(seg))
		}
		current.Reset()
	}
	for i := 0; i < len(s); i++ {
		ch := s[i]
		if inBracket {
			current.WriteByte(ch)
			if ch == ']' {
				if i+1 < len(s) && s[i+1] == ']' {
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
				if i+1 < len(s) && s[i+1] == '"' {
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
		case '.':
			flush()
		default:
			current.WriteByte(ch)
		}
	}
	flush()
	return segments
}

// NormalizeQualifiedIdentifier возвращает нормализованное имя последнего
// сегмента квалифицированного имени (schema/db-сегменты отбрасываются).
func NormalizeQualifiedIdentifier(raw string) string {
	segments := SplitQualifiedIdentifier(raw)
	if len(segments) == 0 {
		return ""
	}
	return segments[len(segments)-1]
}

// lastIdentifierQualifier извлекает последний сегмент перед точкой из
// фрагмента текста (например, "from [dbo].[sys]" → "sys").
func lastIdentifierQualifier(text string) string {
	trimmed := strings.TrimSpace(text)
	if trimmed == "" {
		return ""
	}
	// Отбрасываем текст до последнего пробела/таба, затем берём последний
	// сегмент квалифицированного имени.
	if idx := strings.LastIndexAny(trimmed, " \t"); idx >= 0 {
		trimmed = strings.TrimSpace(trimmed[idx+1:])
	}
	segments := SplitQualifiedIdentifier(trimmed)
	if len(segments) == 0 {
		return ""
	}
	return segments[len(segments)-1]
}

// IsInsideQuotedIdentifier сообщает, находится ли позиция строго внутри
// квотированного идентификатора [ ... ] или " ... " (не на открывающей
// скобке/кавычке).
func IsInsideQuotedIdentifier(line string, pos int) bool {
	if pos < 0 || pos >= len(line) {
		return false
	}
	for i := 0; i < len(line); i++ {
		ch := line[i]
		if ch == '[' {
			start := i
			i++
			for i < len(line) {
				if line[i] == ']' {
					if i+1 < len(line) && line[i+1] == ']' {
						i += 2
						continue
					}
					if pos > start && pos < i {
						return true
					}
					break
				}
				i++
			}
			continue
		}
		if ch == '"' {
			start := i
			i++
			for i < len(line) {
				if line[i] == '"' {
					if i+1 < len(line) && line[i+1] == '"' {
						i += 2
						continue
					}
					if pos > start && pos < i {
						return true
					}
					break
				}
				i++
			}
		}
	}
	return false
}
