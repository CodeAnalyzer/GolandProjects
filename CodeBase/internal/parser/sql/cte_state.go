package sql

import "strings"

const cteAliasMarker = "\x00cte"

type ctePhase int

const (
	ctePhaseNone ctePhase = iota
	ctePhaseExpectName
	ctePhaseExpectASOrCols
	ctePhaseInCols
	ctePhaseExpectAS
	ctePhaseExpectBodyOpen
	ctePhaseInBody
	ctePhaseAfterBody
	ctePhaseInMain
)

type cteTokenKind int

const (
	cteTokIdent cteTokenKind = iota
	cteTokLParen
	cteTokRParen
	cteTokComma
	cteTokSemi
)

type cteToken struct {
	kind cteTokenKind
	raw  string
	pos  int
}

// cteScopeState — межстрочное состояние CTE-scope текущего оператора.
// Парсит только грамматику преамбулы WITH [RECURSIVE] name [(cols)] AS (...)
// [, ...] и ведёт набор имён CTE до границы оператора (; на глубине 0, go,
// control-flow/procedure-границы).
type cteScopeState struct {
	names       map[string]bool
	phase       ctePhase
	depth       int
	mainDepth   int
	pendingName string
	recursive   bool
	mainStarted bool

	lineMainOp    string
	lineMainOpPos int
	pendingReset  bool
}

func newCTEScopeState() *cteScopeState {
	return &cteScopeState{names: make(map[string]bool)}
}

func (s *cteScopeState) reset() {
	s.names = make(map[string]bool)
	s.phase = ctePhaseNone
	s.depth = 0
	s.mainDepth = 0
	s.pendingName = ""
	s.recursive = false
	s.mainStarted = false
	s.pendingReset = false
}

func (s *cteScopeState) HasNames() bool {
	return len(s.names) > 0
}

func (s *cteScopeState) IsCTE(raw string) bool {
	name := strings.ToLower(NormalizeIdentifier(raw))
	if name == "" {
		return false
	}
	return s.names[name]
}

func (s *cteScopeState) IsCTEAliasAlias(alias string) bool {
	return alias == cteAliasMarker
}

func (s *cteScopeState) abortPreamble() {
	// Ошибочный WITH (hint)/WITH TIES не должен оставлять мусорных имён.
	s.names = make(map[string]bool)
	s.phase = ctePhaseNone
	s.depth = 0
	s.pendingName = ""
	s.recursive = false
}

func (s *cteScopeState) registerPending() {
	name := strings.ToLower(NormalizeIdentifier(s.pendingName))
	if name != "" {
		s.names[name] = true
	}
}

func (s *cteScopeState) processToken(tok cteToken) {
	upper := strings.ToUpper(NormalizeIdentifier(tok.raw))
	switch s.phase {
	case ctePhaseNone:
		if tok.kind == cteTokIdent && !IsQuotedIdentifier(tok.raw) && upper == "WITH" {
			s.names = make(map[string]bool)
			s.phase = ctePhaseExpectName
			s.pendingName = ""
			s.recursive = false
			s.mainStarted = false
		}
	case ctePhaseExpectName:
		if tok.kind != cteTokIdent {
			s.abortPreamble()
			return
		}
		if !IsQuotedIdentifier(tok.raw) && upper == "RECURSIVE" && !s.recursive {
			s.recursive = true
			return
		}
		if !IsQuotedIdentifier(tok.raw) && (upper == "TIES" || upper == "AS" || upper == "SELECT" || upper == "INSERT" ||
			upper == "UPDATE" || upper == "DELETE" || upper == "MERGE" || upper == "WITH") {
			s.abortPreamble()
			return
		}
		name := NormalizeIdentifier(tok.raw)
		if name == "" {
			s.abortPreamble()
			return
		}
		s.pendingName = tok.raw
		s.phase = ctePhaseExpectASOrCols
	case ctePhaseExpectASOrCols:
		if tok.kind == cteTokLParen {
			s.phase = ctePhaseInCols
			s.depth = 1
			return
		}
		if tok.kind == cteTokIdent && !IsQuotedIdentifier(tok.raw) && upper == "AS" {
			s.registerPending()
			s.phase = ctePhaseExpectBodyOpen
			return
		}
		s.abortPreamble()
	case ctePhaseInCols:
		switch tok.kind {
		case cteTokLParen:
			s.depth++
		case cteTokRParen:
			s.depth--
			if s.depth <= 0 {
				s.phase = ctePhaseExpectAS
			}
		case cteTokSemi:
			if s.depth == 0 {
				s.reset()
			}
		}
	case ctePhaseExpectAS:
		if tok.kind == cteTokIdent && !IsQuotedIdentifier(tok.raw) && upper == "AS" {
			s.registerPending()
			s.phase = ctePhaseExpectBodyOpen
			return
		}
		s.abortPreamble()
	case ctePhaseExpectBodyOpen:
		if tok.kind == cteTokLParen {
			s.phase = ctePhaseInBody
			s.depth = 1
			return
		}
		s.abortPreamble()
	case ctePhaseInBody:
		switch tok.kind {
		case cteTokLParen:
			s.depth++
		case cteTokRParen:
			s.depth--
			if s.depth <= 0 {
				s.depth = 0
				s.phase = ctePhaseAfterBody
			}
		case cteTokSemi:
			if s.depth == 0 {
				s.reset()
			}
		}
	case ctePhaseAfterBody:
		if tok.kind == cteTokComma {
			s.phase = ctePhaseExpectName
			s.pendingName = ""
			s.recursive = false
			return
		}
		if tok.kind == cteTokSemi {
			s.reset()
			return
		}
		s.phase = ctePhaseInMain
		s.mainStarted = true
		s.mainDepth = 0
		if tok.kind == cteTokLParen {
			s.mainDepth++
			return
		}
		if tok.kind == cteTokIdent {
			s.lineMainOp = strings.ToLower(NormalizeIdentifier(tok.raw))
			s.lineMainOpPos = tok.pos
		}
	case ctePhaseInMain:
		switch tok.kind {
		case cteTokLParen:
			s.mainDepth++
		case cteTokRParen:
			if s.mainDepth > 0 {
				s.mainDepth--
			}
		case cteTokSemi:
			if s.mainDepth == 0 {
				// Сброс scope откладываем до следующей строки: оператор на этой
				// строке (например, `from cte;`) ещё должен видеть имена CTE.
				s.pendingReset = true
			}
		}
	}
}

// ProcessLine обрабатывает строку SQL и возвращает позицию основного
// оператора (если преамбула завершилась в этой строке). Комментарии и
// строковые литералы исключаются из потока токенов.
func (s *cteScopeState) ProcessLine(line string) (mainOp string, mainOpPos int) {
	if s.pendingReset {
		s.reset()
	}
	s.lineMainOp = ""
	s.lineMainOpPos = 0
	tokens := tokenizeCTELine(line)
	for i, tok := range tokens {
		if tok.kind == cteTokIdent {
			upper := strings.ToUpper(NormalizeIdentifier(tok.raw))
			if !IsQuotedIdentifier(tok.raw) && upper == "GO" {
				s.reset()
				continue
			}
			// Новый оператор, начинающийся с WITH на новой строке, при уже
			// активном CTE-scope предыдущего оператора без ';' — трактуем как
			// начало новой CTE-преамбулы.
			if i == 0 && !IsQuotedIdentifier(tok.raw) && upper == "WITH" &&
				s.phase == ctePhaseInMain && s.mainDepth == 0 {
				s.reset()
				s.phase = ctePhaseExpectName
				continue
			}
		}
		s.processToken(tok)
	}
	return s.lineMainOp, s.lineMainOpPos
}

func tokenizeCTELine(line string) []cteToken {
	tokens := make([]cteToken, 0, 16)
	for i := 0; i < len(line); {
		ch := line[i]
		if ch == ' ' || ch == '\t' || ch == '\r' || ch == '\n' {
			i++
			continue
		}
		if ch == '-' && i+1 < len(line) && line[i+1] == '-' {
			break
		}
		if ch == '/' && i+1 < len(line) && line[i+1] == '*' {
			if end := strings.Index(line[i+2:], "*/"); end >= 0 {
				i += 2 + end + 2
				continue
			}
			break
		}
		if ch == '\'' {
			i++
			for i < len(line) {
				if line[i] == '\'' {
					if i+1 < len(line) && line[i+1] == '\'' {
						i += 2
						continue
					}
					i++
					break
				}
				i++
			}
			continue
		}
		switch ch {
		case '(':
			tokens = append(tokens, cteToken{kind: cteTokLParen, raw: "(", pos: i})
			i++
			continue
		case ')':
			tokens = append(tokens, cteToken{kind: cteTokRParen, raw: ")", pos: i})
			i++
			continue
		case ',':
			tokens = append(tokens, cteToken{kind: cteTokComma, raw: ",", pos: i})
			i++
			continue
		case ';':
			tokens = append(tokens, cteToken{kind: cteTokSemi, raw: ";", pos: i})
			i++
			continue
		case '[':
			start := i
			i++
			for i < len(line) {
				if line[i] == ']' {
					if i+1 < len(line) && line[i+1] == ']' {
						i += 2
						continue
					}
					i++
					break
				}
				i++
			}
			tokens = append(tokens, cteToken{kind: cteTokIdent, raw: line[start:i], pos: start})
			continue
		case '"':
			start := i
			i++
			for i < len(line) {
				if line[i] == '"' {
					if i+1 < len(line) && line[i+1] == '"' {
						i += 2
						continue
					}
					i++
					break
				}
				i++
			}
			tokens = append(tokens, cteToken{kind: cteTokIdent, raw: line[start:i], pos: start})
			continue
		}
		if isIdentStart(ch) {
			start := i
			i++
			for i < len(line) && isIdentPart(line[i]) {
				i++
			}
			tokens = append(tokens, cteToken{kind: cteTokIdent, raw: line[start:i], pos: start})
			continue
		}
		i++
	}
	return tokens
}

func isIdentStart(ch byte) bool {
	return ch == '_' || ch == '#' || (ch >= 'a' && ch <= 'z') || (ch >= 'A' && ch <= 'Z')
}

func isIdentPart(ch byte) bool {
	return isIdentStart(ch) || (ch >= '0' && ch <= '9')
}
