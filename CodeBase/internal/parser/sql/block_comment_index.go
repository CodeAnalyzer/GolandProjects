package sql

// blockCommentIndex хранит однократно построенные смещения строк и интервалы
// блочных комментариев файла. Позволяет проверять позицию внутри комментария
// за O(log K) без повторного сканирования и разбиения всего текста на строки.
type blockCommentIndex struct {
	lineStarts []int
	ranges     []blockCommentRange
}

type blockCommentRange struct {
	start int // абсолютное смещение начала /* включительно
	end   int // абсолютное смещение конца */ исключительно
}

// newBlockCommentIndex строит индекс за один проход по content. Правила учёта
// строковых литералов и комментариев совпадают с прежним isInsideBlockComment.
func newBlockCommentIndex(content string) blockCommentIndex {
	idx := blockCommentIndex{lineStarts: []int{0}}
	if content == "" {
		return idx
	}

	for i := 0; i < len(content); i++ {
		if content[i] == '\n' {
			idx.lineStarts = append(idx.lineStarts, i+1)
		}
	}

	inString := false
	inBlock := false
	start := 0
	for i := 0; i < len(content); i++ {
		if content[i] == '\'' {
			if inString && i+1 < len(content) && content[i+1] == '\'' {
				i++
				continue
			}
			if !inBlock {
				inString = !inString
			}
			continue
		}
		if inString {
			continue
		}
		if !inBlock && content[i] == '/' && i+1 < len(content) && content[i+1] == '*' {
			inBlock = true
			start = i
			i++
			continue
		}
		if inBlock && content[i] == '*' && i+1 < len(content) && content[i+1] == '/' {
			inBlock = false
			idx.ranges = append(idx.ranges, blockCommentRange{start: start, end: i + 2})
			i++
			continue
		}
	}
	if inBlock {
		idx.ranges = append(idx.ranges, blockCommentRange{start: start, end: len(content)})
	}
	return idx
}

func (idx blockCommentIndex) lineStart(lineNum int) (int, bool) {
	if lineNum <= 0 || lineNum > len(idx.lineStarts) {
		return 0, false
	}
	return idx.lineStarts[lineNum-1], true
}

func (idx blockCommentIndex) containsAbs(absPos int) bool {
	if absPos < 0 || len(idx.ranges) == 0 {
		return false
	}
	lo, hi := 0, len(idx.ranges)
	for lo < hi {
		mid := lo + (hi-lo)/2
		if idx.ranges[mid].end <= absPos {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	if lo >= len(idx.ranges) {
		return false
	}
	r := idx.ranges[lo]
	return absPos >= r.start && absPos < r.end
}

func (idx blockCommentIndex) contains(lineNum, pos int, contentLen int) bool {
	if lineNum <= 0 || pos < 0 || lineNum > len(idx.lineStarts) {
		return false
	}
	lineStart := idx.lineStarts[lineNum-1]
	lineEnd := contentLen
	if lineNum < len(idx.lineStarts) {
		lineEnd = idx.lineStarts[lineNum] - 1 // позиция '\n'
	}
	absPos := lineStart + pos
	if absPos < lineStart || absPos >= lineEnd {
		return false
	}
	return idx.containsAbs(absPos)
}
