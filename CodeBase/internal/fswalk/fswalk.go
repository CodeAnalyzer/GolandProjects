package fswalk

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
	"time"

	encpkg "github.com/codebase/internal/encoding"
)

// FileInfo информация о файле
type FileInfo struct {
	Path       string
	RelPath    string
	Extension  string
	Size       int64
	Hash       string
	ModifiedAt time.Time
	Encoding   string
	Language   string
	// IsGenerated — признак генерируемой копии (каталог UPLOAD в пути или
	// расширение t01). Файл индексируется как обычно, но депriorитизируется
	// в name-based lookup'ах и может фильтроваться в отчётах.
	IsGenerated bool
	// EncodingRefined — детекция по содержимому изменила кодировку
	// относительно prior карты расширений (детекция — см. requirement
	// «Детекция кодировки по содержимому в walk-воркере», indexing/file-walking).
	// Индексатор суммирует в ScanStats.EncodingRefined.
	EncodingRefined bool
	// Content — сырые байты файла, прочитанные один раз при обходе.
	// Используются и для хэша, и для парсинга, чтобы не читать файл повторно.
	Content []byte
}

// isGeneratedFile сообщает, является ли файл генерируемой копией:
// сегмент каталога UPLOAD в относительном пути (регистр не значим)
// или расширение t01. Конвенции Diasoft захардкожены намеренно.
func isGeneratedFile(relPath, ext string) bool {
	if containsPathSegment(relPath, "UPLOAD") {
		return true
	}
	return strings.EqualFold(strings.TrimSpace(ext), "t01")
}

// containsPathSegment сообщает, содержит ли путь сегмент seg (регистр не значим).
func containsPathSegment(path string, seg string) bool {
	for _, s := range strings.FieldsFunc(path, func(r rune) bool { return r == '/' || r == '\\' }) {
		if strings.EqualFold(s, seg) {
			return true
		}
	}
	return false
}

// FileFingerprint — метаданные файла для pre-filter (Update only).
// Если size и modTime совпадают с предыдущей индексацией, файл считается неизменённым.
type FileFingerprint struct {
	Size    int64
	ModTime time.Time
}

// Walker обходчик файлов
type Walker struct {
	// walkRoot — корень обхода: WalkDir и база include/exclude-фильтрации
	// (walk-relative пути). При полном прогоне совпадает с relRoot.
	walkRoot string
	// relRoot — identity-корень (root_path конфигурации): база эмитируемого
	// FileInfo.RelPath. При -p walkRoot — подкаталог, relRoot — корень.
	relRoot string
	// patternMatcher — скомпилированные include/exclude-паттерны,
	// применяемые к walk-relative пути.
	patternMatcher
	// preFilter — карта известных файлов для пропуска по mtime+size (Update only).
	// Ключ: нормализованный path (filepath.ToSlash). nil = pre-filter отключён.
	preFilter map[string]FileFingerprint
}

// NewWalker создаёт новый walker. walkRoot — корень обхода (walk-scope),
// relRoot — identity-корень для RelPath. Для полного прогона и init
// передаётся один и тот же корень (walkRoot == relRoot).
func NewWalker(walkRoot, relRoot string, includePatterns, excludePatterns []string) *Walker {
	return &Walker{
		walkRoot:       walkRoot,
		relRoot:        relRoot,
		patternMatcher: newPatternMatcher(includePatterns, excludePatterns),
	}
}

// patternMatcher — скомпилированные include/exclude glob-паттерны и их
// применение к relative-пути (полный путь и basename). Общая логика
// Walker (walk-relative база) и ListSource (identity-relative база).
type patternMatcher struct {
	includeRegexps []*regexp.Regexp
	excludeRegexps []*regexp.Regexp
}

// newPatternMatcher компилирует паттерны один раз при создании источника,
// чтобы не тратить время на regexp.Compile для каждого файла.
func newPatternMatcher(includePatterns, excludePatterns []string) patternMatcher {
	var m patternMatcher
	for _, p := range includePatterns {
		if re := patternToRegexp(p); re != nil {
			m.includeRegexps = append(m.includeRegexps, re)
		}
	}
	for _, p := range excludePatterns {
		if re := patternToRegexp(p); re != nil {
			m.excludeRegexps = append(m.excludeRegexps, re)
		}
	}
	return m
}

// patternToRegexp преобразует glob-паттерн в regexp
func patternToRegexp(pattern string) *regexp.Regexp {
	// Экранируем специальные символы regexp
	re := regexp.QuoteMeta(pattern)
	// Заменяем glob-символы на regexp
	re = strings.ReplaceAll(re, `\*`, `.*`)
	re = strings.ReplaceAll(re, `\?`, `.`)

	// Добавляем якоря
	if !strings.HasPrefix(re, "^") {
		re = "^" + re
	}
	if !strings.HasSuffix(re, "$") {
		re = re + "$"
	}
	re = "(?i)" + re

	r, err := regexp.Compile(re)
	if err != nil {
		return nil
	}
	return r
}

// SetPreFilter устанавливает карту известных файлов для пропуска по mtime+size.
// Вызывается только для Update (Init не имеет предыдущего состояния).
func (w *Walker) SetPreFilter(existing map[string]FileFingerprint) {
	w.preFilter = existing
}

// walkTask — метаданные файла для передачи в воркер чтения+хэширования.
type walkTask struct {
	path    string
	relPath string
	info    fs.FileInfo
	ext     string
}

// Walk обходит файлы в один поток (делегирует в WalkParallel с workers=1).
func (w *Walker) Walk() (<-chan FileInfo, <-chan error) {
	return w.WalkParallelCtx(context.Background(), 1)
}

// WalkParallel обходит файлы с параллельным чтением+хэшированием (без отмены).
// Делегирует в WalkParallelCtx с context.Background().
func (w *Walker) WalkParallel(workers int) (<-chan FileInfo, <-chan error) {
	return w.WalkParallelCtx(context.Background(), workers)
}

// WalkParallelCtx обходит файлы с параллельным чтением+хэшированием и поддержкой
// отмены через context.Context. Все отправки в каналы обёрнуты в select с ctx.Done(),
// что предотвращает зависание горутин при отмене (Ctrl+C / SIGTERM).
//
// WalkDir (обход каталогов) выполняется в одной горутине — это лёгкая операция.
// os.ReadFile + sha256 выполняются в workers горутинах — это тяжёлая I/O+CPU часть.
// При установленном preFilter файлы с совпадающими mtime+size отправляются напрямую
// в filesChan с пустым Hash (без чтения с диска).
func (w *Walker) WalkParallelCtx(ctx context.Context, workers int) (<-chan FileInfo, <-chan error) {
	if workers < 1 {
		workers = 1
	}
	filesChan := make(chan FileInfo, workers*50)
	errorsChan := make(chan error, 100)
	fileQueue := make(chan walkTask, workers*50)

	// Обходчик каталогов — 1 горутина (только метаданные, без чтения файлов)
	var wg sync.WaitGroup
	wg.Add(1) // WalkDir
	go func() {
		defer wg.Done()
		defer close(fileQueue)

		err := filepath.WalkDir(w.walkRoot, func(path string, d fs.DirEntry, err error) error {
			if err != nil {
				select {
				case errorsChan <- err:
				case <-ctx.Done():
					return ctx.Err()
				}
				return nil
			}

			if d.IsDir() {
				if strings.HasPrefix(d.Name(), ".") {
					return filepath.SkipDir
				}
				return nil
			}

			// База include/exclude-фильтрации — walk-relative путь: якорные
			// паттерны (exe/*) сохраняют текущую семантику при -p. Эмитируемый
			// RelPath — identity-relative от relRoot (root_path конфигурации).
			filterRelPath, err := filepath.Rel(w.walkRoot, path)
			if err != nil {
				select {
				case errorsChan <- fmt.Errorf("failed to get relative path: %w", err):
				case <-ctx.Done():
					return ctx.Err()
				}
				return nil
			}
			filterRelPath = filepath.ToSlash(filterRelPath)

			if w.isExcluded(filterRelPath) {
				return nil
			}
			if !w.isIncluded(filterRelPath) {
				return nil
			}

			relPath := filterRelPath
			if w.relRoot != w.walkRoot {
				identityRel, err := filepath.Rel(w.relRoot, path)
				if err != nil {
					select {
					case errorsChan <- fmt.Errorf("failed to get identity-relative path: %w", err):
					case <-ctx.Done():
						return ctx.Err()
					}
					return nil
				}
				relPath = filepath.ToSlash(identityRel)
			}

			info, err := d.Info()
			if err != nil {
				select {
				case errorsChan <- fmt.Errorf("failed to get file info for %s: %w", path, err):
				case <-ctx.Done():
					return ctx.Err()
				}
				return nil
			}

			ext := strings.ToLower(strings.TrimPrefix(filepath.Ext(path), "."))
			normalizedPath := filepath.ToSlash(path)

			// Pre-filter: если mtime+size совпадают — пропускаем чтение файла.
			// Отправляем метаданные с пустым Hash как маркер pre-filtered файла.
			if w.preFilter != nil {
				if fp, ok := w.preFilter[normalizedPath]; ok {
					if fp.Size == info.Size() && modTimeMatch(fp.ModTime, info.ModTime()) {
						select {
						case filesChan <- buildPreFilteredFileInfo(normalizedPath, relPath, ext, info):
						case <-ctx.Done():
							return ctx.Err()
						}
						return nil
					}
				}
			}

			select {
			case fileQueue <- walkTask{path: path, relPath: relPath, info: info, ext: ext}:
			case <-ctx.Done():
				return ctx.Err()
			}
			return nil
		})

		if err != nil && err != ctx.Err() {
			select {
			case errorsChan <- fmt.Errorf("walk error: %w", err):
			case <-ctx.Done():
			}
		}
	}()

	// Воркеры чтения+хэширования — N горутин
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-ctx.Done():
					return
				case task, ok := <-fileQueue:
					if !ok {
						return
					}
					fi, err := buildFileInfo(task.path, task.relPath, task.ext, task.info)
					if err != nil {
						select {
						case errorsChan <- err:
						case <-ctx.Done():
							return
						}
						continue
					}
					select {
					case filesChan <- fi:
					case <-ctx.Done():
						return
					}
				}
			}
		}()
	}

	// Закрытие channels после завершения всех воркеров
	go func() {
		wg.Wait()
		close(filesChan)
		close(errorsChan)
	}()

	return filesChan, errorsChan
}

// buildFileInfo — общая worker-логика чтения+хэширования+детекции кодировки
// для Walker и ListSource. Возвращает готовый FileInfo с заполненным Content.
func buildFileInfo(path, relPath, ext string, info fs.FileInfo) (FileInfo, error) {
	content, err := os.ReadFile(path)
	if err != nil {
		return FileInfo{}, fmt.Errorf("failed to read %s: %w", path, err)
	}
	hash := computeHashBytes(content)
	encoding, language := getEncodingAndLanguage(ext)
	encodingRefined := false
	// Шаг 0 (до ASCII fast-path и до диспетчеризации по
	// расширению, включая xml/md/yaml/t01): UTF-16 детект по
	// BOM/NUL-эвристике. UTF-16LE-байты ≤0x7F, поэтому
	// однобайтовые эвристики такой файл не видят. Результат —
	// только метаданные: Content остаётся сырыми байтами
	// (SHA-256 — по сырым байтам), декодируют точки входа
	// формата.
	prior := encpkg.Encoding(encoding)
	if detected, ok := encpkg.DetectBOMOrUTF16(content); ok {
		encoding = string(detected)
		encodingRefined = detected != prior
	} else if ext == "md" {
		// Markdown: кодировка определяется по содержимому (UTF-8 приоритет, CP1251 fallback)
		encoding = string(encpkg.DetectMarkdownEncoding(content))
	} else if ext == "xml" {
		// XML: фактическая кодировка по декларации с проверкой
		// достоверности (utf8.Valid) и содержимому — иначе
		// файл с ложной UTF-8-декларацией сохранит фиктивный
		// UTF8 в files.encoding. XML-парсер выполняет ту же
		// детекцию повторно — результат детерминирован.
		detected := encpkg.DetectXMLEncoding(content)
		if detected != prior {
			encoding = string(detected)
			encodingRefined = true
		}
	} else if isContentDetectedExt(ext) {
		// Single-byte legacy-форматы: детекция по содержимому,
		// карта расширений служит prior (ASCII → prior, tie → prior).
		detected := encpkg.DetectFromBytesWithPrior(content, prior)
		if detected != prior {
			encoding = string(detected)
			encodingRefined = true
		}
	}
	return FileInfo{
		Path:            filepath.ToSlash(path),
		RelPath:         relPath,
		Extension:       ext,
		Size:            info.Size(),
		Hash:            hash,
		ModifiedAt:      info.ModTime(),
		Encoding:        encoding,
		Language:        language,
		IsGenerated:     isGeneratedFile(relPath, ext),
		EncodingRefined: encodingRefined,
		Content:         content,
	}, nil
}

// buildPreFilteredFileInfo — FileInfo-маркер «файл не читался» (Hash = ""):
// метаданные из info без чтения с диска. Общая логика Walker и ListSource
// для пропуска по совпадению mtime+size.
func buildPreFilteredFileInfo(path, relPath, ext string, info fs.FileInfo) FileInfo {
	encoding, language := getEncodingAndLanguage(ext)
	return FileInfo{
		Path:        filepath.ToSlash(path),
		RelPath:     relPath,
		Extension:   ext,
		Size:        info.Size(),
		Hash:        "", // маркер: файл не читался
		ModifiedAt:  info.ModTime(),
		Encoding:    encoding,
		Language:    language,
		IsGenerated: isGeneratedFile(relPath, ext),
	}
}

// isExcluded проверяет, должен ли файл быть исключён.
// Проверяются и полный относительный путь, и только basename,
// чтобы работали паттерны обоих типов: "dir/*" и "*.bak".
func (m patternMatcher) isExcluded(path string) bool {
	for _, re := range m.excludeRegexps {
		if re.MatchString(path) {
			return true
		}
		// Также проверяем только имя файла
		if re.MatchString(filepath.Base(path)) {
			return true
		}
	}
	return false
}

// isIncluded проверяет, должен ли файл быть включён.
// При пустом списке include считаем, что ограничений нет.
func (m patternMatcher) isIncluded(path string) bool {
	if len(m.includeRegexps) == 0 {
		return true
	}

	for _, re := range m.includeRegexps {
		if re.MatchString(path) || re.MatchString(filepath.Base(path)) {
			return true
		}
	}
	return false
}

// computeHashBytes вычисляет SHA256 хэш содержимого файла
func computeHashBytes(data []byte) string {
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}

// modTimeMatch сравнивает время модификации с допуском 1ms.
// PostgreSQL TIMESTAMPTZ хранит микросекунды, Windows os.Stat отдаёт 100ns.
// При сохранении в БД и чтении обратно точность теряется, поэтому точное
// сравнение time.Equal() не работает. Допуск 1ms покрывает разницу.
func modTimeMatch(a, b time.Time) bool {
	diff := a.Sub(b)
	if diff < 0 {
		diff = -diff
	}
	return diff <= time.Millisecond
}

// getEncodingAndLanguage возвращает кодировку и язык по расширению
func getEncodingAndLanguage(ext string) (string, string) {
	// Здесь зашито текущее знание о legacy-файлах Diasoft 5NT.
	// Это влияет и на чтение файлов, и на выбор parser implementation.
	switch ext {
	case "sql":
		return "CP866", "SQL"
	case "h":
		return "CP866", "H"
	case "pas":
		return "WIN1251", "PAS"
	case "inc":
		return "WIN1251", "INC"
	case "js":
		return "WIN1251", "JS"
	case "smf":
		return "WIN1251", "SMF"
	case "dfm":
		return "WIN1251", "DFM"
	case "tpr":
		return "CP866", "TPR"
	case "rpt":
		return "WIN1251", "RPT"
	case "xml":
		return "UTF8", "XML"
	case "t01":
		return "CP866", "T01"
	case "md":
		// Кодировка определяется по содержимому в воркере после чтения файла
		// (encoding.DetectMarkdownEncoding); для pre-filter ветки — маркер AUTO.
		return "AUTO", "MD"
	case "yaml":
		return "UTF8", "YAML"
	case "lst":
		// Deployment-списки Diasoft (ModuleTableInMemory.lst и ld_*.lst):
		// содержимое ASCII, приор WIN1251 — legacy-окружение CP1251-безопасно.
		return "WIN1251", "LST"
	default:
		return "UTF8", "UNKNOWN"
	}
}

// isContentDetectedExt сообщает, для каких single-byte legacy-форматов
// кодировка детектируется по содержимому в walk-воркере (карта расширений
// из getEncodingAndLanguage служит prior — предположением по умолчанию).
// t01 исключён: генерируемые препроцессором копии по определению в CP866.
// md/xml/yaml обрабатываются собственными детекторами/картой.
func isContentDetectedExt(ext string) bool {
	switch ext {
	case "sql", "h", "tpr", "pas", "inc", "js", "smf", "dfm", "rpt":
		return true
	}
	return false
}

// GetSupportedExtensions возвращает список поддерживаемых расширений
func GetSupportedExtensions() []string {
	return []string{".sql", ".h", ".pas", ".inc", ".js", ".smf", ".dfm", ".tpr", ".rpt", ".xml", ".t01", ".md", ".yaml", ".lst"}
}
