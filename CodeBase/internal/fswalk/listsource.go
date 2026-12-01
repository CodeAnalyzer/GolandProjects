package fswalk

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
)

// FileSource — источник перечисления файлов для пайплайна индексации.
// Walker — обход каталога (полный или каталожный скоуп), ListSource —
// готовый канонизированный список путей (режим --files).
type FileSource interface {
	// WalkParallelCtx — параллельное чтение+хэширование с поддержкой отмены
	// через context.Context; контракт каналов идентичен Walker.
	WalkParallelCtx(ctx context.Context, workers int) (<-chan FileInfo, <-chan error)
	// SetPreFilter устанавливает карту известных файлов для пропуска
	// по mtime+size (маркер Hash="" без чтения с диска).
	SetPreFilter(existing map[string]FileFingerprint)
}

// IsPathWithin — регистронезависивое по-компонентное сравнение с границей
// разделителя: возвращает true, если sub равен root или находится внутри
// root. Замена регистрозависимого strings.HasPrefix для проверок вложенности
// каталогов (-p внутри root_path, путь списка внутри identity-корня).
func IsPathWithin(sub, root string) bool {
	subComps := splitPathComponents(filepath.Clean(sub))
	rootComps := splitPathComponents(filepath.Clean(root))
	if len(rootComps) == 0 {
		return false
	}
	if len(subComps) < len(rootComps) {
		return false
	}
	for i, rc := range rootComps {
		if !strings.EqualFold(rc, subComps[i]) {
			return false
		}
	}
	return true
}

// splitPathComponents разбивает очищенный путь на компоненты
// (том + каталоги + имя файла), устойчиво к / и \ разделителям
// и пустым компонентам (хвостовой разделитель корня тома).
func splitPathComponents(path string) []string {
	parts := strings.Split(path, string(os.PathSeparator))
	comps := make([]string, 0, len(parts))
	for _, p := range parts {
		if p != "" {
			comps = append(comps, p)
		}
	}
	return comps
}

// CanonicalizeList — pre-step пакетного режима: резолвит относительные
// записи от identityRoot, применяет Abs+Clean, канонизирует регистр
// компонентов ниже identityRoot по фактическому регистру диска и
// дедуплицирует результат. Возвращает канонизированные пути (ToSlash)
// и per-file ошибки для записей вне identityRoot (регистронезависимо);
// ошибка одной записи не блокирует остальные.
//
// Заякоренность на identityRoot: префикс identityRoot записывается дословно
// в регистре конфигурации (так его пишет Walker в files.path), канонизируются
// только компоненты ниже. Существование хвоста не требуется: несуществующие
// компоненты сохраняются как записаны — существование проверяет ListSource
// (приоритет проверок «расширение → существование → чтение»).
func CanonicalizeList(paths []string, identityRoot string) ([]string, []error) {
	root := filepath.Clean(identityRoot)
	canonical := make([]string, 0, len(paths))
	errs := make([]error, 0)
	// Кэш канонизации каталогов: dir (в фактическом регистре) →
	// lowercase имя → фактическое имя. ReadDir одного каталога может
	// вызываться для многих путей списка.
	dirCache := make(map[string]map[string]string)
	seen := make(map[string]struct{})
	for _, p := range paths {
		abs := p
		if !filepath.IsAbs(abs) {
			abs = filepath.Join(root, p)
		}
		abs = filepath.Clean(abs)
		if !IsPathWithin(abs, root) {
			errs = append(errs, fmt.Errorf("path %q is outside root %s", p, identityRoot))
			continue
		}
		canonicalPath := canonicalizeAnchored(abs, root, dirCache)
		key := strings.ToLower(canonicalPath)
		if _, ok := seen[key]; ok {
			continue
		}
		seen[key] = struct{}{}
		canonical = append(canonical, canonicalPath)
	}
	return canonical, errs
}

// canonicalizeAnchored — канонизация регистра компонентов absPath ниже
// identityRoot по фактическому регистру диска (ReadDir родителя,
// EqualFold-матч). Префикс identityRoot — дословно в регистре конфигурации.
// Несуществующие компоненты сохраняются как записаны: с первого
// несуществующего каталога ReadDir далее невозможен.
func canonicalizeAnchored(absPath, identityRoot string, dirCache map[string]map[string]string) string {
	rootComps := splitPathComponents(filepath.Clean(identityRoot))
	pathComps := splitPathComponents(filepath.Clean(absPath))
	// Контейнер уже проверен (IsPathWithin), начинаем с вербатим-префикса.
	current := strings.Join(rootComps, string(os.PathSeparator))
	for i := len(rootComps); i < len(pathComps); i++ {
		next, exists := lookupDirEntry(dirCache, current, pathComps[i])
		if !exists {
			// Несуществующий хвост сохраняется как записан.
			current = strings.Join(append(splitPathComponents(current), pathComps[i:]...), string(os.PathSeparator))
			return filepath.ToSlash(current)
		}
		current = strings.Join(append(splitPathComponents(current), next), string(os.PathSeparator))
	}
	return filepath.ToSlash(current)
}

// lookupDirEntry ищет имя comp в каталоге dir (регистронезависимо).
// Возвращает фактическое имя с диска и признак существования.
func lookupDirEntry(dirCache map[string]map[string]string, dir, comp string) (string, bool) {
	if names, ok := dirCache[dir]; ok {
		if actual, ok := names[strings.ToLower(comp)]; ok {
			return actual, true
		}
		return "", false
	}
	entries, err := os.ReadDir(dir)
	names := make(map[string]string, len(entries))
	if err == nil {
		for _, e := range entries {
			names[strings.ToLower(e.Name())] = e.Name()
		}
	}
	dirCache[dir] = names
	if actual, ok := names[strings.ToLower(comp)]; ok {
		return actual, true
	}
	return "", false
}

// ListSource — источник перечисления по готовому списку путей (режим
// --files). paths — канонизированные CanonicalizeList абсолютные пути;
// relRoot — identity-корень (root_path конфигурации), база эмитируемого
// RelPath и include/exclude-фильтрации (identity-relative).
type ListSource struct {
	relRoot string
	paths   []string
	patternMatcher
	preFilter map[string]FileFingerprint
}

// NewListSource создаёт источник по списку канонизированных путей.
func NewListSource(relRoot string, paths []string, includePatterns, excludePatterns []string) *ListSource {
	return &ListSource{
		relRoot:        relRoot,
		paths:          paths,
		patternMatcher: newPatternMatcher(includePatterns, excludePatterns),
	}
}

// SetPreFilter устанавливает карту известных файлов для пропуска
// по mtime+size (Update only; Init не имеет предыдущего состояния).
func (ls *ListSource) SetPreFilter(existing map[string]FileFingerprint) {
	ls.preFilter = existing
}

// WalkParallelCtx перечисляет файлы списка с параллельным
// чтением+хэшированием и поддержкой отмены через context.Context.
// Порядок проверок для каждого пути: фильтрация include/exclude
// (identity-relative, база как в полном прогоне) → расширение →
// существование → чтение. Путь вне include-паттернов прогона
// («вне include-паттернов» — неподдерживаемый для прогона файл) или
// глобально неподдерживаемого расширения пропускается без ошибки —
// в том числе несуществующий; несуществующий путь поддерживаемого
// расширения в скоупе паттернов — per-file ошибка stat.
func (ls *ListSource) WalkParallelCtx(ctx context.Context, workers int) (<-chan FileInfo, <-chan error) {
	if workers < 1 {
		workers = 1
	}
	filesChan := make(chan FileInfo, workers*50)
	errorsChan := make(chan error, 100)
	fileQueue := make(chan walkTask, workers*50)

	var wg sync.WaitGroup
	wg.Add(1) // диспетчер списка
	go func() {
		defer wg.Done()
		defer close(fileQueue)

		for _, path := range ls.paths {
			select {
			case <-ctx.Done():
				return
			default:
			}

			// 1. RelPath — identity-relative от relRoot; фильтрация —
			// по нему же (строчная операция, stat не нужен).
			relPath, err := filepath.Rel(ls.relRoot, path)
			if err != nil {
				select {
				case errorsChan <- fmt.Errorf("failed to get identity-relative path: %w", err):
				case <-ctx.Done():
					return
				}
				continue
			}
			relPath = filepath.ToSlash(relPath)

			// 2. Фильтрация include/exclude до stat: путь вне скоупа
			// паттернов прогона пропускается без ошибки независимо от
			// существования (семантика «skip» симметрична существующему
			// файлу вне паттернов — полный прогон его не индексирует).
			if ls.isExcluded(relPath) {
				continue
			}
			if !ls.isIncluded(relPath) {
				continue
			}

			// 3. Расширение: глобально неподдерживаемое — skip без
			// ошибки (приоритет расширения над существованием).
			ext := strings.ToLower(strings.TrimPrefix(filepath.Ext(path), "."))
			if !isSupportedExt(ext) {
				continue
			}

			// 4. Существование: stat-fail — per-file ошибка.
			info, err := os.Stat(path)
			if err != nil {
				select {
				case errorsChan <- fmt.Errorf("failed to stat %s: %w", path, err):
				case <-ctx.Done():
					return
				}
				continue
			}
			if info.IsDir() {
				continue
			}

			normalizedPath := filepath.ToSlash(path)

			// Pre-filter: совпадение mtime+size — маркер Hash="" без чтения.
			if ls.preFilter != nil {
				if fp, ok := ls.preFilter[normalizedPath]; ok {
					if fp.Size == info.Size() && modTimeMatch(fp.ModTime, info.ModTime()) {
						select {
						case filesChan <- buildPreFilteredFileInfo(normalizedPath, relPath, ext, info):
						case <-ctx.Done():
							return
						}
						continue
					}
				}
			}

			select {
			case fileQueue <- walkTask{path: path, relPath: relPath, info: info, ext: ext}:
			case <-ctx.Done():
				return
			}
		}
	}()

	// Воркеры чтения+хэширования — N горутин (как у Walker).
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

	go func() {
		wg.Wait()
		close(filesChan)
		close(errorsChan)
	}()

	return filesChan, errorsChan
}

// supportedExtSet — множество индексируемых расширений (без точки) из
// единого списка GetSupportedExtensions: добавление расширения в список
// автоматически расширяет ListSource (нет дубля списка).
var supportedExtSet = func() map[string]struct{} {
	exts := GetSupportedExtensions()
	m := make(map[string]struct{}, len(exts))
	for _, e := range exts {
		m[strings.ToLower(strings.TrimPrefix(e, "."))] = struct{}{}
	}
	return m
}()

// isSupportedExt сообщает, индексируется ли расширение (без точки).
func isSupportedExt(ext string) bool {
	_, ok := supportedExtSet[ext]
	return ok
}
