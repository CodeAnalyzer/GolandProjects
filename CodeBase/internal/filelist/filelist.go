// Package filelist — общий ридер списков путей для CLI-команд
// (review --files и update --files). Пакет не зависит от доменных слоёв.
//
// Формат списка: UTF-8, один путь на строку. Пустые строки и
// #-комментарии игнорируются, парные кавычки снимаются, BOM-префикс
// первой строки снимается, дубликаты схлопываются по ключу
// lowercase+ToSlash с сохранением порядка первого вхождения.
package filelist

import (
	"bufio"
	"fmt"
	"os"
	"path/filepath"
	"strings"
)

// ReadFileList читает список путей (UTF-8, один путь на строку).
// Пустые строки и #-комментарии игнорируются, парные кавычки снимаются,
// дубликаты схлопываются с сохранением порядка первого вхождения.
func ReadFileList(path string) ([]string, error) {
	file, err := os.Open(path)
	if err != nil {
		return nil, fmt.Errorf("read file list %s: %w", path, err)
	}
	defer file.Close()

	scanner := bufio.NewScanner(file)
	scanner.Buffer(make([]byte, 0, 64*1024), 1024*1024)
	seen := make(map[string]struct{})
	paths := make([]string, 0)
	first := true
	for scanner.Scan() {
		line := scanner.Text()
		if first {
			line = strings.TrimPrefix(line, "\ufeff")
			first = false
		}
		line = strings.TrimSpace(line)
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		line = trimPairedQuotes(line)
		if line == "" {
			continue
		}
		// Дедуп согласован с индексным lookup'ом (LOWER(path)): регистр и
		// сепараторы Windows/Linux не должны давать две записи одного файла.
		key := strings.ToLower(filepath.ToSlash(line))
		if _, ok := seen[key]; ok {
			continue
		}
		seen[key] = struct{}{}
		paths = append(paths, line)
	}
	if err := scanner.Err(); err != nil {
		return nil, fmt.Errorf("read file list %s: %w", path, err)
	}
	return paths, nil
}

func trimPairedQuotes(value string) string {
	if len(value) < 2 {
		return value
	}
	if value[0] == value[len(value)-1] && (value[0] == '"' || value[0] == '\'') {
		return strings.TrimSpace(value[1 : len(value)-1])
	}
	return value
}
