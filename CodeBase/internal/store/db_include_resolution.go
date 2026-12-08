package store

import (
	"context"
	"fmt"
	"strings"

	"github.com/lib/pq"
)

// includeResolveChunkSize — размер чанка пакетного резолва include-директив
// (несколько тысяч значений ANY-массива на запрос).
const includeResolveChunkSize = 2000

// InsertedIncludeDirective — результат батч-вставки include-директив:
// идентификатор строки и её ключ (include_path, line_number). Порядок
// элементов не гарантирован (PostgreSQL не определяет порядок RETURNING) —
// вызывающая сторона маппит по ключу.
type InsertedIncludeDirective struct {
	ID          int64
	IncludePath string
	LineNumber  int32
}

// BatchInsertIncludeDirectives вставляет все include-директивы файла одним
// statement'ем (unnest-мульти-insert) и возвращает id вставленных строк с их
// ключами. Ключ (include_path, line_number) не обязан быть уникальным
// (SMF-пайплайн пишет все директивы с line=1, дубли путей возможны) — каждой
// входной директиве соответствует своя строка и свой id. Маршрутизация через
// boundTx файловой транзакции: откат транзакции удаляет весь пакет.
// Пустой вход — без обращения к БД.
func (db *DB) BatchInsertIncludeDirectives(ctx context.Context, fileID int64, includePaths []string, lineNumbers []int32) ([]InsertedIncludeDirective, error) {
	if len(includePaths) == 0 {
		return nil, nil
	}
	if len(includePaths) != len(lineNumbers) {
		return nil, fmt.Errorf("BatchInsertIncludeDirectives: includePaths (%d) and lineNumbers (%d) length mismatch", len(includePaths), len(lineNumbers))
	}
	rows, err := db.QueryContext(ctx, `
		INSERT INTO include_directives (file_id, include_path, resolved_file_id, line_number)
		SELECT $1, u.include_path, NULL, u.line_number
		FROM unnest($2::text[], $3::int4[]) AS u(include_path, line_number)
		RETURNING id, include_path, line_number
	`, fileID, pq.Array(includePaths), pq.Array(lineNumbers))
	if err != nil {
		return nil, fmt.Errorf("batch insert include_directives: %w", err)
	}
	defer rows.Close()
	inserted := make([]InsertedIncludeDirective, 0, len(includePaths))
	for rows.Next() {
		var ins InsertedIncludeDirective
		if err := rows.Scan(&ins.ID, &ins.IncludePath, &ins.LineNumber); err != nil {
			return nil, fmt.Errorf("scan inserted include_directive: %w", err)
		}
		inserted = append(inserted, ins)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("batch insert include_directives rows: %w", err)
	}
	if len(inserted) != len(includePaths) {
		return nil, fmt.Errorf("batch insert include_directives: RETURNING %d rows for %d directives", len(inserted), len(includePaths))
	}
	return inserted, nil
}

// IncludeDirectiveResolution — пакетная пара заполнения
// include_directives.resolved_file_id.
type IncludeDirectiveResolution struct {
	ID             int64
	ResolvedFileID int64
}

// NormalizeLookupPath приводит путь к поисковой нормализации пакетного
// резолва include-директив: lower + обратные слэши → '/' + TrimSpace.
// Экспортирована: той же нормализацией индексатор приводит кандидатов при
// регистрации в pending, чтобы ключи совпадали с ключами результата.
func NormalizeLookupPath(path string) string {
	return strings.ToLower(strings.ReplaceAll(strings.TrimSpace(path), `\`, "/"))
}

// NormalizeLookupBaseName приводит имя include к basename в поисковой
// нормализации H-fallback: NormalizeLookupPath + отсечение после последнего '/'.
func NormalizeLookupBaseName(name string) string {
	normalized := NormalizeLookupPath(name)
	if idx := strings.LastIndex(normalized, "/"); idx >= 0 {
		normalized = normalized[idx+1:]
	}
	return normalized
}

// FindLatestFileIDsByLowerPaths возвращает map[нормализованный_путь]maxID по
// совпадениям LOWER(path) / LOWER(rel_path). Один нормализованный путь может
// совпасть с path одного файла и rel_path другого — ключ получает
// максимальный id по всем совпадениям обеих веток (это же правило берёт
// последнее поколение при дублях). Отсутствующие пути — нет в мапе.
// Ключи результата и вход нормализуются NormalizeLookupPath; чанки — по
// includeResolveChunkSize значений.
func (db *DB) FindLatestFileIDsByLowerPaths(ctx context.Context, paths []string) (map[string]int64, error) {
	seen := make(map[string]struct{}, len(paths))
	unique := make([]string, 0, len(paths))
	for _, path := range paths {
		normalized := NormalizeLookupPath(path)
		if normalized == "" {
			continue
		}
		if _, exists := seen[normalized]; exists {
			continue
		}
		seen[normalized] = struct{}{}
		unique = append(unique, normalized)
	}
	if len(unique) == 0 {
		return map[string]int64{}, nil
	}

	result := make(map[string]int64, len(unique))
	for _, chunk := range chunkStrings(unique, includeResolveChunkSize) {
		if err := db.resolveIncludePathsChunk(ctx, chunk, result); err != nil {
			return nil, err
		}
	}
	return result, nil
}

// resolveIncludePathsChunk добавляет в result совпадения одного чанка путей:
// две ветки UNION ALL (path и rel_path) сливаются GROUP BY по ключу,
// MAX(id) — по всем совпадениям ключа.
func (db *DB) resolveIncludePathsChunk(ctx context.Context, chunk []string, result map[string]int64) error {
	rows, err := db.QueryContext(ctx, `
		SELECT p, MAX(id) FROM (
			SELECT LOWER(path) AS p, id FROM files WHERE LOWER(path) = ANY($1)
			UNION ALL
			SELECT LOWER(rel_path) AS p, id FROM files WHERE LOWER(rel_path) = ANY($1)
		) matches
		GROUP BY p
	`, pq.Array(chunk))
	if err != nil {
		return fmt.Errorf("failed to resolve include path candidates: %w", err)
	}
	defer rows.Close()

	for rows.Next() {
		var key string
		var id int64
		if err := rows.Scan(&key, &id); err != nil {
			return fmt.Errorf("failed to scan include path resolution: %w", err)
		}
		if prev, exists := result[key]; !exists || id > prev {
			result[key] = id
		}
	}
	if err := rows.Err(); err != nil {
		return fmt.Errorf("failed to iterate include path resolutions: %w", err)
	}
	return nil
}

// FindLatestHFileIDsByLowerBaseNames возвращает map[нормализованный_basename]maxID
// H-файлов по LIKE-совпадению '%/<basename>' по path/rel_path
// (LOWER(extension) = 'h'). Группировка по basename: несколько H-файлов с
// одним basename дают максимальный id (семантика «последний id» прежнего
// точечного H-fallback). Вход нормализуется NormalizeLookupBaseName; чанки —
// по includeResolveChunkSize значений.
func (db *DB) FindLatestHFileIDsByLowerBaseNames(ctx context.Context, names []string) (map[string]int64, error) {
	seen := make(map[string]struct{}, len(names))
	unique := make([]string, 0, len(names))
	for _, name := range names {
		normalized := NormalizeLookupBaseName(name)
		if normalized == "" {
			continue
		}
		if _, exists := seen[normalized]; exists {
			continue
		}
		seen[normalized] = struct{}{}
		unique = append(unique, normalized)
	}
	if len(unique) == 0 {
		return map[string]int64{}, nil
	}

	patterns := make([]string, len(unique))
	for i, name := range unique {
		patterns[i] = "%/" + name
	}

	result := make(map[string]int64, len(unique))
	for _, chunk := range chunkStrings(patterns, includeResolveChunkSize) {
		if err := db.resolveHBaseNamesChunk(ctx, chunk, result); err != nil {
			return nil, err
		}
	}
	return result, nil
}

// resolveHBaseNamesChunk добавляет в result совпадения одного чанка basename:
// ветки path и rel_path в одном предикате OR — GROUP BY по basename даёт
// MAX(id) по всем совпадениям (basename одинаков в обеих колонках).
func (db *DB) resolveHBaseNamesChunk(ctx context.Context, chunk []string, result map[string]int64) error {
	rows, err := db.QueryContext(ctx, `
		SELECT LOWER(substring(path from '[^/]+$')) AS b, MAX(id)
		FROM files
		WHERE LOWER(extension) = 'h'
		  AND (LOWER(path) LIKE ANY($1) OR LOWER(rel_path) LIKE ANY($1))
		GROUP BY 1
	`, pq.Array(chunk))
	if err != nil {
		return fmt.Errorf("failed to resolve include H base names: %w", err)
	}
	defer rows.Close()

	for rows.Next() {
		var key string
		var id int64
		if err := rows.Scan(&key, &id); err != nil {
			return fmt.Errorf("failed to scan include H base name resolution: %w", err)
		}
		if prev, exists := result[key]; !exists || id > prev {
			result[key] = id
		}
	}
	if err := rows.Err(); err != nil {
		return fmt.Errorf("failed to iterate include H base name resolutions: %w", err)
	}
	return nil
}

// UpdateIncludeDirectiveResolutions пакетно заполняет
// include_directives.resolved_file_id по id строк: UPDATE ... FROM (VALUES ...)
// чанками по includeResolveChunkSize пар. Id несуществующей строки — 0 rows
// (ошибки нет) — строка, удалённая откатом файловой транзакции, пропускается.
func (db *DB) UpdateIncludeDirectiveResolutions(ctx context.Context, resolutions []IncludeDirectiveResolution) error {
	if len(resolutions) == 0 {
		return nil
	}
	for i := 0; i < len(resolutions); i += includeResolveChunkSize {
		end := i + includeResolveChunkSize
		if end > len(resolutions) {
			end = len(resolutions)
		}
		chunk := resolutions[i:end]

		var query strings.Builder
		query.WriteString(`UPDATE include_directives SET resolved_file_id = v.resolved FROM (VALUES `)
		args := make([]interface{}, 0, len(chunk)*2)
		for j, resolution := range chunk {
			if j > 0 {
				query.WriteString(", ")
			}
			fmt.Fprintf(&query, "($%d::bigint, $%d::bigint)", len(args)+1, len(args)+2)
			args = append(args, resolution.ID, resolution.ResolvedFileID)
		}
		query.WriteString(`) AS v(id, resolved) WHERE include_directives.id = v.id`)

		if _, err := db.ExecContext(ctx, query.String(), args...); err != nil {
			return fmt.Errorf("failed to update include directive resolutions: %w", err)
		}
	}
	return nil
}
