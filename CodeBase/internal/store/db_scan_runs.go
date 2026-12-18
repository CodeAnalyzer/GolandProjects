package store

import (
	"context"
	"fmt"
)

// ScanRunTotals — итог прогона, фиксируемый в scan_runs при финализации.
// Позиционные аргументы UpdateScanRun (семь) с добавлением исхода по файлам
// стали бы десятью — за пределами читаемости, поэтому структура (change
// reduce-incremental-update-dead-tuples).
type ScanRunTotals struct {
	FilesScanned    int
	FilesIndexed    int
	ErrorsCount     int
	EncodingRefined int
	XMLSkipped      int
	// Исход по файлам: новые пути, переиндексированные изменённые и
	// удалённые из индекса (в режиме --files удалений нет по построению;
	// в init/full rebuild добавленные = files_indexed). Записи прогонов
	// до появления колонок сохраняют DEFAULT 0.
	FilesAdded   int
	FilesUpdated int
	FilesDeleted int
	Status       string
}

// CreateScanRun создаёт запись о запуске сканирования
func (db *DB) CreateScanRun(ctx context.Context, rootPath string) (int64, error) {
	var id int64
	err := db.QueryRowContext(ctx, `
		INSERT INTO scan_runs (root_path, status) 
		VALUES ($1, 'running') 
		RETURNING id
	`, rootPath).Scan(&id)
	return id, err
}

// HasCompletedInit проверяет, была ли уже завершена первичная инициализация индекса.
func (db *DB) HasCompletedInit(ctx context.Context) (bool, error) {
	var exists bool
	err := db.QueryRowContext(ctx, `
		SELECT EXISTS (
			SELECT 1
			FROM scan_runs
			WHERE status IN ('completed', 'completed_with_errors')
		)
	`).Scan(&exists)
	if err != nil {
		return false, err
	}
	return exists, nil
}

// MaxScanRunID возвращает идентификатор последнего завершённого scan_run
// (PK-максимум, суб-мс) — статусы completed/completed_with_errors, идиома
// HasCompletedInit. Используется как «эпоха индексации» — компонент ключа
// кеша displaced-множества desc-поиска: любое завершённое изменение данных
// кодовой базы создаёт новый scan_run (change optimize-query-search-
// bottlenecks, B8/D5). Фильтр статуса обязателен: прогон создаёт scan_run
// со статусом running в начале работы, и без фильтра semantic-вызов во время
// update привязал бы частичный снимок к эпохе ещё не завершённого прогона —
// после его завершения MAX(id) не изменился бы и кеш раздавал бы устаревшее
// множество до следующего прогона.
func (db *DB) MaxScanRunID(ctx context.Context) (int64, error) {
	var id int64
	err := db.QueryRowContext(ctx, `
		SELECT COALESCE(MAX(id), 0) FROM scan_runs
		WHERE status IN ('completed', 'completed_with_errors')`).Scan(&id)
	return id, err
}

// UpdateScanRun обновляет статус сканирования и метрики прогона
// (encoding_refined/xml_skipped — сводные счётчики кодировки/skip;
// files_added/files_updated/files_deleted — исход по файлам).
func (db *DB) UpdateScanRun(ctx context.Context, id int64, totals ScanRunTotals) error {
	_, err := db.ExecContext(ctx, `
		UPDATE scan_runs
		SET finished_at = NOW(),
		    status = $6,
		    files_scanned = $1,
		    files_indexed = $2,
		    errors_count = $3,
		    encoding_refined = $4,
		    xml_skipped = $5,
		    files_added = $7,
		    files_updated = $8,
		    files_deleted = $9
		WHERE id = $10
	`, totals.FilesScanned, totals.FilesIndexed, totals.ErrorsCount, totals.EncodingRefined, totals.XMLSkipped,
		totals.Status, totals.FilesAdded, totals.FilesUpdated, totals.FilesDeleted, id)
	return err
}

// PendingSpecMentionsRuns возвращает id прогонов с неснятым признаком
// spec_mentions_pending, кроме текущего прогона exceptRunID (текущий прогон
// создаётся с TRUE и снимается по завершении своей пост-обработки).
// Непустой результат — «застрявший» прогон: его пересчёт references_code не
// подтверждён (прерван, ошибка стадии, сбой записи), поэтому вызывающий
// выполняет полный резолв (change spec-mentions-incremental-resolve, D2).
func (db *DB) PendingSpecMentionsRuns(ctx context.Context, exceptRunID int64) ([]int64, error) {
	rows, err := db.QueryContext(ctx, `
		SELECT id FROM scan_runs
		WHERE spec_mentions_pending AND id <> $1
		ORDER BY id
	`, exceptRunID)
	if err != nil {
		return nil, fmt.Errorf("pending spec mentions runs: %w", err)
	}
	defer rows.Close()
	var ids []int64
	for rows.Next() {
		var id int64
		if err := rows.Scan(&id); err != nil {
			return nil, fmt.Errorf("pending spec mentions runs: %w", err)
		}
		ids = append(ids, id)
	}
	return ids, rows.Err()
}

// ClearSpecMentionsPending снимает признак spec_mentions_pending у всех записей
// прогонов — по успешному завершении пост-обработки spec_code_mentions
// (включая пустое множество затронутых источников и пропуск по совпадению).
// Возвращает число снятых записей; повторный вызов идемпотентен (0).
func (db *DB) ClearSpecMentionsPending(ctx context.Context) (int64, error) {
	tag, err := db.ExecContext(ctx, `
		UPDATE scan_runs SET spec_mentions_pending = FALSE WHERE spec_mentions_pending
	`)
	if err != nil {
		return 0, fmt.Errorf("clear spec mentions pending: %w", err)
	}
	n, err := tag.RowsAffected()
	if err != nil {
		return 0, fmt.Errorf("clear spec mentions pending: %w", err)
	}
	return n, nil
}

// ClearSpecMentionsPendingForRun снимает признак spec_mentions_pending у
// одного прогона — при отмене прогона, не изменившего БД (ни один файл не
// сохранён/переиндексирован/удалён, реатрибуция и согласование графа не
// выполнялись): данные не изменились, полный резолв следующему прогону не
// нужен. Признаки прочих прогонов (в т.ч. «застрявшего» предыдущего) не
// трогаются. Возвращает true, если запись была помечена.
func (db *DB) ClearSpecMentionsPendingForRun(ctx context.Context, runID int64) (bool, error) {
	tag, err := db.ExecContext(ctx, `
		UPDATE scan_runs SET spec_mentions_pending = FALSE WHERE id = $1 AND spec_mentions_pending
	`, runID)
	if err != nil {
		return false, fmt.Errorf("clear spec mentions pending for run: %w", err)
	}
	n, err := tag.RowsAffected()
	if err != nil {
		return false, fmt.Errorf("clear spec mentions pending for run: %w", err)
	}
	return n > 0, nil
}

// MarkAllSpecMentionsPending ставит признак spec_mentions_pending всем записям
// прогонов — при обнаруженной discovery смене default-ветки продукта
// (приоритет кандидатов меняется для всех имён): текущий прогон выполняет
// полный резолв. Возвращает число помеченных записей.
func (db *DB) MarkAllSpecMentionsPending(ctx context.Context) (int64, error) {
	tag, err := db.ExecContext(ctx, `
		UPDATE scan_runs SET spec_mentions_pending = TRUE WHERE NOT spec_mentions_pending
	`)
	if err != nil {
		return 0, fmt.Errorf("mark all spec mentions pending: %w", err)
	}
	n, err := tag.RowsAffected()
	if err != nil {
		return 0, fmt.Errorf("mark all spec mentions pending: %w", err)
	}
	return n, nil
}
