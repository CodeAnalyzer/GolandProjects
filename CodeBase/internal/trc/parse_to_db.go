package trc

import (
	"context"
	"fmt"
	"github.com/codebase/internal/util"
	"io"
	"os"
	"path/filepath"
	"time"

	"github.com/codebase/internal/store"
)

// streamBatchSize — размер батча событий для streaming-записи в БД.
// Использует trcBatchSize (настраивается через SetBatchSize).

// ParseFileToDB парсит файл трейса (.trc бинарный, .trc XML-экспорт, .xel
// Extended Events) и стримит события напрямую в БД батчами по
// streamBatchSize, не накапливая полный []TRCEvent в памяти.
// Использует trcBatchSize (настраивается через SetBatchSize).
// Это позволяет парсить файлы размером > 1 ГБ без исчерпания RAM.
//
// Для completed-only SPID события пишутся оптимистично с parent_id NULL /
// depth 0; после успешного разбора финализация трекера (интервальный расчёт
// по минимальным метаданным) даёт исправления, которые применяются батчевым
// UPDATE (applyParentFixups) до синхронизации sequence и обновления сессии.
// Результат parent_id/depth совпадает с file-mode (ComputeParentIDs).
//
// Формат файла определяется по сигнатуре содержимого (DetectFormat).
// Для бинарного .trc используется streaming через parseEventsStreamingCB.
// Для XML — token-based streaming через parseXMLReaderCB.
// Для XEL — файл читается целиком (ограничение формата), затем parseXELCB
// стримит события в БД без накопления []TRCEvent.
//
// Возвращает ID созданной сессии и общее количество событий.
func ParseFileToDB(ctx context.Context, path, sessionName string, db *store.DB) (sessionID int64, totalEvents int, err error) {
	return ParseFileToDBProgress(ctx, path, sessionName, db, nil)
}

// ParseFileToDBProgress — вариант ParseFileToDB с sink прогресса (nil допустим):
// фазы hash/load/analyze обновляются в ходе загрузки.
func ParseFileToDBProgress(ctx context.Context, path, sessionName string, db *store.DB, sink *ProgressSink) (sessionID int64, totalEvents int, err error) {
	t0 := time.Now()
	f, err := os.Open(path)
	if err != nil {
		return 0, 0, fmt.Errorf("trc: open %s: %w", path, err)
	}
	defer f.Close()

	// Сериализация параллельных разборов одного файла. Выделение явных id для
	// COPY IN (getBaseID = MAX(id)+1) не атомарно: два параллельных ParseFileToDB
	// получили бы одинаковый baseID и столкнулись на trc_events_pkey.
	// Session-level advisory lock на выделенном соединении, ключ — абсолютный
	// путь файла: разборы одного файла выстраиваются в очередь (дождавшийся
	// второй парсинг обычно попадает в reuse выше по стеку, либо доходит до
	// конфликта SetSessionHash и разрешается им), разборы разных файлов идут
	// параллельно. Unlock выполняется на том же соединении; при отмене ctx
	// или сбое лок отпускается закрытием соединения (session advisory locks
	// живут до дисконнекта).
	lockConn, err := db.Conn(ctx)
	if err != nil {
		return 0, 0, fmt.Errorf("trc: acquire lock connection: %w", err)
	}
	defer lockConn.Close() // выполнится после unlock (LIFO)
	lockKey := path
	if abs, aerr := filepath.Abs(path); aerr == nil {
		lockKey = abs
	}
	if _, err := lockConn.ExecContext(ctx, `SELECT pg_advisory_lock(hashtextextended($1, 0))`, lockKey); err != nil {
		return 0, 0, fmt.Errorf("trc: acquire parse lock for %s: %w", path, err)
	}
	defer func() {
		// context.Background: явный unlock обязан выполниться даже при
		// отменённом ctx; при неудаче лок отпустит lockConn.Close().
		_, _ = lockConn.ExecContext(context.Background(), `SELECT pg_advisory_unlock(hashtextextended($1, 0))`, lockKey)
	}()

	// Читаем буфер для детекции формата.
	headerBuf := make([]byte, 0, trcHeaderBufSize)
	chunk := make([]byte, trcHeaderBufSize)
	n, err := io.ReadFull(f, chunk)
	if err != nil && err != io.EOF && err != io.ErrUnexpectedEOF {
		return 0, 0, fmt.Errorf("trc: read %s: %w", path, err)
	}
	headerBuf = append(headerBuf, chunk[:n]...)

	fmtDetected := DetectFormat(headerBuf)

	fi, statErr := os.Stat(path)
	var fileSize int64
	if statErr == nil {
		fileSize = fi.Size()
	}
	if fileSize > 0 {
		sink.Update(func(p *LoadProgress) { p.FileSize = fileSize })
	}

	// Создаём сессию с placeholder-значениями (total_events=0, пустой
	// заголовок). После парсинга обновим real header + total_events.
	// Сессия должна существовать ДО парсинга: события вставляются с её
	// session_id (FK на trc_sessions снят в схеме v15 — порядок держит
	// приложение), а при обрыве загрузки сессия-обрывок остаётся владельцем
	// уже вставленных событий до своего удаления.
	insertErr := db.QueryRowContext(ctx,
		`INSERT INTO trc_sessions (file_path, session_name, file_size, total_events, provider_name, server_name, major_version, minor_version, build_number, source_format)
		 VALUES ($1, $2, $3, 0, '', '', 0, 0, 0, 'trc_binary') RETURNING id`,
		path, sessionName, fileSize,
	).Scan(&sessionID)
	if insertErr != nil {
		return 0, 0, fmt.Errorf("failed to insert trc_sessions: %w", insertErr)
	}

	// Получаем baseID для явных id при COPY IN.
	baseID, err := getBaseID(ctx, db)
	if err != nil {
		return 0, 0, fmt.Errorf("failed to get base id: %w", err)
	}

	// Конвейер (change speedup-session-load, см. loadPipeline): разбор батча
	// N+1 перекрывает запись батча N; результат (id, parent_id, depth)
	// идентичен последовательному пути — копия события попадает в батч в
	// момент callback'а. Заголовок и totalEvents пишет продюсер; читаются
	// они после завершения run.
	phases := &loadPhases{started: t0}
	pipe := newLoadPipelineProgress(ctx, phases, sink)
	var h *TraceHeader
	produce := func(cb func(ev *TRCEvent) error) error {
		header, err := parseWithCallback(f, path, fmtDetected, headerBuf, chunk, n, cb, pipe)
		h = header
		return err
	}
	write := func(batch []TRCEvent) error {
		if err := insertTRCEventsTimed(ctx, db, batch, sessionID, baseID, phases); err != nil {
			return fmt.Errorf("failed to insert trc_events batch: %w", err)
		}
		return nil
	}
	produceErr, writeErr := pipe.run(produce, write)
	totalEvents = pipe.totalEvents
	if writeErr != nil {
		util.Diag.Printf("trc: load phases %s", phases.format(time.Since(t0), totalEvents))
		return sessionID, totalEvents, writeErr
	}
	if produceErr != nil {
		util.Diag.Printf("trc: load phases %s", phases.format(time.Since(t0), totalEvents))
		return sessionID, totalEvents, fmt.Errorf("trc: parse events %s: %w", path, produceErr)
	}

	// Финальная коррекция parent_id/depth для completed-only SPID: события уже
	// вставлены с оптимистичными -1/0, интервальный расчёт трекера выполнен
	// при финализации. Обновляем только изменившиеся строки.
	if len(pipe.fixups) > 0 {
		fixupStart := time.Now()
		updated, uerr := applyParentFixupsFn(ctx, db, sessionID, baseID, pipe.fixups)
		phases.addFixup(time.Since(fixupStart), updated)
		if uerr != nil {
			util.Diag.Printf("trc: load phases %s", phases.format(time.Since(t0), totalEvents))
			return sessionID, totalEvents, fmt.Errorf("failed to fixup trc_events parents: %w", uerr)
		}
	}
	util.Diag.Printf("trc: load phases %s", phases.format(time.Since(t0), totalEvents))
	sourceFormat := sourceFormatOf(fmtDetected)

	// Синхронизируем sequence после вставки с явными id.
	if err := syncSequence(ctx, db); err != nil {
		return sessionID, totalEvents, fmt.Errorf("failed to sync sequence: %w", err)
	}

	// Обновляем сессию: real header + total_events + source_format.
	if _, err := db.ExecContext(ctx,
		`UPDATE trc_sessions SET total_events = $2, provider_name = $3, server_name = $4,
		 major_version = $5, minor_version = $6, build_number = $7, source_format = $8
		 WHERE id = $1`,
		sessionID, totalEvents,
		h.ProviderName, h.ServerName, h.MajorVersion, h.MinorVersion, h.BuildNumber,
		sourceFormat,
	); err != nil {
		return sessionID, totalEvents, fmt.Errorf("failed to update trc_sessions: %w", err)
	}

	sink.Update(func(p *LoadProgress) { p.Phase = "analyze" })
	analyzeAfterLoad(ctx, db)
	return sessionID, totalEvents, nil
}
