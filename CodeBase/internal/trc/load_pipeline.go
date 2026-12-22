package trc

import (
	"bufio"
	"context"
	"fmt"
	"io"
	"os"
	"time"
)

// countingReader определён в load_progress.go.

// trcHeaderBufSize — размер стартового чтения файла для детекции формата
// и разбора заголовка бинарного трейса.
const trcHeaderBufSize = 65536

// loadPhases — тайминги фаз загрузки для лога команды (change
// speedup-session-load; change fix-trc-completed-only-parentids добавил
// фазу fixup). Фазы продюсера (header, firstEvent, decode) и потребителя
// (serialize, copy) пишутся разными горутинами в разные поля; fixup пишет
// ParseFileToDB после завершения run; итог читается после завершения run
// (happens-before через канал исхода).
//
// decode — время парсера МЕЖДУ callback'ами, без времени самих
// callback'ов: в callback синхронно выполняются трекер родителя, накопление
// батча и передача его потребителю, и иначе flush батча попадал бы в
// «декодирование», искажая раскладку.
type loadPhases struct {
	started      time.Time // вход в ParseFileToDB
	parseStart   time.Time // начало разбора событий (после заголовка)
	headerNs     int64
	firstEventNs int64
	decodeNs     int64
	serializeNs  int64
	copyNs       int64
	fixupNs      int64
	fixupRows    int64
	batches      int
	seenFirst    bool
	lastExit     time.Time
}

// beginParse фиксирует конец фазы заголовка.
func (p *loadPhases) beginParse(now time.Time) {
	p.headerNs = int64(now.Sub(p.started))
	p.parseStart = now
}

// enterCallback — вход в callback события: первое событие завершает фазу
// «до первого события», последующие относят промежуток после прошлого
// выхода к декодированию.
func (p *loadPhases) enterCallback(now time.Time) {
	if !p.seenFirst {
		p.seenFirst = true
		p.firstEventNs = int64(now.Sub(p.parseStart))
		return
	}
	if !p.lastExit.IsZero() {
		p.decodeNs += int64(now.Sub(p.lastExit))
	}
}

// exitCallback — выход из callback события.
func (p *loadPhases) exitCallback(now time.Time) { p.lastExit = now }

// addCopy учитывает время записи батча (сериализация + COPY) потребителем;
// nil — вызов без учёта времени.
func (p *loadPhases) addCopy(serialize, copy time.Duration) {
	if p == nil {
		return
	}
	p.serializeNs += int64(serialize)
	p.copyNs += int64(copy)
	p.batches++
}

// addFixup учитывает фазу финальной коррекции parent_id/depth для
// completed-only SPID; rows — число обновлённых строк.
func (p *loadPhases) addFixup(d time.Duration, rows int) {
	if p == nil {
		return
	}
	p.fixupNs += int64(d)
	p.fixupRows += int64(rows)
}

// format — одна строка с разбивкой фаз для лога команды; total — время
// работы конвейера (в конвейерном режиме decode перекрывается с copy, поэтому
// сумма фаз может превышать total).
func (p *loadPhases) format(total time.Duration, events int) string {
	ms := func(ns int64) int64 {
		if ns <= 0 {
			return 0
		}
		return ns / int64(time.Millisecond)
	}
	return fmt.Sprintf("header=%dms first_event=%dms decode=%dms serialize=%dms copy=%dms fixup=%dms fixup_rows=%d batches=%d events=%d pipeline=%dms",
		ms(p.headerNs), ms(p.firstEventNs), ms(p.decodeNs), ms(p.serializeNs), ms(p.copyNs), ms(p.fixupNs), p.fixupRows, p.batches, events, ms(int64(total)))
}

// sourceFormatOf — source_format сессии по детектированному формату.
func sourceFormatOf(fmtDetected Format) string {
	switch fmtDetected {
	case FormatXML:
		return "trc_xml"
	case FormatXEL:
		return "xel"
	default:
		return "trc_binary"
	}
}

// loadPipeline — конвейер загрузки TRC: продюсер (разбор + трекер родителя
// + накопление батча) и потребитель (сериализация + COPY) работают
// параллельно через канал глубины 2 — разбор батча N+1 перекрывает запись
// батча N; пиковая память — ~3 батча. Копия события попадает в батч в момент
// callback'а: для SPID с Starting parent/depth уже вычислены трекером, для
// completed-only SPID событие пишется оптимистично с -1/0, а после
// успешного разбора финализация трекера возвращает исправления (fixup),
// которые применяются к БД отдельной фазой. totalEvents и фазы пишет только
// продюсер; потребитель читает их после получения исхода продюсера.
type loadPipeline struct {
	ctx         context.Context
	cancel      context.CancelFunc
	batches     chan []TRCEvent
	outcome     chan error
	phases      *loadPhases
	sink        *ProgressSink
	cr          *countingReader // счётчик прочитанных байтов (nil — без прогресса)
	parseStart  int64           // начало области событий (EventsOffset/0)
	tracker     *IncrementalParentTracker
	batch       []TRCEvent
	totalEvents int
	fixups      []ParentFixup
}

func newLoadPipeline(ctx context.Context, phases *loadPhases) *loadPipeline {
	return newLoadPipelineProgress(ctx, phases, nil)
}

func newLoadPipelineProgress(ctx context.Context, phases *loadPhases, sink *ProgressSink) *loadPipeline {
	pipelineCtx, cancel := context.WithCancel(ctx)
	return &loadPipeline{
		ctx:     pipelineCtx,
		cancel:  cancel,
		batches: make(chan []TRCEvent, 2),
		outcome: make(chan error, 1),
		phases:  phases,
		sink:    sink,
		tracker: NewIncrementalParentTracker(),
		batch:   make([]TRCEvent, 0, trcBatchSize),
	}
}

// setPhase обновляет текущую фазу снимка прогресса (nil-sink — no-op).
func (p *loadPipeline) setPhase(phase string) {
	p.sink.Update(func(s *LoadProgress) { s.Phase = phase })
}

// updateProducerProgress обновляет продюсерскую часть снимка: фазу load,
// прочитанные байты (абсолютная позиция) и число декодированных событий.
func (p *loadPipeline) updateProducerProgress() {
	if p.sink == nil {
		return
	}
	bytesRead := int64(-1)
	if p.cr != nil {
		bytesRead = p.parseStart + p.cr.n
	}
	total := p.totalEvents
	parseStart := p.parseStart
	p.sink.Update(func(s *LoadProgress) {
		s.Phase = "load"
		s.ParseStart = parseStart
		if bytesRead >= 0 {
			s.BytesRead = bytesRead
		}
		s.EventsDecoded = total
	})
}

// callback вызывается парсером на каждое событие (в горутине продюсера).
// Первая инструкция — проверка отмены конвейера: после ошибки записи
// потребитель отменяет ctx, и продюсер останавливается на ближайшем
// callback (а не на «конкурентном» select с готовым каналом).
func (p *loadPipeline) callback(ev *TRCEvent) error {
	if err := p.ctx.Err(); err != nil {
		return err
	}
	p.phases.enterCallback(time.Now())
	p.tracker.Process(ev)
	p.batch = append(p.batch, *ev)
	p.totalEvents++
	if len(p.batch) >= trcBatchSize {
		if err := p.emit(); err != nil {
			return err
		}
	}
	p.phases.exitCallback(time.Now())
	return nil
}

// emit передаёт накопленный батч потребителю; при остановке конвейера
// (ошибка записи у потребителя) возвращает ошибку контекста — парсер
// завершает разбор, не оставляя продюсер висеть на канале. Проверка ctx
// до select исключает победу отправки над Done, когда готовы оба.
func (p *loadPipeline) emit() error {
	// Обновление продюсера — до раннего выхода при пустом батче: финальный
	// сброс после Finalize() тоже должен попасть в снимок прогресса.
	p.updateProducerProgress()
	if len(p.batch) == 0 {
		return nil
	}
	if err := p.ctx.Err(); err != nil {
		return err
	}
	b := p.batch
	p.batch = make([]TRCEvent, 0, trcBatchSize)
	select {
	case p.batches <- b:
		return nil
	case <-p.ctx.Done():
		return p.ctx.Err()
	}
}

// run запускает продюсер (produce вызывает cb на каждое событие) и выполняет
// потребителя (write — по одному полному батчу) до завершения продюсера.
// После успешного разбора продюсер финализирует трекер (исправления
// completed-only SPID попадают в fixups; при ошибке разбора финализация не
// выполняется) и передаёт остаток батча. Ошибка write отменяет
// конвейер: продюсер останавливается на ближайшем callback/emit, а
// оставшиеся в канале батчи дренируются уже без вызова write (никакой
// сериализации и COPY после первой ошибки); обе ошибки возвращаются
// (writeErr — первичная). run не возвращается, пока горутина продюсера
// не завершилась.
func (p *loadPipeline) run(produce func(cb func(ev *TRCEvent) error) error, write func(batch []TRCEvent) error) (produceErr, writeErr error) {
	defer p.cancel()
	go func() {
		defer close(p.batches)
		err := produce(p.callback)
		if err == nil {
			p.fixups = p.tracker.Finalize()
			err = p.emit()
		}
		p.outcome <- err
	}()
	for b := range p.batches {
		if writeErr != nil {
			continue // дренируем без записи
		}
		if err := write(b); err != nil {
			writeErr = err
			p.cancel()
		} else if p.sink != nil {
			n := len(b)
			p.sink.Update(func(s *LoadProgress) {
				s.Phase = "load"
				s.EventsWritten += n
				s.BatchesWritten++
			})
		}
	}
	produceErr = <-p.outcome
	return produceErr, writeErr
}

// parseWithCallback разбирает события файла выбранного по сигнатуре формата,
// вызывая cb на каждое событие (без накопления событий в памяти). Ошибки
// заголовка и чтения возвращаются ошибкой; phases.beginParse фиксирует
// границу фазы заголовка. Файл f читается только внутри этой функции —
// вызывается в горутине продюсера. pipe несёт тайминги, sink прогресса и
// счётчик прочитанных байтов (cr/parseStart).
func parseWithCallback(f *os.File, path string, fmtDetected Format, headerBuf, chunk []byte, n int, cb func(ev *TRCEvent) error, pipe *loadPipeline) (*TraceHeader, error) {
	phases := pipe.phases
	switch fmtDetected {
	case FormatXML:
		// Перематываем в начало — parseXMLReaderCB читает с BOM. Разбор
		// XML-заголовка идёт внутри reader'а и попадает в first_event/decode,
		// а не в header: для XML header = детекция формата и seek.
		if _, err := f.Seek(0, io.SeekStart); err != nil {
			return nil, fmt.Errorf("trc: seek %s: %w", path, err)
		}
		cr := &countingReader{r: f}
		pipe.cr = cr
		pipe.parseStart = 0
		pipe.sink.Update(func(s *LoadProgress) {
			s.Phase = "load"
			s.ParseStart = 0
		})
		phases.beginParse(time.Now())
		return parseXMLReaderCB(cr, cb)

	case FormatXEL:
		// XEL требует произвольного доступа — читаем весь файл в память.
		// Для очень больших .xel это известное ограничение формата
		// (dictionary-блок, маркеры, TLV — не single-pass). Чтение файла и
		// разбор заголовка XEL — часть фазы разбора (first_event), а не
		// header: beginParse стоит до ReadAll.
		if _, err := f.Seek(0, io.SeekStart); err != nil {
			return nil, fmt.Errorf("trc: seek %s: %w", path, err)
		}
		phases.beginParse(time.Now())
		pipe.cr = nil
		pipe.parseStart = 0
		pipe.sink.Update(func(s *LoadProgress) {
			s.Phase = "read"
			s.ParseStart = 0
			s.BytesRead = 0
		})
		var onRead func(int64)
		if pipe.sink != nil {
			onRead = func(read int64) {
				pipe.sink.Update(func(s *LoadProgress) {
					s.Phase = "read"
					s.BytesRead = read
				})
			}
		}
		data, rerr := readAllProgress(f, onRead)
		if rerr != nil {
			return nil, fmt.Errorf("trc: read %s: %w", path, rerr)
		}
		pipe.sink.Update(func(s *LoadProgress) {
			s.Phase = "load"
			s.BytesRead = int64(len(data))
		})
		xelHdr, herr := parseXELHeader(data)
		if herr != nil {
			return nil, fmt.Errorf("trc: parse xel header %s: %w", path, herr)
		}
		if err := parseXELCB(data, xelHdr, cb); err != nil {
			return nil, err
		}
		return &TraceHeader{EventClasses: map[int]*EventClassSchema{}}, nil

	default: // FormatBinary
		// Парсим заголовок из headerBuf (дочитываем если нужно).
		h, err := ParseHeader(headerBuf)
		if err != nil {
			if len(headerBuf) < trcHeaderBufSize && n == trcHeaderBufSize {
				return nil, fmt.Errorf("trc: parse header %s: %w", path, err)
			}
			for len(headerBuf) < 1<<20 {
				nn, rerr := io.ReadFull(f, chunk)
				headerBuf = append(headerBuf, chunk[:nn]...)
				if rerr != nil && rerr != io.EOF && rerr != io.ErrUnexpectedEOF {
					return nil, fmt.Errorf("trc: read %s: %w", path, rerr)
				}
				h, err = ParseHeader(headerBuf)
				if err == nil {
					break
				}
				if rerr == io.EOF || rerr == io.ErrUnexpectedEOF {
					break
				}
			}
			if err != nil {
				return nil, fmt.Errorf("trc: parse header %s: %w", path, err)
			}
		}
		// Позиционируемся на EventsOffset.
		if _, err := f.Seek(int64(h.EventsOffset), io.SeekStart); err != nil {
			return nil, fmt.Errorf("trc: seek %s: %w", path, err)
		}
		cr := &countingReader{r: f}
		pipe.cr = cr
		pipe.parseStart = int64(h.EventsOffset)
		pipe.sink.Update(func(s *LoadProgress) {
			s.Phase = "load"
			s.ParseStart = pipe.parseStart
		})
		r := bufio.NewReaderSize(cr, 1<<20)
		phases.beginParse(time.Now())
		if err := parseEventsStreamingCB(r, cb); err != nil {
			return nil, err
		}
		return h, nil
	}
}
