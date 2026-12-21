package trc

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"
)

// TestLoadPhases_DecodeExcludesCallback — задача 5.1 change
// speedup-session-load: «декодирование» — время парсера между callback'ами;
// время самих callback'ов (трекер, накопление, передача батча) в него не
// попадает, иначе flush батча на границе искажал бы раскладку фаз.
func TestLoadPhases_DecodeExcludesCallback(t *testing.T) {
	started := time.Now()
	p := &loadPhases{started: started}
	p.beginParse(started.Add(2 * time.Millisecond)) // header = 2 мс

	// Событие 1: через 3 мс после начала разбора; callback 1 мс.
	p.enterCallback(started.Add(5 * time.Millisecond))
	p.exitCallback(started.Add(6 * time.Millisecond))
	// Событие 2: декодирование 4 мс (6→10); callback 5 мс (10→15).
	p.enterCallback(started.Add(10 * time.Millisecond))
	p.exitCallback(started.Add(15 * time.Millisecond))
	// Событие 3: декодирование 5 мс (15→20); callback 1 мс (20→21).
	p.enterCallback(started.Add(20 * time.Millisecond))
	p.exitCallback(started.Add(21 * time.Millisecond))

	if got := p.headerNs / int64(time.Millisecond); got != 2 {
		t.Fatalf("header = %d мс, want 2", got)
	}
	if got := p.firstEventNs / int64(time.Millisecond); got != 3 {
		t.Fatalf("first_event = %d мс, want 3", got)
	}
	if got := p.decodeNs / int64(time.Millisecond); got != 9 {
		t.Fatalf("decode = %d мс, want 9 (4 + 5; 7 мс callback'ов исключены)", got)
	}

	want := "header=2ms first_event=3ms decode=9ms serialize=0ms copy=0ms fixup=0ms fixup_rows=0 batches=0 events=3 pipeline=21ms"
	if got := p.format(21*time.Millisecond, 3); got != want {
		t.Fatalf("format:\n got  %s\n want %s", got, want)
	}
}

// TestLoadPhases_FormatWithCopy — задача 5.1: строка фаз содержит время
// сериализации, COPY и финальной коррекции parent_id; addCopy на nil-фазах —
// no-op.
func TestLoadPhases_FormatWithCopy(t *testing.T) {
	var nilPhases *loadPhases
	nilPhases.addCopy(time.Second, time.Second) // не паникует
	nilPhases.addFixup(time.Second, 1)          // не паникует

	p := &loadPhases{}
	p.addCopy(100*time.Millisecond, 900*time.Millisecond)
	p.addCopy(100*time.Millisecond, 900*time.Millisecond)
	p.addFixup(150*time.Millisecond, 7)
	got := p.format(2*time.Second, 100000)
	for _, want := range []string{
		"serialize=200ms", "copy=1800ms", "fixup=150ms", "fixup_rows=7",
		"batches=2", "events=100000", "pipeline=2000ms",
	} {
		if !strings.Contains(got, want) {
			t.Fatalf("format %q не содержит %q", got, want)
		}
	}
}

// TestLoadPipeline_BatchesInOrder — задача 6.1: батчи доходят до потребителя
// в порядке потока, полными по trcBatchSize (остаток — последним), события
// несут EventIndex трекера; ошибок нет.
func TestLoadPipeline_BatchesInOrder(t *testing.T) {
	SetBatchSize(50)
	defer SetBatchSize(50000)
	p := &loadPhases{started: time.Now()}
	p.beginParse(time.Now())
	pipe := newLoadPipeline(context.Background(), p)

	var batches [][]TRCEvent
	produce := func(cb func(ev *TRCEvent) error) error {
		for i := 0; i < 120; i++ {
			ev := TRCEvent{EventClass: 10, Columns: map[int]any{12: int32(1)}}
			if err := cb(&ev); err != nil {
				return err
			}
		}
		return nil
	}
	write := func(batch []TRCEvent) error {
		batches = append(batches, batch)
		return nil
	}
	produceErr, writeErr := pipe.run(produce, write)
	if produceErr != nil || writeErr != nil {
		t.Fatalf("run: produceErr=%v writeErr=%v", produceErr, writeErr)
	}
	if len(batches) != 3 || len(batches[0]) != trcBatchSize || len(batches[1]) != trcBatchSize || len(batches[2]) != 20 {
		t.Fatalf("батчи: %d шт. размеров %d/%d/%d, want 3 шт. 50/50/20", len(batches), len(batches[0]), len(batches[1]), len(batches[2]))
	}
	for i, b := range batches {
		for j, ev := range b {
			if ev.EventClass != 10 {
				t.Fatalf("batch %d[%d]: EventClass=%d", i, j, ev.EventClass)
			}
		}
	}
	all := append(append(batches[0], batches[1]...), batches[2]...)
	for i, ev := range all {
		if ev.EventIndex != i {
			t.Fatalf("событие %d: EventIndex=%d, want %d", i, ev.EventIndex, i)
		}
	}
	if pipe.totalEvents != 120 {
		t.Fatalf("totalEvents = %d, want 120", pipe.totalEvents)
	}
}

// TestLoadPipeline_WriteErrorStopsProducer — задача 6.1: ошибка записи
// останавливает продюсер через отмену конвейера (не дочитывает поток до
// конца), run возвращает обе ошибки, первичная — ошибка записи; горутина
// продюсера завершена к моменту возврата run.
func TestLoadPipeline_WriteErrorStopsProducer(t *testing.T) {
	SetBatchSize(50)
	defer SetBatchSize(50000)
	p := &loadPhases{started: time.Now()}
	p.beginParse(time.Now())
	pipe := newLoadPipeline(context.Background(), p)

	produced := 0
	produce := func(cb func(ev *TRCEvent) error) error {
		for i := 0; i < 100000; i++ {
			produced++
			ev := TRCEvent{EventClass: 10}
			if err := cb(&ev); err != nil {
				return err
			}
		}
		return errors.New("producer не был остановлен")
	}
	injected := errors.New("injected write failure")
	written := 0
	write := func(batch []TRCEvent) error {
		written++
		return injected
	}
	produceErr, writeErr := pipe.run(produce, write)
	if !errors.Is(writeErr, injected) {
		t.Fatalf("writeErr = %v, want %v", writeErr, injected)
	}
	if produceErr == nil || !errors.Is(produceErr, context.Canceled) {
		t.Fatalf("produceErr = %v, want context.Canceled", produceErr)
	}
	// Продюсер остановлен на ближайшем callback/emit после отмены. Верхняя
	// граница детерминирована: к моменту отмены в полёте не более трёх
	// полных батчей (один принят потребителем + два в канале), текущий батч
	// может наполниться целиком до проверки ctx в emit, и в окне между
	// проверкой ctx и select отправка может выиграть ещё один батч — итого
	// 5 × trcBatchSize; следующий callback уже возвращает ошибку.
	inFlightLimit := 5 * trcBatchSize
	if produced > inFlightLimit {
		t.Fatalf("продюсер продолжил разбор после ошибки записи: %d событий (граница %d)", produced, inFlightLimit)
	}
	// После первой ошибки write больше не вызывается: остальные батчи
	// дренируются без сериализации и COPY.
	if written != 1 {
		t.Fatalf("write вызван %d раз после ошибки записи, want ровно 1", written)
	}
	// Канал закрыт (range в run завершился), исход получен — горутина завершена.
	select {
	case _, ok := <-pipe.batches:
		if ok {
			t.Fatal("канал батчей не закрыт после run")
		}
	default:
		t.Fatal("канал батчей не закрыт после run (select default)")
	}
}

// TestLoadPipeline_ProduceErrorKeepsWrittenBatches — задача 6.1: ошибка
// разбора посреди потока не отменяет уже записанные батчи и не передаёт
// остаток (как прежний последовательный путь: при ошибке парсинга
// оставшийся батч не вставлялся).
func TestLoadPipeline_ProduceErrorKeepsWrittenBatches(t *testing.T) {
	SetBatchSize(50)
	defer SetBatchSize(50000)
	p := &loadPhases{started: time.Now()}
	p.beginParse(time.Now())
	pipe := newLoadPipeline(context.Background(), p)

	parseFailure := errors.New("truncated event")
	var written [][]TRCEvent
	produce := func(cb func(ev *TRCEvent) error) error {
		for i := 0; i < 121; i++ {
			if i == 120 {
				return parseFailure
			}
			ev := TRCEvent{EventClass: 10}
			if err := cb(&ev); err != nil {
				return err
			}
		}
		return nil
	}
	produceErr, writeErr := pipe.run(produce, func(batch []TRCEvent) error {
		written = append(written, batch)
		return nil
	})
	if !errors.Is(produceErr, parseFailure) || writeErr != nil {
		t.Fatalf("produceErr=%v (want %v), writeErr=%v (want nil)", produceErr, parseFailure, writeErr)
	}
	if len(written) != 2 {
		t.Fatalf("записано батчей %d, want 2 (остаток из 20 событий не передаётся после ошибки разбора)", len(written))
	}
	if pipe.totalEvents != 120 {
		t.Fatalf("totalEvents = %d, want 120", pipe.totalEvents)
	}
}
