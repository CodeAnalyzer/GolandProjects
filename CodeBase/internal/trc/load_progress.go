package trc

import (
	"io"
	"sync"
)

// LoadProgress — снимок хода разбора/загрузки/удаления для CLI-прогресса;
// заполняется на границах батчей и стадий (не на каждом событии).
// Phase: hash | read | load | prepare | analyze | delete.
type LoadProgress struct {
	Phase          string
	FileSize       int64
	BytesRead      int64 // абсолютная позиция в файле: ParseStart + прочитано
	ParseStart     int64 // начало области событий (EventsOffset для бинарного, 0 для XML/XEL)
	EventsDecoded  int   // продюсер: декодировано событий
	EventsWritten  int   // потребитель: записано событий
	BatchesWritten int   // потребитель: записано батчей
	SessionID      int64 // delete/prune: текущая сессия
	SessionIndex   int   // delete/prune: 1..SessionTotal
	SessionTotal   int   // delete/prune: всего сессий
}

// EstimatedTotal — оценка общего числа событий по среднему размеру события
// в области событий: (FileSize-ParseStart) × EventsDecoded / (BytesRead-ParseStart).
// 0, пока нет данных. Продюсер обгоняет потребителя не более чем на буфер
// канала, поэтому оценка монотонна с точностью ~10 %.
func (p LoadProgress) EstimatedTotal() int {
	payload := p.BytesRead - p.ParseStart
	filePayload := p.FileSize - p.ParseStart
	if payload <= 0 || p.EventsDecoded <= 0 || filePayload <= 0 {
		return 0
	}
	return int(float64(filePayload) * float64(p.EventsDecoded) / float64(payload))
}

// countingReader считает прочитанные байты для прогресса разбора.
// Используется одной горутиной-читателем (продюсером).
type countingReader struct {
	r io.Reader
	n int64
}

func (c *countingReader) Read(p []byte) (int, error) {
	n, err := c.r.Read(p)
	c.n += int64(n)
	return n, err
}

// readAllProgress читает r целиком, как io.ReadAll, сообщая накопленное
// число прочитанных байтов после каждого блока (~1 МБ). onBytes может быть nil.
func readAllProgress(r io.Reader, onBytes func(read int64)) ([]byte, error) {
	buf := make([]byte, 1<<20)
	var out []byte
	var total int64
	for {
		n, rerr := r.Read(buf)
		if n > 0 {
			out = append(out, buf[:n]...)
			total += int64(n)
			if onBytes != nil {
				onBytes(total)
			}
		}
		if rerr == io.EOF {
			break
		}
		if rerr != nil {
			return nil, rerr
		}
	}
	return out, nil
}

// ProgressSink — потокобезопасный накопитель прогресса; все методы nil-safe.
type ProgressSink struct {
	mu sync.Mutex
	p  LoadProgress
}

// Update применяет f к текущему снимку под мьютексом; nil-sink — no-op.
func (s *ProgressSink) Update(f func(p *LoadProgress)) {
	if s == nil || f == nil {
		return
	}
	s.mu.Lock()
	f(&s.p)
	s.mu.Unlock()
}

// Snapshot возвращает копию текущего снимка; nil-sink — zero value.
func (s *ProgressSink) Snapshot() LoadProgress {
	if s == nil {
		return LoadProgress{}
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.p
}
