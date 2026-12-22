package rti

import "sync"

// LoadProgress — снимок хода разбора/сохранения/удаления RTI для CLI-прогресса;
// заполняется на границах стадий (не на каждом событии).
// Phase: hash | read | decode | parse | save | analyze | delete.
type LoadProgress struct {
	Phase          string
	FileSize       int64
	BytesRead      int64  // read: прочитано из файла; parse: байты разобранного контента
	Lines          int    // parse: разобрано строк
	ContentSize    int    // parse: размер декодированного контента (для процента)
	SaveStage      string // save: имя таблицы
	SaveStageIndex int    // save: 1..SaveStageTotal
	SaveStageTotal int    // save: всего стадий (6 таблиц данных)
	SessionID      int64  // delete/prune: текущая сессия
	SessionIndex   int    // delete/prune: 1..SessionTotal
	SessionTotal   int    // delete/prune: всего сессий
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
