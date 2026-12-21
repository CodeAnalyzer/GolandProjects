package trc

import (
	"sort"
	"strings"
)

// trackerFrame — фрейм стека вызовов для IncrementalParentTracker:
// family (префикс имени события без суффикса Starting/Completed), индекс
// события Starting в общем потоке и его глубина.
type trackerFrame struct {
	family string
	idx    int
	depth  int
}

// ParentFixup — исправление parent_id/depth для события completed-only SPID,
// вычисленное при финализации потокового трекера. EventIndex — 0-based
// индекс события в потоке (id = baseID + EventIndex), ParentIndex — индекс
// родительского события (-1 для корня).
type ParentFixup struct {
	EventIndex  int
	ParentIndex int
	Depth       int
}

// IncrementalParentTracker вычисляет ParentID и Depth инкрементально во
// время стриминга событий, вместо post-factum ComputeParentIDs по всему
// массиву. Алгоритм идентичен ComputeParentIDs (tree.go): группировка по
// SPID, стек Starting/Completed пар, ParentID = top of stack (или -1).
//
// Для SPID без Starting-событий (Completed-only) используется fallback:
// события получают оптимистичные ParentID = -1, Depth = 0 (в БД они уже
// записаны с этими значениями), а в pendingMeta накапливаются только
// минимальные интервальные метаданные. При первом Starting этого SPID
// метаданные освобождаются (в file-mode префикс до первого Starting тоже
// плоский), иначе интервальный алгоритм применяется в Finalize.
type IncrementalParentTracker struct {
	stacks       map[int][]trackerFrame // spid -> stack (normal mode)
	idx          int                    // счётчик событий (0-based)
	seenStarting map[int]bool           // spid -> хотя бы один Starting был обработан
	pendingMeta  map[int][]intervalRecord
}

// NewIncrementalParentTracker создаёт новый трекер.
func NewIncrementalParentTracker() *IncrementalParentTracker {
	return &IncrementalParentTracker{
		stacks:       make(map[int][]trackerFrame),
		seenStarting: make(map[int]bool),
		pendingMeta:  make(map[int][]intervalRecord),
	}
}

// Process обрабатывает одно событие: заполняет ParentID, Depth и EventIndex.
// Должна вызываться последовательно для каждого события в порядке потока.
//
// Контракт метаданных: для SPID без Starting в pendingMeta попадают только
// события с валидным StartTime; события без SPID и без StartTime остаются
// корневыми (-1/0) и метаданных не требуют.
func (t *IncrementalParentTracker) Process(ev *TRCEvent) {
	ev.EventIndex = t.idx
	ev.ParentID = -1
	ev.Depth = 0

	spid, ok := ev.Columns[12].(int32)
	if ok {
		t.processWithSPID(ev, int(spid))
	}
	t.idx++
}

// processWithSPID обрабатывает событие с известным SPID, используя стек
// этого SPID. Логика идентична ComputeParentIDs для одного события.
func (t *IncrementalParentTracker) processWithSPID(ev *TRCEvent, spid int) {
	name := ev.EventName

	// Если для этого SPID уже был Starting — всегда normal mode.
	if t.seenStarting[spid] {
		t.processNormal(ev, spid)
		return
	}

	// Starting ещё не было для этого SPID.
	if strings.HasSuffix(name, "Starting") {
		// Первый Starting — префикс в file-mode плоский, метаданные больше
		// не нужны, переключаемся в normal mode.
		delete(t.pendingMeta, spid)
		t.seenStarting[spid] = true
		t.processNormal(ev, spid)
		return
	}

	// Не Starting, Starting ещё не было — событие остаётся оптимистично
	// корневым (-1/0), а в метаданные попадает только при валидном StartTime.
	start, ok := eventStartTime(ev)
	if !ok {
		return
	}
	end, _ := eventEndTime(ev)
	t.pendingMeta[spid] = append(t.pendingMeta[spid], intervalRecord{
		idx:   ev.EventIndex,
		start: start,
		end:   end,
		rank:  eventClassRank(ev.EventClass),
	})
}

// processNormal обрабатывает событие в normal (стековом) режиме.
func (t *IncrementalParentTracker) processNormal(ev *TRCEvent, spid int) {
	stack := t.stacks[spid]
	name := ev.EventName

	switch {
	case strings.HasSuffix(name, "Starting"):
		if len(stack) > 0 {
			top := stack[len(stack)-1]
			ev.ParentID = top.idx
			ev.Depth = top.depth + 1
		}
		stack = append(stack, trackerFrame{
			family: strings.TrimSuffix(name, "Starting"),
			idx:    t.idx,
			depth:  ev.Depth,
		})
		t.stacks[spid] = stack

	case strings.HasSuffix(name, "Completed"):
		family := strings.TrimSuffix(name, "Completed")
		if len(stack) > 0 && stack[len(stack)-1].family == family {
			stack = stack[:len(stack)-1]
			t.stacks[spid] = stack
		}
		if len(stack) > 0 {
			top := stack[len(stack)-1]
			ev.ParentID = top.idx
			ev.Depth = top.depth + 1
		}

	default:
		if len(stack) > 0 {
			top := stack[len(stack)-1]
			ev.ParentID = top.idx
			ev.Depth = top.depth + 1
		}
	}
}

// Finalize завершает обработку: для каждого SPID, оставшегося completed-only,
// применяет общий интервальный алгоритм по всему SPID и возвращает только
// исправления, отличающиеся от оптимистично записанных (-1/0). Вызывается
// после успешного завершения разбора (при ошибке разбора не вызывается).
func (t *IncrementalParentTracker) Finalize() []ParentFixup {
	var fixups []ParentFixup
	spids := make([]int, 0, len(t.pendingMeta))
	for spid := range t.pendingMeta {
		spids = append(spids, spid)
	}
	sort.Ints(spids)

	for _, spid := range spids {
		metas := t.pendingMeta[spid]
		delete(t.pendingMeta, spid)
		if len(metas) == 0 {
			continue
		}
		for _, res := range computeIntervalParents(metas) {
			if res.parentID == -1 && res.depth == 0 {
				continue
			}
			fixups = append(fixups, ParentFixup{
				EventIndex:  res.idx,
				ParentIndex: res.parentID,
				Depth:       res.depth,
			})
		}
	}
	sort.Slice(fixups, func(i, j int) bool {
		return fixups[i].EventIndex < fixups[j].EventIndex
	})
	return fixups
}
