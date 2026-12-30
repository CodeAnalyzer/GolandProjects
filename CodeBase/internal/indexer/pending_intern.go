package indexer

import "strings"

// internTable — таблица интернинга строк, попадающих в отложенные ссылки
// (change indexer-memory-footprint, design D2). Ключ — точные байты строки,
// не lowercase: пост-обработка нормализует имя при lookup сама, а диагностика
// («class %s not found for PAS method %s») печатает сохранённое значение — с
// lowercase-ключом регистр в предупреждении изменился бы. Первое вставление
// копирует байты (strings.Clone): ссылка перестаёт удерживать срез строки или
// стейтмента исходного файла (substring retention); повторные возвращают
// хранимую копию — одно имя хранится одним экземпляром на прогон. Доступ —
// только под pendingMu (критическая секция addPending*), отдельных блокировок
// нет. Таблица живёт вместе с shared state и освобождается после прогона.
type internTable struct {
	values map[string]string
}

// intern возвращает хранимую копию s; пустая строка не хранится. Ключом
// кладётся та же клонированная строка, что и значением (code-review H1 change
// indexer-memory-footprint): ключ-срез удерживал бы буфер-источник так же,
// как значение — копия должна быть и там, и там.
func (t *internTable) intern(s string) string {
	if s == "" {
		return s
	}
	if v, ok := t.values[s]; ok {
		return v
	}
	v := strings.Clone(s)
	if t.values == nil {
		t.values = make(map[string]string)
	}
	t.values[v] = v
	return v
}

// internStrings заменяет элементы слайса интернированными копиями на месте —
// слайсы, передаваемые в pending, создаются для накопителя (uniqueStrings) и
// другими владельцами не читаются.
func (t *internTable) internStrings(values []string) []string {
	for i, v := range values {
		values[i] = t.intern(v)
	}
	return values
}

// size — число уникальных строк (диагностика, тесты).
func (t *internTable) size() int {
	return len(t.values)
}
