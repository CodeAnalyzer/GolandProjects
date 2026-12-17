package store

import (
	"context"
	"fmt"
	"strings"
)

// vacuumChurnTables — churn-таблицы индексации, чистимые явно в финализации
// прогона (change reduce-incremental-update-dead-tuples). Глобально
// пересобираемые на каждом прогоне семейства рёбер (references_code,
// depends_on_capability, usecase_involves, change_modifies,
// subscribes_to_event) оставляют в relations мёртвые кортежи независимо от
// объёма изменений: на FA-масштабе ~1.06 млн dead за прогон без единого
// изменённого файла (до идемпотентной перевставки). Дефолтный порог
// autovacuum (50 + 0.2 × reltuples ≈ 4 млн) означал 3–4 прогона накопления
// и 1–2 ГБ индексного bloat (9 ГБ индексов при 2.9 ГБ heap), поэтому таблица
// чистится детерминированно — измеренная длительность VACUUM на 12 ГБ
// составила 12 с (0.3 с, когда чистить нечего).
var vacuumChurnTables = []string{"relations"}

// VacuumChurnTables выполняет VACUUM (ANALYZE) churn-таблиц вне транзакций
// прогона (VACUUM не выполняется внутри транзакционного блока): возвращает
// место, занятое мёртвыми кортежами, а ANALYZE в его составе строит статистику
// планировщика по очищенной таблице (оценка живых строк — выборка ANALYZE;
// число, отчитываемое самим VACUUM, точно только при полном скане — при
// пропуске all-visible страниц это оценка vac_estimate_reltuples). Ошибка
// трактуется вызывающей стороной как предупреждение, статус прогона не
// меняется; отменённый контекст возвращает ошибку.
// Ручной VACUUM идёт с vacuum_cost_delay = 0, а autovacuum-воркер при
// конфликте по ShareUpdateExclusiveLock уступает.
func (db *DB) VacuumChurnTables(ctx context.Context) error {
	if _, err := db.ExecContext(ctx, "VACUUM (ANALYZE) "+strings.Join(vacuumChurnTables, ", ")); err != nil {
		return fmt.Errorf("vacuum churn tables: %w", err)
	}
	return nil
}
