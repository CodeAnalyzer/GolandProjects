package systemsvc

import (
	"context"
	"encoding/json"

	"github.com/codebase/internal/store"
)

// storageWarningFillPct — заполнение порога autovacuum churn-таблицы, при
// котором секция storage получает статус warning (change
// reduce-incremental-update-dead-tuples): дефолтный порог 50 + 0.2 × reltuples
// на relations — это 3–4 прогона накопления мёртвых кортежей перевставки.
const storageWarningFillPct = 80.0

// StorageSection — информационная секция health: мёртвые кортежи и заполнение
// порога autovacuum churn-таблиц (как минимум relations). На статус readiness
// и exit code не влияет. При ошибке запроса сериализуется единственным полем
// error (см. MarshalJSON) — без фиктивного статуса и пустых таблиц.
type StorageSection struct {
	Status string                         `json:"status"` // ok | warning | error
	Tables []store.ChurnTableStorageStats `json:"tables,omitempty"`
	Error  string                         `json:"error,omitempty"`
}

// StatsEpochSection — информационная секция health: эпоха кумулятивной
// статистики сервера (время старта, время сброса, признак нечистого
// рестарта). При ошибке запроса сериализуется единственным полем error —
// без нулевой эпохи «0001-01-01» и фиктивного unclean_restart.
type StatsEpochSection struct {
	store.StatsEpoch
	Error string `json:"error,omitempty"`
}

// MarshalJSON — при ошибке запроса секция заменяется объектом с единственным
// полем error (контракт спеки health); иначе — обычная форма.
func (s StorageSection) MarshalJSON() ([]byte, error) {
	if s.Error != "" {
		return json.Marshal(struct {
			Error string `json:"error"`
		}{s.Error})
	}
	type plain StorageSection
	return json.Marshal(plain(s))
}

// MarshalJSON — аналогично StorageSection.
func (s StatsEpochSection) MarshalJSON() ([]byte, error) {
	if s.Error != "" {
		return json.Marshal(struct {
			Error string `json:"error"`
		}{s.Error})
	}
	type plain StatsEpochSection
	return json.Marshal(plain(s))
}

// storageSection читает dead-статистику churn-таблиц; ошибка запроса не
// прерывает health.
func storageSection(db *store.DB) *StorageSection {
	section := &StorageSection{Status: "ok"}
	tables, err := db.GetChurnTableStorageStats(context.Background(), store.HealthChurnTables())
	if err != nil {
		section.Status = "error"
		section.Error = err.Error()
		return section
	}
	section.Tables = tables
	section.Status = storageSectionStatus(tables)
	return section
}

// statsEpochSection читает эпоху статистики; ошибка запроса не прерывает
// health.
func statsEpochSection(db *store.DB) *StatsEpochSection {
	section := &StatsEpochSection{}
	epoch, err := db.GetStatsEpoch(context.Background())
	if err != nil {
		section.Error = err.Error()
		return section
	}
	section.StatsEpoch = epoch
	return section
}

// storageSectionStatus — ok, пока заполнение порога любой таблицы < 80 %,
// иначе warning. Неопределённый порог (nil) предупреждения не даёт.
func storageSectionStatus(tables []store.ChurnTableStorageStats) string {
	for _, t := range tables {
		if t.ThresholdFillPct != nil && *t.ThresholdFillPct >= storageWarningFillPct {
			return "warning"
		}
	}
	return "ok"
}
