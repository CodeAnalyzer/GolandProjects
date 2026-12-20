//go:build integration

package trc

import (
	"context"
	"database/sql"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/codebase/internal/store"
	"github.com/codebase/internal/store/testutil"
)

// withEventIndex проставляет 0-based порядковый номер события — SaveSession
// вставляет явные id = baseID + EventIndex.
func withEventIndex(events []TRCEvent) []TRCEvent {
	for i := range events {
		events[i].EventIndex = i
	}
	return events
}

// TestAnalyzeAfterLoad_BestEffort — задача 2.1 change speedup-session-load:
// ошибка шага ANALYZE после загрузки не отменяет успешное сохранение сессии;
// в норме шаг обновляет статистику trc_events (после загрузки у планировщика
// актуальные reltuples/last_analyze — авто-ANALYZE таблицы отключён порогами).
func TestAnalyzeAfterLoad_BestEffort(t *testing.T) {
	db := testutil.Open(t)
	ctx := context.Background()

	prev := analyzeEventsTable
	analyzeEventsTable = func(context.Context, *store.DB) error { return errors.New("forced analyze failure") }
	id, err := SaveSession(ctx, db, &TRCParseResult{Header: &TraceHeader{}, Events: withEventIndex(makeEventsWithProc(120000))},
		"/t/trace.trc", "trace.trc", 10)
	analyzeEventsTable = prev
	if err != nil {
		t.Fatalf("SaveSession with failing ANALYZE step: %v (ошибка шага не должна отменять загрузку)", err)
	}
	if id == 0 {
		t.Fatal("SaveSession with failing ANALYZE step returned session 0")
	}
	var count int
	if err := db.QueryRow(`SELECT count(*) FROM trc_events WHERE session_id = $1`, id).Scan(&count); err != nil || count != 120000 {
		t.Fatalf("события после загрузки с ошибкой ANALYZE: %d (want 120000), err=%v", count, err)
	}

	if _, err := SaveSession(ctx, db, &TRCParseResult{Header: &TraceHeader{}, Events: withEventIndex(makeEventsWithProc(120000))},
		"/t/trace2.trc", "trace2.trc", 10); err != nil {
		t.Fatalf("SaveSession (normal ANALYZE): %v", err)
	}

	// Статистика приходит асинхронно — ждём с ретраями.
	deadline := time.Now().Add(15 * time.Second)
	for {
		var analyzed sql.NullTime
		var reltuples float64
		err := db.QueryRow(`SELECT s.last_analyze, c.reltuples FROM pg_stat_user_tables s JOIN pg_class c ON c.oid = s.relid WHERE s.relname = 'trc_events'`).Scan(&analyzed, &reltuples)
		if err == nil && analyzed.Valid && reltuples >= 240000 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("статистика trc_events не обновлена шагом ANALYZE: last_analyze=%v reltuples=%v err=%v", analyzed.Time, reltuples, err)
		}
		_, _ = db.Exec(`SELECT pg_stat_force_next_flush()`)
		time.Sleep(250 * time.Millisecond)
	}
}

// TestSessionTablesAutovacuumPolicy — задача 2.3: основное доказательство
// политики — catalog (reloptions таблицы-приёмника без переопределения
// порогов по мёртвым строкам); для счётчиков — окно с быстрым лаунчером
// (autovacuum_naptime = 1s, откатывается в cleanup): контрольная таблица без
// reloptions за это окно анализируется автоваакумом (лаунчер активен), а
// trc_events после загрузки 200 тыс. строк — нет; после DeleteSession мёртвые
// строки видны или убираются штатным вакуумом (пороги мёртвых строк не
// переопределены).
//
// ВНИМАНИЕ: счётная часть меняет кластерную настройку (ALTER SYSTEM) на
// время теста — на общем dev-сервере влияет на другие сессии и параллельные
// integration-пакеты; без прав superuser эта часть пропускается.
func TestSessionTablesAutovacuumPolicy(t *testing.T) {
	db := testutil.Open(t)
	ctx := context.Background()

	var opts sql.NullString
	if err := db.QueryRow(`SELECT reloptions FROM pg_class WHERE oid = to_regclass('trc_events')`).Scan(&opts); err != nil {
		t.Fatalf("reloptions trc_events: %v", err)
	}
	for _, want := range []string{
		"autovacuum_vacuum_insert_threshold=10000000", "autovacuum_vacuum_insert_scale_factor=1.0",
		"autovacuum_analyze_threshold=10000000", "autovacuum_analyze_scale_factor=1.0",
	} {
		if !strings.Contains(opts.String, want) {
			t.Fatalf("reloptions trc_events %q не содержат %s", opts.String, want)
		}
	}
	if strings.Contains(opts.String, "autovacuum_vacuum_scale_factor") || strings.Contains(opts.String, "autovacuum_vacuum_threshold=") {
		t.Fatalf("пороги вакуума мёртвых строк переопределены: %q", opts.String)
	}

	// Проверка счётчиков требует ускорить лаунчер (глобальная SIGHUP-настройка,
	// нужны права superuser) — иначе окно наблюдения составляло бы минуты.
	if _, err := db.Exec(`ALTER SYSTEM SET autovacuum_naptime = '1s'`); err != nil {
		t.Skipf("autovacuum_naptime unavailable (%v) — счётчики не проверяются, catalog-пороги подтверждены", err)
	}
	t.Cleanup(func() {
		_, _ = db.Exec(`ALTER SYSTEM RESET autovacuum_naptime`)
		_, _ = db.Exec(`SELECT pg_reload_conf()`)
	})
	if _, err := db.Exec(`SELECT pg_reload_conf()`); err != nil {
		t.Fatalf("pg_reload_conf: %v", err)
	}

	// Контрольная таблица с серверскими порогами: автоваакум должен
	// прореагировать на неё в окне теста.
	if _, err := db.Exec(`CREATE UNLOGGED TABLE trc_policy_control (id BIGSERIAL PRIMARY KEY, v TEXT)`); err != nil {
		t.Fatalf("create control table: %v", err)
	}
	defer func() { _, _ = db.Exec(`DROP TABLE IF EXISTS trc_policy_control`) }()
	if _, err := db.Exec(`INSERT INTO trc_policy_control (v) SELECT md5(g::text) FROM generate_series(1, 200000) g`); err != nil {
		t.Fatalf("fill control table: %v", err)
	}

	var beforeAnalyze, beforeVacuum int64
	if err := db.QueryRow(`SELECT autoanalyze_count::bigint, autovacuum_count::bigint FROM pg_stat_user_tables WHERE relname = 'trc_events'`).Scan(&beforeAnalyze, &beforeVacuum); err != nil {
		t.Fatalf("counters before: %v", err)
	}
	id, err := SaveSession(ctx, db, &TRCParseResult{Header: &TraceHeader{}, Events: withEventIndex(makeEventsWithProc(200000))},
		"/t/policy.trc", "policy.trc", 10)
	if err != nil {
		t.Fatalf("SaveSession 200k: %v", err)
	}

	type counters struct{ analyze, vacuum, dead int64 }
	read := func(table string) counters {
		_, _ = db.Exec(`SELECT pg_stat_force_next_flush()`)
		var c counters
		if err := db.QueryRow(`SELECT autoanalyze_count::bigint, autovacuum_count::bigint, n_dead_tup::bigint FROM pg_stat_user_tables WHERE relname = $1`, table).Scan(&c.analyze, &c.vacuum, &c.dead); err != nil {
			t.Fatalf("counters %s: %v", table, err)
		}
		return c
	}

	// ≥ 3 naptime и до появления анализа контроля (лаунчер активен).
	deadline := time.Now().Add(30 * time.Second)
	for read("trc_policy_control").analyze == 0 {
		if time.Now().After(deadline) {
			t.Skip("автовааккум не прореагировал на контрольную таблицу за 30 с — лаунчер отключён или недоступен; проверка счётчиков неприменима")
		}
		time.Sleep(500 * time.Millisecond)
	}
	time.Sleep(3 * time.Second) // ≥ 3 naptime после появления контроля

	after := read("trc_events")
	if after.analyze != beforeAnalyze || after.vacuum != beforeVacuum {
		t.Fatalf("автовааккум вмешался в загрузку trc_events: autoanalyze %d → %d, autovacuum %d → %d",
			beforeAnalyze, after.analyze, beforeVacuum, after.vacuum)
	}

	// Мёртвые строки после удаления: либо видны, либо уже убраны штатным
	// вакуумом (его пороги не переопределены) — оба исхода подтверждают, что
	// вакуум мёртвых строк остался включён.
	if err := DeleteSession(ctx, db, id); err != nil {
		t.Fatalf("DeleteSession: %v", err)
	}
	deadline = time.Now().Add(10 * time.Second)
	for {
		c := read("trc_events")
		if c.dead > 0 || c.vacuum > beforeVacuum {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("после DeleteSession мёртвые строки не видны и вакуум не запускался: dead=%d autovacuum %d → %d", c.dead, beforeVacuum, c.vacuum)
		}
		time.Sleep(250 * time.Millisecond)
	}
}
