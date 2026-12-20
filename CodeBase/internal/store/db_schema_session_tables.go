package store

import (
	"context"
	"database/sql"
	"fmt"
	"path/filepath"
	"strings"
	"time"

	"github.com/lib/pq"

	"github.com/codebase/internal/util"
)

// sessionTableV15 — таблица сессии RTI/TRC в поблочной миграции схемы v15
// (change speedup-session-load).
type sessionTableV15 struct {
	name       string
	reloptions bool // таблица-приёмник: установить пороги автовааккума
}

// sessionTablesV15 — таблицы сессий в порядке «дочерние → родительские».
// FK с UNLOGGED-таблицы на logged допустим, с logged на UNLOGGED — нет,
// поэтому после commit каждой таблицы схема остаётся согласованной:
// дочерние переведены раньше, чем на них начинает ссылаться переводимый
// родитель. trc_events идёт до trc_sessions: FK на родителя снимается в
// его же ALTER. Отсутствующие в БД таблицы (свежая база, заготовки)
// пропускаются — их создаёт основной DDL-список.
var sessionTablesV15 = []sessionTableV15{
	{name: "rti_params", reloptions: true},
	{name: "rti_checkpoints", reloptions: true},
	{name: "rti_client_events", reloptions: true},
	{name: "rti_blog_tables", reloptions: true},
	{name: "rti_blog_blocks", reloptions: true},
	{name: "rti_calls", reloptions: true},
	{name: "rti_sessions"},
	{name: "trc_events", reloptions: true},
	{name: "trc_sessions"},
}

// sessionTablesMigrationPrefix — префикс маркеров поблочной миграции в
// schema_migrations (один маркер на таблицу).
const sessionTablesMigrationPrefix = "session_tables_v15_"

// SessionTablesMigrationHook — seam для integration-тестов поблочной
// миграции: вызывается перед ALTER очередной таблицы (nil в production).
// Тесты используют его для детерминированной отмены контекста на заданной
// таблице (сценарий «Отмена миграции на границе таблицы»). Только для тестов:
// мутабельный глобал без синхронизации — тесты с ним не параллелить.
var SessionTablesMigrationHook func(table string)

// DiskFreeBytes — поставщик свободного места для проверки перед
// переписыванием таблиц (nil-безопасная обёртка над diskFreeBytes);
// переопределяется тестами для имитации нехватки места. Только для тестов:
// мутабельный глобал без синхронизации — тесты с ним не параллелить.
var DiskFreeBytes = diskFreeBytes

// migrateSessionTables приводит существующие таблицы сессий к состоянию
// схемы v15: UNLOGGED, TEXT-снимки trc_events, снятие FK trc_events →
// trc_sessions, пороги автовааккума таблиц-приёмников.
//
// Вызывается из InitSchemaCtx после double-check и до основной
// DDL-транзакции: на выделенном соединении уже удерживается session-level
// advisory-lock (параллельные инициализации ждут его), а каждая таблица
// обрабатывается собственной транзакцией на том же соединении со своим
// маркером. Отмена контекста на границе таблиц сохраняет переведённые
// таблицы с маркерами; общий маркер записывается основным проходом только
// после завершения всех таблиц, поэтому crash между таблицами не даёт
// ложного fast-path, а повторный запуск продолжает с первой непереведённой.
//
// Один ALTER TABLE на таблицу объединяет все изменения, требующие
// переписывания (UNLOGGED, смена типов): PostgreSQL выполняет единый
// проход rewrite по накопленному списку подкоманд. Проверено зондом
// Tests/Temp/single-rewrite-probe на PG 18.1 (2026-12-20): три раздельных
// ALTER — три записи «rewriting table» в DEBUG-журнале, 6.9 с; тот же
// набор подкоманд одним ALTER — одна запись, 0.6 с (200 тыс. строк).
// schemaConn — минимальный интерфейс поблочной миграции: ему удовлетворяют
// и *sql.Conn (выделенное соединение InitSchemaCtx), и *DB. Миграция
// выполняется на том же соединении, что и advisory lock, и не требует
// второго соединения из пула.
type schemaConn interface {
	ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error)
	QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error)
	QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row
	BeginTx(ctx context.Context, opts *sql.TxOptions) (*sql.Tx, error)
}

func migrateSessionTables(ctx context.Context, db schemaConn) error {
	// Учётная таблица миграций: на свежей БД её создаёт основной DDL-список,
	// но поблочная миграция пишет свои маркеры раньше него — поэтому при
	// отсутствии таблица создаётся здесь же (идемпотентный DDL). Проверка
	// через to_regclass: прямой SELECT по отсутствующей таблице прервал бы
	// соединение (42P01). Сама миграция при отсутствии таблиц сессий
	// (свежая БД) — no-op: их создаст основной DDL-список.
	var migTable *string
	if err := db.QueryRowContext(ctx, `SELECT to_regclass('schema_migrations')::text`).Scan(&migTable); err != nil {
		return fmt.Errorf("schema_migrations check: %w", err)
	}
	if migTable == nil {
		if _, err := db.ExecContext(ctx, schemaMigrationsDDL); err != nil {
			return fmt.Errorf("create schema_migrations: %w", err)
		}
	}
	if err := checkSessionTablesDiskSpace(ctx, db); err != nil {
		return err
	}
	for _, t := range sessionTablesV15 {
		if err := migrateSessionTable(ctx, db, t); err != nil {
			return fmt.Errorf("migrate session table %s: %w", t.name, err)
		}
	}
	return nil
}

// migrateSessionTable обрабатывает одну таблицу: catalog-guard по факту,
// один ALTER с объединёнными подкомандами (если есть что менять), маркер —
// в той же транзакции. Уже помеченная или отсутствующая таблица — no-op.
func migrateSessionTable(ctx context.Context, db schemaConn, t sessionTableV15) error {
	marker := sessionTablesMigrationPrefix + t.name
	var persistence string
	err := db.QueryRowContext(ctx,
		`SELECT c.relpersistence FROM pg_class c WHERE c.oid = to_regclass($1) AND c.relkind = 'r'`,
		t.name,
	).Scan(&persistence)
	if err == sql.ErrNoRows {
		return nil // таблицы нет — создаст основной DDL-список
	}
	if err != nil {
		return fmt.Errorf("read relpersistence: %w", err)
	}
	var done bool
	if err := db.QueryRowContext(ctx,
		`SELECT EXISTS(SELECT 1 FROM schema_migrations WHERE version = $1)`, marker,
	).Scan(&done); err != nil {
		return fmt.Errorf("check marker %s: %w", marker, err)
	}
	if done {
		return nil
	}
	if SessionTablesMigrationHook != nil {
		SessionTablesMigrationHook(t.name)
	}

	var subcmds, notes []string
	if persistence == "p" {
		subcmds = append(subcmds, "SET UNLOGGED")
		notes = append(notes, "UNLOGGED")
	}
	if t.name == "trc_events" {
		// Снимки колонок: jsonb → text. Guard — по факту существования колонки
		// и её типа (заготовки без columns/params пропускаются; недостающие
		// колонки добавит основной DDL уже с типом text).
		for _, col := range []string{"columns", "params"} {
			var isJSONB bool
			if err := db.QueryRowContext(ctx, `
				SELECT EXISTS (
					SELECT 1 FROM pg_attribute a
					WHERE a.attrelid = to_regclass($1) AND a.attname = $2
					  AND NOT a.attisdropped
					  AND format_type(a.atttypid, a.atttypmod) = 'jsonb'
				)`, t.name, col).Scan(&isJSONB); err != nil {
				return fmt.Errorf("check column %s type: %w", col, err)
			}
			if isJSONB {
				subcmds = append(subcmds, fmt.Sprintf("ALTER COLUMN %s SET DATA TYPE text USING %s::text", col, col))
				notes = append(notes, col+"->text")
			}
		}
		// FK trc_events → trc_sessions снимается по каталогу (conrelid/
		// confrelid), независимо от имени ограничения: построчная SPI-проверка
		// на >1 млн строк за загрузку, а CASCADE приложением не используется.
		rows, err := db.QueryContext(ctx, `
			SELECT c.conname
			FROM pg_constraint c
			WHERE c.contype = 'f'
			  AND c.conrelid = to_regclass($1)
			  AND c.confrelid = to_regclass($2)`, "trc_events", "trc_sessions")
		if err != nil {
			return fmt.Errorf("list trc_events foreign keys: %w", err)
		}
		var fkNames []string
		for rows.Next() {
			var name string
			if err := rows.Scan(&name); err != nil {
				rows.Close()
				return fmt.Errorf("scan foreign key name: %w", err)
			}
			fkNames = append(fkNames, name)
		}
		rows.Close()
		if err := rows.Err(); err != nil {
			return fmt.Errorf("list trc_events foreign keys: %w", err)
		}
		for _, name := range fkNames {
			subcmds = append(subcmds, "DROP CONSTRAINT "+pq.QuoteIdentifier(name))
		}
		if len(fkNames) > 0 {
			notes = append(notes, fmt.Sprintf("FK dropped x%d", len(fkNames)))
		}
	}
	if t.reloptions {
		subcmds = append(subcmds, "SET ("+sessionLoadReloptions+")")
		notes = append(notes, "reloptions")
	}

	started := time.Now()
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("begin: %w", err)
	}
	defer func() { _ = tx.Rollback() }()
	if len(subcmds) > 0 {
		stmt := "ALTER TABLE " + pq.QuoteIdentifier(t.name) + " " + strings.Join(subcmds, ", ")
		if _, err := tx.ExecContext(ctx, stmt); err != nil {
			return fmt.Errorf("%s: %w", stmt, err)
		}
	}
	if _, err := tx.ExecContext(ctx, `INSERT INTO schema_migrations (version) VALUES ($1)`, marker); err != nil {
		return fmt.Errorf("record marker %s: %w", marker, err)
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("commit: %w", err)
	}
	if len(subcmds) > 0 {
		// Короткая сводка изменений: полный текст подкоманд нужен только в
		// ошибке ALTER, журнал читается по имени таблицы и виду работ.
		util.Diag.Printf("schema: session table %s migrated in %s (%s)", t.name, time.Since(started).Round(time.Millisecond), strings.Join(notes, ", "))
	}
	return nil
}

// checkSessionTablesDiskSpace проверяет запас свободного места в каталоге
// данных до переписывания таблиц: при единовременном rewrite старый
// relfilenode освобождается только после commit таблицы, поэтому нужен
// запас не меньше объёма крупнейшей таблицы, требующей переписывания
// (плюс 25 % на индексы/TOAST/WAL). При нехватке — ошибка до начала
// изменений. Если каталог данных недоступен для локальной проверки
// (нет прав на data_directory), объём измеряется на ближайшем доступном
// каталоге-предке; недоступен и корень (удалённый сервер) — проверка
// пропускается с записью в лог: это best-effort, а не условие корректности.
func checkSessionTablesDiskSpace(ctx context.Context, db schemaConn) error {
	var largest int64
	if err := db.QueryRowContext(ctx, `
		SELECT COALESCE(MAX(pg_total_relation_size(c.oid)), 0)
		FROM pg_class c
		JOIN pg_namespace n ON n.oid = c.relnamespace
		WHERE c.relkind = 'r' AND n.nspname = current_schema()
		  AND c.relname::text = ANY($1::text[])
		  AND NOT EXISTS (SELECT 1 FROM schema_migrations m WHERE m.version = $2 || c.relname)
		  AND (c.relpersistence = 'p' OR (
		        c.relname = 'trc_events' AND EXISTS (
		          SELECT 1 FROM pg_attribute a
		          WHERE a.attrelid = c.oid AND a.attname IN ('columns', 'params')
		            AND NOT a.attisdropped
		            AND format_type(a.atttypid, a.atttypmod) = 'jsonb')))
	`, pq.Array(sessionTableNames()), sessionTablesMigrationPrefix).Scan(&largest); err != nil {
		return fmt.Errorf("estimate session tables size: %w", err)
	}
	if largest == 0 {
		return nil // переписывать нечего
	}
	required := uint64(largest)
	required += required / 4

	var dataDir string
	if err := db.QueryRowContext(ctx, `SHOW data_directory`).Scan(&dataDir); err != nil {
		util.Diag.Printf("schema: data directory unknown (%v) — disk space check for session tables migration skipped", err)
		return nil
	}
	free, probePath, err := diskFreeBytesNearestAccessible(dataDir)
	if err != nil {
		util.Diag.Printf("schema: disk free space unavailable for %s (%v) — session tables migration check skipped", dataDir, err)
		return nil
	}
	if probePath != dataDir {
		util.Diag.Printf("schema: data directory %s is not accessible for a local check, free space measured on %s", dataDir, probePath)
	}
	if free < required {
		return fmt.Errorf("недостаточно свободного места для миграции таблиц сессий: требуется не меньше %s (объём крупнейшей таблицы с запасом), свободно %s в каталоге %s",
			humanBytes(required), humanBytes(free), dataDir)
	}
	return nil
}

// diskFreeBytesNearestAccessible возвращает свободное место на томе, где
// лежит path. Если сам path недоступен процессу (data_directory PostgreSQL
// закрыт для посторонних пользователей — на Windows проверка завершается
// «Access is denied»), измерение выполняется на ближайшем доступном
// каталоге-предке: тот же том, пока path не является точкой монтирования.
// Ошибка — только если недоступен и корень; возвращается ошибка исходного
// пути как более информативная.
func diskFreeBytesNearestAccessible(path string) (free uint64, probed string, err error) {
	firstErr := error(nil)
	probed = path
	for {
		free, err = DiskFreeBytes(probed)
		if err == nil {
			return free, probed, nil
		}
		if firstErr == nil {
			firstErr = err
		}
		parent := filepath.Dir(probed)
		if parent == probed {
			return 0, probed, firstErr
		}
		probed = parent
	}
}

func sessionTableNames() []string {
	names := make([]string, 0, len(sessionTablesV15))
	for _, t := range sessionTablesV15 {
		names = append(names, t.name)
	}
	return names
}

// humanBytes — размер в читаемом виде (двоичные единицы).
func humanBytes(n uint64) string {
	const unit = 1024
	if n < unit {
		return fmt.Sprintf("%d Б", n)
	}
	div, exp := uint64(unit), 0
	for m := n / unit; m >= unit; m /= unit {
		div *= unit
		exp++
	}
	return fmt.Sprintf("%.1f %cБ", float64(n)/float64(div), "КМГТП"[exp])
}
