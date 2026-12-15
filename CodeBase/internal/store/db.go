package store

import (
	"context"
	"database/sql"
	"fmt"
	"strings"
	"time"
	"unicode"

	"github.com/codebase/internal/config"
)

// DB обёртка над sql.DB
type DB struct {
	*sql.DB
	// boundTx — если задана, batch-операции (withCopyInTx, exec) выполняются
	// внутри этой транзакции без собственного commit. См. WithBatchTx.
	// Экземпляр с boundTx не является потокобезопасным для конкурентного
	// использования (одна транзакция = один воркер).
	boundTx *sql.Tx
	// prof — аккумулятор замеров файловой транзакции; задаётся только на
	// клоне из WithBatchTxCtxProfiled, nil = замеры выключены. Живёт в одном
	// воркере вместе с транзакцией, горутинобезопасность не требуется.
	prof *TxProfile
	// specConfigLocks — конфигурации, для которых boundTx уже разрешала
	// промахи контейнеров в себе (fallback-путь: advisory-ключи строк
	// `spec-config/<configID>/<capability_name>` держатся до COMMIT). Повторные
	// промахи той же транзакции идут сразу в транзакцию: автономная попытка
	// на другом соединении ждала бы COMMIT самой boundTx — на FK-проверке её
	// незафиксированных строк или на ключе созданной ею строки.
	// Заполняется лениво; живёт в одном воркере вместе с boundTx.
	specConfigLocks map[int64]struct{}
}

// Stats статистика индекса
type Stats struct {
	TotalFiles              int
	SQLFiles                int
	HFiles                  int
	PASFiles                int
	INCFiles                int
	JSFiles                 int
	XMLFiles                int
	SMFFiles                int
	DFMFiles                int
	TPRFiles                int
	RPTFiles                int
	MDFiles                 int
	YAMLFiles               int
	Procedures              int
	Tables                  int
	Columns                 int
	Units                   int
	Classes                 int
	Methods                 int
	Functions               int
	JSFunctions             int
	SMFInstruments          int
	Forms                   int
	DFMQueries              int
	Defines                 int
	Relations               int
	QueryFragments          int
	ReportForms             int
	ReportFields            int
	ReportParams            int
	VBFunctions             int
	APIBusinessObjects      int
	APIContracts            int
	APIContractParams       int
	APIContractTables       int
	APIContractFields       int
	APIBusinessParams       int
	APIBusinessTables       int
	SQLTableIndexes         int
	APITableIndexes         int
	APIMacros               int
	SpecConfigs             int
	SpecCapabilities        int
	SpecRequirements        int
	SpecScenarios           int
	SpecUsecases            int
	SpecChanges             int
	SpecChangeDeltas        int
	SpecCodeMentions        int
	SpecVocabTerms          int
	SpecEmbeddings          int
	SpecLSAGenerations      int
	DescVocabTerms          int
	DescEmbeddings          int
	DescLSAGenerations      int
	Errors                  int
	PASFields               int
	LastScanID              int64
	LastScanStarted         time.Time
	LastScanFinished        time.Time
	LastScanStatus          string
	LastScanEncodingRefined int // метрика последнего прогона (scan_runs.encoding_refined)
	LastScanXMLSkipped      int // метрика последнего прогона (scan_runs.xml_skipped)
	// LSARetrain — статус фонового переобучения LSA-моделей (spec/desc).
	// Заполняется systemsvc напрямую из lsa_retrain_jobs (read-only, не из
	// снапшота); в снапшоте stats не хранится.
	LSARetrain map[string]LSARetrainStatusInfo `json:"lsa_retrain,omitempty"`
}

// dsnValueEscaper экранирует спецсимволы внутри закавыченного DSN-значения.
// Порядок важен: сначала backslash, затем кавычка.
var dsnValueEscaper = strings.NewReplacer(`\`, `\\`, `'`, `\'`)

// quoteDSNValue экранирует значение для libpq keyword/value DSN.
// Значения с пробелами или спецсимволами оборачиваются в одинарные кавычки,
// внутри которых одинарная кавычка и backslash экранируются backslash-ом (\' и \\).
// Удвоение кавычки (как в SQL-литералах) здесь НЕ работает: парсер lib/pq (parseOpts) трактует
// любую неэкранированную ' как конец значения, а одиночный \ съедает как escape.
func quoteDSNValue(s string) string {
	if s == "" {
		return "''"
	}
	needsQuoting := false
	for _, r := range s {
		if unicode.IsSpace(r) || r == '\'' || r == '\\' {
			needsQuoting = true
			break
		}
	}
	if !needsQuoting {
		return s
	}
	return "'" + dsnValueEscaper.Replace(s) + "'"
}

// FormatDSN строит libpq keyword/value DSN из конфигурации с экранированием значений.
func FormatDSN(cfg config.DBConfig) string {
	return fmt.Sprintf(
		"host=%s port=%d user=%s password=%s dbname=%s sslmode=%s connect_timeout=%d",
		quoteDSNValue(cfg.Host), cfg.Port, quoteDSNValue(cfg.User),
		quoteDSNValue(cfg.Password), quoteDSNValue(cfg.Database),
		quoteDSNValue(cfg.SSLMode), cfg.ConnectTimeout,
	)
}

// NewDB создаёт подключение к БД и создаёт её если не существует
func NewDB(cfg config.DBConfig) (*DB, error) {
	// Подключение в два шага нужно потому, что целевая БД может ещё не существовать:
	// сначала идём в postgres/system database, затем в рабочую базу CodeBase.
	// Сначала подключаемся к default database для создания целевой БД
	dsnDefault := fmt.Sprintf(
		"host=%s port=%d user=%s password=%s dbname=postgres sslmode=%s connect_timeout=%d",
		quoteDSNValue(cfg.Host), cfg.Port, quoteDSNValue(cfg.User),
		quoteDSNValue(cfg.Password), quoteDSNValue(cfg.SSLMode), cfg.ConnectTimeout,
	)

	dbDefault, err := sql.Open("postgres", dsnDefault)
	if err != nil {
		return nil, fmt.Errorf("failed to open default database: %w", err)
	}
	defer dbDefault.Close()

	// Проверяем подключение с таймаутом
	pingCtx, pingCancel := context.WithTimeout(context.Background(), time.Duration(cfg.ConnectTimeout)*time.Second)
	defer pingCancel()
	if err := dbDefault.PingContext(pingCtx); err != nil {
		return nil, fmt.Errorf("failed to ping default database: %w", err)
	}

	// Создаём БД если не существует
	if err := createDatabaseIfNotExists(dbDefault, cfg.Database, cfg.ConnectTimeout); err != nil {
		return nil, fmt.Errorf("failed to create database: %w", err)
	}

	// Теперь подключаемся к целевой БД
	dsn := FormatDSN(cfg)

	db, err := sql.Open("postgres", dsn)
	if err != nil {
		return nil, fmt.Errorf("failed to open database: %w", err)
	}

	// Финальный ping подтверждает, что рабочая БД доступна уже после возможного создания.
	pingCtx2, pingCancel2 := context.WithTimeout(context.Background(), time.Duration(cfg.ConnectTimeout)*time.Second)
	defer pingCancel2()
	if err := db.PingContext(pingCtx2); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("failed to ping database: %w", err)
	}

	// Пул соединений: indexer держит parallel воркеров, каждый делает серию
	// батчей подряд. MaxIdleConns = MaxOpenConns, чтобы установленные соединения
	// переиспользовались, а не закрывались/открывались заново между батчами.
	db.SetMaxOpenConns(cfg.MaxOpenConns)
	db.SetMaxIdleConns(cfg.MaxIdleConns)
	lifetime, err := time.ParseDuration(cfg.ConnMaxLifetime)
	if err != nil || lifetime <= 0 {
		lifetime = 5 * time.Minute
	}
	db.SetConnMaxLifetime(lifetime)

	return &DB{DB: db}, nil
}

// createDatabaseIfNotExists создаёт БД если она не существует
func createDatabaseIfNotExists(db *sql.DB, dbName string, timeoutSec int) error {
	ctx, cancel := context.WithTimeout(context.Background(), time.Duration(timeoutSec)*time.Second)
	defer cancel()

	// Проверяем существование БД
	var exists bool
	err := db.QueryRowContext(ctx, `
		SELECT EXISTS(
			SELECT 1 FROM pg_database WHERE datname = $1
		)
	`, dbName).Scan(&exists)
	if err != nil {
		return fmt.Errorf("failed to check database existence: %w", err)
	}

	if !exists {
		// Создаём БД (имя экранируется двойными кавычками для защиты от спецсимволов)
		_, err = db.ExecContext(ctx, fmt.Sprintf("CREATE DATABASE \"%s\"", dbName))
		if err != nil {
			return fmt.Errorf("failed to create database: %w", err)
		}
	}

	return nil
}
