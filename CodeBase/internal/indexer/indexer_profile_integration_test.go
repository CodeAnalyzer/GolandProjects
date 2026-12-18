//go:build integration

package indexer

import (
	"context"
	"encoding/json"
	"io"
	"log"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/codebase/internal/config"
	"github.com/codebase/internal/fswalk"
	"github.com/codebase/internal/model"
	"github.com/codebase/internal/store/testutil"
)

func newProfileTestIndexer(t *testing.T, outPath string) (*Indexer, string) {
	t.Helper()
	db := testutil.Open(t)
	root := t.TempDir()
	if err := copyTree(filepath.Join("testdata", "mini"), root); err != nil {
		t.Fatalf("copy testdata: %v", err)
	}
	// XML вне /DSArchitectData/ — проходит файловую транзакцию (graceful
	// skip в processFileInTx), запись профиля существует.
	if err := os.WriteFile(filepath.Join(root, "plain.xml"), []byte("<root><item/></root>"), 0o644); err != nil {
		t.Fatalf("write plain.xml: %v", err)
	}
	idx := &Indexer{
		db: db,
		config: &config.Config{Indexer: config.IndexerConfig{
			Parallel:        1,
			BatchSize:       100,
			IncludePatterns: []string{"*.sql", "*.js", "*.xml", "*.h", "*.smf"},
		}},
		errorLogger: log.New(io.Discard, "", 0),
		shared:      newIndexerSharedState(),
		profile:     newFileProfileCollector(outPath),
	}
	return idx, root
}

// TestProfile_InitRun: записи покрывают все файлы, прошедшие транзакцию
// (включая XML вне /DSArchitectData/); для файла с сущностями Σ бакетов ≤
// parse_ms и cpu_ms ≥ 0; дамп валиден.
func TestProfile_InitRun(t *testing.T) {
	dumpPath := filepath.Join(t.TempDir(), "profile.ndjson")
	idx, root := newProfileTestIndexer(t, dumpPath)

	stats, err := idx.Init(root, 1)
	if err != nil {
		t.Fatalf("Init: %v", err)
	}
	if stats.Errors != 0 {
		t.Fatalf("Init errors = %d", stats.Errors)
	}

	s := idx.ProfileSummary()
	if s == nil {
		t.Fatal("ProfileSummary = nil, want non-nil")
	}
	// 8 файлов мини-дерева + plain.xml (не индексируется, но проходит tx)
	if s.Count != stats.FilesIndexed+1 {
		t.Fatalf("Count = %d, want FilesIndexed+1 = %d", s.Count, stats.FilesIndexed+1)
	}
	if s.Failed != 0 {
		t.Fatalf("Failed = %d, want 0", s.Failed)
	}

	// По всем записям: Σ ≤ parse, cpu ≥ 0, failed только у ошибок.
	// Допуск 1 нс: части и итог конвертируются в мс раздельно (nsToMs), сумма
	// четырёх float64 может превысить float64 итога на ulp при cpu = 0
	// (быстрые файлы) — это ошибка округления, а не профиля.
	dump := readProfileDump(t, dumpPath)
	if len(dump) != s.Count {
		t.Fatalf("dump lines = %d, want %d", len(dump), s.Count)
	}
	sawPlainXML, sawSQLWithEntities := false, false
	for _, rec := range dump {
		if got := rec.CopyMs + rec.QueryMs + rec.ExecMs + rec.CommitMs; got > rec.ParseMs+1e-6 {
			t.Errorf("%s: Σ buckets = %f > parse = %f", rec.Path, got, rec.ParseMs)
		}
		if rec.CPUMs < 0 {
			t.Errorf("%s: cpu = %f < 0", rec.Path, rec.CPUMs)
		}
		if rec.Language == "XML" && strings.HasSuffix(rec.Path, "plain.xml") {
			sawPlainXML = true
			if rec.Failed || rec.Entities != 0 {
				t.Errorf("plain.xml: failed=%v entities=%d, want false/0", rec.Failed, rec.Entities)
			}
		}
		if rec.Language == "SQL" && rec.Entities > 0 {
			sawSQLWithEntities = true
			if rec.ParseMs <= 0 {
				t.Errorf("%s: parse_ms = %f, want > 0", rec.Path, rec.ParseMs)
			}
		}
	}
	if !sawPlainXML {
		t.Error("запись для XML вне DSArchitectData отсутствует")
	}
	if !sawSQLWithEntities {
		t.Error("нет SQL-записи с сущностями")
	}
	if err := idx.ProfileWriteErr(); err != nil {
		t.Fatalf("ProfileWriteErr = %v, want nil", err)
	}
}

func readProfileDump(t *testing.T, path string) []ProfileRecord {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read dump: %v", err)
	}
	var records []ProfileRecord
	for i, line := range strings.Split(strings.TrimSpace(string(data)), "\n") {
		if line == "" {
			continue
		}
		var rec ProfileRecord
		if err := json.Unmarshal([]byte(line), &rec); err != nil {
			t.Fatalf("dump line %d is not valid JSON: %v", i+1, err)
		}
		records = append(records, rec)
	}
	return records
}

// TestProfile_FailedFile: ошибка файловой транзакции (отмена контекста до
// BeginTx) — запись с failed=true, прогон её не теряет.
func TestProfile_FailedFile(t *testing.T) {
	idx, _ := newProfileTestIndexer(t, "")

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	stats := &model.ScanStats{}
	err := idx.processFileCtx(ctx, fswalk.FileInfo{Path: `C:\repo\broken.sql`, Language: "SQL", Size: 42}, 1, stats)
	if err == nil {
		t.Fatal("processFileCtx with canceled ctx: err = nil, want error")
	}

	s := idx.ProfileSummary()
	if s == nil || s.Count != 1 {
		t.Fatalf("summary = %#v, want 1 record", s)
	}
	if s.Failed != 1 {
		t.Fatalf("Failed = %d, want 1", s.Failed)
	}
	if s.Top[0].Path != `C:\repo\broken.sql` {
		t.Errorf("record path = %q", s.Top[0].Path)
	}
	if s.Top[0].CommitMs != 0 {
		t.Errorf("commit_ms = %f, want 0 при rollback", s.Top[0].CommitMs)
	}
}

// TestProfile_Disabled: без коллектора (indexer без profile) сводки нет,
// прогон работает (профилирование выключено — замеров нет).
func TestProfile_Disabled(t *testing.T) {
	idx, root := newTestIndexer(t)
	stats, err := idx.Init(root, 1)
	if err != nil {
		t.Fatalf("Init: %v", err)
	}
	if stats.Errors != 0 {
		t.Fatalf("Init errors = %d", stats.Errors)
	}
	if s := idx.ProfileSummary(); s != nil {
		t.Fatalf("ProfileSummary = %#v, want nil", s)
	}
	if err := idx.ProfileWriteErr(); err != nil {
		t.Fatalf("ProfileWriteErr = %v, want nil", err)
	}
}

// TestProfile_PreFilteredUpdate: повторный update без изменений — записей
// нет, сводка не выводится (все файлы pre-filtered). Update идёт отдельным
// прогоном: свежий Indexer со своим коллектором на той же БД (как отдельный
// запуск команды).
func TestProfile_PreFilteredUpdate(t *testing.T) {
	idx, root := newProfileTestIndexer(t, "")
	if _, err := idx.Init(root, 1); err != nil {
		t.Fatalf("Init: %v", err)
	}

	updateIdx := &Indexer{
		db:          idx.db,
		config:      idx.config,
		errorLogger: idx.errorLogger,
		shared:      newIndexerSharedState(),
		profile:     newFileProfileCollector(""),
	}
	stats, err := updateIdx.UpdateCtx(context.Background(), root, true, 1)
	if err != nil {
		t.Fatalf("UpdateCtx: %v", err)
	}
	if stats.PreFilteredFiles == 0 {
		t.Fatalf("PreFilteredFiles = 0, want all files pre-filtered")
	}
	if s := updateIdx.ProfileSummary(); s != nil {
		t.Fatalf("ProfileSummary = %#v, want nil на pre-filtered прогоне", s)
	}
}

// TestProfile_InvalidDumpPath: недоступный путь дампа — прогон успешен,
// ошибка доступна для предупреждения в cmd.
func TestProfile_InvalidDumpPath(t *testing.T) {
	out := filepath.Join(t.TempDir(), "no-such-dir", "dump.ndjson")
	idx, root := newProfileTestIndexer(t, out)

	stats, err := idx.Init(root, 1)
	if err != nil {
		t.Fatalf("Init: %v", err)
	}
	if stats.Errors != 0 {
		t.Fatalf("Init errors = %d, want 0 (ошибка дампа — предупреждение)", stats.Errors)
	}
	if err := idx.ProfileWriteErr(); err == nil {
		t.Fatal("ProfileWriteErr = nil, want dump-open error")
	}
	if _, err := os.Stat(out); !os.IsNotExist(err) {
		t.Fatalf("файл дампа не должен существовать: %v", err)
	}
}

// TestProfile_CanceledRunKeepsDump: отменённый прогон — файл дампа
// существует (создаётся при старте коллектора), записи обработанных до
// отмены файлов сохранены.
func TestProfile_CanceledRunKeepsDump(t *testing.T) {
	dumpPath := filepath.Join(t.TempDir(), "profile.ndjson")
	idx, root := newProfileTestIndexer(t, dumpPath)

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, err := idx.InitCtx(ctx, root, 1)
	if err == nil {
		t.Fatal("InitCtx with canceled ctx: err = nil, want error")
	}

	if _, serr := os.Stat(dumpPath); serr != nil {
		t.Fatalf("dump file after cancel: %v", serr)
	}
	if s := idx.ProfileSummary(); s != nil {
		t.Fatalf("ProfileSummary = %#v, want nil (файлы не обработаны)", s)
	}
}
