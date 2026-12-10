//go:build integration

package indexer

import (
	"context"
	"io"
	"log"
	"testing"

	"github.com/codebase/internal/config"
	"github.com/codebase/internal/store/testutil"
)

func newPasFieldsTestIndexer(t *testing.T) (*Indexer, string) {
	t.Helper()
	db := testutil.Open(t)
	root := t.TempDir()
	idx := &Indexer{
		db:          db,
		config:      &config.Config{Indexer: config.IndexerConfig{Parallel: 1, BatchSize: 100, IncludePatterns: []string{"*.pas"}}},
		errorLogger: log.New(io.Discard, "", 0),
		shared:      newIndexerSharedState(),
	}
	return idx, root
}

// latestFieldOwnerFileID возвращает id актуального поколения FieldOwner.pas
// (после Update в files может быть более одной строки — берём последнюю).
func latestFieldOwnerFileID(t *testing.T, idx *Indexer) int64 {
	t.Helper()
	var fileID int64
	if err := idx.db.QueryRow(`SELECT id FROM files WHERE path LIKE '%FieldOwner.pas' ORDER BY id DESC LIMIT 1`).Scan(&fileID); err != nil {
		t.Fatalf("resolve file id: %v", err)
	}
	return fileID
}

// TestInitIndexesPASFieldsWithoutSelectBack (change pas-select-back-cleanup,
// задача 3.1): поля сохраняются с class_id класса того же файла (без обратной
// выборки id по юниту), символы класса/методов созданы; повторная индексация
// изменённого файла пересоздаёт поля каскадом.
func TestInitIndexesPASFieldsWithoutSelectBack(t *testing.T) {
	idx, root := newPasFieldsTestIndexer(t)
	if err := osWriteFile(root+"/FieldOwner.pas", pasFieldsContent); err != nil {
		t.Fatalf("write .pas: %v", err)
	}
	if _, err := idx.Init(root, 1); err != nil {
		t.Fatalf("Init: %v", err)
	}

	fileID := latestFieldOwnerFileID(t, idx)
	var classID int64
	if err := idx.db.QueryRow(`SELECT id FROM pas_classes WHERE class_name = 'TFieldOwner' AND file_id = $1`, fileID).Scan(&classID); err != nil {
		t.Fatalf("resolve class id: %v", err)
	}

	var total, linked int
	if err := idx.db.QueryRow(`
		SELECT count(*), count(*) FILTER (WHERE class_id = $1)
		FROM pas_fields WHERE file_id = $2
	`, classID, fileID).Scan(&total, &linked); err != nil {
		t.Fatalf("count fields: %v", err)
	}
	if total != 2 || linked != 2 {
		t.Fatalf("pas_fields: total = %d, linked to class = %d, want 2/2", total, linked)
	}

	// Символы класса и методов файла созданы (методы дают символы на
	// декларацию и на реализацию — как в остальном PAS-пайплайне).
	var classSymbols, methodSymbols int
	if err := idx.db.QueryRow(`
		SELECT count(*) FILTER (WHERE symbol_type = 'class'),
		       count(*) FILTER (WHERE symbol_type = 'method' AND symbol_name IN ('Run', 'GetName'))
		FROM symbols
		WHERE file_id = $1 AND entity_type = 'pas'
	`, fileID).Scan(&classSymbols, &methodSymbols); err != nil {
		t.Fatalf("count symbols: %v", err)
	}
	if classSymbols != 1 {
		t.Fatalf("class symbols = %d, want 1", classSymbols)
	}
	if methodSymbols < 2 {
		t.Fatalf("method symbols (Run, GetName) = %d, want >= 2", methodSymbols)
	}

	// Повторная индексация изменённого файла: поля пересозданы каскадом
	// (строгое множество полей нового поколения, старые строки отсутствуют).
	if err := osWriteFile(root+"/FieldOwner.pas", pasFieldsContentV2); err != nil {
		t.Fatalf("rewrite .pas: %v", err)
	}
	if _, err := idx.Update(root, true, 1); err != nil {
		t.Fatalf("Update: %v", err)
	}
	fileID = latestFieldOwnerFileID(t, idx)
	if err := idx.db.QueryRow(`SELECT id FROM pas_classes WHERE class_name = 'TFieldOwner' AND file_id = $1`, fileID).Scan(&classID); err != nil {
		t.Fatalf("re-resolve class id: %v", err)
	}
	// Поля нового поколения — строго с привязкой к классу того же файла;
	// строки прошлых поколений удалены каскадом (проверка отдельно от
	// счётчика нового поколения, чтобы не опираться на состав временной БД).
	if err := idx.db.QueryRow(`
		SELECT count(*), count(*) FILTER (WHERE class_id = $1)
		FROM pas_fields WHERE file_id = $2
	`, classID, fileID).Scan(&total, &linked); err != nil {
		t.Fatalf("re-count fields: %v", err)
	}
	if total != 3 || linked != 3 {
		t.Fatalf("после update: pas_fields нового поколения total = %d, linked = %d, want 3/3", total, linked)
	}
	var stale int
	if err := idx.db.QueryRow(`SELECT count(*) FROM pas_fields WHERE file_id <> $1`, fileID).Scan(&stale); err != nil {
		t.Fatalf("count stale fields: %v", err)
	}
	if stale != 0 {
		t.Fatalf("pas_fields прошлых поколений = %d, want 0 (каскадное удаление)", stale)
	}
}

// TestPostProcessPASPending_UnresolvedFieldUntouched (задача 3.2): поле с
// нерезолвнутым классом (class_id = NULL — симуляция состояния) остаётся
// нетронутым пост-обработкой PAS; ошибок нет, состав прочих сущностей не
// меняется. Страховка главного инварианта удаления pending-field ветки.
func TestPostProcessPASPending_UnresolvedFieldUntouched(t *testing.T) {
	idx, root := newPasFieldsTestIndexer(t)
	if err := osWriteFile(root+"/FieldOwner.pas", pasFieldsContent); err != nil {
		t.Fatalf("write .pas: %v", err)
	}
	if _, err := idx.Init(root, 1); err != nil {
		t.Fatalf("Init: %v", err)
	}

	var fieldID int64
	if err := idx.db.QueryRow(`SELECT id FROM pas_fields WHERE field_name = 'FAge' LIMIT 1`).Scan(&fieldID); err != nil {
		t.Fatalf("resolve field id: %v", err)
	}
	if _, err := idx.db.Exec(`UPDATE pas_fields SET class_id = NULL WHERE id = $1`, fieldID); err != nil {
		t.Fatalf("simulate unresolved class: %v", err)
	}

	counts := func() (pasClasses, pasMethods, symbols, pasFields int) {
		count := func(query string) int {
			var n int
			if err := idx.db.QueryRow(query).Scan(&n); err != nil {
				t.Fatalf("count %q: %v", query, err)
			}
			return n
		}
		return count(`SELECT count(*) FROM pas_classes`),
			count(`SELECT count(*) FROM pas_methods`),
			count(`SELECT count(*) FROM symbols`),
			count(`SELECT count(*) FROM pas_fields`)
	}
	classesBefore, methodsBefore, symbolsBefore, fieldsBefore := counts()

	collector := &statsCollector{}
	idx.postProcessPASPending(context.Background(), collector)
	if errs := collector.Snapshot().Errors; errs != 0 {
		t.Fatalf("post-processing errors = %d, want 0", errs)
	}

	var isNull bool
	if err := idx.db.QueryRow(`SELECT class_id IS NULL FROM pas_fields WHERE id = $1`, fieldID).Scan(&isNull); err != nil {
		t.Fatalf("re-read field: %v", err)
	}
	if !isNull {
		t.Fatal("поле с нерезолвнутым классом изменено пост-обработкой: class_id больше не NULL")
	}

	classesAfter, methodsAfter, symbolsAfter, fieldsAfter := counts()
	if classesAfter != classesBefore || methodsAfter != methodsBefore ||
		symbolsAfter != symbolsBefore || fieldsAfter != fieldsBefore {
		t.Fatalf("состав сущностей изменился: before=(classes %d, methods %d, symbols %d, fields %d), after=(%d, %d, %d, %d)",
			classesBefore, methodsBefore, symbolsBefore, fieldsBefore,
			classesAfter, methodsAfter, symbolsAfter, fieldsAfter)
	}
}

const pasFieldsContent = `unit FieldOwner;

interface

type
  TFieldOwner = class(TObject)
  private
    FName: string;
    FAge: Integer;
  public
    procedure Run;
    function GetName: string;
  end;

implementation

procedure TFieldOwner.Run;
begin
end;

function TFieldOwner.GetName: string;
begin
  Result := FName;
end;

end.`

const pasFieldsContentV2 = `unit FieldOwner;

interface

type
  TFieldOwner = class(TObject)
  private
    FName: string;
    FAge: Integer;
    FExtra: Boolean;
  public
    procedure Run;
    function GetName: string;
  end;

implementation

procedure TFieldOwner.Run;
begin
end;

function TFieldOwner.GetName: string;
begin
  Result := FName;
end;

end.`
