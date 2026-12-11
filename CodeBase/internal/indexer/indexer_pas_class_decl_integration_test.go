//go:build integration

package indexer

import (
	"testing"
)

// pasClassDeclContent — фикстура с многострочным {комментарием} внутри uses:
// строки открытия и закрытия содержат код (DealExt{, ... FactoringSqlLib};),
// далее класс с полем и методом с реализацией.
const pasClassDeclContent = `unit UsesCommentFixture;

interface

uses
  SysUtils,
{  Mask,
  Dialogs,}
  DealExt{,
  Db,
  FactoringSqlLib};

type
  TFoo = class(TObject)
  private
    FX: Integer;
  public
    procedure Bar;
  end;

implementation

procedure TFoo.Bar;
begin
  //
end;

end.`

// TestInitIndexesPASClassAfterUsesComment (change pas-class-decl-extraction-fix,
// задача 3.2): многострочный комментарий внутри uses не должен терять класс —
// после индексации класс, поле, привязка метода и символ метода на месте.
func TestInitIndexesPASClassAfterUsesComment(t *testing.T) {
	idx, root := newPasFieldsTestIndexer(t)
	if err := osWriteFile(root+"/UsesCommentFixture.pas", pasClassDeclContent); err != nil {
		t.Fatalf("write .pas: %v", err)
	}
	if _, err := idx.Init(root, 1); err != nil {
		t.Fatalf("Init: %v", err)
	}

	var fileID int64
	if err := idx.db.QueryRow(`SELECT id FROM files WHERE path LIKE '%UsesCommentFixture.pas' ORDER BY id DESC LIMIT 1`).Scan(&fileID); err != nil {
		t.Fatalf("resolve file id: %v", err)
	}

	var classID int64
	if err := idx.db.QueryRow(`SELECT id FROM pas_classes WHERE class_name = 'TFoo' AND file_id = $1`, fileID).Scan(&classID); err != nil {
		t.Fatalf("resolve class id: %v", err)
	}

	var fields, linkedFields int
	if err := idx.db.QueryRow(`
		SELECT count(*), count(*) FILTER (WHERE class_id = $1)
		FROM pas_fields WHERE file_id = $2
	`, classID, fileID).Scan(&fields, &linkedFields); err != nil {
		t.Fatalf("count fields: %v", err)
	}
	if fields != 1 || linkedFields != 1 {
		t.Fatalf("pas_fields: total = %d, linked = %d, want 1/1", fields, linkedFields)
	}

	var methods, linkedMethods int
	if err := idx.db.QueryRow(`
		SELECT count(*), count(*) FILTER (WHERE class_id = $1)
		FROM pas_methods WHERE file_id = $2
	`, classID, fileID).Scan(&methods, &linkedMethods); err != nil {
		t.Fatalf("count methods: %v", err)
	}
	if methods == 0 || linkedMethods != methods {
		t.Fatalf("pas_methods: total = %d, linked = %d, want all linked", methods, linkedMethods)
	}

	var methodSymbols int
	if err := idx.db.QueryRow(`
		SELECT count(*) FROM symbols
		WHERE file_id = $1 AND entity_type = 'pas' AND symbol_type = 'method' AND symbol_name = 'Bar'
	`, fileID).Scan(&methodSymbols); err != nil {
		t.Fatalf("count method symbols: %v", err)
	}
	if methodSymbols == 0 {
		t.Fatalf("method symbols for Bar = 0, want >= 1")
	}
}
