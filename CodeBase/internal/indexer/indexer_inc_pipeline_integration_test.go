//go:build integration

package indexer

import (
	"context"
	"log"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/codebase/internal/config"
	"github.com/codebase/internal/store/testutil"
)

// Корпус INC-пайплайна (change pas-inc-include-graph):
//
//	Client/Accrual/x.pas            — PAS-хост с unit, {$I IREM.inc} и {$I util.inc}
//	Client/Accrual/CLS_TDemo.inc    — unit-less INC: класс+метод+поле → псевдо-юнит
//	Client/Accrual/intf_fragment.inc — interface/uses-фрагмент с классом → псевдо-юнит
//	Client/Accrual/consts.inc       — только const + вложенная {$I Required2.inc}
//	Client/Accrual/util.h           — H-цель для отсечки H-fallback ({$I util.inc} → NULL)
//	Client/Intf/Public/IREM.inc     — Intf-цель точного резолва PAS-директивы
const incPasHostFixture = `unit ClientMain;

interface

{$I IREM.inc}
{$I util.inc}

type
  TClient = class(TObject)
  public
    procedure Run;
  end;

implementation

procedure TClient.Run;
begin
end;

end.`

const incClassFixture = `type
  TDemo = class(TObject)
  private
    FName: string;
  public
    procedure Run;
  end;

procedure TDemo.Run;
begin
end;`

const incInterfaceFragmentFixture = `interface

uses
  Windows, Messages;

type
  TFragment = class(TObject)
  public
    procedure Run;
  end;

procedure TFragment.Run;
begin
end;`

const incConstOnlyFixture = `const
  SDefaultCaption = 'Demo';
  iDefaultCount = 10;

{$I Required2.inc}`

const incIntfTargetFixture = `const
  SIREMMarker = 'irem';`

func newINCTestIndexer(t *testing.T) (*Indexer, string) {
	t.Helper()
	db := testutil.Open(t)
	root := t.TempDir()
	idx := &Indexer{
		db: db,
		config: &config.Config{Indexer: config.IndexerConfig{
			Parallel:        1,
			BatchSize:       100,
			IncludePatterns: []string{"*.pas", "*.inc", "*.h"},
		}},
		errorLogger: log.New(os.Stderr, "", 0),
		shared:      newIndexerSharedState(),
	}
	return idx, root
}

func writeINCFile(t *testing.T, root, relPath, content string) string {
	t.Helper()
	target := filepath.Join(root, filepath.FromSlash(relPath))
	if err := os.MkdirAll(filepath.Dir(target), 0o755); err != nil {
		t.Fatalf("mkdir %s: %v", target, err)
	}
	if err := os.WriteFile(target, []byte(content), 0o644); err != nil {
		t.Fatalf("write %s: %v", target, err)
	}
	return target
}

func incQueryInt(t *testing.T, idx *Indexer, query string, args ...interface{}) int {
	t.Helper()
	var n int
	if err := idx.db.QueryRow(query, args...).Scan(&n); err != nil {
		t.Fatalf("query %q: %v", query, err)
	}
	return n
}

// TestINC_Pipeline_DispatchAndPseudoUnit (задачи 2.1/2.2/3.4): INC
// диспетчеризируется через PAS-пайплайн, unit-less фрагменты с сущностями
// получают псевдо-юнит с именем файла, INC без сущностей не создаёт юнит, но
// записывает include-директивы; PAS-директива резолвится в Intf-цель,
// H-fallback не применяется к INC-цели при существующем util.h.
func TestINC_Pipeline_DispatchAndPseudoUnit(t *testing.T) {
	idx, root := newINCTestIndexer(t)
	writeINCFile(t, root, "Client/Accrual/x.pas", incPasHostFixture)
	writeINCFile(t, root, "Client/Accrual/CLS_TDemo.inc", incClassFixture)
	writeINCFile(t, root, "Client/Accrual/intf_fragment.inc", incInterfaceFragmentFixture)
	writeINCFile(t, root, "Client/Accrual/consts.inc", incConstOnlyFixture)
	writeINCFile(t, root, "Client/Accrual/util.h", "#define U_1 a\n")
	writeINCFile(t, root, "Client/Intf/Public/IREM.inc", incIntfTargetFixture)

	stats, err := idx.Init(root, 1)
	if err != nil {
		t.Fatalf("Init: %v", err)
	}
	if stats.Errors != 0 {
		t.Fatalf("Init errors = %d, want 0", stats.Errors)
	}

	// Счётчики: 4 INC, 1 PAS, 1 H.
	if stats.INCFiles != 4 {
		t.Fatalf("stats.INCFiles = %d, want 4", stats.INCFiles)
	}
	if stats.PASFiles != 1 || stats.HFiles != 1 {
		t.Fatalf("stats.PASFiles = %d, stats.HFiles = %d, want 1/1", stats.PASFiles, stats.HFiles)
	}
	if stats.FilesIndexed != 6 {
		t.Fatalf("stats.FilesIndexed = %d, want 6", stats.FilesIndexed)
	}

	// Псевдо-юнит CLS_TDemo.inc: юнит с именем файла, привязанный к INC-файлу.
	if n := incQueryInt(t, idx, `SELECT count(*) FROM pas_units pu
		JOIN files f ON f.id = pu.file_id
		WHERE LOWER(pu.unit_name) = 'cls_tdemo.inc' AND f.path LIKE '%Client/Accrual/CLS_TDemo.inc'`); n != 1 {
		t.Fatalf("псевдо-юнит CLS_TDemo.inc: rows = %d, want 1", n)
	}
	// interface/uses-фрагмент: псевдо-юнит с именем файла, не пустым.
	if n := incQueryInt(t, idx, `SELECT count(*) FROM pas_units pu
		JOIN files f ON f.id = pu.file_id
		WHERE LOWER(pu.unit_name) = 'intf_fragment.inc' AND f.path LIKE '%Client/Accrual/intf_fragment.inc'`); n != 1 {
		t.Fatalf("псевдо-юнит intf_fragment.inc: rows = %d, want 1", n)
	}
	// Пустое парсерное имя не сохраняется.
	if n := incQueryInt(t, idx, `SELECT count(*) FROM pas_units WHERE TRIM(unit_name) = ''`); n != 0 {
		t.Fatalf("юнитов с пустым именем = %d, want 0", n)
	}
	// consts.inc: без сущностей — без псевдо-юнита.
	if n := incQueryInt(t, idx, `SELECT count(*) FROM pas_units pu
		JOIN files f ON f.id = pu.file_id WHERE f.path LIKE '%Client/Accrual/consts.inc'`); n != 0 {
		t.Fatalf("юнитов от consts.inc = %d, want 0", n)
	}

	// Сущности под псевдо-юнитом: класс и метод TDemo от CLS_TDemo.inc.
	if n := incQueryInt(t, idx, `SELECT count(*) FROM pas_classes pc
		JOIN files f ON f.id = pc.file_id
		WHERE LOWER(pc.class_name) = 'tdemo' AND f.path LIKE '%Client/Accrual/CLS_TDemo.inc'`); n != 1 {
		t.Fatalf("класс TDemo от CLS_TDemo.inc: rows = %d, want 1", n)
	}
	// Декларация в классе и реализация дают 2 строки pas_methods (существующее
	// поведение парсера).
	if n := incQueryInt(t, idx, `SELECT count(*) FROM pas_methods pm
		JOIN files f ON f.id = pm.file_id
		WHERE LOWER(pm.method_name) = 'run' AND f.path LIKE '%Client/Accrual/CLS_TDemo.inc'`); n != 2 {
		t.Fatalf("методы Run от CLS_TDemo.inc: rows = %d, want 2 (декларация + реализация)", n)
	}
	// Класс привязан к псевдо-юниту (unit_id валиден).
	if n := incQueryInt(t, idx, `SELECT count(*) FROM pas_classes pc
		JOIN pas_units pu ON pu.id = pc.unit_id
		WHERE LOWER(pc.class_name) = 'tdemo' AND LOWER(pu.unit_name) = 'cls_tdemo.inc'`); n != 1 {
		t.Fatalf("TDemo не привязан к псевдо-юниту: rows = %d, want 1", n)
	}
	// TFragment от intf_fragment.inc.
	if n := incQueryInt(t, idx, `SELECT count(*) FROM pas_classes pc
		JOIN files f ON f.id = pc.file_id
		WHERE LOWER(pc.class_name) = 'tfragment' AND f.path LIKE '%Client/Accrual/intf_fragment.inc'`); n != 1 {
		t.Fatalf("класс TFragment от intf_fragment.inc: rows = %d, want 1", n)
	}
	// Unit-символы для псевдо-юнитов.
	if n := incQueryInt(t, idx, `SELECT count(*) FROM symbols s
		JOIN files f ON f.id = s.file_id
		WHERE s.symbol_type = 'unit' AND LOWER(s.symbol_name) = 'cls_tdemo.inc'`); n != 1 {
		t.Fatalf("unit-символ CLS_TDemo.inc: rows = %d, want 1", n)
	}

	// Include-граф: PAS-директива {$I IREM.inc} резолвится в Intf-цель.
	if path, id, ok := includeDirectiveRow(t, idx, "Client/Accrual/x.pas", "IREM.inc"); !ok || id == 0 || !strings.HasSuffix(path, "Client/Intf/Public/IREM.inc") {
		t.Errorf("x.pas {$I IREM.inc}: resolved = (%q, %d) exists=%v, want Client/Intf/Public/IREM.inc", path, id, ok)
	}
	// H-fallback отсечён: {$I util.inc} при существующем util.h остаётся NULL.
	if path, id, ok := includeDirectiveRow(t, idx, "Client/Accrual/x.pas", "util.inc"); !ok || id != 0 || path != "" {
		t.Errorf("x.pas {$I util.inc}: resolved = (%q, %d) exists=%v, want NULL (H-fallback не применяется к INC-цели)", path, id, ok)
	}
	// Вложенная директива unit-less INC записана (цель отсутствует → NULL).
	if _, id, ok := includeDirectiveRow(t, idx, "Client/Accrual/consts.inc", "Required2.inc"); !ok || id != 0 {
		t.Errorf("consts.inc {$I Required2.inc}: id = %d exists=%v, want записана с NULL", id, ok)
	}
}

// TestINC_UpdateIncremental (задача 2.3): изменение .inc пересоздаёт
// сущности и директивы файла (каскад старого поколения), unchanged-файлы
// pre-filter'ятся.
func TestINC_UpdateIncremental(t *testing.T) {
	idx, root := newINCTestIndexer(t)
	writeINCFile(t, root, "Client/Accrual/x.pas", incPasHostFixture)
	incPath := writeINCFile(t, root, "Client/Accrual/CLS_TDemo.inc", incClassFixture)
	writeINCFile(t, root, "Client/Intf/Public/IREM.inc", incIntfTargetFixture)

	if _, err := idx.Init(root, 1); err != nil {
		t.Fatalf("Init: %v", err)
	}
	if n := incQueryInt(t, idx, `SELECT count(*) FROM pas_classes WHERE LOWER(class_name) = 'tdemo'`); n != 1 {
		t.Fatalf("Init: TDemo rows = %d, want 1", n)
	}

	// Изменение INC: другой класс + собственная include-директива.
	modified := `{$I Required2.inc}

type
  TDemoV2 = class(TObject)
  public
    procedure RunV2;
  end;

procedure TDemoV2.RunV2;
begin
end;`
	if err := os.WriteFile(incPath, []byte(modified), 0o644); err != nil {
		t.Fatalf("rewrite inc: %v", err)
	}

	updateIdx := &Indexer{
		db:          idx.db,
		config:      idx.config,
		errorLogger: idx.errorLogger,
		shared:      newIndexerSharedState(),
	}
	stats, err := updateIdx.UpdateCtx(context.Background(), root, true, 1)
	if err != nil {
		t.Fatalf("UpdateCtx: %v", err)
	}
	if stats.Errors != 0 {
		t.Fatalf("UpdateCtx errors = %d, want 0", stats.Errors)
	}

	// Старое поколение сущностей удалено (каскад), новое записано.
	if n := incQueryInt(t, idx, `SELECT count(*) FROM pas_classes WHERE LOWER(class_name) = 'tdemo'`); n != 0 {
		t.Fatalf("после update TDemo rows = %d, want 0 (каскад старого поколения)", n)
	}
	if n := incQueryInt(t, idx, `SELECT count(*) FROM pas_classes WHERE LOWER(class_name) = 'tdemov2'`); n != 1 {
		t.Fatalf("после update TDemoV2 rows = %d, want 1", n)
	}
	// Псевдо-юнит пересоздан (1 поколение).
	if n := incQueryInt(t, idx, `SELECT count(*) FROM pas_units pu
		JOIN files f ON f.id = pu.file_id WHERE f.path LIKE '%Client/Accrual/CLS_TDemo.inc'`); n != 1 {
		t.Fatalf("после update псевдо-юнитов CLS_TDemo.inc = %d, want 1", n)
	}
	// Директива нового поколения файла записана.
	if _, id, ok := includeDirectiveRow(t, idx, "Client/Accrual/CLS_TDemo.inc", "Required2.inc"); !ok || id != 0 {
		t.Errorf("изменённый CLS_TDemo.inc: директива Required2.inc id = %d exists=%v, want NULL-запись", id, ok)
	}
}

// TestIncludeResolution_LevelPriority (задача 3.2): выбор цели по
// минимальному уровню кандидата, при равенстве уровня — максимальный id.
// Сидирование строк files с контролируемым порядком id.
func TestIncludeResolution_LevelPriority(t *testing.T) {
	db := testutil.Open(t)
	idx := &Indexer{
		db:          db,
		config:      &config.Config{Indexer: config.IndexerConfig{Parallel: 1, BatchSize: 100}},
		errorLogger: log.New(os.Stderr, "", 0),
		shared:      newIndexerSharedState(),
	}

	srcID := seedIncludeFileRow(t, idx, "D:/lvl/Client/Accrual/x.pas", "lvl/Client/Accrual/x.pas", "pas")
	// Порядок вставки задаёт id: T1 < T2 < sameDir < intfRoot.
	t1 := seedIncludeFileRow(t, idx, "D:/lvl/Client/Intf/Required/a.inc", "lvl/Client/Intf/Required/a.inc", "inc")
	t2 := seedIncludeFileRow(t, idx, "D:/lvl/Intf/Required/a.inc", "lvl/Intf/Required/a.inc", "inc")
	sameDir := seedIncludeFileRow(t, idx, "D:/lvl/Client/Accrual/a.inc", "lvl/Client/Accrual/a.inc", "inc")
	intfRoot := seedIncludeFileRow(t, idx, "D:/lvl/Client/Intf/a.inc", "lvl/Client/Intf/a.inc", "inc")
	if !(t1 < t2 && t2 < sameDir && sameDir < intfRoot) {
		t.Fatalf("порядок id не соответствует фикстуре: T1=%d T2=%d same=%d intfRoot=%d", t1, t2, sameDir, intfRoot)
	}
	utilH := seedIncludeFileRow(t, idx, "D:/lvl/Client/Accrual/util.h", "lvl/Client/Accrual/util.h", "h")
	_ = utilH

	dNear := insertDirectiveRow(t, idx, srcID, "a.inc", nil)
	dSameDir := insertDirectiveRow(t, idx, srcID, "a.inc", nil)
	dEqualLevel := insertDirectiveRow(t, idx, srcID, "a.inc", nil)
	dHFallback := insertDirectiveRow(t, idx, srcID, "util.inc", nil)

	idx.shared.pendingMu.Lock()
	// Кандидаты — в поисковой нормализации pending (lowercase), как их
	// регистрирует addPendingIncludeRef.
	idx.shared.pendingIncludeRefs = []*PendingIncludeRef{
		// Ближайший уровень (1) побеждает больший id уровня 2.
		{DirectiveID: dNear, IncludePath: "a.inc", Candidates: []IncludePathCandidate{
			{Path: "lvl/client/intf/required/a.inc", Level: 1},
			{Path: "lvl/intf/required/a.inc", Level: 2},
		}},
		// Same-dir (0) побеждает Intf (1) с большим id.
		{DirectiveID: dSameDir, IncludePath: "a.inc", Candidates: []IncludePathCandidate{
			{Path: "lvl/client/accrual/a.inc", Level: 0},
			{Path: "lvl/client/intf/required/a.inc", Level: 1},
		}},
		// Равный уровень (Intf-корень против Intf/Required одного предка) — max id.
		{DirectiveID: dEqualLevel, IncludePath: "a.inc", Candidates: []IncludePathCandidate{
			{Path: "lvl/client/intf/required/a.inc", Level: 1},
			{Path: "lvl/client/intf/a.inc", Level: 1},
		}},
		// Отсечка H-fallback: .inc-цель при существующем util.h — NULL.
		{DirectiveID: dHFallback, IncludePath: "util.inc", Candidates: []IncludePathCandidate{
			{Path: "lvl/client/accrual/util.inc", Level: 0},
			{Path: "lvl/client/intf/required/util.inc", Level: 1},
		}},
	}
	idx.shared.pendingMu.Unlock()

	collector := &statsCollector{}
	idx.postProcessIncludeDirectives(context.Background(), collector)
	if snapshot := collector.Snapshot(); snapshot.Errors != 0 {
		t.Fatalf("errors = %d, want 0", snapshot.Errors)
	}

	if id := resolvedOf(t, idx, dNear); id != t1 {
		t.Errorf("ближайший уровень: resolved = %d, want %d (level 1)", id, t1)
	}
	if id := resolvedOf(t, idx, dSameDir); id != sameDir {
		t.Errorf("same-dir приоритетнее Intf: resolved = %d, want %d (level 0)", id, sameDir)
	}
	if id := resolvedOf(t, idx, dEqualLevel); id != intfRoot {
		t.Errorf("равные уровни → max id: resolved = %d, want %d", id, intfRoot)
	}
	if id := resolvedOf(t, idx, dHFallback); id != 0 {
		t.Errorf("H-fallback для .inc-цели: resolved = %d, want 0 (NULL)", id)
	}
}
