package indexer

import (
	"strings"
	"testing"
	"unsafe"
)

// Тесты интернинга отложенных ссылок (change indexer-memory-footprint,
// design D2): копия вне буфера-источника, один экземпляр данных на равные
// байты, разные байты — разные экземпляры, неизменность диагностики PAS.

// dataAddr — адрес данных строки (для проверок «копия вне буфера-источника»).
func dataAddr(s string) uintptr {
	return uintptr(unsafe.Pointer(unsafe.StringData(s)))
}

func TestIntern_CloneOutsideSourceRange(t *testing.T) {
	// Строка-источник 1 МБ (аналог строки/стейтмента файла); имя — срез в ней.
	source := strings.Repeat("x", 12345) + "tContract" + strings.Repeat("x", 1<<20)
	name := source[12345 : 12345+len("tContract")]
	srcStart := dataAddr(source)
	srcEnd := srcStart + uintptr(len(source))

	var tb internTable
	got := tb.intern(name)
	p := dataAddr(got)
	if p >= srcStart && p < srcEnd {
		t.Fatalf("interned data lies inside the 1 MiB source buffer: data must be a copy")
	}
	if got != "tContract" {
		t.Fatalf("intern changed bytes: %q", got)
	}
	// Ключ карты — тоже копия (code-review H1): ключ-срез удерживал бы буфер-источник
	// так же, как значение. Уникальных имён ~10⁵ на прогон — каждое тянуло бы свою
	// строку/стейтмент файла.
	if tb.size() != 1 {
		t.Fatalf("table size = %d, want 1", tb.size())
	}
	for k, v := range tb.values {
		kp := dataAddr(k)
		if kp >= srcStart && kp < srcEnd {
			t.Fatalf("intern table key %q still points into the source buffer", k)
		}
		if kp != dataAddr(v) {
			t.Fatalf("key and value must be one cloned string: key=%q value=%q", k, v)
		}
	}
	// Повторный lookup по срезу-источнику находит копию.
	if again := tb.intern(name); dataAddr(again) != p {
		t.Fatalf("second intern must return the same stored copy")
	}
}

func TestIntern_SameBytesSamePointer(t *testing.T) {
	var tb internTable
	a := tb.intern("TAccount")
	// Отдельное хранилище с теми же байтами (как срез другой строки файла).
	b := tb.intern(strings.Clone("TAccount"))
	if unsafe.StringData(a) != unsafe.StringData(b) {
		t.Fatal("equal bytes must return the same stored instance")
	}
	if tb.size() != 1 {
		t.Fatalf("table size = %d, want 1", tb.size())
	}
}

func TestIntern_DifferentBytesSeparate(t *testing.T) {
	var tb internTable
	a := tb.intern("tContract")
	b := tb.intern("TCONTRACT") // другой регистр — другой экземпляр (ключ — точные байты)
	if a == b || unsafe.StringData(a) == unsafe.StringData(b) {
		t.Fatal("different bytes must be stored separately")
	}
	if got := tb.intern(""); got != "" {
		t.Fatalf("empty string must not be stored, got %q", got)
	}
	if tb.size() != 2 {
		t.Fatalf("table size = %d, want 2", tb.size())
	}
}

func TestAddPendingFragmentRefs_InternsOneDataPointer(t *testing.T) {
	idx := &Indexer{shared: newIndexerSharedState()}
	refs := make([]*PendingFragmentRef, 0, 1000)
	for i := 0; i < 1000; i++ {
		// Clone имитирует отдельные хранилища строк из разных файлов.
		refs = append(refs, &PendingFragmentRef{
			FragmentID:       int64(i),
			TablesReferenced: []string{strings.Clone("tContract")},
			ProcCalls:        []string{strings.Clone("MyProc")},
		})
	}
	idx.addPendingFragmentRefs(refs)
	pending := idx.snapshotPendingFragmentRefs()
	if len(pending) != 1000 {
		t.Fatalf("pending refs = %d, want 1000", len(pending))
	}
	var firstTable, firstProc *byte
	for i, ref := range pending {
		tp := unsafe.StringData(ref.TablesReferenced[0])
		pp := unsafe.StringData(ref.ProcCalls[0])
		if i == 0 {
			firstTable, firstProc = tp, pp
			continue
		}
		if tp != firstTable {
			t.Fatalf("ref %d keeps its own copy of the table name data", i)
		}
		if pp != firstProc {
			t.Fatalf("ref %d keeps its own copy of the proc name data", i)
		}
	}
	if got := pending[7].TablesReferenced[0]; got != "tContract" {
		t.Fatalf("bytes changed: %q", got)
	}
	if got := idx.shared.interned.size(); got != 2 {
		t.Fatalf("intern table size = %d, want 2 (tContract, MyProc)", got)
	}
}

// TestAddPendingMethod_KeepsDiagnosticBytes — предупреждение «class %s not
// found for PAS method %s» в пост-обработке печатает сохранённые значения:
// регистр и пробелы имён должны остаться как в исходнике, FilePath — та же
// строка без копии, одно имя класса для класса и метода — один экземпляр.
func TestAddPendingMethod_KeepsDiagnosticBytes(t *testing.T) {
	idx := &Indexer{shared: newIndexerSharedState()}
	filePath := `C:\src\Intf\A.pas`
	idx.addPendingClass(1, " TMyForm ", filePath)
	idx.addPendingMethod(2, " TMyForm ", " DoSomething ", filePath)

	classes := idx.shared.pendingClasses
	methods := idx.shared.pendingMethods
	if len(classes) != 1 || len(methods) != 1 {
		t.Fatalf("pending classes/methods = %d/%d, want 1/1", len(classes), len(methods))
	}
	if classes[0].ClassName != " TMyForm " {
		t.Fatalf("class name bytes changed: %q", classes[0].ClassName)
	}
	if methods[0].ClassName != " TMyForm " || methods[0].MethodName != " DoSomething " {
		t.Fatalf("method name bytes changed: %q / %q", methods[0].ClassName, methods[0].MethodName)
	}
	if unsafe.StringData(methods[0].ClassName) != unsafe.StringData(classes[0].ClassName) {
		t.Fatal("same class name in class and method must share one interned instance")
	}
	if unsafe.StringData(methods[0].FilePath) != unsafe.StringData(filePath) {
		t.Fatal("FilePath must be stored as is, not copied")
	}
	if idx.shared.interned.size() != 2 {
		t.Fatalf("intern table size = %d, want 2 (class name, method name)", idx.shared.interned.size())
	}
}

// TestAddPendingRefs_InternsNames — JS/T01/API-macro ссылки: имена заменяются
// интернированными копиями, прочие поля не трогаются.
func TestAddPendingRefs_InternsNames(t *testing.T) {
	idx := &Indexer{shared: newIndexerSharedState()}
	source := strings.Repeat("y", 40) + "ProcA" + "ProcB" + "ContractC" + strings.Repeat("y", 1<<20)
	jsName := source[40 : 40+len("ProcA")]
	t01Name := source[45 : 45+len("ProcB")]
	apiName := source[50 : 50+len("ContractC")]
	idx.addPendingJSCallRefs([]*PendingJSCallRef{{SourceID: 1, ProcName: jsName, LineNumber: 5}})
	idx.addPendingT01SubscriberRefs([]*PendingT01SubscriberRef{{SourceID: 6, CalleeName: t01Name, LineNumber: 7}})
	idx.addPendingAPIMacroRefs([]*PendingAPIMacroRef{{SourceID: 8, MacroType: "exec", TargetName: apiName, LineNumber: 9}})

	js := idx.snapshotPendingJSCallRefs()[0]
	t01 := idx.snapshotPendingT01SubscriberRefs()[0]
	api := idx.snapshotPendingAPIMacroRefs()[0]
	if js.ProcName != "ProcA" || t01.CalleeName != "ProcB" || api.TargetName != "ContractC" {
		t.Fatalf("bytes changed: %q %q %q", js.ProcName, t01.CalleeName, api.TargetName)
	}
	if js.SourceID != 1 || js.LineNumber != 5 || api.MacroType != "exec" || api.LineNumber != 9 {
		t.Fatalf("non-name fields changed: %+v %+v", js, api)
	}
	srcStart := dataAddr(source)
	srcEnd := srcStart + uintptr(len(source))
	for name, s := range map[string]string{"js": js.ProcName, "t01": t01.CalleeName, "api": api.TargetName} {
		if p := dataAddr(s); p >= srcStart && p < srcEnd {
			t.Fatalf("%s name still points into the source buffer", name)
		}
	}
}
