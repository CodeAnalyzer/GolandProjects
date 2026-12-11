package pas

import (
	"reflect"
	"strings"
	"testing"

	"github.com/codebase/internal/model"
)

func TestParseContent_ParsesMultipleClassesWithInlineEndComments(t *testing.T) {
	content := `unit AdmCmd;

interface

type
  TAdmCmd = class
  public
    procedure Execute;
  end; { TAdmCmd }

  TChangePasswordAdmCmd = class(TAdmCmd)
  public
    procedure GetParamValues;
  end; { TChangePasswordAdmCmd }

implementation

procedure TAdmCmd.Execute;
begin
end;

procedure TChangePasswordAdmCmd.GetParamValues;
begin
end;

end.`

	parser := NewParser()
	result, err := parser.ParseContent(content)
	if err != nil {
		t.Fatalf("ParseContent returned error: %v", err)
	}

	if len(result.Classes) != 2 {
		t.Fatalf("expected 2 classes, got %d", len(result.Classes))
	}

	classes := map[string]bool{}
	for _, class := range result.Classes {
		classes[class.ClassName] = true
	}

	if !classes["TAdmCmd"] {
		t.Fatalf("TAdmCmd not parsed")
	}
	if !classes["TChangePasswordAdmCmd"] {
		t.Fatalf("TChangePasswordAdmCmd not parsed")
	}

	foundMethod := false
	for _, method := range result.Methods {
		if method.ClassName == "TChangePasswordAdmCmd" && method.MethodName == "GetParamValues" {
			foundMethod = true
			break
		}
	}
	if !foundMethod {
		t.Fatalf("GetParamValues for TChangePasswordAdmCmd not parsed")
	}
}

func TestParseContent_ResolvesConstSQLAssignedToSQLText(t *testing.T) {
	content := `unit AdmCmd;

interface

type
  TChangePasswordAdmCmd = class
  public
    procedure GetParamValues;
  end;

const
  QR_DSA_RAIGHTS =
      '#M_FORCEPLAN '
    + 'select ID '
    + '  from tConfigParam #M_NOLOCK_INDEX(XAK0tConfigParam) '
    + ' where SysName = :SysName '
    + '#M_ISOLAT';

implementation

procedure TChangePasswordAdmCmd.GetParamValues;
var
  Qr: TObject;
begin
  Qr.SQL.Text := QR_DSA_RAIGHTS;
end;

end.`

	parser := NewParser()
	result, err := parser.ParseContent(content)
	if err != nil {
		t.Fatalf("ParseContent returned error: %v", err)
	}

	if len(result.SQLFragments) == 0 {
		t.Fatalf("expected at least 1 SQL fragment")
	}

	found := false
	for _, fragment := range result.SQLFragments {
		if fragment.ClassName == "TChangePasswordAdmCmd" && fragment.MethodName == "GetParamValues" && strings.Contains(strings.ToLower(fragment.QueryText), "from tconfigparam") {
			found = true
			break
		}
	}

	if !found {
		t.Fatalf("expected resolved SQL fragment for const assignment to Qr.SQL.Text")
	}

	foundTable := false
	for _, table := range result.Tables {
		if strings.EqualFold(table.TableName, "tConfigParam") {
			foundTable = true
			break
		}
	}
	if !foundTable {
		t.Fatalf("expected table tConfigParam to be extracted from SQL fragment")
	}
}

func TestPASParserHelpers(t *testing.T) {
	if got := normalizeMethodName("TAccountForm.Execute"); got != "Execute" {
		t.Fatalf("normalizeMethodName = %q, want Execute", got)
	}
	if got := normalizeTypeDeclarationLine("TValue = classrecord {$M+}"); got != "TValue = class " {
		t.Fatalf("normalizeTypeDeclarationLine = %q", got)
	}

	classes := []*model.PASClass{
		{ClassName: "TBase"},
		{ClassName: "TBaseChild"},
	}
	className, methodName, ok := resolveQualifiedOwnerFallback("TBaseChildTBase.Execute", classes)
	if !ok || className != "TBaseChild" || methodName != "Execute" {
		t.Fatalf("resolveQualifiedOwnerFallback = %q, %q, %v", className, methodName, ok)
	}
	if _, _, ok := resolveQualifiedOwnerFallback("Execute", classes); ok {
		t.Fatalf("resolveQualifiedOwnerFallback must reject unqualified name")
	}

	method := &model.PASMethod{MethodName: "Run", LineNumber: 42}
	if currentMethodName(method) != "Run" || currentMethodLine(method) != 42 {
		t.Fatalf("unexpected current method helpers result")
	}
	if currentMethodName(nil) != "" || currentMethodLine(nil) != 0 {
		t.Fatalf("nil current method helpers must return zero values")
	}

	modules := parseUsesList("SysUtils, Classes,\n  UnitA;")
	if !reflect.DeepEqual(modules, []string{"SysUtils", "Classes", "UnitA"}) {
		t.Fatalf("parseUsesList = %#v", modules)
	}

	if !isLikelySQL("select ID from tAccount") || !isLikelySQL("exec DoWork") {
		t.Fatalf("expected SQL-like strings")
	}
	if isLikelySQL("plain pascal string") {
		t.Fatalf("unexpected SQL detection for plain string")
	}
	if !isKeyword("begin") || !isIgnoredTableName("tmp") {
		t.Fatalf("expected keyword/ignored table detection")
	}
}

func TestParseContent_UsesFieldsPropertiesAndQualifiedMethods(t *testing.T) {
	content := `unit AccountUnit;

interface

uses
  SysUtils,
  Classes;

type
  TAccountForm = class(TBaseForm)
  private
    FQuery: DsQuery;
    FName: string;
  public
    property AccountSQL: string read FName;
    procedure LoadAccount;
    function GetName: string;
  end;

implementation

uses
  DataModule,
  QueryUtils;

procedure TAccountForm.LoadAccount;
begin
  FQuery.SQL.Text := 'select AccountID from tAccount where AccountID = :AccountID';
  FQuery.Open;
end;

function TAccountForm.GetName: string;
begin
  Result := FName;
end;

end.`

	parser := NewParser()
	result, err := parser.ParseContent(content)
	if err != nil {
		t.Fatalf("ParseContent returned error: %v", err)
	}

	if len(result.Units) != 1 {
		t.Fatalf("unit count = %d, want 1", len(result.Units))
	}
	unit := result.Units[0]
	if unit.UnitName != "AccountUnit" {
		t.Fatalf("unit name = %q", unit.UnitName)
	}
	if !reflect.DeepEqual(unit.InterfaceUses, []string{"SysUtils", "Classes"}) {
		t.Fatalf("interface uses = %#v", unit.InterfaceUses)
	}
	if !reflect.DeepEqual(unit.ImplementationUses, []string{"DataModule", "QueryUtils"}) {
		t.Fatalf("implementation uses = %#v", unit.ImplementationUses)
	}

	var class *model.PASClass
	for _, item := range result.Classes {
		if item.ClassName == "TAccountForm" {
			class = item
			break
		}
	}
	if class == nil || class.ParentClass != "TBaseForm" {
		t.Fatalf("class not parsed with parent: %+v", class)
	}

	fields := map[string]string{}
	for _, field := range result.Fields {
		fields[field.FieldName] = field.FieldType
	}
	if fields["FQuery"] != "DsQuery" || fields["FName"] != "string" {
		t.Fatalf("fields = %#v", fields)
	}
	if len(result.DFMQueries) == 0 || result.DFMQueries[0].ComponentName != "FQuery" {
		t.Fatalf("expected DFM query reference for DsQuery field, got %+v", result.DFMQueries)
	}

	methods := map[string]string{}
	for _, method := range result.Methods {
		if method.ClassName == "TAccountForm" {
			methods[method.MethodName] = method.Signature
		}
	}
	if !strings.Contains(methods["LoadAccount"], "procedure") {
		t.Fatalf("LoadAccount method not parsed: %#v", methods)
	}
	if !strings.Contains(methods["GetName"], "function") {
		t.Fatalf("GetName method not parsed: %#v", methods)
	}

	foundSQL := false
	for _, fragment := range result.SQLFragments {
		if fragment.ClassName == "TAccountForm" && fragment.MethodName == "LoadAccount" && strings.Contains(strings.ToLower(fragment.QueryText), "from taccount") {
			foundSQL = true
		}
	}
	if !foundSQL {
		t.Fatalf("expected SQL fragment inside LoadAccount")
	}
	foundTable := false
	for _, table := range result.Tables {
		if strings.EqualFold(table.TableName, "tAccount") {
			foundTable = true
		}
	}
	if !foundTable {
		t.Fatalf("expected tAccount table from embedded SQL")
	}
}

func TestExtractSQLFromLine(t *testing.T) {
	parser := NewParser()
	result := &ParseResult{}
	parser.extractSQLFromLine("property SQLText: string read 'select ID from tAccount';", 7, result)
	if len(result.SQLFragments) != 1 {
		t.Fatalf("SQL fragments count = %d, want 1", len(result.SQLFragments))
	}
	if result.SQLFragments[0].Context != "property" || result.SQLFragments[0].LineNumber != 7 {
		t.Fatalf("unexpected SQL fragment: %+v", result.SQLFragments[0])
	}
	if len(result.Tables) != 1 || result.Tables[0].TableName != "tAccount" {
		t.Fatalf("unexpected extracted tables: %+v", result.Tables)
	}
}

func TestParseContent_ExtractsIncludeDirectives(t *testing.T) {
	content := `unit ClientMain;

interface

{$I KERNEL.INC}

uses
  Windows;

implementation

{$i core.inc}

{$Include Intf.inc}

procedure TClient.Run;
begin
  {$I Local.inc} // trailing comment
  DoSomething;
end;

end.`

	parser := NewParser()
	result, err := parser.ParseContent(content)
	if err != nil {
		t.Fatalf("ParseContent returned error: %v", err)
	}

	want := []model.IncludeRef{
		{IncludePath: "KERNEL.INC", LineNumber: 5},
		{IncludePath: "core.inc", LineNumber: 12},
		{IncludePath: "Intf.inc", LineNumber: 14},
		{IncludePath: "Local.inc", LineNumber: 18},
	}
	if !reflect.DeepEqual(result.Includes, want) {
		t.Fatalf("includes = %#v, want %#v", result.Includes, want)
	}
}

func TestParseContent_IncludeDirectiveInCommentNotExtracted(t *testing.T) {
	content := `unit ClientMain;

interface

{
  commented out: {$I old.inc}
}

(*
  paren comment: {$I legacy.inc}
*)

// line comment: {$I inline.inc}

implementation

end.`

	parser := NewParser()
	result, err := parser.ParseContent(content)
	if err != nil {
		t.Fatalf("ParseContent returned error: %v", err)
	}

	if len(result.Includes) != 0 {
		t.Fatalf("includes = %#v, want empty", result.Includes)
	}
}

func TestParseContent_IncludeDirectiveEdgeCases(t *testing.T) {
	content := `unit ClientMain;

interface

{$I }
{$INCLUDE }
(*$I ParenForm.inc*)
{$I+}
{$I-}
{$IOCHECKS ON}
{$DEFINE FOO}

implementation

end.`

	parser := NewParser()
	result, err := parser.ParseContent(content)
	if err != nil {
		t.Fatalf("ParseContent returned error: %v", err)
	}

	if len(result.Includes) != 0 {
		t.Fatalf("includes = %#v, want empty", result.Includes)
	}
}

func TestParseContent_IncludeDirectiveInsideStringLiteralNotExtracted(t *testing.T) {
	content := `unit CodeGen;

interface

implementation

procedure Emit;
begin
  Add('{$I dc.inc}');
  Add('it''s'); {$I real.inc}
  Add('{$INCLUDE other.inc}');
  {$INCLUDE tail.inc}
end;

end.`

	parser := NewParser()
	result, err := parser.ParseContent(content)
	if err != nil {
		t.Fatalf("ParseContent returned error: %v", err)
	}

	want := []model.IncludeRef{
		{IncludePath: "real.inc", LineNumber: 10},
		{IncludePath: "tail.inc", LineNumber: 12},
	}
	if !reflect.DeepEqual(result.Includes, want) {
		t.Fatalf("includes = %#v, want %#v", result.Includes, want)
	}
}

func TestParseContent_NoIncludeDirectives(t *testing.T) {
	content := `unit PlainUnit;

interface

type
  TPlain = class
  public
    procedure Run;
  end;

implementation

procedure TPlain.Run;
begin
end;

end.`

	parser := NewParser()
	result, err := parser.ParseContent(content)
	if err != nil {
		t.Fatalf("ParseContent returned error: %v", err)
	}

	if result.Includes == nil {
		t.Fatalf("Includes must be non-nil empty slice")
	}
	if len(result.Includes) != 0 {
		t.Fatalf("includes = %#v, want empty", result.Includes)
	}
}

func TestParseContent_UnitLessFragment(t *testing.T) {
	content := `{$I Required0.inc}

type
  TDemo = class(TObject)
  private
    FName: string;
  public
    procedure Run;
    function GetName: string;
  end;

procedure TDemo.Run;
begin
end;

function TDemo.GetName: string;
begin
  Result := FName;
end;`

	parser := NewParser()
	result, err := parser.ParseContent(content)
	if err != nil {
		t.Fatalf("ParseContent returned error: %v", err)
	}

	if len(result.Units) != 0 {
		t.Fatalf("units = %#v, want empty for unit-less fragment", result.Units)
	}
	if len(result.Includes) != 1 || result.Includes[0].IncludePath != "Required0.inc" {
		t.Fatalf("includes = %#v, want single Required0.inc", result.Includes)
	}

	var class *model.PASClass
	for _, item := range result.Classes {
		if item.ClassName == "TDemo" {
			class = item
			break
		}
	}
	if class == nil {
		t.Fatalf("TDemo class not parsed in unit-less fragment")
	}
	if class.ParentClass != "TObject" {
		t.Fatalf("TDemo parent = %q, want TObject", class.ParentClass)
	}

	methods := map[string]bool{}
	for _, method := range result.Methods {
		if method.ClassName == "TDemo" {
			methods[method.MethodName] = true
		}
	}
	if !methods["Run"] || !methods["GetName"] {
		t.Fatalf("TDemo methods = %#v, want Run and GetName", methods)
	}

	fields := map[string]string{}
	for _, field := range result.Fields {
		fields[field.FieldName] = field.FieldType
	}
	if fields["FName"] != "string" {
		t.Fatalf("fields = %#v, want FName: string", fields)
	}
}

// TestParseContent_UsesMultilineCommentKeepsClassAndUses (M1): многострочный
// {комментарий} внутри uses, закрывающийся в строке с ';', не должен терять
// код до '{' и после '}' — uses-элемент и следующий за uses класс извлекаются.
func TestParseContent_UsesMultilineCommentKeepsClassAndUses(t *testing.T) {
	content := `unit UsesCommentRepro;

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
  end;

implementation

end.`

	parser := NewParser()
	result, err := parser.ParseContent(content)
	if err != nil {
		t.Fatalf("ParseContent returned error: %v", err)
	}
	if len(result.Classes) != 1 || result.Classes[0].ClassName != "TFoo" {
		t.Fatalf("classes = %#v, want single TFoo", result.Classes)
	}
	if len(result.Fields) != 1 || result.Fields[0].FieldName != "FX" {
		t.Fatalf("fields = %#v, want single FX", result.Fields)
	}
	if len(result.Units) != 1 {
		t.Fatalf("units = %#v, want single unit", result.Units)
	}
	found := false
	for _, uses := range result.Units[0].InterfaceUses {
		if uses == "DealExt" {
			found = true
			break
		}
	}
	if !found {
		t.Fatalf("InterfaceUses = %#v, want DealExt", result.Units[0].InterfaceUses)
	}
}

// TestParseContent_OpenCommentPrefixKeepsEndAndFields: код в строке открытия
// ('end; {comment', 'FValue: Integer; {comment') и в строке закрытия
// ('comment} FOther: string;') обрабатывается, а не выбрасывается.
func TestParseContent_OpenCommentPrefixKeepsEndAndFields(t *testing.T) {
	content := `unit OpenCommentPrefix;

interface

uses SysUtils;

type
  TFoo = class(TObject)
  private
    FValue: Integer; {comment
    comment} FOther: string;
  end; {comment
  comment}
  TBar = class(TObject)
  end;

implementation

end.`

	parser := NewParser()
	result, err := parser.ParseContent(content)
	if err != nil {
		t.Fatalf("ParseContent returned error: %v", err)
	}
	classes := map[string]bool{}
	for _, class := range result.Classes {
		classes[class.ClassName] = true
	}
	if !classes["TFoo"] || !classes["TBar"] {
		t.Fatalf("classes = %#v, want TFoo and TBar", classes)
	}
	fields := map[string]bool{}
	for _, field := range result.Fields {
		fields[field.FieldName] = true
	}
	if !fields["FValue"] || !fields["FOther"] {
		t.Fatalf("fields = %#v, want FValue and FOther", fields)
	}
}

// TestParseContent_ParenCommentPrefixAndTail: симметрия для (*...*)-комментариев.
func TestParseContent_ParenCommentPrefixAndTail(t *testing.T) {
	content := `unit ParenComment;

interface

uses SysUtils;

type
  TFoo = class(TObject)
  private
    FA: Integer; (*comment
    comment*) FB: string;
  end;

implementation

end.`

	parser := NewParser()
	result, err := parser.ParseContent(content)
	if err != nil {
		t.Fatalf("ParseContent returned error: %v", err)
	}
	if len(result.Classes) != 1 || result.Classes[0].ClassName != "TFoo" {
		t.Fatalf("classes = %#v, want single TFoo", result.Classes)
	}
	fields := map[string]bool{}
	for _, field := range result.Fields {
		fields[field.FieldName] = true
	}
	if !fields["FA"] || !fields["FB"] {
		t.Fatalf("fields = %#v, want FA and FB", fields)
	}
}

// TestParseContent_IncludeDirectiveInCommentTail: директива {$I} в хвосте
// после '}' извлекается (раньше хвост выбрасывался целиком).
func TestParseContent_IncludeDirectiveInCommentTail(t *testing.T) {
	content := `unit IncludeTail;

interface

{comment
comment} {$I tail.inc}

uses SysUtils;

type
  TFoo = class(TObject)
  end;

implementation

end.`

	parser := NewParser()
	result, err := parser.ParseContent(content)
	if err != nil {
		t.Fatalf("ParseContent returned error: %v", err)
	}
	if len(result.Includes) != 1 || result.Includes[0].IncludePath != "tail.inc" {
		t.Fatalf("includes = %#v, want single tail.inc", result.Includes)
	}
}

// TestParseContent_SQLAndAssignmentAroundComments: подмена line посреди
// итерации не теряет и не дублирует SQL-фрагменты и присваивания в строках
// открытия/закрытия комментария.
func TestParseContent_SQLAndAssignmentAroundComments(t *testing.T) {
	content := `unit SqlComment;

interface

uses SysUtils;

type
  TFoo = class(TObject)
  public
    procedure Bar;
  end;

implementation

procedure TFoo.Bar;
var
  Qr: TObject;
begin
  Qr.SQL.Text := 'select 1'; {comment
  comment}
  x := 1; {comment2
  comment2}
  Qr.SQL.Text := 'select 2';
end;

end.`

	parser := NewParser()
	result, err := parser.ParseContent(content)
	if err != nil {
		t.Fatalf("ParseContent returned error: %v", err)
	}
	counts := map[string]int{}
	for _, fragment := range result.SQLFragments {
		counts[strings.ToLower(strings.TrimSpace(fragment.QueryText))]++
	}
	if counts["select 1"] != 1 || counts["select 2"] != 1 {
		t.Fatalf("SQL fragments = %#v, want exactly one 'select 1' and one 'select 2'", counts)
	}
}

// TestParseContent_CommentTailOpensNextComment: хвост после '}' может
// открывать новый блочный комментарий; код до нового '{' обрабатывается
// (здесь ';' закрывает uses), блок корректно закрывается следующей строкой.
func TestParseContent_CommentTailOpensNextComment(t *testing.T) {
	content := `unit TailOpensComment;

interface

uses
  SysUtils{,
  Dialogs}; {next
  next}

type
  TFoo = class(TObject)
  end;

implementation

end.`

	parser := NewParser()
	result, err := parser.ParseContent(content)
	if err != nil {
		t.Fatalf("ParseContent returned error: %v", err)
	}
	if len(result.Classes) != 1 || result.Classes[0].ClassName != "TFoo" {
		t.Fatalf("classes = %#v, want single TFoo", result.Classes)
	}
	if len(result.Units) != 1 || len(result.Units[0].InterfaceUses) != 1 || result.Units[0].InterfaceUses[0] != "SysUtils" {
		t.Fatalf("InterfaceUses = %#v, want single SysUtils", result.Units)
	}
}

// TestParseContent_ClassLineCommentAndLeadingComment (M2/M4): '//'-комментарий
// после class и ведущий '{...}'-комментарий в строке объявления не мешают
// извлечению класса.
func TestParseContent_ClassLineCommentAndLeadingComment(t *testing.T) {
	t.Run("line comment after class", func(t *testing.T) {
		content := `unit LineCommentAfterClassRepro;

interface

uses SysUtils;

type
  TSMReportStream = class//(DsInterfacedObject, IReportStream)
  end;

implementation

end.`

		parser := NewParser()
		result, err := parser.ParseContent(content)
		if err != nil {
			t.Fatalf("ParseContent returned error: %v", err)
		}
		if len(result.Classes) != 1 || result.Classes[0].ClassName != "TSMReportStream" {
			t.Fatalf("classes = %#v, want single TSMReportStream", result.Classes)
		}
		if result.Classes[0].ParentClass != "" {
			t.Fatalf("parent = %q, want empty", result.Classes[0].ParentClass)
		}
	})

	t.Run("leading comment before class", func(t *testing.T) {
		content := `unit CommentThenClassRepro;

interface

uses SysUtils;

type
  {  Группа G: значения }  TestDsValueFieldParam = class(TDsValuesTestBase)
  end;

implementation

end.`

		parser := NewParser()
		result, err := parser.ParseContent(content)
		if err != nil {
			t.Fatalf("ParseContent returned error: %v", err)
		}
		if len(result.Classes) != 1 || result.Classes[0].ClassName != "TestDsValueFieldParam" {
			t.Fatalf("classes = %#v, want single TestDsValueFieldParam", result.Classes)
		}
		if result.Classes[0].ParentClass != "TDsValuesTestBase" {
			t.Fatalf("parent = %q, want TDsValuesTestBase", result.Classes[0].ParentClass)
		}
	})
}

// TestParseContent_ClassModifiers (M3): class abstract/sealed/helper
// извлекаются, parent берётся из скобок (для helper — базовый helper).
func TestParseContent_ClassModifiers(t *testing.T) {
	content := `unit ClassModifiers;

interface

uses SysUtils;

type
  TFoo = class abstract(TBase);
  TSealedFoo = class sealed(TOther);
  TFooHelper = class helper(TBaseHelper) for TFoo;
  TPlainHelper = class helper for TFoo;
  TObj = object(TBar);
  TRec = record;

implementation

end.`

	parser := NewParser()
	result, err := parser.ParseContent(content)
	if err != nil {
		t.Fatalf("ParseContent returned error: %v", err)
	}
	parents := map[string]string{}
	for _, class := range result.Classes {
		parents[class.ClassName] = class.ParentClass
	}
	want := map[string]string{
		"TFoo":         "TBase",
		"TSealedFoo":   "TOther",
		"TFooHelper":   "TBaseHelper",
		"TPlainHelper": "",
		"TObj":         "TBar",
		"TRec":         "",
	}
	for name, parent := range want {
		if got, ok := parents[name]; !ok || got != parent {
			t.Fatalf("class %s parent = %q (present=%v), want %q", name, got, ok, parent)
		}
	}
	if len(parents) != len(want) {
		t.Fatalf("classes = %#v, want exactly %d", parents, len(want))
	}
}

// TestParseContent_ClassDeclInvariants: 'class of' не является объявлением
// класса; forward-объявление извлекается; packed record не меняет текущее
// поведение; модификаторы не matчатся после object/record.
func TestParseContent_ClassDeclInvariants(t *testing.T) {
	content := `unit ClassDeclInvariants;

interface

uses SysUtils;

type
  TClassRef = class of TObject;
  TForward = class;
  TPacked = packed record
    FX: Integer;
  end;
  TBadObj = object abstract(TBar);

implementation

end.`

	parser := NewParser()
	result, err := parser.ParseContent(content)
	if err != nil {
		t.Fatalf("ParseContent returned error: %v", err)
	}
	classes := map[string]bool{}
	for _, class := range result.Classes {
		classes[class.ClassName] = true
	}
	if !classes["TForward"] {
		t.Fatalf("classes = %#v, want forward TForward", classes)
	}
	for _, name := range []string{"TClassRef", "TPacked", "TBadObj"} {
		if classes[name] {
			t.Fatalf("classes = %#v, must not contain %s", classes, name)
		}
	}
	if len(classes) != 1 {
		t.Fatalf("classes = %#v, want only TForward", classes)
	}
}

// TestParseContent_BraceInsideStringLiteralDoesNotLoseClass: '{' внутри
// строкового литерала (незакрытого в этой строке) не должен ломать разбор
// последующего класса. Префикс/хвост с нечётным числом кавычек не
// обрабатываются, чтобы не залипало состояние константы/присваивания.
func TestParseContent_BraceInsideStringLiteralDoesNotLoseClass(t *testing.T) {
	content := `unit MiniTelemetria;

interface

uses
  Windows, SyncObjs, IntfLib, classes, SysUtils, variants, DSQur, Forms;

const
  S_TELEMETRIA_JSON_TEMPLATE = '{"Host":"%HOST%","UserLogin": "%LOGIN%",' +
                               '"FormComponentValues":[%FORMCOMPONENTVALUES%]}';
type
  TTelemetriaLoggerType = (tltNone, tltFile, tltMessageQ);

  TTelemetriaEvent = class
    EventDateTime: TDateTime;
    function CreateEventJSON: string;
  end;

  TTelemetriaLogger = class(TInterfacedObject, ITelemetria)
  end;

implementation

function TTelemetriaEvent.CreateEventJSON: string;
begin
  Result := '';
end;

end.`

	parser := NewParser()
	result, err := parser.ParseContent(content)
	if err != nil {
		t.Fatalf("ParseContent returned error: %v", err)
	}
	classes := map[string]bool{}
	for _, class := range result.Classes {
		classes[class.ClassName] = true
	}
	if !classes["TTelemetriaEvent"] || !classes["TTelemetriaLogger"] {
		t.Fatalf("classes = %#v, want TTelemetriaEvent and TTelemetriaLogger", classes)
	}
}

// TestParseContent_LocalTypeInsideMethodKeepsMethods: локальный record внутри
// метода регистрируется как класс, но не меняет состояние класса — методы
// внешнего класса после функции не теряются.
func TestParseContent_LocalTypeInsideMethodKeepsMethods(t *testing.T) {
	content := `unit LocalTypeInMethod;

interface

uses SysUtils;

type
  TDsRegExpr = class(TObject)
  public
    function Exec: Boolean;
  end;

implementation

function RegExprSubExpressions(const ARegExpr: string; ASubExprs: TStrings): Integer;
  type
    TStackItemRec = record //###0.945
      SubExprIdx: Integer;
    end;
  var
    Stack: ^TStackItemRec;
begin
  Result := 0;
end;

function TDsRegExpr.Exec: Boolean;
begin
  Result := True;
end;

end.`

	parser := NewParser()
	result, err := parser.ParseContent(content)
	if err != nil {
		t.Fatalf("ParseContent returned error: %v", err)
	}
	classes := map[string]bool{}
	for _, class := range result.Classes {
		classes[class.ClassName] = true
	}
	if !classes["TDsRegExpr"] || !classes["TStackItemRec"] {
		t.Fatalf("classes = %#v, want TDsRegExpr and TStackItemRec", classes)
	}
	foundExec := false
	for _, method := range result.Methods {
		if method.ClassName == "TDsRegExpr" && method.MethodName == "Exec" {
			foundExec = true
			break
		}
	}
	if !foundExec {
		t.Fatalf("TDsRegExpr.Exec not parsed after local record type in method")
	}
}
