package review

import (
	"regexp"
	"strings"

	sqlparser "github.com/codebase/internal/parser/sql"
)

type RuleID string

const (
	RuleForeignTablesUsing                RuleID = "foreignTablesUsing"
	RuleForeignPTablesUsing               RuleID = "foreignPTablesUsing"
	RuleForeignProcedureUsing             RuleID = "foreignProcedureUsing"
	RuleAPIProcDirectCall                 RuleID = "apiProcDirectCall"
	RuleAPIExecOutsideFacade              RuleID = "apiExecOutsideFacade"
	RuleDebugProfileEnabled               RuleID = "debugProfileEnabled"
	RuleExecNotExistsProc                 RuleID = "execNotExistsProc"
	RuleProcDuplicate                     RuleID = "procDuplicate"
	RuleProcParamDefValue                 RuleID = "procParamDefValue"
	RuleProcElseCase                      RuleID = "procElseCase"
	RuleUseSelectAll                      RuleID = "useSelectAll"
	RuleTruncTbl                          RuleID = "truncTbl"
	RuleDatatype                          RuleID = "datatype"
	RuleAnsiInJoin                        RuleID = "ansiInJoin"
	RuleInsertRowLock                     RuleID = "insertRowLock"
	RuleUseEqColumn                       RuleID = "useEqColumn"
	RuleTableFullScan                     RuleID = "tableFullScan"
	RuleTableHintExists                   RuleID = "tableHintExists"
	RuleTableHintIsRight                  RuleID = "tableHintIsRight"
	RuleIndexExistsInDB                   RuleID = "indexExistsInDB"
	RuleIndexWrong                        RuleID = "indexWrong"
	RuleUpdateOnlyVar                     RuleID = "updateOnlyVar"
	RulePTableSpid                        RuleID = "pTableSpid"
	RuleForceOrder2Tbl                    RuleID = "forceOrder2Tbl"
	RuleSaveTran                          RuleID = "saveTran"
	RuleUseDrop                           RuleID = "useDrop"
	RuleMathOperations                    RuleID = "mathOperations"
	RuleExistsWithAndInIf                 RuleID = "existsWithAndInIf"
	RuleNullComparison                    RuleID = "nullComparison"
	RuleShouldBeCP866                     RuleID = "shouldBeCP866"
	RuleTooManyJoins                      RuleID = "tooManyJoins"
	RuleMaxProcParam                      RuleID = "maxProcParam"
	RuleModifyOutProc                     RuleID = "modifyOutProc"
	RuleEmptyReturn                       RuleID = "emptyReturn"
	RuleRawTransactionControl             RuleID = "rawTransactionControl"
	RuleDeferredUpdate                    RuleID = "deferredUpdate"
	RuleMemoryUniqueIndexUpdate           RuleID = "memoryUniqueIndexUpdate"
	RuleInSubQuery                        RuleID = "inSubQuery"
	RuleVarcharSize                       RuleID = "varcharSize"
	RuleColumnInsert                      RuleID = "columnInsert"
	RulePostgreLabelGotoLevel             RuleID = "postgreLabelGotoLevel"
	RuleDateIntoString                    RuleID = "dateIntoString"
	RuleEmptyStringDate                   RuleID = "emptyStringDate"
	RuleVarUseAfterCursor                 RuleID = "varUseAfterCursor"
	RuleExcessProcParams                  RuleID = "excessProcParams"
	RuleDuplicateOutputVariable           RuleID = "duplicateOutputVariable"
	RuleUseOnlyDeclaredCursors            RuleID = "useOnlyDeclaredCursors"
	RuleCursorFetchArguments              RuleID = "cursorFetchArguments"
	RuleUsageVarInSameSelect              RuleID = "usageVarInSameSelect"
	RuleVarAssignInUpdate                 RuleID = "varAssignInUpdate"
	RuleStatementsWithJoinsRequireAliases RuleID = "statementsWithJoinsRequireAliases"
	RuleUseFuncInIndCol                   RuleID = "useFuncInIndCol"
	RuleIsNullSameTypes                   RuleID = "isNullSameTypes"
	RuleDiffTypesComparison               RuleID = "diffTypesComparison"
	RuleFloatToStringConvert              RuleID = "floatToStringConvert"
	RuleSelectAfterSetRowcount            RuleID = "selectAfterSetRowcount"
	RuleAliasWhenUsingUnion               RuleID = "aliasWhenUsingUnion"
	RuleTableExistsInMetadata             RuleID = "tableExistsInMetadata"
	RuleViewUsageInServerCode             RuleID = "viewUsageInServerCode"
)

const (
	SeverityDeployStopper = 1
	SeverityPostgreReq    = 2
	SeverityFineCode      = 3

	MaxJoinsAllowed      = 12
	MaxProcParamsAllowed = 90
)

var (
	// readHints - для SELECT и вспомогательных таблиц в UPDATE/DELETE
	readHints = []string{
		"M_INDEX",
		"M_NOLOCK_INDEX",
		"M_READPAST_INDEX",
		"M_HOLDLOCK_INDEX",
		"M_P_READPAST_INDEX",
		"M_P_HOLDLOCK_INDEX",
	}
	// deleteHints - для целевой таблицы в DELETE
	deleteHints = []string{
		"M_ROWLOCK_INDEX",
		"M_ROWLOCK_READPAST_INDEX",
		"M_P_ROWLOCK_INDEX",
		"M_P_ROWLOCK_READPAST_INDEX",
	}
	// updateHints - для целевой таблицы в UPDATE
	updateHints = []string{
		"M_UPDLOCK_INDEX",
		"M_UPDLOCK_READPAST_INDEX",
		"M_P_UPDLOCK_INDEX",
		"M_P_UPDLOCK_READPAST_INDEX",
	}

	forceOrderMacros = []string{
		"M_FORCEORDER",
		"M_FORCEORDER_NOSPOOL",
		"M_FORCEORDER_FAST",
		"M_FORCEORDER_WO_LOOPJOIN",
		"M_FORCEORDER_WO_LOOPJOIN_NOSPOOL",
	}

	// forceOrderMacrosLower — предвычисленные lowercase-имена forceOrderMacros
	// для сравнения через findKeywordPosition в hasConditionEnded (без ToLower
	// на каждый вызов).
	forceOrderMacrosLower = func() []string {
		out := make([]string, len(forceOrderMacros))
		for i, macro := range forceOrderMacros {
			out[i] = strings.ToLower(macro)
		}
		return out
	}()

	allowedTableHints = []string{
		"M_INDEX",
		"M_NOLOCK_INDEX",
		"M_ROWLOCK_INDEX",
		"M_ROWLOCK_READPAST_INDEX",
		"M_READPAST_INDEX",
		"M_UPDLOCK_INDEX",
		"M_UPDLOCK_READPAST_INDEX",
		"M_HOLDLOCK_INDEX",
		"M_P_ROWLOCK_INDEX",
		"M_P_ROWLOCK_READPAST_INDEX",
		"M_P_READPAST_INDEX",
		"M_P_UPDLOCK_INDEX",
		"M_P_UPDLOCK_READPAST_INDEX",
		"M_P_HOLDLOCK_INDEX",
		"M_FORCESEEK_INDEX",
		"M_ROWLOCK_FORCESEEK_INDEX",
		"M_UPDLOCK_FORCESEEK_INDEX",
	}
)

// beginKeywordRe находит ключевое слово BEGIN (case-insensitive) для обрезки условия IF
var beginKeywordRe = regexp.MustCompile(`(?i)\s+begin`)

// selectAllRe находит SELECT * (с любыми пробелами между SELECT и *)
var selectAllRe = regexp.MustCompile(`(?i)\bselect\s+\*`)

// truncateTblRe находит TRUNCATE TABLE и имя таблицы (включая схему dbo.table)
var truncateTblRe = regexp.MustCompile(`(?i)\btruncate\s+table\s+(\S+)`)

// nullComparisonBinaryRe ищет сравнения вида: expr =/<>/<=/>=/</>  NULL (не IS NULL / IS NOT NULL)
var nullComparisonBinaryRe = regexp.MustCompile(`(?i)(?:^|[^a-zA-Z_])((?:=|<>|!=|<=|>=|<|>)\s*null\b|\bnull\s*(?:=|<>|!=|<=|>=|<|>))`)

// nullParamDefaultRe соответствует строкам объявления параметра или переменной с дефолтом = null:
// @Name   DSTYPE = null,   или   @Name DSTYPE = null,   или   @Name varchar(20) = null,
// Направление выходного параметра задаётся синонимами out/output (как и при разборе
// направлений exec-аргументов, см. isSQLKeywordNotType в review_helpers.go). Пропуск действует, только
// если объявление завершает строку: якорь $ допускает хвост из запятой и пробелов
// (строчный комментарий удалён stripLineComments до проверки); варианты вида
// "= null out)" или несколько параметров в одной строке не покрываются —
// в корпусе FA таких вхождений нет.
var nullParamDefaultRe = regexp.MustCompile(`(?i)@\w+\s+\w+(?:\s*\([^)]*\))?\s*=\s*null\s*(?:out(?:put)?\s*)?,?\s*$`)

// nullSelectAssignRe соответствует строкам присвоения в SELECT: @Var = null  или  @Var = null,
// (без объявления типа — это continuation-строка многострочного SELECT @var = ...)
// Также матчит "select @Var = null" — однострочный SELECT-assignment.
var nullSelectAssignRe = regexp.MustCompile(`(?i)^\s*(?:select\s+)?@\w+\s*=\s*null\s*,?\s*$`)

// nullComparisonInRe ищет IN (..., NULL, ...) или IN (NULL)
var nullComparisonInRe = regexp.MustCompile(`(?i)\bin\s*\([^)]*\bnull\b[^)]*\)`)

// modifyOutProcInsertRe, modifyOutProcUpdateRe, modifyOutProcDeleteRe, modifyOutProcTruncateRe —
// регулярки для детектирования DML-операторов и цели.
var (
	modifyOutProcInsertRe   = regexp.MustCompile(`(?i)^\s*insert\s+(?:into\s+)?((?:` + sqlparser.IdentSegmentPattern + `)(?:\s*\.\s*` + sqlparser.IdentSegmentPattern + `)*)`)
	modifyOutProcUpdateRe   = regexp.MustCompile(`(?i)^\s*update\s+((?:` + sqlparser.IdentSegmentPattern + `)(?:\s*\.\s*` + sqlparser.IdentSegmentPattern + `)*)`)
	modifyOutProcDeleteRe   = regexp.MustCompile(`(?i)^\s*delete\s+(?:from\s+)?((?:` + sqlparser.IdentSegmentPattern + `)(?:\s*\.\s*` + sqlparser.IdentSegmentPattern + `)*)`)
	modifyOutProcTruncateRe = regexp.MustCompile(`(?i)^\s*truncate\s+table\s+((?:` + sqlparser.IdentSegmentPattern + `)(?:\s*\.\s*` + sqlparser.IdentSegmentPattern + `)*)`)
)

// sqlKeywordsMap — ключевые слова SQL, которые не должны считаться ссылками на столбцы.
var sqlKeywordsMap = map[string]bool{
	"select": true, "from": true, "where": true, "and": true, "or": true,
	"not": true, "null": true, "case": true, "when": true, "then": true,
	"else": true, "end": true, "is": true, "in": true, "like": true,
	"between": true, "as": true, "top": true, "distinct": true, "all": true,
	"join": true, "inner": true, "left": true, "right": true, "outer": true,
	"full": true, "cross": true, "on": true, "group": true, "order": true,
	"by": true, "having": true, "union": true, "insert": true, "into": true,
	"values": true, "update": true, "set": true, "delete": true, "output": true,
	"option": true, "with": true, "exists": true, "while": true, "begin": true,
	"if": true, "return": true, "declare": true, "create": true, "proc": true,
	"procedure": true, "go": true, "print": true, "exec": true, "execute": true,
	"cast": true, "convert": true, "desc": true, "asc": true,
	// Datepart abbreviations for DATEADD/DATEDIFF/DATENAME/DATEPART
	"dd": true, "dw": true, "dy": true, "qq": true, "q": true,
	"mm": true, "m": true, "yy": true, "yyyy": true, "wk": true,
	"ww": true, "hh": true, "mi": true, "n": true, "ss": true,
	"s": true, "ms": true, "mcs": true, "ns": true,
}

// sqlDataTypesMap — встроенные типы данных SQL Server, которые не должны считаться ссылками на столбцы.
var sqlDataTypesMap = map[string]bool{
	"int": true, "bigint": true, "smallint": true, "tinyint": true,
	"varchar": true, "nvarchar": true, "char": true, "nchar": true,
	"text": true, "ntext": true, "image": true,
	"datetime": true, "smalldatetime": true, "date": true, "time": true,
	"datetime2": true, "datetimeoffset": true,
	"decimal": true, "numeric": true, "float": true, "real": true,
	"money": true, "smallmoney": true, "bit": true,
	"binary": true, "varbinary": true, "uniqueidentifier": true,
	"xml": true, "sql_variant": true, "cursor": true, "table": true,
	"timestamp": true, "rowversion": true,
}

// sqlFunctionsMap — встроенные функции SQL, которые не должны считаться ссылками на столбцы.
var sqlFunctionsMap = map[string]bool{
	"isnull": true, "count": true, "sum": true, "max": true, "min": true,
	"avg": true, "convert": true, "cast": true, "substring": true, "len": true,
	"upper": true, "lower": true, "abs": true, "datediff": true, "dateadd": true,
	"getdate": true, "replace": true, "rtrim": true, "ltrim": true,
	"coalesce": true, "charindex": true, "left": true, "right": true,
	"replicate": true, "space": true, "datename": true, "datepart": true,
	"year": true, "month": true, "day": true, "round": true, "floor": true,
	"ceiling": true, "power": true, "sqrt": true, "sign": true,
	"row_number": true, "rank": true, "dense_rank": true,
	"identity": true, "scope_identity": true, "nullif": true,
}

// sqlMacrosMap — Diasoft макросы (M_*), которые не должны считаться ссылками на столбцы.
var sqlMacrosMap = map[string]bool{
	"m_forceorder": true, "m_forceorder_nospool": true, "m_forceorder_fast": true,
	"m_forceorder_wo_loopjoin": true, "m_forceorder_wo_loopjoin_nospool": true,
	"m_keepplan":     true,
	"m_with_rowlock": true, "m_p_with_rowlock": true,
	"m_delete_ptable":            true,
	"m_delete_ptable_spid_index": true,
	"m_delete_ptable_index":      true,
	"m_businesslog_checkpoint":   true,
	"m_log_table":                true,
	"m_index":                    true, "m_nolock_index": true, "m_readpast_index": true,
	"m_holdlock_index": true, "m_p_readpast_index": true, "m_p_holdlock_index": true,
	"m_rowlock_index": true, "m_rowlock_readpast_index": true,
	"m_p_rowlock_index": true, "m_p_rowlock_readpast_index": true,
	"m_updlock_index": true, "m_updlock_readpast_index": true,
	"m_p_updlock_index": true, "m_p_updlock_readpast_index": true,
}

type Finding struct {
	Rule             RuleID `json:"rule"`
	Severity         int    `json:"severity"`
	Message          string `json:"message"`
	File             string `json:"file"`
	Line             int    `json:"line,omitempty"`
	Object           string `json:"object,omitempty"`
	CurrentProductID int64  `json:"current_product_id,omitempty"`
	TargetProductID  int64  `json:"target_product_id,omitempty"`
	// LineInOriginalSpace — служебный признак (не сериализуется): Line уже
	// указывает строку исходного файла (до replaceMacros), центральный ремап
	// mapExpandedLineToOriginal такие findings пропускает — для строк,
	// вырезанных stripMacroDeclarations, обратного отображения в SourceMap нет.
	LineInOriginalSpace bool `json:"-"`
}

type Summary struct {
	Total      int            `json:"total"`
	ByRule     map[RuleID]int `json:"by_rule,omitempty"`
	BySeverity map[int]int    `json:"by_severity,omitempty"`
}

type Result struct {
	AnalyzedFile string    `json:"analyzed_file"`
	Summary      Summary   `json:"summary"`
	Findings     []Finding `json:"findings"`
}

// BatchError — ошибка обработки одного файла в пакетном режиме.
type BatchError struct {
	Code    string `json:"code"`
	Message string `json:"message"`
}

// BatchFileResult — результат обработки одного файла пакета.
type BatchFileResult struct {
	File    string      `json:"file"`
	Status  string      `json:"status"`
	Count   int         `json:"count"`
	Summary Summary     `json:"summary"`
	Error   *BatchError `json:"error,omitempty"`
}

// BatchResult — агрегированный результат пакетного review.
type BatchResult struct {
	Total     int
	Succeeded int
	Failed    int
	Summary   Summary
	Findings  []Finding
	Files     []BatchFileResult
}

// BatchHooks — колбэки пакетного прогона: прогресс по файлам, завершение
// файла (для потокового вывода) и прогресс правил внутри файла.
type BatchHooks struct {
	OnFileStart    func(completed, total int, current string)
	OnFileDone     func(file BatchFileResult, result *Result)
	OnRuleProgress func(completed, total int)
}

type Options struct {
	Rules       []RuleID
	MinSeverity int
	// DsinfoID — явный идентификатор профиля dsinfo для разрешения веток
	// чужих продуктов (0 — цепочка env/active, см. dsinfosvc).
	DsinfoID int64
}

type indexedFile struct {
	ID          int64
	Path        string
	RelPath     string
	DsProductID int64
	// DsProductBranchID — ветка файла (files.ds_product_branch_id; 0 = NULL,
	// product-scope).
	DsProductBranchID int64
}

type tableIndexCandidate struct {
	Name   string
	Fields []string
	// IsUnique — признак уникальности индекса: sql_index_definitions.is_unique
	// для SQL-определений, index_type IN (2, 3) для API-таблиц (оба вида дают
	// уникальный индекс в целевой БД).
	IsUnique bool
}

type tableFromClause struct {
	TableName string
	Alias     string
	Hint      string // Извлеченный хинт индекса
	IndexName string // Имя индекса из M_*_INDEX(...)
	// ScopeText — нижний регистр текста области фильтрации (весь оператор или
	// тело derived table), из которого берутся WHERE/ON-условия для этой таблицы.
	// Пусто — область не определена (устаревший вызов), используется весь оператор.
	ScopeText string
	// ScopeLen — число таблиц в области фильтрации (для эвристики единственной таблицы).
	ScopeLen int
}

type whereAnalysisResult struct {
	Aliases                  []string
	HasUnqualifiedConditions bool
}

type columnRef struct {
	Table  string
	Column string
}

type tableRef struct {
	Name string
	Line int
}

type procedureRef struct {
	Name string
	Line int
}

type updateAssignment struct {
	Target     string
	Expression string
}

type updateSetStatement struct {
	TargetTable string
	TargetAlias string
	Assignments []updateAssignment
	FromClause  string
}

type insertSelectStatement struct {
	TargetTable       string
	TargetColumns     []string
	SelectExpressions []string
	FromClause        string
}

type selectAssignment struct {
	TargetVariable string
	Expression     string
}

type selectAssignStatement struct {
	Assignments []selectAssignment
	FromClause  string
}

type fetchIntoStatement struct {
	CursorName string
	Variables  []string
}

type cursorDeclaration struct {
	CursorName        string
	SelectExpressions []string
	FromClause        string
	// CTETables — CTE-имена из преамбулы WITH запроса курсора (имя -> источник).
	CTETables map[string]string
	// Line — номер строки DECLARE/__DECLARE_CURSOR__ (1-based) в expanded-тексте;
	// при переобъявлении курсора каждая жизнь сопоставляется по позиции.
	Line int
}

// fetchStatement — оператор FETCH ... INTO со спаном строк: LineStart — строка
// FETCH, LineEnd — последняя строка, реально давшая переменную (строки-границы
// и не-переменные строки в спан не входят).
type fetchStatement struct {
	CursorName string
	Variables  []string
	LineStart  int
	LineEnd    int
}

type deallocateStatement struct {
	CursorName string
	Line       int
}

type stmtWithOffset struct {
	stmt   string
	offset int
}

type statementRange struct {
	Text     string
	StartPos int
}

// funcColumnRef — ссылка на столбец внутри вызова функции.
type funcColumnRef struct {
	funcName string
	column   string
	alias    string
}

// comparisonExpr — пара операндов и оператор сравнения.
type comparisonExpr struct {
	left  string
	right string
	op    string
}

// deletePtableCall представляет вызов макроса M_DELETE_PTABLE*.
type deletePtableCall struct {
	TableName string
	IndexName string
	MacroName string
	Line      int
}
