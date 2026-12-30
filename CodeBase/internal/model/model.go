package model

import "time"

// File файл проекта
type File struct {
	ID          int64
	ScanRunID   int64
	DsProductID int64
	Path        string
	RelPath     string
	Extension   string
	SizeBytes   int64
	HashSHA256  string
	ModifiedAt  time.Time
	Encoding    string
	Language    string
	CreatedAt   time.Time
	UpdatedAt   time.Time
}

// ReportForm отчётная форма TPR/RPT
type ReportForm struct {
	ID         int64
	FileID     int64
	ReportName string
	ReportType string
	FormName   string
	FormClass  string
	LineStart  int
	LineEnd    int
}

// ReportField поле отчёта
type ReportField struct {
	ID           int64
	ReportFormID int64
	FieldName    string
	SourceName   string
	FormatMask   string
	Options      []string
	LineNumber   int
	RawText      string
}

// ReportParam параметр отчёта
type ReportParam struct {
	ID            int64
	ReportFormID  int64
	ParamName     string
	ParamKind     string
	ComponentType string
	DataType      string
	LookupForm    string
	LookupTable   string
	LookupColumn  string
	KeyColumn     string
	Required      bool
	DefaultValue  string
	LineNumber    int
	RawText       string
}

// VBFunction VBScript функция/процедура из RPT
type VBFunction struct {
	ID           int64
	ReportFormID int64
	FunctionName string
	FunctionType string
	Signature    string
	BodyText     string
	LineStart    int
	LineEnd      int
	BodyHash     string
}

// SQLProcedure SQL-процедура или скрипт
type SQLProcedure struct {
	ID          int64
	FileID      int64
	ProcName    string
	Params      []SQLParam
	LineStart   int
	LineEnd     int
	BodyHash    string
	Description string // header-описание из блок-комментария после декларации (очищенное, ≤ 8 КБ)
}

// SQLParam параметр SQL-процедуры
type SQLParam struct {
	Name         string
	Type         string
	Direction    string // in, out, inout
	DefaultValue string // значение по умолчанию (например, "null", "0", "'19000101'")
}

type SQLProcedureCall struct {
	CallerName string
	CalleeName string
	LineNumber int
}

// SQLTable таблица в SQL
type SQLTable struct {
	ID          int64
	FileID      int64
	TableName   string
	Context     string // select, insert, update, delete, unknown
	IsTemporary bool
	LineNumber  int
	ColNumber   int
}

// SQLColumn поле таблицы в SQL
type SQLColumn struct {
	ID         int64
	FileID     int64
	TableName  string
	ColumnName string
	LineNumber int
	ColNumber  int
}

// SQLColumnDefinition определение поля таблицы из CREATE TABLE
type SQLColumnDefinition struct {
	ID             int64
	FileID         int64
	TableName      string
	ColumnName     string
	DataType       string
	DefinitionKind string
	LineNumber     int
	ColumnOrder    int
}

// SQLRegTable регистрация таблицы продукта в реестре __REG_TABLE_NAME__
// (DB/ProductTable.sql)
type SQLRegTable struct {
	ID         int64
	FileID     int64
	Name       string
	LineNumber int
}

// SQLIndexDefinition определение индекса обычной SQL-таблицы.
type SQLIndexDefinition struct {
	ID             int64
	FileID         int64
	TableName      string
	IndexName      string
	IndexFields    string
	IndexType      string
	IsUnique       bool
	DefinitionKind string
	LineNumber     int
}

// SQLIndexDefinitionField поле индекса обычной SQL-таблицы.
type SQLIndexDefinitionField struct {
	ID              int64
	TableIndexID    int64
	ParentIndexName string
	ParentTableName string
	FieldName       string
	FieldOrder      int
	LineNumber      int
}

// PASUnit Pascal/Delphi юнит
type PASUnit struct {
	ID                 int64
	FileID             int64
	UnitName           string
	InterfaceUses      []string
	ImplementationUses []string
	LineStart          int
	LineEnd            int
}

// PASClass класс Pascal/Delphi
type PASClass struct {
	ID          int64
	FileID      int64
	UnitID      int64
	ClassName   string
	ParentClass string
	DFMFormID   int64
	LineStart   int
	LineEnd     int
}

// PASMethod метод класса
type PASMethod struct {
	ID         int64
	FileID     int64
	ClassID    int64
	ClassName  string // имя класса для привязки после сохранения
	UnitID     int64
	MethodName string
	Signature  string
	Visibility string
	LineNumber int
}

// PASField поле класса
type PASField struct {
	ID             int64
	FileID         int64
	ClassID        int64
	ClassName      string // имя класса для привязки после сохранения
	FieldName      string
	FieldType      string
	DFMComponentID int64
	Visibility     string
	LineNumber     int
}

// SQLFragment SQL-фрагмент в PAS/JS коде
type SQLFragment struct {
	ID         int64
	FileID     int64
	MethodID   int64
	ClassName  string
	MethodName string
	QueryText  string
	QueryHash  string
	Context    string // method, property, global
	LineNumber int
}

type QueryFragment struct {
	ID               int64
	FileID           int64
	ParentType       string
	ParentID         int64
	ComponentName    string
	ComponentType    string
	QueryText        string
	QueryHash        string
	TablesReferenced []string
	Context          string
	LineNumber       int
	LineEnd          int
}

// JSFunction JavaScript функция
type JSFunction struct {
	ID           int64
	FileID       int64
	FunctionName string
	Signature    string
	LineStart    int
	LineEnd      int
	ScenarioType string // 'instrument_model', 'mass_operation', 'utility'
	ParentObject string // "ConsCredit", "Instrument", "Sys"
}

// JSScriptObject скриптовый объект (ConsCredit, Sys, Instrument)
type JSScriptObject struct {
	Name string
	Type string
}

// JSProcedureCall вызов хранимой процедуры из JS
type JSProcedureCall struct {
	ObjectName string
	ProcName   string
	LineNumber int
}

// JSQueryCall вызов SQL-запроса из JS
type JSQueryCall struct {
	ObjectName string
	QueryText  string
	LineNumber int
}

// JSConstant константа JS
type JSConstant struct {
	ID         int64
	FileID     int64
	Name       string
	Value      string
	LineNumber int
}

// SMFInstrument модель финансовой операции из SMF
type SMFInstrument struct {
	ID             int64
	FileID         int64
	InstrumentName string
	Brief          string
	DealObjectID   int64
	DsModuleID     int64
	StartState     string
	ScenarioType   string                   // 'instrument_model', 'mass_operation'
	States         []map[string]interface{} // JSONB: [{name, sys_name, state_type}]
	Actions        []map[string]interface{} // JSONB: [{name, sys_name, prop_val, priority}]
	Accounts       []map[string]interface{} // JSONB: [{type, mask}]
}

// DFMForm DFM форма
type DFMForm struct {
	ID        int64
	FileID    int64
	FormName  string
	FormClass string
	Caption   string
	LineStart int
	LineEnd   int
}

// DFMComponent компонент DFM формы
type DFMComponent struct {
	ID            int64
	FileID        int64
	FormID        int64
	FormName      string
	ComponentName string
	ComponentType string
	ParentName    string
	Caption       string
	LineStart     int
	LineEnd       int
}

// DFMQuery SQL-запрос в DFM
type DFMQuery struct {
	ID            int64
	FileID        int64
	FormID        int64
	ComponentName string
	ComponentType string
	QueryText     string
	LineNumber    int
	MethodName    string
	MethodLine    int
}

// HDefine Определение из H-файла
type HDefine struct {
	ID          int64
	FileID      int64
	DefineName  string
	DefineValue string
	DefineType  string // const, macro, include, comment
	LineNumber  int
}

// Relation Связь между сущностями
type Relation struct {
	ID           int64
	SourceType   string
	SourceID     int64
	TargetType   string
	TargetID     int64
	RelationType string // calls_procedure, references_table, selects_from, inserts_into, updates, deletes_from, executes_query, builds_query
	Confidence   string // ast, token, regex
	LineNumber   int
}

// IncludeDirective Директива include
type IncludeDirective struct {
	ID             int64
	FileID         int64
	IncludePath    string
	ResolvedFileID int64
	LineNumber     int
}

// IncludeRef Ссылка на include в исходном тексте
type IncludeRef struct {
	IncludePath string
	LineNumber  int
}

// Symbol Унифицированный символ для поиска
type Symbol struct {
	ID         int64
	FileID     int64
	SymbolName string
	SymbolType string // procedure, function, class, method, table, variable, define
	EntityType string // sql, pas, js, h, dfm
	EntityID   int64
	LineNumber int
	SQLContext string
	Signature  string
	// OwnerName — материализованный ключ владельца (класс для method, класс
	// родительской формы для component, '' для остальных типов). Заполняется
	// индексатором без преобразований; санитизация — в store при вставке.
	OwnerName string
}

// RunPhase — фаза прогона для прогресс-репортера (change progress-phase-sectioning).
type RunPhase string

const (
	// RunPhaseDefault — фаза выводится из Stage: непустая Stage — подготовительная
	// стадия (preparing), пустая — обход файлов (indexing).
	RunPhaseDefault RunPhase = ""
	// RunPhasePostProcessing — пост-обработка после обхода файлов.
	RunPhasePostProcessing RunPhase = "post-processing"
	// RunPhaseFinalizing — фиксация итога scan run и обновление статистики планировщика.
	RunPhaseFinalizing RunPhase = "finalizing"
)

// SubstageID — имя под-стадии пост-обработки из канонического списка режима прогона.
type SubstageID string

// SubstageTiming — тайминг под-стадии пост-обработки в финальном отчёте.
type SubstageTiming struct {
	ID   SubstageID
	Ms   int64
	Note string // исход решения (LSA) либо отметка о невыполнявшейся под-стадии
}

// ScanStats Статистика сканирования
type ScanStats struct {
	FilesScanned     int
	FilesIndexed     int
	FilesUpdated     int
	FilesAdded       int
	FilesDeleted     int
	SQLFiles         int
	PASFiles         int
	JSFiles          int
	HFiles           int
	DFMFiles         int
	SMFFiles         int
	TPRFiles         int
	RPTFiles         int
	Procedures       int
	Tables           int
	Columns          int
	Units            int
	Classes          int
	Methods          int
	PASFields        int
	JSFunctions      int
	SMFInstruments   int
	Forms            int
	Defines          int
	ReportFields     int
	ReportParams     int
	VBFunctions      int
	QueryFragments   int
	Relations        int
	Errors           int
	PostProcessed    int
	PreFilteredFiles int // файлы, пропущенные по mtime+size pre-filter (Update only)
	EncodingRefined  int // файлы, у которых детекция по содержимому изменила кодировку относительно карты расширений
	XMLSkipped       int // XML-файлы, корректно пропущенные парсером DSArchitect (неизвестный/несогласованный корень, message/fasdocument)
	XMLFiles         int
	APIContracts     int
	APIParams        int
	APITables        int
	APITableFields   int
	APITableIndexes  int
	MDFiles          int
	YAMLFiles        int
	LSTFiles         int // .lst-файлы, обработанные индексатором (канонические и ld_*; сущности — только ModuleTableInMemory.lst)
	INCFiles         int // .inc-файлы, индексируемые PAS-пайплайном (unit-less фрагменты; сущности — под псевдо-юнитом)
	SpecConfigs      int
	SpecCapabilities int
	SpecRequirements int
	SpecScenarios    int
	SpecUsecases     int
	SpecChanges      int
	SpecChangeDeltas int
	SpecCodeMentions int

	// Тайминги стадий пайплайна (миллисекунды).
	WalkSaveMs    int64 // wall-clock: фактическое начало walk → завершение walk+save
	SaveMs        int64 // суммарное время воркеров в saveFile (per-worker Σ)
	ParseMs       int64 // суммарное время воркеров в processFile (per-worker Σ)
	ProcessMs     int64 // wall-clock: завершение walk+save → завершение пула (Update only; 0 для Init)
	PostProcessMs int64 // wall-clock: пост-обработка relations, включая параллельные под-стадии

	// Тайминги подготовительных фаз до walk (change update-startup-visibility):
	// суммарно атрибутируют «тихое окно» между стартом прогона и первым
	// кадром счётчиков.
	DiscoveryMs int64 // discovery git-источников: детекция + upsert'ы + backfill привязок
	SafetyNetMs int64 // safety-net дублей поколений файлов (update only)
	StateLoadMs int64 // загрузка предыдущего состояния файлов (update only)
	PrepMiscMs  int64 // прочие подготовительные шаги: db connect, схема (InitSchema в cmd), scan run
	PrepPathsMs int64 // нормализация относительных путей: канонизация --files + backfill rel_path (update only)

	// Тайминги завершения прогона (change progress-phase-sectioning).
	FinalizingMs  int64 // фаза финализации: фиксация scan run + ANALYZE + VACUUM churn-таблиц
	VacuumMs      int64 // длительность VACUUM (ANALYZE) churn-таблиц — входит в FinalizingMs, отдельного тайминга верхнего уровня нет (change reduce-incremental-update-dead-tuples)
	TotalMs       int64 // длительность прогона: старт (баннер) → завершение финализации
	UnaccountedMs int64 // TotalMs минус сумма таймингов верхнего уровня

	// Пиковое потребление памяти прогона (change indexer-memory-footprint):
	// целые MiB; HeapAlloc — живая куча, Sys — память, полученная runtime у ОС.
	// MemIndexing* — к концу фазы индексации (до пост-обработки), MemPeak* —
	// за прогон, MemPeakAt — метка момента пика (фаза[/активные под-стадии]).
	// Нули — проба не запускалась (тесты без пайплайна).
	MemIndexingHeapMB int
	MemIndexingSysMB  int
	MemPeakHeapMB     int
	MemPeakSysMB      int
	MemPeakAt         string

	// Состояние прогресса прогона (change progress-phase-sectioning).
	Phase              RunPhase         // текущая фаза: post-processing / finalizing; "" — preparing либо indexing по Stage; в возвращённом ScanStats — finalizing
	PostDone           int              // k: завершённые под-стадии пост-обработки
	PostTotal          int              // N: число под-стадий пост-обработки в режиме прогона
	PostRunning        []SubstageID     // активные под-стадии в каноническом порядке; читателям снапшота — только чтение
	PostDetail         string           // деталь активной под-стадии с собственными шагами (LSA)
	HashUnchangedFiles int              // файлы, пропущенные по совпавшему хешу содержимого (Update only)
	PostSubstageMs     []SubstageTiming // тайминги под-стадий в каноническом порядке (только финальный отчёт)

	// Stage — текущая деталь фазы для прогресс-репортера: подготовительная
	// стадия ("preparing: git detection 1/4"), шаг под-стадии пост-обработки
	// или шаг финализации ("scan run", "analyze"). Пусто — деталь не активна.
	Stage string
}

// APIBusinessObject бизнес-объект DSArchitect.
type APIBusinessObject struct {
	ID             int64
	FileID         int64
	BusinessObject string
	ModuleName     string
	LineStart      int
	LineEnd        int
}

// APIContract XML-контракт сервиса/события/подписки.
type APIContract struct {
	ID                int64
	FileID            int64
	BusinessObjectID  int64
	BusinessObject    string
	ContractName      string
	ContractKind      string // service, event, used_service, callback_event
	ObjectTypeID      int
	ObjectNameID      int64
	APIVersion        int
	ArchApproval      int
	Implemented       bool
	InternalUse       bool
	Deprecated        bool
	IsExternal        bool
	OwnerModule       string
	UsedObjectName    string
	UsedModuleSysName string
	ShortDescription  string
	FullDescription   string
	LineStart         int
	LineEnd           int
}

// APIContractParam параметр контракта.
type APIContractParam struct {
	ID            int64
	ContractID    int64
	Direction     string // input, output, context
	ParamName     string
	PrmSubObject  string
	TypeName      string
	Required      bool
	RusName       string
	Description   string
	WsParamName   string
	ParamOrder    int
	IsVirtualLink bool
	LineNumber    int
}

// APIContractTable табличный параметр контракта.
type APIContractTable struct {
	ID          int64
	ContractID  int64
	Direction   string // input, output
	TableName   string
	WsParamName string
	Required    bool
	RusName     string
	Description string
	ParamOrder  int
	LineNumber  int
}

// APIContractTableField поле табличного параметра.
type APIContractTableField struct {
	ID              int64
	ContractTableID int64
	ParentTableName string
	ParentDirection string
	FieldName       string
	TypeName        string
	Required        bool
	RusName         string
	Description     string
	WsParamName     string
	ParamOrder      int
	LineNumber      int
}

// APIBusinessObjectParam standalone param definition из BObject/.../Param.
type APIBusinessObjectParam struct {
	ID             int64
	FileID         int64
	BusinessObject string
	ParamName      string
	PrmSubObject   string
	TypeName       string
	WsParamName    string
	RusName        string
	Description    string
	LineNumber     int
}

// APIBusinessObjectTable standalone table definition из BObject/.../Table.
type APIBusinessObjectTable struct {
	ID             int64
	FileID         int64
	BusinessObject string
	TableName      string
	TypeName       string
	WsParamName    string
	RusName        string
	Description    string
	LineNumber     int
}

// APIBusinessObjectTableField поле standalone API table.
type APIBusinessObjectTableField struct {
	ID              int64
	BusinessTableID int64
	ParentTableName string
	BusinessObject  string
	FieldName       string
	TypeName        string
	WsParamName     string
	RusName         string
	Description     string
	ParamOrder      int
	LineNumber      int
}

// APIBusinessObjectTableIndex индекс standalone API table из BObject/.../Table.
type APIBusinessObjectTableIndex struct {
	ID              int64
	BusinessTableID int64
	ParentTableName string
	BusinessObject  string
	IndexName       string
	IndexFields     string
	IndexType       int
	IsClustered     bool
	LineNumber      int
}

// APIBusinessObjectTableIndexField поле индекса standalone API table.
type APIBusinessObjectTableIndexField struct {
	ID              int64
	TableIndexID    int64
	ParentIndexName string
	ParentTableName string
	BusinessObject  string
	FieldName       string
	FieldOrder      int
	LineNumber      int
}

// APIContractReturnValue коды возврата контракта.
type APIContractReturnValue struct {
	ID          int64
	ContractID  int64
	Value       string
	ReturnType  int
	Description string
	LineNumber  int
}

// APIContractContext context-аргументы контракта.
type APIContractContext struct {
	ID            int64
	ContractID    int64
	ContextName   string
	TypeName      string
	RusName       string
	Description   string
	ContextOrder  int
	ContextValue  string
	IsVirtualLink bool
	LineNumber    int
}

// APIMacroInvocation макросы API_CREATE_PROC/API_INIT_EVENT/API_EXEC и др.
type APIMacroInvocation struct {
	ID            int64
	FileID        int64
	ProcedureName string
	MacroType     string // create_proc, init_event, exec_contract, dispatches_to
	TargetName    string
	TargetKind    string // contract, procedure
	LineNumber    int
	RawText       string
}

// RetCodeEntry — запись о коде возврата из SQL-файла (ReturnCode_Insert, макросы)
type RetCodeEntry struct {
	FileID     int64
	RetCode    int64
	Message    string
	ProcName   string
	ModuleID   int
	IsConstant bool // true если message — имя константы из H-файла (нужен lookup)
	LineNumber int
}

// MemoryTableRecord — декларация «таблица в памяти» из ModuleTableInMemory.lst
// (extension «таблицы в памяти» Diasoft 5NT: секция [<Продукт>] + строка <Таблица>;<Модуль>).
// Признак декларативный: сопоставление с таблицами индекса идёт по имени таблицы,
// ProductName/ModuleName — справочные поля декларации (см. change memory-tables-flag).
type MemoryTableRecord struct {
	FileID      int64
	ProductName string // нормализованный продукт секции (branchkey.NormalizeProduct)
	ModuleName  string // модуль из декларации, как есть
	TableName   string
	LineNumber  int // 1-based по исходным строкам
}

// ==== OpenSpec-артефакты финпродуктов ====

// SpecConfig — профиль продукта: один на openspec-корень (config.yaml)
type SpecConfig struct {
	ID              int64
	FileID          int64
	DsProductID     int64
	RootDir         string
	SchemaName      string
	ProductName     string
	UsecaseLayout   string // scenarios | usecases | business-processes | none
	IDStyle         string // dir | full_path
	CrossRefStyle   string // explicit | notes | inline | mixed
	NormativeLang   string // en | ru
	Traceability    string // html_comment | pageid | none
	HasChanges      bool
	HasAudit        bool
	HasADR          bool
	CoverageMetrics bool
	ContextText     string
}

// SpecCapability — capability из spec.md (или директория-контейнер без spec.md)
type SpecCapability struct {
	ID             int64
	FileID         int64
	SpecConfigID   int64
	DsProductID    int64
	ParentID       int64
	CapabilityName string // slug: полный путь от specs/
	Title          string
	Purpose        string
	Notes          string
	RelatedCode    string
	LSAText        string // агрегированный текст требований и сценариев для LSA (заполняется при загрузке для обучения)
	LineStart      int
	LineEnd        int
	ApiTotal       *int // покрытие из Notes; nil = считать из relations
	ApiCovered     *int
	CodeTotal      *int
	CodeListed     *int
}

// SpecRequirement — блок "### Requirement:" в spec.md
type SpecRequirement struct {
	ID              int64
	FileID          int64
	CapabilityID    int64
	RequirementName string
	BodyText        string
	LineStart       int
	LineEnd         int
	ReqOrder        int
}

// SpecScenario — блок "#### Scenario:" (WHEN/THEN) внутри требования
type SpecScenario struct {
	ID            int64
	FileID        int64
	RequirementID int64
	ScenarioName  string
	GivenText     string
	WhenText      string
	ThenText      string
	LineStart     int
	LineEnd       int
	ScnOrder      int
}

// SpecUsecase — сценарий использования: scenarios/*.md, usecases/**, business-processes/**
type SpecUsecase struct {
	ID             int64
	FileID         int64
	SpecConfigID   int64
	UsecaseName    string
	Title          string
	Description    string
	Actors         string
	Preconditions  string
	Postconditions string
	BusinessValue  string
	Architecture   string
	DataSchema     string
	SourceDir      string // scenarios | usecases | business-processes
	UsecaseKind    string // scenario | usecase | business-process
	PageID         int64  // Confluence pageId
	LineStart      int
	LineEnd        int
}

// SpecUsecaseStep — шаг потока usecase (main | alternative)
type SpecUsecaseStep struct {
	ID         int64
	FileID     int64
	UsecaseID  int64
	FlowKind   string
	StepOrder  int
	StepText   string
	LineNumber int
}

// SpecChange — change-директория (changes/<name>/, активная или архивная); FileID = proposal.md
type SpecChange struct {
	ID           int64
	FileID       int64
	SpecConfigID int64
	ChangeName   string
	Status       string // active | archived
	DirPath      string // путь директории change от корня репо
}

// SpecChangeDelta — delta-требование из секции ## ADDED/MODIFIED/REMOVED Requirements
type SpecChangeDelta struct {
	ID              int64
	FileID          int64
	ChangeID        int64
	Section         string // ADDED | MODIFIED | REMOVED
	CapabilitySlug  string
	RequirementName string
	BodyText        string
	LineStart       int
	LineEnd         int
}

// SpecCodeMention — сырое упоминание код-сущности в тексте спеки (staging для references_code)
type SpecCodeMention struct {
	ID          int64
	FileID      int64
	SourceType  string // spec_capability | spec_requirement | spec_scenario | spec_usecase
	SourceID    int64
	MentionName string
	MentionKind string // procedure | api | table | form | smf | method | unknown
	LineNumber  int
	// ProductID — продукт файла спеки (files.ds_product_id), 0 если не определён;
	// BranchID — ветка файла спеки (files.ds_product_branch_id), 0 если не определена.
	// Вместе образуют scope приоритетного резолва упоминаний (своя ветка/продукт
	// важнее чужих; копии других веток того же продукта исключаются).
	ProductID int64
	BranchID  int64
}

// SpecVocabTerm — термин словаря полнотекстового слоя (LSA)
type SpecVocabTerm struct {
	ID         int
	Generation string
	Term       string
	DocFreq    int
	IDF        float64
}

// SpecEmbedding — LSA-вектор документа (embed_level="spec" → capability)
type SpecEmbedding struct {
	ID          int
	Generation  string
	SpecID      int64
	EmbedLevel  string
	EmbedText   string
	Embedding   []float64
	EmbedMethod string
	EmbedDim    int
}

// DescEmbedding — LSA-вектор документа корпуса описаний (процедуры/контракты)
type DescEmbedding struct {
	ID          int
	Generation  string
	EntityType  string // procedure | contract
	EntityID    int64
	EmbedText   string
	Embedding   []float64
	EmbedMethod string
	EmbedDim    int
}
