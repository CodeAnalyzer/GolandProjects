package mcp

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"sort"
	"strings"
	"time"

	mcpsdk "github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/codebase/internal/config"
	"github.com/codebase/internal/store"
)

// RunStdio запускает минимальный MCP JSON-RPC сервер поверх stdin/stdout.
// stdout используется только для protocol-сообщений.
// logger — опциональный логгер для записи длительности каждого tool-вызова; nil отключает логирование.
func RunStdio(serverVersion string, profile string, logger *log.Logger) error {
	cfg := config.Get()
	if cfg == nil {
		return fmt.Errorf("config not loaded")
	}

	if cfg.MCP.PaginationChunkSize > 0 {
		globalPages = newPageStore(cfg.MCP.PaginationChunkSize)
	}
	globalPages.startGCLoop()
	defer globalPages.stopGCLoop()

	db, err := prepareMCPDatabase(context.Background(), cfg.DB)
	if err != nil {
		return err
	}
	defer db.Close()

	server := mcpsdk.NewServer(&mcpsdk.Implementation{
		Name:    "codebase",
		Version: serverVersion,
	}, nil)

	registry, err := buildToolRegistryForProfile(db, profile)
	if err != nil {
		return err
	}
	registerSDKCoreTools(server, registry, profile, logger)

	// Warm-up probe: фоновый прогрев горячих путей (буферы БД + ленивые
	// LSA/embeddings-кэши) реплеем tool-хендлеров. Решение: без логгера probe
	// не запускается — нефункциональная фоновая нагрузка без наблюдаемости
	// недопустима. Асинхронно: не блокирует хендшейк и первые запросы.
	if logger != nil && warmupEnabled(cfg) {
		go warmupForProfile(context.Background(), profile, registry, logger,
			secOrDefault(cfg.MCP.WarmupTimeoutSec, 60))
	}

	return server.Run(context.Background(), &mcpsdk.StdioTransport{})
}

// warmupEnabled разрешает опциональный параметр warmup_enabled: nil → true.
func warmupEnabled(cfg *config.Config) bool {
	if cfg == nil || cfg.MCP.WarmupEnabled == nil {
		return true
	}
	return *cfg.MCP.WarmupEnabled
}

func prepareMCPDatabase(ctx context.Context, cfg config.DBConfig) (*store.DB, error) {
	db, err := store.NewDB(cfg)
	if err != nil {
		return nil, fmt.Errorf("failed to connect to database: %w", err)
	}
	if err := db.CheckSchemaVersion(ctx); err != nil {
		_ = db.Close()
		// Подсказка «run codebase init/update» входит в саму ошибку
		// CheckSchemaVersion — здесь не дублируется.
		return nil, err
	}
	return db, nil
}

func registerSDKCoreTools(server *mcpsdk.Server, registry map[string]registeredTool, profile string, logger *log.Logger) {
	for _, tool := range registry {
		server.AddTool(&mcpsdk.Tool{
			Name:        tool.Definition.Name,
			Description: tool.Definition.Description,
			InputSchema: tool.Definition.InputSchema,
		}, func(ctx context.Context, req *mcpsdk.CallToolRequest) (*mcpsdk.CallToolResult, error) {
			start := time.Now()

			args, err := decodeSDKToolArgs(req)
			if err != nil {
				logMCPToolCall(logger, profile, tool.Definition.Name, nil, time.Since(start), err)
				return sdkToolErrorResult(err), nil
			}

			cfg := config.Get()
			timeout := timeoutForTool(tool.Definition.Name, cfg)
			if timeout > 0 {
				var cancel context.CancelFunc
				ctx, cancel = context.WithTimeout(ctx, timeout)
				defer cancel()
			}
			result, err := tool.Handler(ctx, args)
			elapsed := time.Since(start)
			logMCPToolCall(logger, profile, tool.Definition.Name, args, elapsed, err)
			if err != nil {
				return sdkToolErrorResult(err), nil
			}
			return sdkToolPagedResult(result)
		})
	}

	registerSDKEmptyFeatures(server)
}

func timeoutForTool(toolName string, cfg *config.Config) time.Duration {
	timeout := secOrDefault(cfg.MCP.QueryTimeoutSec, 30)
	switch toolName {
	case "codebase_review_sql":
		timeout = secOrDefault(cfg.MCP.ReviewTimeoutSec, 120)
	case "codebase_review_sql_batch":
		// Динамический таймаут review_timeout_sec × N применяется внутри
		// handler'а после чтения файла-списка; статическая обёртка отключена
		// (default-ветка дала бы query_timeout_sec = 30с и обрезала пакет).
		timeout = 0
	case "codebase_trc_parse":
		timeout = secOrDefault(cfg.TRC.ParseTimeoutSec, 300)
	case "codebase_rti_parse":
		timeout = secOrDefault(cfg.RTI.ParseTimeoutSec, 300)
	case "codebase_trc_delete", "codebase_trc_prune",
		"codebase_rti_delete", "codebase_rti_prune":
		// Динамический бюджет parse_timeout_sec × N (N — число окончательно
		// удаляемых сессий) применяется внутри handler'а после фазы
		// планирования; статическая обёртка отключена (default-ветка дала бы
		// query_timeout_sec = 30с и обрывала бы удаление больших сессий).
		timeout = 0
	}
	return time.Duration(timeout) * time.Second
}

// sessionWriteTimeout вычисляет динамический бюджет write-инструментов
// удаления/очистки сессий: parse_timeout_sec × max(1, sessions). nil →
// дефолт 300с, явный 0 → 0 (без ограничения), отрицательное значение уже
// отклоняется config.Load. sessions = 0 (пустой план, только декременты)
// трактуется как 1, чтобы не получить «без лимита».
func sessionWriteTimeout(parseTimeoutSec *int, sessions int) time.Duration {
	sec := 300
	if parseTimeoutSec != nil {
		sec = *parseTimeoutSec
	}
	if sec <= 0 {
		return 0
	}
	if sessions < 1 {
		sessions = 1
	}
	return time.Duration(sec) * time.Duration(sessions) * time.Second
}

// trcSessionWriteTimeout — бюджет write-инструментов профиля trc
// (секция [trc] конфига).
func trcSessionWriteTimeout(cfg *config.Config, sessions int) time.Duration {
	var sec *int
	if cfg != nil {
		sec = cfg.TRC.ParseTimeoutSec
	}
	return sessionWriteTimeout(sec, sessions)
}

// rtiSessionWriteTimeout — бюджет write-инструментов профиля rti
// (секция [rti] конфига).
func rtiSessionWriteTimeout(cfg *config.Config, sessions int) time.Duration {
	var sec *int
	if cfg != nil {
		sec = cfg.RTI.ParseTimeoutSec
	}
	return sessionWriteTimeout(sec, sessions)
}

// withSessionWriteBudget оборачивает ctx бюджетом write-фазы; бюджет <= 0 —
// ctx без ограничения (cancel — no-op). Фаза планирования (лёгкий расчёт N
// по метаданным) выполняется до вызова, вне бюджета.
func withSessionWriteBudget(ctx context.Context, budget time.Duration) (context.Context, context.CancelFunc) {
	if budget <= 0 {
		return ctx, func() {}
	}
	return context.WithTimeout(ctx, budget)
}

// reviewBatchTimeout вычисляет динамический таймаут пакетного review:
// review_timeout_sec × files (files — число уникальных файлов после разбора
// списка). Явный 0 (или nil с последующей явной настройкой) — без ограничения.
func reviewBatchTimeout(cfg *config.Config, files int) time.Duration {
	if files <= 0 {
		return 0
	}
	sec := 120
	if cfg != nil {
		sec = secOrDefault(cfg.MCP.ReviewTimeoutSec, 120)
	}
	if sec <= 0 {
		return 0
	}
	return time.Duration(sec) * time.Duration(files) * time.Second
}

// secOrDefault разрешает опциональный таймаут-параметр конфигурации:
// nil → дефолт, явный 0 → 0 («без таймаута»).
func secOrDefault(v *int, def int) int {
	if v == nil {
		return def
	}
	return *v
}

func registerSDKEmptyFeatures(server *mcpsdk.Server) {
	server.AddPrompt(&mcpsdk.Prompt{
		Name: "empty",
	}, func(ctx context.Context, req *mcpsdk.GetPromptRequest) (*mcpsdk.GetPromptResult, error) {
		return &mcpsdk.GetPromptResult{Messages: []*mcpsdk.PromptMessage{}}, nil
	})

	server.AddResource(&mcpsdk.Resource{
		Name: "empty",
		URI:  "file:///empty",
	}, func(ctx context.Context, req *mcpsdk.ReadResourceRequest) (*mcpsdk.ReadResourceResult, error) {
		return &mcpsdk.ReadResourceResult{Contents: []*mcpsdk.ResourceContents{}}, nil
	})
}

func decodeSDKToolArgs(req *mcpsdk.CallToolRequest) (map[string]interface{}, error) {
	args := map[string]interface{}{}
	if req == nil || req.Params == nil || len(req.Params.Arguments) == 0 {
		return args, nil
	}
	if err := json.Unmarshal(req.Params.Arguments, &args); err != nil {
		return nil, fmt.Errorf("invalid tool arguments: %w", err)
	}
	return args, nil
}

// sdkToolPagedResult сериализует value в JSON и применяет пагинацию если ответ превышает лимит.
// rawMCPText возвращается verbatim без маршалинга и без повторной пагинации.
func sdkToolPagedResult(value interface{}) (*mcpsdk.CallToolResult, error) {
	if raw, ok := value.(rawMCPText); ok {
		return &mcpsdk.CallToolResult{
			Content: []mcpsdk.Content{&mcpsdk.TextContent{Text: string(raw)}},
		}, nil
	}
	text, err := toJSONText(value)
	if err != nil {
		return nil, err
	}
	text = globalPages.maybePaginate(text)
	return &mcpsdk.CallToolResult{
		Content: []mcpsdk.Content{&mcpsdk.TextContent{Text: text}},
	}, nil
}

func logMCPToolCall(logger *log.Logger, profile string, toolName string, args map[string]interface{}, duration time.Duration, callErr error) {
	if logger == nil {
		return
	}
	if profile == "" {
		profile = "all"
	}
	status := "success"
	errorText := ""
	if callErr != nil {
		status = "error"
		errorText = strings.Join(strings.Fields(callErr.Error()), " ")
	}
	logger.Printf(
		"profile=%s tool=%s args=%s duration=%s duration_ms=%d status=%s error=%q",
		profile,
		toolName,
		formatToolArgs(args),
		duration.Round(time.Millisecond),
		duration.Milliseconds(),
		status,
		errorText,
	)
}

// maskedToolArgKeys — аргументы, значения которых не должны попадать в лог
// (могут содержать приватные фрагменты SQL/текста).
var maskedToolArgKeys = map[string]struct{}{
	"text": {},
	"sql":  {},
}

// formatToolArgs формирует детерминированное представление всех аргументов
// вызова: ключи отсортированы, пары k:v соединены запятой, значения приватных
// ключей заменены маской. Пустой набор — "-".
func formatToolArgs(args map[string]interface{}) string {
	if len(args) == 0 {
		return "-"
	}
	keys := make([]string, 0, len(args))
	for key := range args {
		keys = append(keys, key)
	}
	sort.Strings(keys)

	parts := make([]string, 0, len(keys))
	for _, key := range keys {
		if _, masked := maskedToolArgKeys[strings.ToLower(key)]; masked {
			parts = append(parts, key+":***")
			continue
		}
		parts = append(parts, key+":"+formatToolArgValue(args[key]))
	}
	return strings.Join(parts, ",")
}

func formatToolArgValue(value interface{}) string {
	switch typed := value.(type) {
	case nil:
		return ""
	case string:
		return typed
	case fmt.Stringer:
		return typed.String()
	}
	if encoded, err := json.Marshal(value); err == nil {
		return string(encoded)
	}
	return fmt.Sprintf("%v", value)
}

func sdkToolErrorResult(err error) *mcpsdk.CallToolResult {
	return &mcpsdk.CallToolResult{
		Content: []mcpsdk.Content{&mcpsdk.TextContent{Text: err.Error()}},
		IsError: true,
	}
}
