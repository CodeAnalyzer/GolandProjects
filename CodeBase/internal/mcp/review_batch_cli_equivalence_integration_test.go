//go:build integration

package mcp

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"runtime"
	"sort"
	"testing"
	"time"

	"github.com/codebase/internal/config"
	"github.com/codebase/internal/store/testutil"
	"github.com/pelletier/go-toml/v2"
)

// TestReviewBatchTool_EquivalenceCLI — один список → CLI `review --files
// --json` и MCP codebase_review_sql_batch дают совпадающие count/items/
// summary/files/meta (task 3.2). CLI запускается подпроцессом собранного
// exe (по образцу profiles_integration_test.go).
func TestReviewBatchTool_EquivalenceCLI(t *testing.T) {
	db := testutil.Open(t)
	dir := t.TempDir()
	paths := seedBatchFiles(t, db, dir, []string{"A.sql", "B.sql", "C.sql"})
	// Частичный успех не проверяем подпроцессом: CLI exit code ненулевой —
	// сравнение по успешному пакету, где stdout валиден и exit 0.
	list := writeBatchList(t, dir, paths)

	cfg := testutil.ConfigFor(t, db)
	cfgFile := filepath.Join(t.TempDir(), "codebase.toml")
	data, err := toml.Marshal(&config.Config{RootPath: dir, DB: cfg})
	if err != nil {
		t.Fatalf("marshal test config: %v", err)
	}
	if err := os.WriteFile(cfgFile, data, 0o644); err != nil {
		t.Fatalf("write test config: %v", err)
	}

	root, err := filepath.Abs(filepath.Join("..", ".."))
	if err != nil {
		t.Fatalf("resolve repository root: %v", err)
	}
	exe := filepath.Join(t.TempDir(), "codebase-batch-equiv")
	if runtime.GOOS == "windows" {
		exe += ".exe"
	}
	buildCtx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	build := exec.CommandContext(buildCtx, "go", "build", "-o", exe, ".")
	build.Dir = root
	if output, err := build.CombinedOutput(); err != nil {
		t.Fatalf("build test binary: %v\n%s", err, output)
	}

	// CLI-прогон: review --files list --json.
	runCtx, runCancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer runCancel()
	cli := exec.CommandContext(runCtx, exe, "review", "--files", list, "--json", "--config", cfgFile)
	var stdout bytes.Buffer
	cli.Stdout = &stdout
	cli.Stderr = &stderrBuf{}
	if err := cli.Run(); err != nil {
		t.Fatalf("cli review: %v\nstdout: %s", err, stdout.String())
	}
	cliEnvelope := readBatchEnvelopeBytes(t, stdout.Bytes(), "cli stdout")

	// MCP-прогон: тот же список через handler с shared db.
	out := filepath.Join(dir, "mcp-out.json")
	registry := buildToolRegistry(db)
	tool, ok := registry["codebase_review_sql_batch"]
	if !ok {
		t.Fatal("codebase_review_sql_batch не зарегистрирован")
	}
	inline, err := tool.Handler(context.Background(), map[string]interface{}{
		"files":       list,
		"output_path": out,
	})
	if err != nil {
		t.Fatalf("mcp handler: %v", err)
	}
	mcpData, err := os.ReadFile(out)
	if err != nil {
		t.Fatalf("read mcp output: %v", err)
	}
	mcpEnvelope := readBatchEnvelopeBytes(t, mcpData, "mcp output")

	// Эквивалентность полей. Порядок findings внутри файла недетерминирован
	// (параллельный rule-раннер runRuleTasks), поэтому items сравниваются
	// канонически — как мультимножество при сохранении группировки по файлам
	// (см. дельту review/batch-review «Эквивалентность MCP-пакета CLI-пакету»).
	if cliEnvelope.Count != mcpEnvelope.Count {
		t.Fatalf("count: cli=%d mcp=%d", cliEnvelope.Count, mcpEnvelope.Count)
	}
	if !reflect.DeepEqual(canonicalItems(cliEnvelope.Items), canonicalItems(mcpEnvelope.Items)) {
		t.Fatalf("items (канонизированные) различаются:\ncli=%s\nmcp=%s", mustJSON(cliEnvelope.Items), mustJSON(mcpEnvelope.Items))
	}
	if !reflect.DeepEqual(fileGroupOrder(cliEnvelope.Items), fileGroupOrder(mcpEnvelope.Items)) {
		t.Fatalf("группировка items по файлам различается: cli=%v mcp=%v",
			fileGroupOrder(cliEnvelope.Items), fileGroupOrder(mcpEnvelope.Items))
	}
	if !reflect.DeepEqual(cliEnvelope.Summary, mcpEnvelope.Summary) {
		t.Fatalf("summary различаются: cli=%#v mcp=%#v", cliEnvelope.Summary, mcpEnvelope.Summary)
	}
	if !reflect.DeepEqual(cliEnvelope.Files, mcpEnvelope.Files) {
		t.Fatalf("files различаются: cli=%#v mcp=%#v", cliEnvelope.Files, mcpEnvelope.Files)
	}
	if !reflect.DeepEqual(cliEnvelope.Meta, mcpEnvelope.Meta) {
		t.Fatalf("meta различаются: cli=%#v mcp=%#v", cliEnvelope.Meta, mcpEnvelope.Meta)
	}
	if cliEnvelope.Success != mcpEnvelope.Success || cliEnvelope.Mode != mcpEnvelope.Mode {
		t.Fatalf("header: cli=%#v mcp=%#v", cliEnvelope, mcpEnvelope)
	}

	// Формат конвертов идентичен (MarshalIndent+\n) и совпадает побайтово
	// после канонизации items — т.е. по всем полям, кроме недетерминированного
	// порядка findings внутри файлов.
	if mustJSON(canonicalEnvelope(cliEnvelope)) != mustJSON(canonicalEnvelope(mcpEnvelope)) {
		t.Fatalf("канонизированные конверты не идентичны:\ncli=%s\nmcp=%s",
			mustJSON(canonicalEnvelope(cliEnvelope)), mustJSON(canonicalEnvelope(mcpEnvelope)))
	}

	// Инлайн-ответ согласован с конвертом.
	resp, ok := inline.(reviewBatchInline)
	if !ok {
		t.Fatalf("inline type = %T", inline)
	}
	if resp.Findings != mcpEnvelope.Count {
		t.Fatalf("inline findings = %d, envelope count = %d", resp.Findings, mcpEnvelope.Count)
	}
	if resp.Total != mcpEnvelope.Files.Total || resp.Succeeded != mcpEnvelope.Files.Succeeded || resp.Failed != mcpEnvelope.Files.Failed {
		t.Fatalf("inline счётчики = %#v, files = %#v", resp, mcpEnvelope.Files)
	}
}

func readBatchEnvelopeBytes(t *testing.T, data []byte, src string) batchEnvelopeMirror {
	t.Helper()
	var env batchEnvelopeMirror
	if err := json.Unmarshal(data, &env); err != nil {
		t.Fatalf("unmarshal %s: %v\n%s", src, err, data)
	}
	return env
}

// itemsKey строит канонический ключ finding для сортировки:
// все сравниваемые поля в детерминированном порядке.
func itemsKey(item map[string]any) string {
	return fmt.Sprintf("%s|%s|%v|%s|%s|%v",
		item["file"], item["rule"], item["line"], item["object"], item["message"], item["severity"])
}

// canonicalItems возвращает отсортированную копию items — сравнение
// мультимножеством независимо от порядка findings внутри файлов.
func canonicalItems(items []map[string]any) []map[string]any {
	sorted := make([]map[string]any, len(items))
	copy(sorted, items)
	sort.Slice(sorted, func(i, j int) bool {
		return itemsKey(sorted[i]) < itemsKey(sorted[j])
	})
	return sorted
}

// canonicalEnvelope возвращает конверт с канонизированными items — побайтовое
// сравнение канонизированных конвертов проверяет все поля (формат + содержимое),
// кроме недетерминированного порядка findings внутри файлов.
func canonicalEnvelope(env batchEnvelopeMirror) batchEnvelopeMirror {
	canonical := env
	canonical.Items = canonicalItems(env.Items)
	return canonical
}

// fileGroupOrder возвращает последовательность уникальных file в порядке
// первого появления в items — группировка findings по файлам (порядок списка).
func fileGroupOrder(items []map[string]any) []string {
	seen := make(map[string]bool, len(items))
	order := make([]string, 0, len(items))
	for _, item := range items {
		file := fmt.Sprint(item["file"])
		if !seen[file] {
			seen[file] = true
			order = append(order, file)
		}
	}
	return order
}

func mustJSON(v any) string {
	data, err := json.Marshal(v)
	if err != nil {
		return fmt.Sprintf("%#v", v)
	}
	return string(data)
}

// stderrBuf поглощает stderr CLI (прогресс-строка batch-режима).
type stderrBuf struct{}

func (stderrBuf) Write(p []byte) (int, error) { return len(p), nil }
