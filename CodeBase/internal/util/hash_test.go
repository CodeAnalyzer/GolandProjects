package util

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestFileHash_DeterministicAndHex64(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "sample.bin")
	content := "CodeBase file hash test\nвторой рядок unicode"
	if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
		t.Fatalf("write sample: %v", err)
	}

	h1, err := FileHash(path)
	if err != nil {
		t.Fatalf("FileHash #1: %v", err)
	}
	h2, err := FileHash(path)
	if err != nil {
		t.Fatalf("FileHash #2: %v", err)
	}
	if h1 != h2 {
		t.Fatalf("hash is not deterministic: %s != %s", h1, h2)
	}
	if len(h1) != 64 {
		t.Fatalf("hash length = %d, want 64", len(h1))
	}
	lower := strings.ToLower(h1)
	if lower != h1 {
		t.Fatalf("hash is not lowercase hex: %s", h1)
	}
}

func TestFileHash_DifferentContentDifferentHash(t *testing.T) {
	dir := t.TempDir()
	a := filepath.Join(dir, "a.bin")
	b := filepath.Join(dir, "b.bin")
	if err := os.WriteFile(a, []byte("one"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(b, []byte("two"), 0o644); err != nil {
		t.Fatal(err)
	}
	ha, err := FileHash(a)
	if err != nil {
		t.Fatal(err)
	}
	hb, err := FileHash(b)
	if err != nil {
		t.Fatal(err)
	}
	if ha == hb {
		t.Fatalf("different content produced identical hash: %s", ha)
	}
}

func TestFileHash_MissingFile(t *testing.T) {
	_, err := FileHash(filepath.Join(t.TempDir(), "no-such-file.bin"))
	if err == nil {
		t.Fatal("expected error for missing file, got nil")
	}
}

func TestFileHashProgress_MatchesFileHashAndReportsSize(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "sample.bin")
	content := make([]byte, 2<<20+123) // больше одного блока 1 МБ
	for i := range content {
		content[i] = byte(i * 31)
	}
	if err := os.WriteFile(path, content, 0o644); err != nil {
		t.Fatal(err)
	}

	want, err := FileHash(path)
	if err != nil {
		t.Fatalf("FileHash: %v", err)
	}
	var calls []int64
	got, err := FileHashProgress(path, func(read int64) { calls = append(calls, read) })
	if err != nil {
		t.Fatalf("FileHashProgress: %v", err)
	}
	if got != want {
		t.Fatalf("hash mismatch: FileHashProgress=%s FileHash=%s", got, want)
	}
	if len(calls) < 2 {
		t.Fatalf("expected multiple progress calls, got %v", calls)
	}
	for i := 1; i < len(calls); i++ {
		if calls[i] <= calls[i-1] {
			t.Fatalf("progress not increasing: %v", calls)
		}
	}
	if last := calls[len(calls)-1]; last != int64(len(content)) {
		t.Fatalf("last reported read = %d, want %d", last, len(content))
	}
}

func TestFileHashProgress_NilCallbackAndMissingFile(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "a.bin")
	if err := os.WriteFile(path, []byte("abc"), 0o644); err != nil {
		t.Fatal(err)
	}
	h1, err := FileHash(path)
	if err != nil {
		t.Fatal(err)
	}
	h2, err := FileHashProgress(path, nil)
	if err != nil {
		t.Fatal(err)
	}
	if h1 != h2 {
		t.Fatalf("nil callback changed hash: %s != %s", h1, h2)
	}
	if _, err := FileHashProgress(filepath.Join(dir, "missing.bin"), nil); err == nil {
		t.Fatal("expected error for missing file")
	}
}
