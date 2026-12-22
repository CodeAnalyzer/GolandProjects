package util

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io"
	"os"
)

// fileHashBufSize — размер блока чтения FileHashProgress (1 МБ).
const fileHashBufSize = 1 << 20

// FileHash вычисляет SHA-256 содержимого файла и возвращает его в hex (64 символа).
// Читает файл одним последовательным проходом, не загружая его в память целиком.
func FileHash(path string) (string, error) {
	return FileHashProgress(path, nil)
}

// FileHashProgress — вариант FileHash с отчётом о прочитанных байтах: onRead
// вызывается после каждого блока (~1 МБ) с накопленным числом прочитанных
// байтов. onRead == nil допустим (поведение FileHash). Возвращает тот же хеш,
// что и FileHash.
func FileHashProgress(path string, onRead func(read int64)) (string, error) {
	f, err := os.Open(path)
	if err != nil {
		return "", fmt.Errorf("util: open %s: %w", path, err)
	}
	defer f.Close()

	h := sha256.New()
	buf := make([]byte, fileHashBufSize)
	var total int64
	for {
		n, rerr := f.Read(buf)
		if n > 0 {
			if _, werr := h.Write(buf[:n]); werr != nil {
				return "", fmt.Errorf("util: read %s: %w", path, werr)
			}
			total += int64(n)
			if onRead != nil {
				onRead(total)
			}
		}
		if rerr == io.EOF {
			break
		}
		if rerr != nil {
			return "", fmt.Errorf("util: read %s: %w", path, rerr)
		}
	}
	return hex.EncodeToString(h.Sum(nil)), nil
}
