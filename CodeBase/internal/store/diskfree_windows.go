//go:build windows

package store

import "golang.org/x/sys/windows"

// diskFreeBytes — свободное место (в байтах) на томе, где лежит path.
// Используется проверкой свободного места перед переписыванием таблиц
// сессий (миграция схемы v15).
func diskFreeBytes(path string) (uint64, error) {
	p, err := windows.UTF16PtrFromString(path)
	if err != nil {
		return 0, err
	}
	var free, total, totalFree uint64
	if err := windows.GetDiskFreeSpaceEx(p, &free, &total, &totalFree); err != nil {
		return 0, err
	}
	return free, nil
}
