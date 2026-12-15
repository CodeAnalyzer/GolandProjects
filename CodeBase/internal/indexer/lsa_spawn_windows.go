//go:build windows

package indexer

import (
	"os/exec"
	"syscall"

	"golang.org/x/sys/windows"
)

// configureDetachedCmd отвязывает дочерний процесс от консоли/группы
// родителя: закрытие консоли после update не убивает обучение (design D1).
func configureDetachedCmd(cmd *exec.Cmd) {
	cmd.SysProcAttr = &syscall.SysProcAttr{
		CreationFlags: windows.CREATE_NEW_PROCESS_GROUP | windows.DETACHED_PROCESS,
	}
}
