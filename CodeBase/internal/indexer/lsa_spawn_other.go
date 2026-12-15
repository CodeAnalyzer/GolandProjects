//go:build !windows

package indexer

import (
	"os/exec"
	"syscall"
)

// configureDetachedCmd выносит дочерний процесс в новую сессию: он
// переживает завершение родителя и закрытие его терминала (design D1).
func configureDetachedCmd(cmd *exec.Cmd) {
	cmd.SysProcAttr = &syscall.SysProcAttr{Setsid: true}
}
