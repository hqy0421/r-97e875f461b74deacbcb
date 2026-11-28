//go:build !windows

package runtime

import (
	"syscall"
)

// sysProcAttrSetpgid puts the child into its own process group so the group can
// be signalled as a unit during drain/reclaim.
func sysProcAttrSetpgid() *syscall.SysProcAttr {
	return &syscall.SysProcAttr{Setpgid: true}
}

// signalProcessGroup signals the process group whose leader is pid. A negative
// pid addresses the whole group.
func signalProcessGroup(pid int, sig syscall.Signal) error {
	return syscall.Kill(-pid, sig)
}
