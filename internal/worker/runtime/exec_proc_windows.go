//go:build windows

package runtime

import (
	"syscall"
)

// Windows has no POSIX process groups via this API; job objects would be the
// native equivalent. Returning nil keeps default process behaviour, and reclaim
// falls back to signalling the single process handle.
func sysProcAttrSetpgid() *syscall.SysProcAttr {
	return nil
}

// signalProcessGroup on Windows only signals the process itself.
func signalProcessGroup(pid int, sig syscall.Signal) error {
	h, err := syscall.OpenProcess(syscall.PROCESS_TERMINATE, false, uint32(pid))
	if err != nil {
		return err
	}
	defer syscall.CloseHandle(h)
	return syscall.TerminateProcess(h, uint32(sig))
}
