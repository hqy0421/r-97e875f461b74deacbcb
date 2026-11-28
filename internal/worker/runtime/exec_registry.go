package runtime

import (
	"os/exec"
	"sync"
)

// execRegistry tracks live exec processes within a single worker process keyed
// by execution ID. It lets the same worker reclaim an execution it still holds a
// handle to (e.g. a RELEASING row re-handed to the same process) without relying
// on PID scanning. Cross-process reaping uses the process group and work dir.
var execRegistry = struct {
	sync.Mutex
	procs map[string]*exec.Cmd
}{procs: make(map[string]*exec.Cmd)}

func registerExecProcess(executionID string, cmd *exec.Cmd) {
	execRegistry.Lock()
	defer execRegistry.Unlock()
	execRegistry.procs[executionID] = cmd
}

// takeExecProcess removes and returns the registered process, if any.
func takeExecProcess(executionID string) (*exec.Cmd, bool) {
	execRegistry.Lock()
	defer execRegistry.Unlock()
	cmd, ok := execRegistry.procs[executionID]
	if ok {
		delete(execRegistry.procs, executionID)
	}
	return cmd, ok
}

// unregisterExecProcess drops a completed process entry if it still points at
// the same command.
func unregisterExecProcess(executionID string, cmd *exec.Cmd) {
	execRegistry.Lock()
	defer execRegistry.Unlock()
	if cur, ok := execRegistry.procs[executionID]; ok && cur == cmd {
		delete(execRegistry.procs, executionID)
	}
}
